use std::collections::BTreeSet;
use std::future::Future;
use std::io::ErrorKind;
use std::num::NonZeroU32;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, PoisonError};
use std::time::SystemTime;

use tokio::sync::{Mutex, OwnedMutexGuard};
use tokio::time::{timeout_at, Instant};
use tumpel_protocol::types::{
    ChannelPrebuildLayerDownload, HarnessLayerManifest, ReleaseHarnessLayer, TurnFailureReason,
};

use crate::boot::{Caches, Holds};
use crate::images::{is_digest, remove, rename, sha256_file, supersede, verify, Refusal};
use crate::pool::Charge;
use crate::store::Store;

#[derive(Clone, Debug)]
pub struct LayerOrder {
    pub layer: ReleaseHarnessLayer,
    pub layer_url: String,
    pub manifest_url: String,
    pub fetch_seconds: NonZeroU32,
}

impl LayerOrder {
    pub(crate) fn digest(&self) -> &str {
        &self.layer.layer_digest
    }

    fn source(&self) -> Source {
        Source {
            named: format!(
                "harness layer {} for {} {} on {}",
                self.digest(),
                self.layer.harness,
                *self.layer.harness_version,
                self.layer.architecture
            ),
            fetch_seconds: self.fetch_seconds,
        }
    }
}

struct Source {
    named: String,
    fetch_seconds: NonZeroU32,
}

impl Source {
    fn failed(&self, detail: impl std::fmt::Display) -> Refusal {
        Refusal {
            reason: TurnFailureReason::ImageFetchFailed,
            detail: format!("fetching {}: {detail}", self.named),
        }
    }

    fn timed_out(&self) -> Refusal {
        Refusal {
            reason: TurnFailureReason::ImageFetchTimedOut,
            detail: format!(
                "{} was not fetched within the offer's fetchSeconds {} s for the whole boot image, counting the wait for another fetch on this host; check the host's bandwidth to object storage or raise turnImageFetchBudgetSeconds in the control plane settings",
                self.named,
                self.fetch_seconds.get()
            ),
        }
    }
}

#[derive(Clone, Debug)]
pub struct LayerCache {
    pub images: PathBuf,
    pub dir: PathBuf,
    pub limit_mib: NonZeroU32,
    linking: Arc<std::sync::Mutex<()>>,
}

impl LayerCache {
    #[must_use]
    pub fn new(image_cache: &Path, limit_mib: NonZeroU32) -> Self {
        Self {
            images: image_cache.to_path_buf(),
            dir: image_cache.join("layers"),
            limit_mib,
            linking: Arc::default(),
        }
    }

    #[must_use]
    pub fn prebuilds(data: &Path, limit_mib: NonZeroU32) -> Self {
        Self {
            dir: data.join("prebuild-layers"),
            ..Self::new(data, limit_mib)
        }
    }

    pub(crate) fn reclaim(&self, mut short: u64) -> Result<(), String> {
        let _linking = self.linking.lock().unwrap_or_else(PoisonError::into_inner);
        let layers = unused(listed(self)?, &BTreeSet::new());
        if layers.iter().map(|layer| layer.bytes).sum::<u64>() < short {
            return Ok(());
        }
        for layer in layers {
            if short == 0 {
                break;
            }
            discard(self, &layer)?;
            short = short.saturating_sub(layer.bytes);
        }
        Ok(())
    }

    fn link(&self, digest: &str, to: &Path) -> Result<bool, String> {
        let _linking = self.linking.lock().unwrap_or_else(PoisonError::into_inner);
        let layer = self.layer(digest);
        match std::fs::hard_link(&layer, to) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(format!("linking {} to {}: {error}", layer.display(), to.display())),
        }
        std::fs::File::open(&layer)
            .and_then(|file| file.set_modified(SystemTime::now()))
            .map_err(|error| format!("marking {} attached: {error}", layer.display()))?;
        Ok(true)
    }

    fn layer(&self, digest: &str) -> PathBuf {
        self.dir.join(format!("{digest}.squashfs"))
    }

    fn manifest(&self, digest: &str) -> PathBuf {
        self.dir.join(format!("{digest}.json"))
    }

    fn staged(&self, name: &str) -> PathBuf {
        self.dir.join(format!(".{name}.part"))
    }

    fn limit_bytes(&self) -> u64 {
        u64::from(self.limit_mib.get()) * 1024 * 1024
    }
}

#[derive(Debug)]
pub struct Layer {
    pub path: PathBuf,
    pub manifest: HarnessLayerManifest,
}

struct Part(PathBuf);

impl Drop for Part {
    fn drop(&mut self) {
        if let Err(error) = remove(&self.0) {
            eprintln!("tumpel-supervisor: {error}");
        }
    }
}

fn broken(detail: String) -> Refusal {
    Refusal {
        reason: TurnFailureReason::BoxBootFailed,
        detail,
    }
}

pub fn cached(cache: &LayerCache, digest: &str) -> Result<Option<Layer>, Refusal> {
    let manifest_path = cache.manifest(digest);
    let text = match std::fs::read_to_string(&manifest_path) {
        Ok(text) => text,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(broken(format!(
                "reading {}: {error}; set imageCacheDir in runtime.json",
                manifest_path.display()
            )))
        }
    };
    let manifest: HarnessLayerManifest = serde_json::from_str(&text).map_err(|error| {
        broken(format!(
            "{} does not match HarnessLayerManifest in release.tsp: {error}; delete it and the supervisor fetches the layer again",
            manifest_path.display()
        ))
    })?;
    if *manifest.layer_digest != digest {
        return Err(broken(format!(
            "{} names layer {}, not {digest}; delete it and the supervisor fetches the layer the release names",
            manifest_path.display(),
            *manifest.layer_digest
        )));
    }
    let path = cache.layer(digest);
    std::fs::File::open(&path)
        .and_then(|file| file.set_modified(SystemTime::now()))
        .map_err(|error| {
            broken(format!(
                "marking {} attached: {error}; delete {} and the supervisor fetches the layer again",
                path.display(),
                manifest_path.display()
            ))
        })?;
    Ok(Some(Layer { path, manifest }))
}

fn read_manifest(order: &LayerOrder, staged: &Path) -> Result<HarnessLayerManifest, String> {
    let text = std::fs::read_to_string(staged).map_err(|error| format!("reading {}: {error}", staged.display()))?;
    let manifest: HarnessLayerManifest = serde_json::from_str(&text).map_err(|error| {
        format!("the downloaded manifest does not match HarnessLayerManifest in release.tsp: {error}; publish the release again with npm run release:publish")
    })?;
    let layer = &order.layer;
    let harness = layer.harness.to_string();
    let names = (
        manifest.layer_digest.as_str(),
        manifest.architecture.clone(),
        manifest.harness.harness.as_str(),
        manifest.harness.harness_version.as_str(),
    );
    let wanted = (
        layer.layer_digest.as_str(),
        layer.architecture.clone(),
        harness.as_str(),
        layer.harness_version.as_str(),
    );
    if names == wanted {
        return Ok(manifest);
    }
    Err(format!(
        "the downloaded manifest names layer {} on {} for {} {}, the release names layer {} on {} for {} {}; fix the release manifest and publish it again with npm run release:publish",
        names.0, names.1, names.2, names.3, wanted.0, wanted.1, wanted.2, wanted.3
    ))
}

struct Cached {
    digest: String,
    bytes: u64,
    attached: SystemTime,
    linked: bool,
}

fn listed(cache: &LayerCache) -> Result<Vec<Cached>, String> {
    let dir = &cache.dir;
    let entries = std::fs::read_dir(dir).map_err(|error| format!("reading {}: {error}", dir.display()))?;
    let mut layers = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|error| format!("reading {}: {error}", dir.display()))?;
        let name = entry.file_name();
        let Some(digest) = name
            .to_str()
            .and_then(|name| name.strip_suffix(".squashfs"))
            .filter(|digest| is_digest(digest))
        else {
            continue;
        };
        let layer = entry
            .metadata()
            .map_err(|error| format!("reading {}: {error}", entry.path().display()))?;
        let manifest = cache.manifest(digest);
        let manifest_bytes = match std::fs::metadata(&manifest) {
            Ok(metadata) => metadata.len(),
            Err(error) if error.kind() == ErrorKind::NotFound => 0,
            Err(error) => return Err(format!("reading {}: {error}", manifest.display())),
        };
        let attached = layer
            .modified()
            .map_err(|error| format!("reading {}: {error}", entry.path().display()))?;
        layers.push(Cached {
            digest: digest.to_string(),
            bytes: layer.len() + manifest_bytes,
            attached,
            linked: layer.nlink() > 1,
        });
    }
    Ok(layers)
}

fn unused(mut layers: Vec<Cached>, held: &BTreeSet<String>) -> Vec<Cached> {
    layers.retain(|layer| !layer.linked && !held.contains(&layer.digest));
    layers.sort_by_key(|layer| layer.attached);
    layers
}

fn discard(cache: &LayerCache, layer: &Cached) -> Result<(), String> {
    remove(&cache.manifest(&layer.digest))?;
    remove(&cache.layer(&layer.digest))
}

fn evict(cache: &LayerCache, landed: &str, held: &BTreeSet<String>) -> Result<(), String> {
    let _linking = cache.linking.lock().unwrap_or_else(PoisonError::into_inner);
    let layers = listed(cache)?;
    let mut total: u64 = layers.iter().map(|layer| layer.bytes).sum();
    for layer in unused(layers, held) {
        if total <= cache.limit_bytes() {
            break;
        }
        if layer.digest != landed {
            discard(cache, &layer)?;
            total = total.saturating_sub(layer.bytes);
        }
    }
    Ok(())
}

fn place(
    cache: &LayerCache,
    order: &LayerOrder,
    [layer, manifest]: &[Part; 2],
    holds: &Holds,
) -> Result<Layer, String> {
    let held = holds.held();
    let digest = order.digest();
    verify(&layer.0, "harness layer", digest)?;
    verify(&manifest.0, "harness layer manifest", &order.layer.manifest_digest)?;
    let read = read_manifest(order, &manifest.0)?;
    let path = cache.layer(digest);
    rename(&layer.0, &path)?;
    rename(&manifest.0, &cache.manifest(digest))?;
    evict(cache, digest, &held)?;
    supersede(&cache.images, &read.harness.harness, &held)?;
    Ok(Layer { path, manifest: read })
}

async fn locked(source: &Source, lock: &Arc<Mutex<()>>, deadline: Instant) -> Result<OwnedMutexGuard<()>, Refusal> {
    timeout_at(deadline, Arc::clone(lock).lock_owned())
        .await
        .map_err(|_| source.timed_out())
}

async fn fetched<S: Send + 'static, T: Send + 'static>(
    source: &Source,
    dir: &Path,
    deadline: Instant,
    fetching: OwnedMutexGuard<()>,
    download: impl Future<Output = Result<S, Refusal>>,
    place: impl FnOnce(S) -> Result<T, String> + Send + 'static,
) -> Result<(T, OwnedMutexGuard<()>), Refusal> {
    std::fs::create_dir_all(dir)
        .map_err(|error| source.failed(format!("creating the layer cache {}: {error}", dir.display())))?;
    let Ok(staged) = timeout_at(deadline, download).await else {
        return Err(source.timed_out());
    };
    let staged = staged?;
    let placing = tokio::task::spawn_blocking(move || place(staged).map(|placed| (placed, fetching)));
    match timeout_at(deadline, placing).await {
        Ok(Ok(placed)) => placed.map_err(|detail| source.failed(detail)),
        Ok(Err(error)) => Err(source.failed(format!("verifying it stopped: {error}; restart the supervisor"))),
        Err(_) => Err(source.timed_out()),
    }
}

pub async fn resolve(
    store: &impl Store,
    cache: &LayerCache,
    order: &LayerOrder,
    holds: &Holds,
    lock: &Arc<Mutex<()>>,
    deadline: Instant,
) -> Result<Layer, Refusal> {
    let source = order.source();
    let digest = order.digest();
    if let Some(layer) = cached(cache, digest)? {
        return Ok(layer);
    }
    let fetching = locked(&source, lock, deadline).await?;
    if let Some(layer) = cached(cache, digest)? {
        return Ok(layer);
    }
    let download = async {
        let staged = [
            Part(cache.staged(&format!("{digest}.squashfs"))),
            Part(cache.staged(&format!("{digest}.json"))),
        ];
        futures_util::future::try_join(
            store.download(&order.layer_url, &staged[0].0),
            store.download(&order.manifest_url, &staged[1].0),
        )
        .await
        .map_err(|error| source.failed(format!("downloading it failed: {error}")))?;
        Ok::<_, Refusal>(staged)
    };
    let placing = (cache.clone(), order.clone(), holds.clone());
    fetched(&source, &cache.dir, deadline, fetching, download, move |staged| {
        let (cache, order, holds) = placing;
        place(&cache, &order, &staged, &holds)
    })
    .await
    .map(|(layer, _)| layer)
}

fn place_prebuild(cache: &LayerCache, digest: &str, layer: &Part) -> Result<(), String> {
    let actual = sha256_file(&layer.0)?;
    if actual != digest {
        return Err(format!(
            "the downloaded layer has sha256 {actual}, the offer names {digest}; the stored layer is damaged, set the prebuild configuration Active to build it again"
        ));
    }
    rename(&layer.0, &cache.layer(digest))?;
    evict(cache, digest, &BTreeSet::new())
}

async fn linked(source: &Source, cache: &LayerCache, digest: &str, to: &Path) -> Result<bool, Refusal> {
    let (cache, digest, to) = (cache.clone(), digest.to_string(), to.to_path_buf());
    tokio::task::spawn_blocking(move || cache.link(&digest, &to))
        .await
        .map_err(|error| source.failed(format!("linking it stopped: {error}; restart the supervisor")))?
        .map_err(|detail| source.failed(detail))
}

pub(crate) async fn attach_prebuild<S: Store>(
    caches: &Caches<'_, S>,
    offered: &ChannelPrebuildLayerDownload,
    fetch_seconds: NonZeroU32,
    deadline: Instant,
    admit: impl FnOnce() -> Result<Charge, Refusal> + Send + 'static,
    to: &Path,
) -> Result<(), Refusal> {
    let cache = caches.layers;
    let digest = offered.digest.to_string();
    let source = Source {
        named: format!("prebuild layer {digest}"),
        fetch_seconds,
    };
    if linked(&source, cache, &digest, to).await? {
        return Ok(());
    }
    let fetching = locked(&source, caches.lock, deadline).await?;
    if linked(&source, cache, &digest, to).await? {
        return Ok(());
    }
    let download = async {
        let charge = tokio::task::spawn_blocking(admit)
            .await
            .map_err(|error| source.failed(format!("reserving disk stopped: {error}; restart the supervisor")))??;
        let staged = Part(cache.staged(&format!("{digest}.squashfs")));
        caches
            .store
            .download_bounded(&offered.download_url, &staged.0, Some(cache.limit_bytes()))
            .await
            .map_err(|error| {
                source.failed(format!(
                    "downloading it failed: {error}; a prebuild layer holds at most the host's layerCacheMib {} MiB",
                    cache.limit_mib
                ))
            })?;
        Ok::<_, Refusal>((staged, charge))
    };
    let placing = (cache.clone(), digest.clone());
    let place = move |(staged, _charge): (Part, Charge)| {
        let (cache, digest) = placing;
        place_prebuild(&cache, &digest, &staged)
    };
    let ((), _fetching) = fetched(&source, &cache.dir, deadline, fetching, download, place).await?;
    if linked(&source, cache, &digest, to).await? {
        return Ok(());
    }
    Err(source.failed("it left the layer cache before the box linked it; send the turn again"))
}

#[cfg(test)]
mod tests;

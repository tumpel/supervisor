use std::collections::BTreeSet;
use std::future::Future;
use std::io::ErrorKind;
use std::num::NonZeroU32;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

use tokio::sync::Mutex;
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
}

impl LayerCache {
    #[must_use]
    pub fn new(image_cache: &Path, limit_mib: NonZeroU32) -> Self {
        Self {
            images: image_cache.to_path_buf(),
            dir: image_cache.join("layers"),
            limit_mib,
        }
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

fn evict(cache: &LayerCache, landed: &str, held: &BTreeSet<String>) -> Result<(), String> {
    let mut layers = listed(cache)?;
    let mut total: u64 = layers.iter().map(|layer| layer.bytes).sum();
    layers.retain(|layer| layer.digest != landed && !layer.linked && !held.contains(&layer.digest));
    layers.sort_by_key(|layer| layer.attached);
    for layer in layers {
        if total <= cache.limit_bytes() {
            break;
        }
        remove(&cache.manifest(&layer.digest))?;
        remove(&cache.layer(&layer.digest))?;
        total = total.saturating_sub(layer.bytes);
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

async fn fetched<S: Send + 'static, T: Send + 'static>(
    source: &Source,
    dir: &Path,
    lock: &Arc<Mutex<()>>,
    deadline: Instant,
    cached: impl Fn() -> Result<Option<T>, Refusal>,
    download: impl Future<Output = Result<S, Refusal>>,
    place: impl FnOnce(S) -> Result<T, String> + Send + 'static,
) -> Result<T, Refusal> {
    if let Some(found) = cached()? {
        return Ok(found);
    }
    let Ok(fetching) = timeout_at(deadline, Arc::clone(lock).lock_owned()).await else {
        return Err(source.timed_out());
    };
    if let Some(found) = cached()? {
        return Ok(found);
    }
    std::fs::create_dir_all(dir)
        .map_err(|error| source.failed(format!("creating the layer cache {}: {error}", dir.display())))?;
    let Ok(staged) = timeout_at(deadline, download).await else {
        return Err(source.timed_out());
    };
    let staged = staged?;
    let placing = tokio::task::spawn_blocking(move || {
        let _fetching = fetching;
        place(staged)
    });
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
    fetched(
        &source,
        &cache.dir,
        lock,
        deadline,
        || cached(cache, digest),
        download,
        move |staged| {
            let (cache, order, holds) = placing;
            place(&cache, &order, &staged, &holds)
        },
    )
    .await
}

fn cached_prebuild(cache: &LayerCache, digest: &str) -> Result<Option<PathBuf>, String> {
    let path = cache.layer(digest);
    match std::fs::File::open(&path).and_then(|file| file.set_modified(SystemTime::now())) {
        Ok(()) => Ok(Some(path)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!("marking {} attached: {error}", path.display())),
    }
}

fn place_prebuild(cache: &LayerCache, digest: &str, layer: &Part, holds: &Holds) -> Result<PathBuf, String> {
    let actual = sha256_file(&layer.0)?;
    if actual != digest {
        return Err(format!(
            "the downloaded layer has sha256 {actual}, the offer names {digest}; the stored layer is damaged, set the prebuild configuration Active to build it again"
        ));
    }
    let path = cache.layer(digest);
    rename(&layer.0, &path)?;
    evict(cache, digest, &holds.held())?;
    Ok(path)
}

pub(crate) async fn attach_prebuild<S: Store>(
    caches: &Caches<'_, S>,
    download: &ChannelPrebuildLayerDownload,
    fetch_seconds: NonZeroU32,
    deadline: Instant,
    admit: impl FnOnce() -> Result<Charge, Refusal>,
    to: &Path,
) -> Result<(), Refusal> {
    let cache = caches.layers;
    let digest = download.digest.to_string();
    let source = Source {
        named: format!("prebuild layer {digest}"),
        fetch_seconds,
    };
    let _hold = caches.holds.hold(vec![digest.clone()]);
    let bounded = async {
        let charge = admit()?;
        let layer = Part(cache.staged(&format!("{digest}.squashfs")));
        caches
            .store
            .download_bounded(&download.download_url, &layer.0, Some(cache.limit_bytes()))
            .await
            .map_err(|error| {
                source.failed(format!(
                    "downloading it failed: {error}; a prebuild layer holds at most the host's layerCacheMib {} MiB",
                    cache.limit_mib
                ))
            })?;
        Ok::<_, Refusal>((layer, charge))
    };
    let placing = (cache.clone(), digest.clone(), caches.holds.clone());
    let layer = fetched(
        &source,
        &cache.dir,
        caches.lock,
        deadline,
        || cached_prebuild(cache, &digest).map_err(|detail| source.failed(detail)),
        bounded,
        move |(layer, _charge)| {
            let (cache, digest, holds) = placing;
            place_prebuild(&cache, &digest, &layer, &holds)
        },
    )
    .await?;
    std::fs::hard_link(&layer, to)
        .map_err(|error| source.failed(format!("linking {} to {}: {error}", layer.display(), to.display())))
}

#[cfg(test)]
mod tests;

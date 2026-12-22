use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::num::NonZeroU32;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use ring::digest::{digest, SHA256};
use serde_json::json;
use tokio::sync::Mutex;
use tokio::time::Instant;
use tumpel_protocol::types::{ChannelPrebuildLayerDownload, TurnFailureReason};

use super::{attach_prebuild, resolve, LayerCache, LayerOrder, Refusal};
use crate::boot::{Caches, Holds};
use crate::pool::Tally;
use crate::snapshot::hex;
use crate::store::{Store, TransferError};

fn sha256(bytes: &[u8]) -> String {
    hex(digest(&SHA256, bytes).as_ref())
}

fn cache(name: &str, limit_mib: u32) -> LayerCache {
    let images = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/test-layers")
        .join(name);
    if images.exists() {
        std::fs::remove_dir_all(&images).expect("clear the fixture");
    }
    std::fs::create_dir_all(&images).expect("the image cache is created");
    LayerCache::new(&images, NonZeroU32::new(limit_mib).expect("a non-zero limit"))
}

struct Published {
    layer: Vec<u8>,
    manifest: Vec<u8>,
    order: LayerOrder,
}

fn publish(fill: u8, bytes: usize, harness_version: &str) -> Published {
    let layer = vec![fill; bytes];
    let layer_digest = sha256(&layer);
    let manifest = serde_json::to_vec(&json!({
        "layerDigest": layer_digest,
        "recipeDigest": "d".repeat(64),
        "architecture": "Amd64",
        "harness": {
            "harness": "Shell", "harnessVersion": harness_version, "protocol": "ShellLines",
            "command": ["/bin/sh", "-s"], "workingDirectory": "/root",
            "environment": { "PATH": "/usr/bin:/bin", "HOME": "/root", "LANG": "C.UTF-8" }, "fixedVariables": [], "cloneSeconds": 120
        }
    }))
    .expect("manifest");
    let order = LayerOrder {
        layer: serde_json::from_value(json!({
            "harness": "Shell",
            "harnessVersion": harness_version,
            "architecture": "Amd64",
            "layerDigest": layer_digest,
            "manifestDigest": sha256(&manifest),
            "sizeBytes": bytes
        }))
        .expect("release layer"),
        layer_url: format!("https://r2.example.test/layers/{layer_digest}"),
        manifest_url: format!("https://r2.example.test/layers/{layer_digest}.json"),
        fetch_seconds: NonZeroU32::new(60).expect("a non-zero budget"),
    };
    Published { layer, manifest, order }
}

#[derive(Default)]
struct Bucket(HashMap<String, Vec<u8>>);

impl Bucket {
    fn with(mut self, published: &Published) -> Self {
        self.0
            .insert(published.order.layer_url.clone(), published.layer.clone());
        self.0
            .insert(published.order.manifest_url.clone(), published.manifest.clone());
        self
    }
}

impl Store for Bucket {
    fn upload(&self, url: &str, _: &Path) -> impl Future<Output = Result<(), TransferError>> + Send {
        std::future::ready(Err(TransferError::Refused(format!("PUT {url} is not served"))))
    }

    fn upload_checked(&self, url: &str, _: &Path, _: &str) -> impl Future<Output = Result<(), TransferError>> + Send {
        std::future::ready(Err(TransferError::Refused(format!("PUT {url} is not served"))))
    }

    fn download_bounded(
        &self,
        url: &str,
        file: &Path,
        max_bytes: Option<u64>,
    ) -> impl Future<Output = Result<(), TransferError>> + Send {
        std::future::ready(match self.0.get(url) {
            Some(bytes) if max_bytes.is_some_and(|max| bytes.len() as u64 > max) => {
                Err(TransferError::Refused(format!("GET {url} exceeded its declared size")))
            }
            Some(bytes) => std::fs::write(file, bytes).map_err(|error| TransferError::Refused(error.to_string())),
            None => Err(TransferError::Refused(format!("GET {url} answered 404 Not Found"))),
        })
    }

    fn download_range(
        &self,
        url: &str,
        _: &Path,
        _: u64,
        _: u64,
    ) -> impl Future<Output = Result<(), TransferError>> + Send {
        std::future::ready(Err(TransferError::Refused(format!("GET {url} is not served"))))
    }
}

fn names(dir: &Path) -> BTreeSet<String> {
    std::fs::read_dir(dir)
        .expect("the layer cache reads")
        .map(|entry| entry.expect("an entry").file_name().to_string_lossy().to_string())
        .collect()
}

fn files(published: &Published) -> [String; 2] {
    let digest = published.order.digest();
    [format!("{digest}.squashfs"), format!("{digest}.json")]
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

fn attached_at(cache: &LayerCache, published: &Published, seconds_ago: u64) {
    std::fs::File::open(cache.layer(published.order.digest()))
        .expect("the layer opens")
        .set_modified(SystemTime::now() - Duration::from_secs(seconds_ago))
        .expect("the attach time is set");
}

#[tokio::test]
async fn a_layer_whose_bytes_miss_the_release_digest_is_never_placed() {
    let cache = cache("wrong-digest", 64);
    let published = publish(1, 1024, "1");
    let mut bucket = Bucket::default().with(&published);
    bucket
        .0
        .insert(published.order.layer_url.clone(), b"tampered layer".to_vec());

    let refusal = resolve(
        &bucket,
        &cache,
        &published.order,
        &Holds::default(),
        &Arc::new(Mutex::new(())),
        deadline(),
    )
    .await
    .expect_err("a wrong digest is refused");

    assert_eq!(refusal.reason, TurnFailureReason::ImageFetchFailed);
    assert!(
        refusal.detail.contains(&format!(
            "fetching harness layer {} for Shell 1 on Amd64",
            published.order.digest()
        )) && refusal.detail.contains("the release object is damaged"),
        "{}",
        refusal.detail
    );
    assert_eq!(names(&cache.dir), BTreeSet::new());
}

#[tokio::test]
async fn a_landed_layer_evicts_the_least_recently_attached_layers_no_box_holds_until_the_cache_fits() {
    let cache = cache("evict", 1);
    let bucket = Bucket::default();
    let idle = publish(1, 300 * 1024, "1");
    let held = publish(2, 300 * 1024, "2");
    let reattached = publish(3, 300 * 1024, "3");
    let newest = publish(4, 300 * 1024, "4");
    let bucket = bucket.with(&idle).with(&held).with(&reattached).with(&newest);
    let lock = Arc::new(Mutex::new(()));
    for published in [&idle, &held, &reattached] {
        resolve(&bucket, &cache, &published.order, &Holds::default(), &lock, deadline())
            .await
            .expect("a layer under the limit is placed");
    }
    attached_at(&cache, &held, 300);
    attached_at(&cache, &idle, 200);
    attached_at(&cache, &reattached, 100);
    let attached = resolve(
        &Bucket::default(),
        &cache,
        &reattached.order,
        &Holds::default(),
        &lock,
        deadline(),
    )
    .await
    .expect("a cached layer is attached without a download");
    assert_eq!(attached.path, cache.layer(reattached.order.digest()));
    attached_at(&cache, &idle, 50);
    let holds = Holds::default();
    let _held = holds.hold(vec![held.order.digest().to_string()]);

    let landed = resolve(&bucket, &cache, &newest.order, &holds, &lock, deadline())
        .await
        .expect("the new layer is placed");

    assert_eq!(*landed.manifest.layer_digest, newest.order.digest());
    assert_eq!(std::fs::read(&landed.path).expect("the layer reads"), newest.layer);
    let kept: BTreeSet<String> = [&held, &reattached, &newest].into_iter().flat_map(files).collect();
    assert_eq!(names(&cache.dir), kept);
}

fn prebuild(fill: u8, bytes: usize) -> (Vec<u8>, ChannelPrebuildLayerDownload) {
    let layer = vec![fill; bytes];
    let digest = sha256(&layer);
    let download = serde_json::from_value(json!({
        "snapshotId": "prebuild-1",
        "snapshotSeq": 1,
        "storageKey": format!("prebuilds/{digest}"),
        "downloadUrl": format!("https://r2.example.test/prebuilds/{digest}"),
        "downloadExpiresAt": "2030-01-01T00:00:00Z",
        "digest": digest
    }))
    .expect("a prebuild layer");
    (layer, download)
}

async fn attach(
    bucket: &Bucket,
    cache: &LayerCache,
    download: &ChannelPrebuildLayerDownload,
    staging: &Tally,
    lock: &Arc<Mutex<()>>,
    to: &Path,
) -> Result<(), Refusal> {
    let holds = Holds::default();
    let caches = Caches {
        store: bucket,
        images: &cache.images,
        layers: cache,
        holds: &holds,
        lock,
    };
    let staging = staging.clone();
    let budget = NonZeroU32::new(60).expect("a non-zero budget");
    attach_prebuild(
        &caches,
        download,
        budget,
        deadline(),
        async move { Ok(staging.charge(1)) },
        to,
    )
    .await
}

#[tokio::test]
async fn a_prebuild_layer_counts_against_the_cache_until_the_last_box_on_it_is_gone() {
    let cache = cache("prebuild-evict", 1);
    let lock = Arc::new(Mutex::new(()));
    let staging = Tally::default();
    let layers = [1, 2, 3].map(|fill| prebuild(fill, 700 * 1024));
    let bucket = Bucket(
        layers
            .iter()
            .map(|(bytes, download)| (download.download_url.to_string(), bytes.clone()))
            .collect(),
    );
    let boxes = ["first", "second", "third"].map(|name| cache.images.join(name));
    let cached = |kept: &[usize]| -> BTreeSet<String> {
        kept.iter()
            .map(|index| format!("{}.squashfs", *layers[*index].1.digest))
            .collect()
    };

    for index in [0, 1] {
        attach(&bucket, &cache, &layers[index].1, &staging, &lock, &boxes[index])
            .await
            .expect("the layer is fetched");
    }
    assert_eq!(names(&cache.dir), cached(&[0, 1]), "a box still runs on each layer");
    assert_eq!(staging.mib(), 0, "a landed layer returns its staging charge");

    std::fs::remove_file(&boxes[0]).expect("the first box goes");
    attach(&bucket, &cache, &layers[2].1, &staging, &lock, &boxes[2])
        .await
        .expect("the third layer is fetched");

    assert_eq!(names(&cache.dir), cached(&[1, 2]));
    assert_eq!(std::fs::read(&boxes[1]).expect("the second box's layer"), layers[1].0);
}

#[tokio::test]
async fn a_cached_prebuild_layer_attaches_while_another_download_holds_the_fetch_lock() {
    let cache = cache("prebuild-hit", 1);
    let lock = Arc::new(Mutex::new(()));
    let staging = Tally::default();
    let (bytes, download) = prebuild(1, 1024);
    let bucket = Bucket(HashMap::from([(download.download_url.to_string(), bytes.clone())]));
    let boxes = ["first", "second"].map(|name| cache.images.join(name));
    attach(&bucket, &cache, &download, &staging, &lock, &boxes[0])
        .await
        .expect("the layer is fetched");
    let _downloading = lock.lock().await;

    let empty = Bucket::default();
    let hit = attach(&empty, &cache, &download, &staging, &lock, &boxes[1]);
    tokio::time::timeout(Duration::from_secs(10), hit)
        .await
        .expect("a cache hit never waits for a download")
        .expect("the cached layer is attached");

    assert_eq!(std::fs::read(&boxes[1]).expect("the second box's layer"), bytes);
}

#[tokio::test]
async fn a_damaged_or_oversized_prebuild_layer_is_neither_cached_nor_attached() {
    let cache = cache("prebuild-refused", 1);
    let lock = Arc::new(Mutex::new(()));
    let staging = Tally::default();
    let attached = cache.images.join("box");
    let (_, damaged) = prebuild(1, 1024);
    let (large, over_limit) = prebuild(2, 1024 * 1024 + 1);
    let bucket = Bucket(HashMap::from([
        (damaged.download_url.to_string(), b"tampered layer".to_vec()),
        (over_limit.download_url.to_string(), large),
    ]));

    for (download, detail) in [
        (damaged, "the stored layer is damaged"),
        (over_limit, "layerCacheMib 1 MiB"),
    ] {
        let refusal = attach(&bucket, &cache, &download, &staging, &lock, &attached)
            .await
            .expect_err("the layer is refused");
        assert_eq!(refusal.reason, TurnFailureReason::ImageFetchFailed);
        assert!(refusal.detail.contains(detail), "{}", refusal.detail);
    }
    assert_eq!(names(&cache.dir), BTreeSet::new());
    assert!(!attached.exists());
    assert_eq!(staging.mib(), 0, "a refused layer returns its staging charge");
}

#[tokio::test(start_paused = true)]
async fn waiting_on_another_fetch_counts_against_the_layer_budget() {
    let cache = cache("waiting", 64);
    let published = publish(1, 1024, "1");
    let lock = Arc::new(Mutex::new(()));
    let _another = lock.lock().await;
    let started = Instant::now();

    let refusal = resolve(
        &Bucket::default().with(&published),
        &cache,
        &published.order,
        &Holds::default(),
        &lock,
        started + Duration::from_secs(30),
    )
    .await
    .expect_err("the wait outlasts the budget");

    assert_eq!(refusal.reason, TurnFailureReason::ImageFetchTimedOut);
    assert!(refusal.detail.contains(published.order.digest()), "{}", refusal.detail);
    assert_eq!(started.elapsed(), Duration::from_secs(30));
}

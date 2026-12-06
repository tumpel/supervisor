use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::{timeout_at, Instant};

use super::{transfer, GaveUp, HttpStore, Store, TransferError, Unrenewable};
use crate::test_http::{Fault, ObjectServer, BUCKET};

const DIGEST: &str = "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9";

fn scratch(name: &str) -> PathBuf {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/store-tests")
        .join(name);
    std::fs::create_dir_all(&dir).expect("a scratch directory");
    dir
}

#[tokio::test(start_paused = true)]
async fn a_stalled_get_times_out_reading_and_the_retry_fetches_the_pack() {
    let objects = Arc::new(Mutex::new(HashMap::from([(
        format!("{BUCKET}/packs/{DIGEST}"),
        b"hello world".to_vec(),
    )])));
    let server = ObjectServer::start(objects).await;
    server.fail([Fault::Stall]);
    let file = scratch("get-stalled").join("pack");
    let store = HttpStore::new().expect("a client");
    let fetched = transfer::<GaveUp, _, _, Unrenewable>(
        format!("{}/packs/{DIGEST}", server.base),
        |url| {
            let (store, file) = (&store, &file);
            async move { store.download(&url, file).await }
        },
        None,
    )
    .await;
    assert_eq!(fetched.ok(), Some(2));
    let seen = server.seen();
    let gap = seen[1].at - seen[0].at;
    assert!(
        seen.len() == 2 && (Duration::from_millis(30_125)..=Duration::from_millis(30_250)).contains(&gap),
        "{seen:?}"
    );
    assert_eq!(std::fs::read(&file).expect("the pack"), b"hello world");
}

#[tokio::test(start_paused = true)]
async fn a_put_answered_by_silence_times_out_and_the_retry_stores_the_pack() {
    let objects = Arc::new(Mutex::new(HashMap::new()));
    let server = ObjectServer::start(Arc::clone(&objects)).await;
    server.fail([Fault::Stall]);
    let file = scratch("put-stalled").join("pack");
    std::fs::write(&file, "hello world").expect("a pack");
    let store = HttpStore::new().expect("a client");
    let sent = transfer::<GaveUp, _, _, Unrenewable>(
        format!("{}/packs/{DIGEST}", server.base),
        |url| {
            let (store, file) = (&store, &file);
            async move { store.upload_checked(&url, file, DIGEST).await }
        },
        None,
    )
    .await;
    assert_eq!(sent.ok(), Some(2));
    let seen = server.seen();
    let gap = seen[1].at - seen[0].at;
    assert!(
        seen.len() == 2 && (Duration::from_millis(30_125)..=Duration::from_millis(30_250)).contains(&gap),
        "{seen:?}"
    );
    assert_eq!(
        objects
            .lock()
            .expect("objects")
            .get(&format!("{BUCKET}/packs/{DIGEST}")),
        Some(&b"hello world".to_vec())
    );
}

#[tokio::test(start_paused = true)]
async fn a_get_that_keeps_streaming_past_half_its_deadline_finishes_on_the_first_attempt() {
    let objects = Arc::new(Mutex::new(HashMap::from([(
        format!("{BUCKET}/packs/{DIGEST}"),
        b"hello world".to_vec(),
    )])));
    let server = ObjectServer::start(objects).await;
    server.fail([Fault::Trickle(Duration::from_secs(5))]);
    let file = scratch("get-trickled").join("pack");
    let store = HttpStore::new().expect("a client");
    let started = Instant::now();
    let fetched = timeout_at(
        started + Duration::from_secs(60),
        transfer::<GaveUp, _, _, Unrenewable>(
            format!("{}/packs/{DIGEST}", server.base),
            |url| {
                let (store, file) = (&store, &file);
                async move { store.download(&url, file).await }
            },
            None,
        ),
    )
    .await;
    assert_eq!(fetched.ok().and_then(Result::ok), Some(1));
    assert_eq!(started.elapsed(), Duration::from_secs(55));
    assert_eq!(std::fs::read(&file).expect("the pack"), b"hello world");
}

#[tokio::test(start_paused = true)]
async fn a_url_that_does_not_parse_fails_on_the_first_attempt() {
    let store = HttpStore::new().expect("a client");
    let file = scratch("get-unparsed").join("pack");
    let fetched = transfer::<GaveUp, _, _, Unrenewable>(
        "not a url".to_string(),
        |url| {
            let (store, file) = (&store, &file);
            async move { store.download(&url, file).await }
        },
        None,
    )
    .await;
    let Err(gave) = fetched else {
        panic!("an unparsed URL failed")
    };
    assert!(matches!(gave.error, TransferError::Refused(_)));
    assert_eq!(gave.attempts, 1);
}

#[tokio::test(start_paused = true)]
async fn a_url_with_an_unsupported_scheme_fails_on_the_first_attempt() {
    let store = HttpStore::new().expect("a client");
    let file = scratch("put-ftp").join("pack");
    std::fs::write(&file, "hello world").expect("a pack");
    let sent = transfer::<GaveUp, _, _, Unrenewable>(
        format!("ftp://127.0.0.1/packs/{DIGEST}"),
        |url| {
            let (store, file) = (&store, &file);
            async move { store.upload_checked(&url, file, DIGEST).await }
        },
        None,
    )
    .await;
    let Err(gave) = sent else { panic!("an ftp URL failed") };
    assert!(matches!(gave.error, TransferError::Refused(_)), "{gave}");
    assert_eq!(gave.attempts, 1);
}

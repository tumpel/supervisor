use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

use super::{transfer, GaveUp, HttpStore, Store, TransferError, Unrenewable};
use crate::test_http::{backed_off, Fault, ObjectServer, BUCKET};

const DIGEST: &str = "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9";
const CHECKSUM: &str = "uU0nuZNNPgilLlLX2n2r+sSE7+N6U4DukIj3rOLvzek=";

fn scratch(name: &str) -> PathBuf {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/store-tests")
        .join(name);
    std::fs::create_dir_all(&dir).expect("a scratch directory");
    dir
}

#[tokio::test(start_paused = true)]
async fn a_pack_put_answered_500_is_sent_again_with_its_checksum_after_a_backoff() {
    let objects = Arc::new(Mutex::new(HashMap::new()));
    let server = ObjectServer::start(Arc::clone(&objects)).await;
    server.fail([Fault::Status(500)]);
    let file = scratch("put-retry").join("pack");
    std::fs::write(&file, "hello world").expect("a pack");
    let store = HttpStore::new().expect("a client");
    let sent = transfer::<GaveUp, _, Unrenewable>(
        Instant::now() + Duration::from_secs(60),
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
    assert!(
        seen.len() == 2
            && seen
                .iter()
                .all(|seen| seen.method == "PUT" && seen.checksum.as_deref() == Some(CHECKSUM))
            && backed_off(&[seen[0].at, seen[1].at]),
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
async fn a_get_answered_500_ten_times_gives_up_naming_ten_attempts() {
    let server = ObjectServer::start(Arc::default()).await;
    server.fail((0..10).map(|_| Fault::Status(500)));
    let file = scratch("get-cap").join("pack");
    let store = HttpStore::new().expect("a client");
    let fetched = transfer::<GaveUp, _, Unrenewable>(
        Instant::now() + Duration::from_secs(60),
        format!("{}/packs/{DIGEST}", server.base),
        |url| {
            let (store, file) = (&store, &file);
            async move { store.download(&url, file).await }
        },
        None,
    )
    .await;
    let Err(gave) = fetched else { panic!("ten 500s gave up") };
    assert!(matches!(gave.error, TransferError::Transient(_)));
    assert!(
        gave.to_string()
            .ends_with("answered 500 Internal Server Error (10 attempts)"),
        "{gave}"
    );
    let times: Vec<Instant> = server.seen().iter().map(|seen| seen.at).collect();
    assert!(times.len() == 10 && backed_off(&times), "{times:?}");
}

#[tokio::test(start_paused = true)]
async fn a_get_answered_403_asks_once_for_a_fresh_url_and_fetches_it_at_once() {
    let objects = Arc::new(Mutex::new(HashMap::from([(
        format!("{BUCKET}/packs/{DIGEST}"),
        b"hello world".to_vec(),
    )])));
    let server = ObjectServer::start(objects).await;
    server.fail([Fault::Status(403)]);
    let file = scratch("get-renewed").join("pack");
    let store = HttpStore::new().expect("a client");
    let renewals = AtomicU32::new(0);
    let fresh = format!("{}/packs/{DIGEST}?fresh", server.base);
    let renewal = async {
        renewals.fetch_add(1, Ordering::SeqCst);
        Ok::<_, GaveUp>(fresh.clone())
    };
    let fetched = transfer::<GaveUp, _, _>(
        Instant::now() + Duration::from_secs(60),
        format!("{}/packs/{DIGEST}?first", server.base),
        |url| {
            let (store, file) = (&store, &file);
            async move { store.download(&url, file).await }
        },
        Some(renewal),
    )
    .await;
    assert_eq!(fetched.ok(), Some(2));
    assert_eq!(renewals.load(Ordering::SeqCst), 1);
    let seen = server.seen();
    let targets: Vec<&str> = seen.iter().map(|seen| seen.target.as_str()).collect();
    assert_eq!(
        targets,
        [format!("/packs/{DIGEST}?first"), format!("/packs/{DIGEST}?fresh")]
    );
    assert_eq!(seen[0].at, seen[1].at);
    assert_eq!(std::fs::read(&file).expect("the pack"), b"hello world");
}

#[tokio::test(start_paused = true)]
async fn a_fresh_url_answered_403_ends_the_transfer() {
    let server = ObjectServer::start(Arc::default()).await;
    server.fail([Fault::Status(403), Fault::Status(403)]);
    let file = scratch("get-renewed-refused").join("pack");
    let store = HttpStore::new().expect("a client");
    let fresh = format!("{}/packs/{DIGEST}?fresh", server.base);
    let fetched = transfer::<GaveUp, _, _>(
        Instant::now() + Duration::from_secs(60),
        format!("{}/packs/{DIGEST}?first", server.base),
        |url| {
            let (store, file) = (&store, &file);
            async move { store.download(&url, file).await }
        },
        Some(async { Ok(fresh.clone()) }),
    )
    .await;
    let Err(gave) = fetched else {
        panic!("a refused fresh URL gave up")
    };
    assert!(matches!(gave.error, TransferError::Expired(_)));
    assert_eq!(gave.attempts, 2);
    assert_eq!(server.seen().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_stalled_get_gives_up_at_half_the_deadline_and_the_retry_fetches_the_pack() {
    let objects = Arc::new(Mutex::new(HashMap::from([(
        format!("{BUCKET}/packs/{DIGEST}"),
        b"hello world".to_vec(),
    )])));
    let server = ObjectServer::start(objects).await;
    server.fail([Fault::Stall]);
    let file = scratch("get-stalled").join("pack");
    let store = HttpStore::new().expect("a client");
    let fetched = transfer::<GaveUp, _, Unrenewable>(
        Instant::now() + Duration::from_secs(60),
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
async fn a_url_that_does_not_parse_fails_on_the_first_attempt() {
    let store = HttpStore::new().expect("a client");
    let file = scratch("get-unparsed").join("pack");
    let fetched = transfer::<GaveUp, _, Unrenewable>(
        Instant::now() + Duration::from_secs(60),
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

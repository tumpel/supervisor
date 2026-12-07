use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use chrono::Utc;
use serde_json::json;

use super::*;
use crate::store::HttpStore;
use crate::test_http::{Fault, ObjectServer, BUCKET};
use std::time::Duration;

#[tokio::test(start_paused = true)]
async fn a_tool_download_must_match_its_size_and_digest_and_leaves_no_staging() {
    let bytes = b"hello world";
    let server = ObjectServer::start(Arc::new(Mutex::new(HashMap::from([(
        format!("{BUCKET}/packs/tool.zip"),
        bytes.to_vec(),
    )]))))
    .await;
    let store = HttpStore::new().expect("HTTP store");
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/persona-file-tests/tool-download/stage");
    let offered = |size, digest: String| -> ChannelToolDownload {
        serde_json::from_value(json!({
            "name": "build", "toolVersion": 1, "digest": digest, "sizeBytes": size,
            "downloadUrl": format!("{}/packs/tool.zip", server.base),
            "downloadExpiresAt": (Utc::now() + chrono::Duration::minutes(1)).to_rfc3339(),
        }))
        .expect("tool")
    };
    server.fail([Fault::Trickle(Duration::from_secs(5))]);
    let started = tokio::time::Instant::now();
    let Err(error) = fetch(&store, &dir, &[], &[offered(2, sha256(bytes))]).await else {
        panic!("an overlong response must abort");
    };
    assert!(error.contains("declared size"), "{error}");
    assert!(started.elapsed() < Duration::from_secs(30));
    assert!(!dir.exists());

    for (tool, reason) in [
        (offered(bytes.len() + 1, sha256(bytes)), "downloaded with 11 bytes"),
        (offered(bytes.len(), "a".repeat(64)), "downloaded with digest"),
    ] {
        let Err(error) = fetch(&store, &dir, &[], &[tool]).await else {
            panic!("an invalid download must fail");
        };
        assert!(error.contains(reason), "{error}");
        assert!(!dir.exists());
    }
    let staged = fetch(&store, &dir, &[], &[offered(bytes.len(), sha256(bytes))])
        .await
        .expect("verified tool");
    assert_eq!(staged.tools[0].content.as_str(), STANDARD.encode(bytes));
    assert!(!dir.exists());
}

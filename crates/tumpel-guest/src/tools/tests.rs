use std::io::Write;
use std::process::Command;

use serde_json::json;
use zip::{write::SimpleFileOptions, ZipWriter};

use super::*;

fn zip(files: &[(&str, &[u8])]) -> Vec<u8> {
    let mut archive = ZipWriter::new(Cursor::new(Vec::new()));
    let options = SimpleFileOptions::default()
        .compression_method(CompressionMethod::Deflated)
        .unix_permissions(0o755);
    for &(path, contents) in files {
        archive.start_file(path, options).expect("zip header");
        archive.write_all(contents).expect("zip contents");
    }
    archive.finish().expect("finished zip").into_inner()
}

fn tool(name: &str, bytes: &[u8]) -> GuestTool {
    serde_json::from_value(json!({
        "name": name, "digest": "a".repeat(64), "content": STANDARD.encode(bytes),
    }))
    .expect("tool descriptor")
}

#[test]
fn the_harness_finds_tools_by_name_in_persona_order_after_replacing_a_version() {
    let state = tempfile::tempdir().expect("state root");
    let run = |first: &[u8]| {
        let tools = [
            tool("first", &zip(&[("bin/build-tool", first)])),
            tool("second", &zip(&[("bin/build-tool", b"#!/bin/sh\nprintf second\n")])),
        ];
        publish(state.path(), &tools).expect("publish");
        let output = Command::new("build-tool")
            .env("PATH", path(state.path(), "/bin:/usr/bin", &tools))
            .output()
            .expect("run by name");
        assert!(output.status.success());
        output.stdout
    };
    assert_eq!(run(b"#!/bin/sh\nprintf first\n"), b"first");
    assert_eq!(run(b"#!/bin/sh\nprintf updated\n"), b"updated");
}

#[test]
fn an_invalid_archive_leaves_the_previous_tools_installed() {
    let state = tempfile::tempdir().expect("state root");
    publish(state.path(), &[tool("build", &zip(&[("bin/run", b"old")]))]).expect("first tool");

    let mut links = ZipWriter::new(Cursor::new(Vec::new()));
    links
        .add_symlink("bin/link", "../escape", SimpleFileOptions::default())
        .expect("zip link");
    let mut inconsistent = zip(&[("bin/run", b"different header")]);
    inconsistent[30] = b'x';
    let inflated = vec![b'a'; usize::try_from(ToolLimit::UNPACKED_BYTES).expect("unpacked cap") + 1];

    for (archive, reason) in [
        (zip(&[("../escape", b"escape")]), "outside"),
        (zip(&[("/bin/run", b"absolute")]), "outside"),
        (zip(&[("bin/run", b"one"), ("bin/./run", b"two")]), "repeats"),
        (links.finish().expect("zip").into_inner(), "link"),
        (inconsistent, "header"),
        (zip(&[("bin/run", &inflated)]), "unpacked byte limit"),
    ] {
        let error = publish(
            state.path(),
            &[tool("build", &zip(&[("bin/run", b"new")])), tool("bad", &archive)],
        )
        .expect_err("invalid zip");
        assert!(error.contains(reason), "{error}");
        assert_eq!(
            fs::read(state.path().join("tools/build/bin/run")).expect("old file"),
            b"old"
        );
        assert!(!state.path().join("tools/bad").exists());
    }
}

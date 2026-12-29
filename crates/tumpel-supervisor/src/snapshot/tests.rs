use std::collections::BTreeMap;
use std::io::{Cursor, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

use tar::Archive;

use super::cache::sha256;
use super::{
    assemble, fetches, unpack, write_restore, write_stream, ChunkCache, Entry, Fetch, Kind, Manifest, Place, Span,
    Stored,
};

pub(crate) fn sbin(tool: &str) -> PathBuf {
    ["/usr/sbin", "/sbin"]
        .iter()
        .map(|dir| Path::new(dir).join(tool))
        .find(|path| path.exists())
        .unwrap_or_else(|| PathBuf::from(tool))
}

pub(crate) fn scratch(name: &str) -> PathBuf {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/test-images")
        .join(name);
    if root.exists() {
        std::fs::remove_dir_all(&root).expect("clear the fixture");
    }
    root
}

fn cache(name: &str) -> ChunkCache {
    let cache = ChunkCache::new(scratch(name).join("chunks"));
    cache.create().expect("cache dir");
    cache
}

fn placed(cache: &ChunkCache, chunk: &[u8]) -> Place {
    let digest = sha256(chunk);
    cache.adopt(&digest, chunk).expect("cached");
    Place {
        pack: digest.clone(),
        digest,
        offset: 0,
        length: u32::try_from(chunk.len()).expect("a length"),
    }
}

fn listing(archive: Vec<u8>) -> BTreeMap<String, String> {
    let mut read = BTreeMap::new();
    for entry in Archive::new(Cursor::new(archive)).entries().expect("entries") {
        let mut entry = entry.expect("entry");
        let name = String::from_utf8_lossy(&entry.path_bytes()).into_owned();
        let opaque = entry
            .pax_extensions()
            .expect("extensions")
            .into_iter()
            .flatten()
            .any(|extension| extension.expect("extension").key_bytes() == b"SCHILY.xattr.trusted.overlay.opaque");
        let header = entry.header().clone();
        let mut bytes = Vec::new();
        entry.read_to_end(&mut bytes).expect("bytes");
        let kind = match header.entry_type() {
            tar::EntryType::Char => format!(
                "whiteout {}:{}",
                header.device_major().expect("major").expect("major"),
                header.device_minor().expect("minor").expect("minor")
            ),
            tar::EntryType::Directory if opaque => "opaque dir".to_string(),
            tar::EntryType::Directory => "dir".to_string(),
            tar::EntryType::Symlink => format!(
                "link {}",
                String::from_utf8_lossy(&entry.link_name_bytes().expect("target"))
            ),
            _ => format!("file {} {}", bytes.len(), sha256(&bytes)),
        };
        read.insert(name, kind);
    }
    read
}

#[test]
fn a_manifest_restores_every_kind_of_entry_and_each_file_from_its_chunks() {
    let cache = cache("manifest");
    let notes = [b"one ".as_slice(), b"two"];
    let link = Kind::Symlink {
        target: b"notes.md".to_vec(),
    };
    let entries = [
        ("etc", Kind::Dir, Vec::new()),
        ("etc/conf", Kind::OpaqueDir, Vec::new()),
        ("etc/motd", Kind::Whiteout, Vec::new()),
        ("root/empty", Kind::File { size: 0 }, Vec::new()),
        ("root/link", link, Vec::new()),
        (
            "root/notes.md",
            Kind::File { size: 7 },
            notes.map(|chunk| placed(&cache, chunk)).to_vec(),
        ),
    ];
    let manifest: Manifest = entries
        .into_iter()
        .map(|(path, kind, chunks)| {
            let entry = Entry {
                kind,
                mode: 0o755,
                uid: 0,
                gid: 0,
                mtime: 1,
                mtime_nanos: 7,
            };
            (path.as_bytes().to_vec(), Stored { entry, chunks })
        })
        .collect();
    let mut archive = Vec::new();

    write_restore(&manifest, &cache, &mut archive, &AtomicBool::new(false)).expect("restore");

    let file = |bytes: &[u8]| format!("file {} {}", bytes.len(), sha256(bytes));
    assert_eq!(
        listing(archive),
        BTreeMap::from([
            ("etc".to_string(), "dir".to_string()),
            ("etc/conf".to_string(), "opaque dir".to_string()),
            ("etc/motd".to_string(), "whiteout 0:0".to_string()),
            ("root/empty".to_string(), file(b"")),
            ("root/link".to_string(), "link notes.md".to_string()),
            ("root/notes.md".to_string(), file(b"one two")),
        ])
    );
}

#[test]
fn a_few_chunks_of_a_large_pack_are_read_by_range_and_most_of_a_pack_whole() {
    let large: Vec<u8> = (0..250_000u32).flat_map(u32::to_le_bytes).collect();
    let packs = BTreeMap::from([("large".to_string(), large), ("small".to_string(), b"onetwo".to_vec())]);
    let sizes = packs
        .iter()
        .map(|(pack, bytes)| (pack.clone(), bytes.len() as u64))
        .collect();
    let place = |pack: &str, from: usize, length: usize| Place {
        digest: sha256(&packs[pack][from..from + length]),
        pack: pack.to_string(),
        offset: from as u64,
        length: u32::try_from(length).expect("a length"),
    };
    let near = [place("large", 0, 1000), place("large", 1000, 1000)];
    let far = place("large", 900_000, 1000);
    let small = place("small", 3, 3);
    let wanted = [near.to_vec(), vec![far.clone(), small.clone()]].concat();

    let planned = fetches(&wanted, &sizes).expect("fetches");

    let fetch = |pack: &str, span, chunks| Fetch {
        pack: pack.to_string(),
        span,
        chunks,
    };
    let first = Span::Range { first: 0, last: 1999 };
    let second = Span::Range {
        first: 900_000,
        last: 900_999,
    };
    assert_eq!(
        planned,
        [
            fetch("large", first, near.to_vec()),
            fetch("large", second, vec![far]),
            fetch("small", Span::Whole, vec![small]),
        ]
    );
    let cache = cache("ranges");
    let large = &packs["large"];
    unpack(&planned[0], &large[..2000], &cache).expect("the near chunks");
    unpack(&planned[1], &large[900_000..901_000], &cache).expect("the far chunk");
    unpack(&planned[2], &packs["small"], &cache).expect("the small pack");
    assert_eq!(
        assemble(&wanted, &cache).expect("every chunk"),
        [&large[..2000], &large[900_000..901_000], b"two"].concat()
    );
}

#[test]
fn a_cancelled_restore_stops_before_it_archives_an_entry() {
    let cache = cache("cancelled-restore");
    let mut archive = Vec::new();

    let restored = write_stream(
        &[placed(&cache, &[0; 1024])],
        &cache,
        &mut archive,
        &AtomicBool::new(true),
    );

    assert_eq!(
        restored,
        Err(format!("reading the restore stream: {}", super::CANCELLED))
    );
    assert_eq!(archive, Vec::<u8>::new());
}

#[test]
fn a_restore_stream_is_written_byte_for_byte_and_counts_an_entry_with_a_pax_record_once() {
    let cache = cache("stream-tee");
    let mut tar = tar::Builder::new(Vec::new());
    tar.append_pax_extensions([("mtime", b"1.5".as_slice())])
        .expect("a pax record");
    let mut file = tar::Header::new_gnu();
    file.set_mode(0o644);
    file.set_size(3);
    file.set_mtime(1);
    tar.append_data(&mut file, "root/one", b"one".as_slice())
        .expect("a file");
    let mut dir = tar::Header::new_gnu();
    dir.set_entry_type(tar::EntryType::Directory);
    dir.set_mode(0o755);
    dir.set_size(0);
    dir.set_mtime(1);
    tar.append_data(&mut dir, "root/dir", std::io::empty()).expect("a dir");
    let stream = tar.into_inner().expect("the stream");
    assert_eq!(stream.len(), 3584);
    assert!(stream[2560..].iter().all(|byte| *byte == 0));
    let places = [&stream[..1537], &stream[1537..2560], &stream[2560..]].map(|chunk| placed(&cache, chunk));
    let mut written = Vec::new();

    assert_eq!(
        write_stream(&places, &cache, &mut written, &AtomicBool::new(false)),
        Ok((3, 2))
    );
    assert_eq!(written, stream);
}

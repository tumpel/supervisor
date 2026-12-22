use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ffi::OsStr;
use std::fs::File;
use std::io::{Cursor, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use ext4_view::{Ext4, FileType};
use fastcdc::v2020::{Normalization, StreamCDC};
use ring::digest::{Context, SHA256};
use tar::{Builder, EntryType, Header};
use tumpel_protocol::types::{ChannelChunkPlacement, SnapshotEntry, SnapshotManifest, SnapshotRoot};

use cache::sha256;
pub use cache::{hex, ChunkCache};
pub use opaque::frozen;
use opaque::open_drive;

pub const MIN_CHUNK_BYTES: usize = 16 * 1024;
pub const AVERAGE_CHUNK_BYTES: usize = 64 * 1024;
pub const MAX_CHUNK_BYTES: usize = 256 * 1024;

const STREAM_MIN_CHUNK_BYTES: usize = 512 * 1024;
const STREAM_AVERAGE_CHUNK_BYTES: usize = 1024 * 1024;
const STREAM_MAX_CHUNK_BYTES: usize = 8 * 1024 * 1024;
const STREAM_PACK_BYTES: u64 = 16 * 1024 * 1024;

const CHUNK_LIST_MAGIC: &[u8] = b"TPCL";
const INDEX_MAGIC: &[u8] = b"TPIX";
const CHUNK_LIST_VERSION: u32 = 1;
const LIST_PACK_BYTES: usize = 32;
const LIST_RECORD_BYTES: usize = 44;

const UPPER_ON_DRIVE: &str = "/upper";
const SNAPSHOT_ON_DRIVE: &str = "/snapshot";
const OPAQUE_XATTR: &str = "SCHILY.xattr.trusted.overlay.opaque";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Kind {
    File { size: u64 },
    Dir,
    OpaqueDir,
    Symlink { target: Vec<u8> },
    Whiteout,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub kind: Kind,
    pub mode: u32,
    pub uid: u64,
    pub gid: u64,
    pub mtime: u64,
    pub mtime_nanos: u32,
}

pub type Scan = BTreeMap<Vec<u8>, Entry>;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Place {
    pub digest: String,
    pub pack: String,
    pub offset: u64,
    pub length: u32,
}

pub type Places = BTreeMap<String, Place>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stored {
    pub entry: Entry,
    pub chunks: Vec<Place>,
}

pub type Manifest = BTreeMap<Vec<u8>, Stored>;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Base {
    pub chunks: Vec<Place>,
    pub root: Vec<Place>,
}

impl Base {
    #[must_use]
    pub fn places(&self) -> Places {
        self.chunks
            .iter()
            .chain(self.root.iter())
            .map(|place| (place.digest.clone(), place.clone()))
            .collect()
    }
}

pub struct PackFile {
    pub digest: String,
    pub path: PathBuf,
    pub size: u64,
    pub chunks: Vec<Place>,
}

pub trait Upper {
    fn scan(&self) -> Result<Scan, String>;
    fn open(&self, path: &[u8]) -> Result<Box<dyn Read + '_>, String>;
}

fn shown(path: &[u8]) -> String {
    String::from_utf8_lossy(path).into_owned()
}

pub fn chunks<R: Read>(reader: R) -> impl Iterator<Item = Result<Vec<u8>, String>> {
    StreamCDC::new(reader, MIN_CHUNK_BYTES, AVERAGE_CHUNK_BYTES, MAX_CHUNK_BYTES).map(|chunk| {
        chunk
            .map(|chunk| chunk.data)
            .map_err(|error| format!("cutting chunks: {error}"))
    })
}

pub fn fresh<'a>(digests: impl IntoIterator<Item = &'a String>, known: &Places) -> Vec<String> {
    let mut seen = BTreeSet::new();
    digests
        .into_iter()
        .filter(|digest| !known.contains_key(*digest) && seen.insert((*digest).clone()))
        .cloned()
        .collect()
}

struct OpenPack {
    file: File,
    path: PathBuf,
    hash: Context,
    size: u64,
    chunks: Vec<(String, u64, u32)>,
}

impl OpenPack {
    fn seal(self) -> Result<PackFile, String> {
        let OpenPack {
            mut file,
            path,
            hash,
            size,
            chunks,
        } = self;
        file.flush()
            .map_err(|error| format!("writing {}: {error}", path.display()))?;
        let digest = hex(hash.finish().as_ref());
        let chunks = chunks
            .into_iter()
            .map(|(chunk, offset, length)| Place {
                digest: chunk,
                pack: digest.clone(),
                offset,
                length,
            })
            .collect();
        Ok(PackFile {
            digest,
            path,
            size,
            chunks,
        })
    }
}

fn open_pack(dir: &Path, index: usize) -> Result<OpenPack, String> {
    let path = dir.join(format!("pack-{index:06}"));
    let file = File::create(&path).map_err(|error| format!("creating {}: {error}", path.display()))?;
    Ok(OpenPack {
        file,
        path,
        hash: Context::new(&SHA256),
        size: 0,
        chunks: Vec::new(),
    })
}

pub fn pack(
    digests: &[String],
    cache: &ChunkCache,
    dir: &Path,
    packs: &mut Vec<PackFile>,
    pack_bytes: u64,
) -> Result<(), String> {
    let mut open: Option<OpenPack> = None;
    for digest in digests {
        let file = cache.path(digest);
        let bytes = std::fs::read(&file)
            .map_err(|error| format!("chunk {digest} left the chunk cache {}: {error}", file.display()))?;
        let length = u32::try_from(bytes.len())
            .map_err(|_| format!("chunk {digest} holds {} bytes, more than a pack places", bytes.len()))?;
        let mut current = match open.take() {
            Some(current) if current.size + u64::from(length) > pack_bytes => {
                packs.push(current.seal()?);
                open_pack(dir, packs.len())?
            }
            Some(current) => current,
            None => open_pack(dir, packs.len())?,
        };
        current
            .file
            .write_all(&bytes)
            .map_err(|error| format!("writing {}: {error}", current.path.display()))?;
        current.hash.update(&bytes);
        current.chunks.push((digest.clone(), current.size, length));
        current.size += u64::from(length);
        open = Some(current);
    }
    if let Some(last) = open {
        packs.push(last.seal()?);
    }
    Ok(())
}

pub fn cut_bytes(bytes: &[u8], cache: &ChunkCache) -> Result<Vec<String>, String> {
    chunks(Cursor::new(bytes))
        .map(|chunk| chunk.and_then(|chunk| cache.put(&chunk)))
        .collect()
}

pub fn assemble(places: &[Place], cache: &ChunkCache) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    for place in places {
        let file = cache.path(&place.digest);
        let mut chunk =
            File::open(&file).map_err(|error| format!("chunk {} is not in the chunk cache: {error}", place.digest))?;
        chunk
            .read_to_end(&mut bytes)
            .map_err(|error| format!("reading {}: {error}", file.display()))?;
    }
    Ok(bytes)
}

pub fn pack_parts<'a, P, R>(placed: &'a [P], reused: &'a [R], per_part: usize) -> Vec<(&'a [P], &'a [R])> {
    let count = placed
        .len()
        .div_ceil(per_part)
        .max(reused.len().div_ceil(per_part))
        .max(1);
    let mut placed = placed.chunks(per_part);
    let mut reused = reused.chunks(per_part);
    (0..count)
        .map(|_| (placed.next().unwrap_or_default(), reused.next().unwrap_or_default()))
        .collect()
}

fn placed(places: &mut Places, packs: &[PackFile]) {
    for place in packs.iter().flat_map(|pack| pack.chunks.iter()) {
        places.insert(place.digest.clone(), place.clone());
    }
}

fn pack_missing(
    digests: &[String],
    known: Places,
    held: Places,
    cache: &ChunkCache,
    dir: &Path,
    pack_bytes: u64,
) -> Result<(Places, Vec<PackFile>), String> {
    let mut places = known;
    places.extend(held);
    let mut packs = Vec::new();
    pack(&fresh(digests, &places), cache, dir, &mut packs, pack_bytes)?;
    placed(&mut places, &packs);
    Ok((places, packs))
}

fn placements(digests: &[String], places: &Places, what: &str) -> Result<Vec<Place>, String> {
    digests
        .iter()
        .map(|digest| {
            places
                .get(digest)
                .cloned()
                .ok_or_else(|| format!("{what} chunk {digest} lies in no pack"))
        })
        .collect()
}

fn write_root(
    manifest: &[u8],
    places: &mut Places,
    cache: &ChunkCache,
    dir: &Path,
    packs: &mut Vec<PackFile>,
    pack_bytes: u64,
) -> Result<(Vec<Place>, PathBuf), String> {
    let digests = cut_bytes(manifest, cache)?;
    let written = packs.len();
    pack(&fresh(digests.iter(), places), cache, dir, packs, pack_bytes)?;
    placed(places, &packs[written..]);
    let root = placements(&digests, places, "manifest")?;
    let root_file = dir.join("root.json");
    std::fs::write(&root_file, encode_root(&root)?)
        .map_err(|error| format!("writing {}: {error}", root_file.display()))?;
    Ok((root, root_file))
}

pub fn cut_stream(
    upper: &dyn Upper,
    cache: &ChunkCache,
    keep: &(dyn Fn(&str) -> bool + Sync),
) -> Result<Vec<(String, u64)>, String> {
    let scan = upper.scan()?;
    let (reader, writer) =
        std::io::pipe().map_err(|error| format!("opening a pipe for the snapshot stream: {error}"))?;
    std::thread::scope(|scope| {
        let cutter = std::thread::Builder::new()
            .spawn_scoped(scope, move || {
                StreamCDC::with_level(
                    reader,
                    STREAM_MIN_CHUNK_BYTES,
                    STREAM_AVERAGE_CHUNK_BYTES,
                    STREAM_MAX_CHUNK_BYTES,
                    Normalization::Level3,
                )
                .map(|chunk| -> Result<(String, u64), String> {
                    let chunk = chunk.map_err(|error| format!("cutting the snapshot stream: {error}"))?;
                    let digest = sha256(&chunk.data);
                    if keep(&digest) {
                        cache.put(&chunk.data)?;
                    }
                    Ok((digest, chunk.data.len() as u64))
                })
                .collect::<Result<Vec<_>, _>>()
            })
            .map_err(|error| format!("starting a thread to cut the snapshot stream: {error}"))?;
        let written = write_archive(
            scan.iter().map(|(path, entry)| (path.as_slice(), entry, ())),
            |path, _, ()| upper.open(path),
            writer,
            &AtomicBool::new(false),
        );
        let digests = cutter.join().unwrap_or_else(|panic| std::panic::resume_unwind(panic))?;
        written.map(|()| digests)
    })
}

fn unhex(digest: &str) -> Result<Vec<u8>, String> {
    (0..digest.len())
        .step_by(2)
        .map(|at| {
            digest
                .get(at..at + 2)
                .and_then(|pair| u8::from_str_radix(pair, 16).ok())
                .ok_or_else(|| format!("{digest} is not a hex digest"))
        })
        .collect()
}

fn encode_chunk_list(chunks: &[Place]) -> Result<Vec<u8>, String> {
    encode_records(CHUNK_LIST_MAGIC, chunks)
}

fn encode_index(chunks: &[Place]) -> Result<Vec<u8>, String> {
    let mut sorted = chunks.to_vec();
    sorted.sort_by(|left, right| left.digest.cmp(&right.digest));
    encode_records(INDEX_MAGIC, &sorted)
}

fn encode_records(magic: &[u8], chunks: &[Place]) -> Result<Vec<u8>, String> {
    let packs: BTreeSet<&str> = chunks.iter().map(|place| place.pack.as_str()).collect();
    let index: BTreeMap<&str, usize> = packs.iter().enumerate().map(|(at, pack)| (*pack, at)).collect();
    let count = |what: &str, count: usize| {
        u32::try_from(count).map_err(|_| format!("the chunk list names {count} {what}, more than a u32 counts"))
    };
    let mut list = magic.to_vec();
    list.extend_from_slice(&CHUNK_LIST_VERSION.to_le_bytes());
    list.extend_from_slice(&count("packs", packs.len())?.to_le_bytes());
    list.extend_from_slice(&count("chunks", chunks.len())?.to_le_bytes());
    for pack in &packs {
        list.extend_from_slice(&unhex(pack)?);
    }
    for place in chunks {
        let offset = u32::try_from(place.offset)
            .map_err(|_| format!("chunk {} lies at offset {}, past a u32", place.digest, place.offset))?;
        list.extend_from_slice(&unhex(&place.digest)?);
        list.extend_from_slice(&count("packs", index[place.pack.as_str()])?.to_le_bytes());
        list.extend_from_slice(&offset.to_le_bytes());
        list.extend_from_slice(&place.length.to_le_bytes());
    }
    Ok(list)
}

pub struct Staged {
    pub base: Base,
    pub packs: Vec<PackFile>,
    pub reused: Vec<String>,
    pub chunk_count: i32,
    pub root: PathBuf,
    pub index: IndexFile,
}

pub struct IndexFile {
    pub path: PathBuf,
    pub digest: String,
    pub size: u64,
}

fn write_index(chunks: &[Place], dir: &Path) -> Result<IndexFile, String> {
    let index = encode_index(chunks)?;
    let path = dir.join("root.idx");
    std::fs::write(&path, &index).map_err(|error| format!("writing {}: {error}", path.display()))?;
    Ok(IndexFile {
        path,
        digest: sha256(&index),
        size: index.len() as u64,
    })
}

fn reused(base: &Base, packs: &[PackFile]) -> Vec<String> {
    let written: BTreeSet<&str> = packs.iter().map(|pack| pack.digest.as_str()).collect();
    base.chunks
        .iter()
        .chain(&base.root)
        .map(|place| place.pack.as_str())
        .filter(|pack| !written.contains(pack))
        .collect::<BTreeSet<&str>>()
        .into_iter()
        .map(str::to_string)
        .collect()
}

pub fn stage_stream(
    digests: &[String],
    known: Places,
    held: Places,
    cache: &ChunkCache,
    dir: &Path,
) -> Result<Staged, String> {
    let (mut places, mut packs) = pack_missing(digests, known, held, cache, dir, STREAM_PACK_BYTES)?;
    let chunks = placements(digests, &places, "stream")?;
    let chunk_count = i32::try_from(chunks.len())
        .map_err(|_| format!("the snapshot places {} chunks, more than an int32 counts", chunks.len()))?;
    let (root_places, root) = write_root(
        &encode_chunk_list(&chunks)?,
        &mut places,
        cache,
        dir,
        &mut packs,
        STREAM_PACK_BYTES,
    )?;
    let index = write_index(&chunks, dir)?;
    let base = Base {
        chunks,
        root: root_places,
    };
    Ok(Staged {
        reused: reused(&base, &packs),
        chunk_count,
        base,
        packs,
        root,
        index,
    })
}

pub fn lacking<'a>(places: impl IntoIterator<Item = &'a Place>, cache: &ChunkCache) -> Result<Vec<Place>, String> {
    let mut unique = Places::new();
    for place in places {
        unique.entry(place.digest.clone()).or_insert_with(|| place.clone());
    }
    let lacking = cache.lacking(unique.keys())?;
    Ok(lacking
        .into_iter()
        .filter_map(|digest| unique.remove(&digest))
        .collect())
}

pub fn restore_parts(wanted: Vec<Place>, per_part: usize) -> Vec<Vec<Place>> {
    let mut by_pack: BTreeMap<String, Vec<Place>> = BTreeMap::new();
    for place in wanted {
        by_pack.entry(place.pack.clone()).or_default().push(place);
    }
    let mut parts = Vec::new();
    let mut current: Vec<Place> = Vec::new();
    for (_, mut group) in by_pack {
        group.sort_by_key(|place| place.offset);
        if !current.is_empty() && current.len() + group.len() > per_part {
            parts.push(std::mem::take(&mut current));
        }
        for piece in group.chunks(per_part) {
            if current.len() + piece.len() > per_part {
                parts.push(std::mem::take(&mut current));
            }
            current.extend_from_slice(piece);
        }
    }
    if !current.is_empty() {
        parts.push(current);
    }
    parts
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Span {
    Whole,
    Range { first: u64, last: u64 },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fetch {
    pub pack: String,
    pub span: Span,
    pub chunks: Vec<Place>,
}

impl Fetch {
    #[must_use]
    pub fn start(&self) -> u64 {
        match self.span {
            Span::Whole => 0,
            Span::Range { first, .. } => first,
        }
    }
}

pub const RANGE_GAP_BYTES: u64 = 256 * 1024;

pub fn fetches(part: &[Place], sizes: &BTreeMap<String, u64>) -> Result<Vec<Fetch>, String> {
    let mut by_pack: BTreeMap<&str, Vec<&Place>> = BTreeMap::new();
    for place in part {
        by_pack.entry(place.pack.as_str()).or_default().push(place);
    }
    let mut fetches = Vec::new();
    for (pack, mut chunks) in by_pack {
        let Some(size) = sizes.get(pack).copied() else {
            let digests: Vec<&str> = chunks.iter().map(|place| place.digest.as_str()).collect();
            return Err(format!(
                "chunks {} lie in pack {pack}, which the control plane holds for no snapshot of the session",
                digests.join(", ")
            ));
        };
        chunks.sort_by_key(|place| place.offset);
        let lacking: u64 = chunks.iter().map(|place| u64::from(place.length)).sum();
        if lacking * 2 >= size {
            fetches.push(Fetch {
                pack: pack.to_string(),
                span: Span::Whole,
                chunks: chunks.into_iter().cloned().collect(),
            });
            continue;
        }
        let mut run: Vec<Place> = Vec::new();
        let mut first = 0u64;
        let mut end = 0u64;
        for place in chunks {
            if run.is_empty() || place.offset > end + RANGE_GAP_BYTES {
                if !run.is_empty() {
                    fetches.push(ranged(pack, std::mem::take(&mut run), first, end));
                }
                first = place.offset;
            }
            end = end.max(place.offset + u64::from(place.length));
            run.push(place.clone());
        }
        if !run.is_empty() {
            fetches.push(ranged(pack, run, first, end));
        }
    }
    Ok(fetches)
}

fn ranged(pack: &str, chunks: Vec<Place>, first: u64, end: u64) -> Fetch {
    Fetch {
        pack: pack.to_string(),
        span: Span::Range { first, last: end - 1 },
        chunks,
    }
}

pub fn unpack(fetch: &Fetch, bytes: &[u8], cache: &ChunkCache) -> Result<(), String> {
    let start = fetch.start();
    for place in &fetch.chunks {
        let slice = place
            .offset
            .checked_sub(start)
            .and_then(|from| usize::try_from(from).ok())
            .and_then(|from| bytes.get(from..from + place.length as usize))
            .ok_or_else(|| {
                format!(
                    "pack {} ends before chunk {} at offset {}; the pack in storage is damaged, so start a new session",
                    fetch.pack, place.digest, place.offset
                )
            })?;
        cache.adopt(&place.digest, slice)?;
    }
    Ok(())
}

fn number<T: TryFrom<U>, U: Copy + std::fmt::Display>(path: &[u8], what: &str, value: U) -> Result<T, String> {
    T::try_from(value).map_err(|_| format!("{} has the {what} {value}, which a snapshot cannot hold", shown(path)))
}

impl Place {
    pub fn to_wire(&self) -> Result<ChannelChunkPlacement, String> {
        let unfit = |what: &str, error: &dyn std::fmt::Display| {
            format!("chunk {} does not fit ChunkPlacement's {what}: {error}", self.digest)
        };
        Ok(ChannelChunkPlacement {
            digest: self
                .digest
                .clone()
                .try_into()
                .map_err(|error| unfit("digest", &error))?,
            length: std::num::NonZeroU32::new(self.length).ok_or_else(|| unfit("length", &"it is empty"))?,
            offset: i64::try_from(self.offset).map_err(|error| unfit("offset", &error))?,
            pack_digest: self
                .pack
                .clone()
                .try_into()
                .map_err(|error| unfit("packDigest", &error))?,
        })
    }

    pub fn from_wire(placement: &ChannelChunkPlacement) -> Result<Self, String> {
        Ok(Self {
            digest: placement.digest.as_str().to_string(),
            pack: placement.pack_digest.as_str().to_string(),
            offset: u64::try_from(placement.offset).map_err(|_| {
                format!(
                    "chunk {} lies at offset {} of pack {}, before its start",
                    *placement.digest, placement.offset, *placement.pack_digest
                )
            })?,
            length: placement.length.get(),
        })
    }
}

struct Common<'a> {
    path: &'a str,
    mode: i32,
    uid: i64,
    gid: i64,
    mtime_seconds: i64,
    mtime_nanos: i32,
}

fn decode_entry(entry: &SnapshotEntry) -> Result<(Vec<u8>, Stored), String> {
    let (common, kind, chunks) = match entry {
        SnapshotEntry::Unrecognised(_) => {
            tumpel_channel::update_required();
            return Err(tumpel_channel::UPDATE_REQUIRED.to_string());
        }
        SnapshotEntry::FileEntry(file) => (
            Common {
                path: &file.path,
                mode: file.mode,
                uid: file.uid,
                gid: file.gid,
                mtime_seconds: file.mtime_seconds,
                mtime_nanos: file.mtime_nanos,
            },
            Kind::File {
                size: number(file.path.as_bytes(), "size", file.size_bytes)?,
            },
            file.chunks.iter().map(Place::from_wire).collect::<Result<_, _>>()?,
        ),
        SnapshotEntry::DirectoryEntry(dir) => (
            Common {
                path: &dir.path,
                mode: dir.mode,
                uid: dir.uid,
                gid: dir.gid,
                mtime_seconds: dir.mtime_seconds,
                mtime_nanos: dir.mtime_nanos,
            },
            Kind::Dir,
            Vec::new(),
        ),
        SnapshotEntry::OpaqueDirectoryEntry(dir) => (
            Common {
                path: &dir.path,
                mode: dir.mode,
                uid: dir.uid,
                gid: dir.gid,
                mtime_seconds: dir.mtime_seconds,
                mtime_nanos: dir.mtime_nanos,
            },
            Kind::OpaqueDir,
            Vec::new(),
        ),
        SnapshotEntry::SymlinkEntry(link) => (
            Common {
                path: &link.path,
                mode: link.mode,
                uid: link.uid,
                gid: link.gid,
                mtime_seconds: link.mtime_seconds,
                mtime_nanos: link.mtime_nanos,
            },
            Kind::Symlink {
                target: link.target.as_bytes().to_vec(),
            },
            Vec::new(),
        ),
        SnapshotEntry::WhiteoutEntry(whiteout) => (
            Common {
                path: &whiteout.path,
                mode: whiteout.mode,
                uid: whiteout.uid,
                gid: whiteout.gid,
                mtime_seconds: whiteout.mtime_seconds,
                mtime_nanos: whiteout.mtime_nanos,
            },
            Kind::Whiteout,
            Vec::new(),
        ),
    };
    let path = common.path.as_bytes();
    let entry = Entry {
        kind,
        mode: number(path, "mode", common.mode)?,
        uid: number(path, "uid", common.uid)?,
        gid: number(path, "gid", common.gid)?,
        mtime: number(path, "modification time", common.mtime_seconds)?,
        mtime_nanos: number(path, "modification nanoseconds", common.mtime_nanos)?,
    };
    Ok((path.to_vec(), Stored { entry, chunks }))
}

pub fn decode(bytes: &[u8]) -> Result<Manifest, String> {
    let manifest: SnapshotManifest = serde_json::from_slice(bytes)
        .map_err(|error| format!("the manifest does not match SnapshotManifest in supervisor.tsp: {error}"))?;
    let mut decoded = Manifest::new();
    for entry in &manifest.entries {
        let (path, stored) = decode_entry(entry)?;
        if decoded.insert(path.clone(), stored).is_some() {
            return Err(format!("the manifest lists {} twice", shown(&path)));
        }
    }
    Ok(decoded)
}

pub enum Layout {
    Files(Manifest),
    Stream(Vec<Place>),
}

pub fn decode_layout(bytes: &[u8]) -> Result<Layout, String> {
    match bytes.strip_prefix(CHUNK_LIST_MAGIC) {
        Some(list) => decode_chunk_list(list).map(Layout::Stream),
        None => decode(bytes).map(Layout::Files),
    }
}

fn le_u32(bytes: &[u8]) -> Option<u32> {
    bytes.try_into().ok().map(u32::from_le_bytes)
}

fn decode_chunk_list(list: &[u8]) -> Result<Vec<Place>, String> {
    let (header, body) = list
        .split_at_checked(12)
        .ok_or("the chunk list ends inside its 16-byte header")?;
    let word = |at: usize| header.get(at..at + 4).and_then(le_u32).unwrap_or(0);
    let (version, pack_count, record_count) = (word(0), word(4), word(8));
    if version != CHUNK_LIST_VERSION {
        return Err(format!(
            "the chunk list has version {version}, and this supervisor reads version {CHUNK_LIST_VERSION}"
        ));
    }
    let table_bytes = u64::from(pack_count) * LIST_PACK_BYTES as u64;
    let expected = 16 + table_bytes + u64::from(record_count) * LIST_RECORD_BYTES as u64;
    if list.len() as u64 + CHUNK_LIST_MAGIC.len() as u64 != expected {
        return Err(format!(
            "the chunk list holds {} bytes, and its header of {pack_count} packs and {record_count} chunks says {expected}",
            list.len() + CHUNK_LIST_MAGIC.len()
        ));
    }
    let (table, records) = body
        .split_at_checked(
            usize::try_from(table_bytes).map_err(|error| format!("the chunk list's pack table: {error}"))?,
        )
        .ok_or("the chunk list ends inside its pack table")?;
    let packs: Vec<String> = table
        .as_chunks::<LIST_PACK_BYTES>()
        .0
        .iter()
        .map(|pack| hex(pack.as_slice()))
        .collect();
    records
        .as_chunks::<LIST_RECORD_BYTES>()
        .0
        .iter()
        .map(|record| -> Result<Place, String> {
            let (digest, fields) = record.split_at(32);
            let field = |at: usize| fields.get(at..at + 4).and_then(le_u32).unwrap_or(0);
            let digest = hex(digest);
            let pack = usize::try_from(field(0))
                .ok()
                .and_then(|index| packs.get(index))
                .ok_or_else(|| {
                    format!(
                        "chunk {digest} names pack {} of the chunk list's {pack_count}",
                        field(0)
                    )
                })?;
            Ok(Place {
                digest,
                pack: pack.clone(),
                offset: u64::from(field(4)),
                length: field(8),
            })
        })
        .collect()
}

pub fn encode_root(manifest: &[Place]) -> Result<Vec<u8>, String> {
    let manifest = manifest.iter().map(Place::to_wire).collect::<Result<Vec<_>, _>>()?;
    serde_json::to_vec(&SnapshotRoot { manifest }).map_err(|error| format!("writing the root as JSON: {error}"))
}

pub fn decode_root(bytes: &[u8]) -> Result<Vec<Place>, String> {
    let root: SnapshotRoot = serde_json::from_slice(bytes)
        .map_err(|error| format!("the root does not match SnapshotRoot in supervisor.tsp: {error}"))?;
    root.manifest.iter().map(Place::from_wire).collect()
}

pub fn verified(digest: &str, bytes: &[u8]) -> Result<(), String> {
    let actual = sha256(bytes);
    if actual == digest {
        return Ok(());
    }
    Err(format!(
        "chunk {digest} read back with digest {actual}; the pack in storage is damaged, so start a new session"
    ))
}

fn append<W: Write>(
    builder: &mut Builder<W>,
    name: &[u8],
    entry: &Entry,
    content: &mut dyn Read,
) -> Result<(), String> {
    let mut header = Header::new_gnu();
    header.set_mode(entry.mode);
    header.set_uid(entry.uid);
    header.set_gid(entry.gid);
    header.set_mtime(entry.mtime);
    header.set_size(0);
    let path = Path::new(OsStr::from_bytes(name));
    let mtime = format!("{}.{:09}", entry.mtime, entry.mtime_nanos);
    let mut extensions: Vec<(&str, &[u8])> = Vec::new();
    if entry.mtime_nanos != 0 {
        extensions.push(("mtime", mtime.as_bytes()));
    }
    if entry.kind == Kind::OpaqueDir {
        extensions.push((OPAQUE_XATTR, b"y".as_slice()));
    }
    if !extensions.is_empty() {
        builder
            .append_pax_extensions(extensions)
            .map_err(|error| format!("writing the attributes of {} into the archive: {error}", shown(name)))?;
    }
    let written = match &entry.kind {
        Kind::File { size } => {
            header.set_entry_type(EntryType::Regular);
            header.set_size(*size);
            builder.append_data(&mut header, path, content.take(*size))
        }
        Kind::Dir | Kind::OpaqueDir => {
            header.set_entry_type(EntryType::Directory);
            builder.append_data(&mut header, path, std::io::empty())
        }
        Kind::Symlink { target } => {
            header.set_entry_type(EntryType::Symlink);
            builder.append_link(&mut header, path, Path::new(OsStr::from_bytes(target)))
        }
        Kind::Whiteout => {
            header.set_entry_type(EntryType::Char);
            header
                .set_device_major(0)
                .and_then(|()| header.set_device_minor(0))
                .map_err(|error| format!("marking {} as a whiteout: {error}", shown(name)))?;
            builder.append_data(&mut header, path, std::io::empty())
        }
    };
    written.map_err(|error| format!("writing {} into the archive: {error}", shown(name)))
}

struct ChunkReader<'a> {
    pending: VecDeque<PathBuf>,
    current: Option<File>,
    cancel: &'a AtomicBool,
}

impl Read for ChunkReader<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        loop {
            if let Some(current) = self.current.as_mut() {
                let read = current.read(buffer)?;
                if read > 0 || buffer.is_empty() {
                    return Ok(read);
                }
                self.current = None;
            }
            let Some(next) = self.pending.pop_front() else {
                return Ok(0);
            };
            if self.cancel.load(Ordering::Relaxed) {
                return Err(std::io::Error::new(std::io::ErrorKind::Interrupted, CANCELLED));
            }
            self.current = Some(File::open(next)?);
        }
    }
}

fn reassembled<'a>(
    path: &[u8],
    size: u64,
    chunks: &[Place],
    cache: &ChunkCache,
    cancel: &'a AtomicBool,
) -> Result<ChunkReader<'a>, String> {
    let mut total = 0u64;
    let mut pending = VecDeque::with_capacity(chunks.len());
    for place in chunks {
        let file = cache.path(&place.digest);
        let held = std::fs::metadata(&file)
            .map_err(|error| {
                format!(
                    "chunk {} of {} is not in the chunk cache: {error}",
                    place.digest,
                    shown(path)
                )
            })?
            .len();
        if held != u64::from(place.length) {
            return Err(format!(
                "chunk {} of {} holds {held} bytes, and its placement says {}; the stored snapshot is damaged",
                place.digest,
                shown(path),
                place.length
            ));
        }
        total += held;
        pending.push_back(file);
    }
    if total != size {
        return Err(format!(
            "the chunks of {} hold {total} bytes, and the manifest says {size}; the stored snapshot is damaged",
            shown(path)
        ));
    }
    Ok(ChunkReader {
        pending,
        current: None,
        cancel,
    })
}

pub const CANCELLED: &str = "the restore was cancelled";

fn write_archive<'a, 'r, S, W: Write>(
    entries: impl IntoIterator<Item = (&'a [u8], &'a Entry, S)>,
    mut open: impl FnMut(&[u8], u64, S) -> Result<Box<dyn Read + 'r>, String>,
    out: W,
    cancel: &AtomicBool,
) -> Result<(), String> {
    let mut builder = Builder::new(out);
    for (path, entry, source) in entries {
        if cancel.load(Ordering::Relaxed) {
            return Err(CANCELLED.to_string());
        }
        let mut content = match entry.kind {
            Kind::File { size } => open(path, size, source)?,
            _ => Box::new(std::io::empty()),
        };
        append(&mut builder, path, entry, &mut content)?;
    }
    builder
        .into_inner()
        .and_then(|mut out| out.flush())
        .map_err(|error| format!("finishing the archive: {error}"))
}

pub fn write_restore<W: Write>(
    manifest: &Manifest,
    cache: &ChunkCache,
    out: W,
    cancel: &AtomicBool,
) -> Result<(), String> {
    write_archive(
        manifest
            .iter()
            .map(|(path, stored)| (path.as_slice(), &stored.entry, stored.chunks.as_slice())),
        |path, size, chunks| Ok(Box::new(reassembled(path, size, chunks, cache, cancel)?)),
        out,
        cancel,
    )
}

pub fn write_stream<W: Write>(
    chunks: &[Place],
    cache: &ChunkCache,
    out: W,
    cancel: &AtomicBool,
) -> Result<(u64, u64), String> {
    let size = chunks.iter().map(|place| u64::from(place.length)).sum();
    let stream = reassembled(b"the restore stream", size, chunks, cache, cancel)?;
    let mut archive = tar::Archive::new(Tee { stream, out });
    let (mut bytes, mut entries) = (0u64, 0u64);
    for entry in archive
        .entries()
        .map_err(|error| format!("reading the restore stream: {error}"))?
    {
        let entry = entry.map_err(|error| format!("reading the restore stream: {error}"))?;
        if entry.header().entry_type().is_file() {
            bytes = bytes.saturating_add(entry.size());
        }
        entries += 1;
    }
    let mut tee = archive.into_inner();
    std::io::copy(&mut tee, &mut std::io::sink())
        .and_then(|_| tee.out.flush())
        .map_err(|error| format!("writing the restore archive: {error}"))?;
    Ok((bytes, entries))
}

struct Tee<R, W> {
    stream: R,
    out: W,
}

impl<R: Read, W: Write> Read for Tee<R, W> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let read = self.stream.read(buf)?;
        self.out.write_all(&buf[..read])?;
        Ok(read)
    }
}

pub struct Ext4Upper {
    fs: Ext4,
    opaque: BTreeSet<Vec<u8>>,
}

pub fn copy_snapshot(drive: &Path, snapshot_id: &str, to: &Path, size: u64) -> Result<u64, String> {
    let (replayed, _) = open_drive(drive, SNAPSHOT_ON_DRIVE.as_bytes())?;
    let fs = Ext4::load(Box::new(replayed))
        .map_err(|error| format!("reading the overlay drive {} as ext4: {error}", drive.display()))?;
    let on_drive = format!("{SNAPSHOT_ON_DRIVE}/{snapshot_id}");
    let mut from = fs
        .open(on_drive.as_bytes())
        .map_err(|error| format!("opening {on_drive} on the overlay drive {}: {error}", drive.display()))?;
    let mut file = File::create(to).map_err(|error| format!("creating {}: {error}", to.display()))?;
    let copied = std::io::copy(&mut (&mut from).take(size), &mut file)
        .map_err(|error| format!("copying {on_drive} to {}: {error}", to.display()))?;
    let more = from
        .read(&mut [0])
        .map_err(|error| format!("reading {on_drive} past {size} bytes: {error}"))?;
    if more != 0 {
        return Err(format!(
            "{on_drive} holds more than the {size} bytes the guest reported"
        ));
    }
    file.sync_all()
        .map_err(|error| format!("syncing {}: {error}", to.display()))?;
    Ok(copied)
}

impl Ext4Upper {
    pub fn load(drive: &Path) -> Result<Self, String> {
        let (replayed, opaque) = open_drive(drive, UPPER_ON_DRIVE.as_bytes())?;
        let fs = Ext4::load(Box::new(replayed))
            .map_err(|error| format!("reading the overlay drive {} as ext4: {error}", drive.display()))?;
        Ok(Self { fs, opaque })
    }

    fn on_drive(path: &[u8]) -> Vec<u8> {
        if path.is_empty() {
            return UPPER_ON_DRIVE.as_bytes().to_vec();
        }
        [UPPER_ON_DRIVE.as_bytes(), b"/", path].concat()
    }

    fn walk(&self, dir: &[u8], scan: &mut Scan) -> Result<(), String> {
        let on_drive = Self::on_drive(dir);
        let entries = self
            .fs
            .read_dir(on_drive.as_slice())
            .map_err(|error| format!("listing {}: {error}", shown(&on_drive)))?;
        for entry in entries {
            let entry = entry.map_err(|error| format!("listing {}: {error}", shown(&on_drive)))?;
            let name = entry.file_name();
            let name = name.as_ref();
            if name == b"." || name == b".." {
                continue;
            }
            let path = if dir.is_empty() {
                name.to_vec()
            } else {
                [dir, b"/", name].concat()
            };
            let metadata = entry
                .metadata()
                .map_err(|error| format!("reading {}: {error}", shown(&path)))?;
            let kind = match metadata.file_type() {
                FileType::Directory if self.opaque.contains(&path) => Kind::OpaqueDir,
                FileType::Directory => Kind::Dir,
                FileType::Regular => Kind::File { size: metadata.len() },
                FileType::Symlink => Kind::Symlink {
                    target: self
                        .fs
                        .read_link(Self::on_drive(&path).as_slice())
                        .map_err(|error| format!("reading the link {}: {error}", shown(&path)))?
                        .as_ref()
                        .to_vec(),
                },
                FileType::CharacterDevice => Kind::Whiteout,
                _ => continue,
            };
            let is_dir = matches!(kind, Kind::Dir | Kind::OpaqueDir);
            scan.insert(
                path.clone(),
                Entry {
                    kind,
                    mode: u32::from(metadata.mode()),
                    uid: u64::from(metadata.uid()),
                    gid: u64::from(metadata.gid()),
                    mtime: u64::try_from(metadata.modified().seconds()).unwrap_or(0),
                    mtime_nanos: metadata.modified().nanoseconds(),
                },
            );
            if is_dir {
                self.walk(&path, scan)?;
            }
        }
        Ok(())
    }
}

impl Upper for Ext4Upper {
    fn scan(&self) -> Result<Scan, String> {
        let mut scan = Scan::new();
        self.walk(b"", &mut scan)?;
        Ok(scan)
    }

    fn open(&self, path: &[u8]) -> Result<Box<dyn Read + '_>, String> {
        let on_drive = Self::on_drive(path);
        self.fs
            .open(on_drive.as_slice())
            .map(|file| Box::new(file) as Box<dyn Read>)
            .map_err(|error| format!("opening {}: {error}", shown(path)))
    }
}

mod cache;
mod opaque;

#[cfg(test)]
pub(crate) mod tests;

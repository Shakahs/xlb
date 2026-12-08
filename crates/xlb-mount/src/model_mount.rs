use std::{
    collections::HashMap,
    ffi::OsStr,
    future::Future,
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
    time::{Duration, Instant, UNIX_EPOCH},
};

use anyhow::{Context, Result, ensure};
use fuser::{
    BackgroundSession, Config, Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags, Generation,
    INodeNo, KernelConfig, LockOwner, MountOption, OpenFlags, ReplyAttr, ReplyData, ReplyDirectory, ReplyEntry,
    ReplyOpen, Request, SessionACL,
};
use futures::{StreamExt, TryStreamExt, stream};
use rand::seq::SliceRandom;
use tokio::runtime::Handle;
use xlb::{AssetClass, BlakeHash, FetchProgress, FetchReport, FetchSources, FetchTier, ProgressSink};
use xlb_core::chunks::{CAS_CHUNK_BYTES, CAS_INDEX_LIMIT, ModelIndex, MODEL_INDEX_PREFIX};

use crate::{chunk_file::ChunkFile, snapshotter::clear_disconnected_mount};

const ENTRY_TTL: Duration = Duration::from_secs(60);
/// Eight CAS chunks, so a single sequential reader, such as ComfyUI faulting
/// in a model, keeps several chunk requests in flight.
const READAHEAD_BYTES: u64 = 8 * CAS_CHUNK_BYTES;
/// The kernel's default FUSE readahead, its smallest readahead request.
const DEFAULT_READAHEAD_BYTES: u64 = 128 * 1024;
/// Background requests for a full readahead window of default-sized requests.
const BACKGROUND_REQUESTS: u16 = (READAHEAD_BYTES / DEFAULT_READAHEAD_BYTES) as u16;

pub async fn serve_model_sessions(
    sessions: Vec<BackgroundSession>,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let mut health = tokio::time::interval(Duration::from_secs(1));
    tokio::pin!(shutdown);
    let failed = loop {
        tokio::select! {
            () = &mut shutdown => break false,
            _ = health.tick() => {
                if sessions.iter().any(|session| session.guard.is_finished()) {
                    break true;
                }
            }
        }
    };
    close_sessions(sessions).await?;
    anyhow::ensure!(!failed, "an XLB model FUSE session stopped");
    Ok(())
}

pub(crate) async fn close_sessions(sessions: Vec<BackgroundSession>) -> Result<()> {
    let results = futures::future::join_all(sessions.into_iter().map(|session| {
        tokio::task::spawn_blocking(move || session.umount_and_join())
    })).await;
    for result in results {
        result??;
    }
    Ok(())
}

#[derive(Default)]
struct ModelEntries {
    inodes: HashMap<BlakeHash, INodeNo>,
    files: Vec<(BlakeHash, Option<ChunkFile>)>,
}

#[derive(Clone)]
pub struct ModelMount {
    root: PathBuf,
    class: AssetClass,
    entries: Arc<RwLock<ModelEntries>>,
    runtime: Handle,
    chunk_window: usize,
}

impl ModelMount {
    pub async fn start(root: &Path, class: AssetClass, chunk_window: usize) -> Result<(Self, BackgroundSession)> {
        match tokio::fs::create_dir_all(root).await {
            Ok(()) => {}
            Err(error) if error.raw_os_error() == Some(libc::ENOTCONN) => {}
            Err(error) => return Err(error.into()),
        }
        let mount = Self {
            root: root.to_owned(), class, entries: Arc::default(), runtime: Handle::current(), chunk_window,
        };
        let filesystem = mount.clone();
        let session = tokio::task::spawn_blocking(move || {
            let mut config = Config::default();
            config.acl = SessionACL::All;
            config.mount_options = vec![MountOption::RO, MountOption::NoDev, MountOption::NoSuid,
                MountOption::NoExec, MountOption::DefaultPermissions, MountOption::FSName("xlb-models".into())];
            let root = filesystem.root.clone();
            clear_disconnected_mount(&root)?;
            raise_fuse_request_limit()?;
            let session = fuser::spawn_mount(filesystem, &root, &config)
                .with_context(|| format!("mount XLB model files at {}", root.display()))?;
            raise_readahead(&root)?;
            Ok::<_, anyhow::Error>(session)
        }).await??;
        Ok((mount, session))
    }

    pub fn path(&self, hash: BlakeHash) -> PathBuf {
        self.root.join(hash.to_hex())
    }

    pub async fn prepare(&self, hash: BlakeHash, report_progress: ProgressSink) -> Result<FetchReport> {
        let started = Instant::now();
        let (ino, file) = self.resolve(hash).await?.context("model has no CAS index")?;
        let total = file.index.size_bytes;
        let file = &file;
        // [impl -> dsn~xlb-cached-model-prepare~1]
        let mut bytes = 0;
        let mut ordinals = Vec::new();
        for ordinal in 0..file.index.chunks.len() as u64 {
            let (chunk, length) = file.index.chunk(ordinal).context("CAS index is truncated")?;
            if self.class.indexed_chunk(chunk, length).is_cached() {
                bytes += length;
            } else {
                ordinals.push(ordinal);
            }
        }
        if bytes > 0 && !ordinals.is_empty() {
            report_progress(FetchProgress {
                bytes_so_far: bytes, total: Some(total), tier: FetchTier::Cache, sources: FetchSources::default(),
            });
        }
        ordinals.shuffle(&mut rand::rng());
        let mut chunks = stream::iter(ordinals)
            .map(|ordinal| async move {
                let (_, report) = file.read_chunk(ordinal).await.map_err(|error| self.check_read(ino, file, error))?;
                Ok::<_, anyhow::Error>(report)
            }).buffer_unordered(self.chunk_window);
        let mut sources = FetchSources::default();
        let mut peer_bytes = 0;
        while let Some(report) = chunks.try_next().await? {
            bytes += report.bytes_served;
            peer_bytes += report.peer_bytes;
            sources.origin_bytes += report.origin_bytes;
            for (peer, bytes) in report.peers {
                *sources.peers.entry(peer).or_default() += bytes;
            }
            report_progress(FetchProgress {
                bytes_so_far: bytes, total: Some(total), tier: fetch_tier(peer_bytes, sources.origin_bytes), sources: sources.clone(),
            });
        }
        // Asset classes are named once at daemon startup. Use the name the
        // chunk reports use, including for empty model indexes.
        Ok(FetchReport {
            class: self.class.name(), hash,
            tier: Some(fetch_tier(peer_bytes, sources.origin_bytes)), peer_id: None,
            bytes_served: total, peer_bytes, origin_bytes: sources.origin_bytes, peers: sources.peers,
            duration_ms: started.elapsed().as_millis() as u64,
            failure_kind: None,
        })
    }

    fn hash(&self, ino: INodeNo) -> Option<BlakeHash> {
        let index = usize::try_from(ino.0.checked_sub(2)?).ok()?;
        self.entries.read().unwrap().files.get(index).map(|(hash, _)| *hash)
    }

    fn check_read(&self, ino: INodeNo, file: &ChunkFile, error: anyhow::Error) -> anyhow::Error {
        if error.downcast_ref::<std::io::Error>().is_some_and(|error| error.kind() == ErrorKind::InvalidData) {
            let mut entries = self.entries.write().unwrap();
            let (_, stored) = &mut entries.files[(ino.0 - 2) as usize];
            if stored.as_ref().is_some_and(|stored| Arc::ptr_eq(&stored.index, &file.index)) {
                *stored = None;
            }
        }
        error
    }

    async fn decode(&self, hash: BlakeHash, bytes: &[u8]) -> Result<ChunkFile> {
        let index: ModelIndex = serde_json::from_slice(bytes).context("parse model CAS index")?;
        ensure!(index.matches_root(hash), "model CAS index does not match its BLAKE3 name");
        let legacy = index.layout.chunks.len() > 1 && index.chaining_values.is_empty();
        let file = ChunkFile::new(Arc::new(index.layout), self.class.clone())?
            .with_model_values(index.chaining_values);
        if legacy {
            let file = &file;
            let mut reads = stream::iter(0..file.index.chunks.len() as u64)
                .map(|ordinal| file.read_chunk(ordinal))
                .buffered(self.chunk_window);
            let mut hasher = blake3::Hasher::new();
            while let Some((body, _)) = reads.try_next().await? {
                hasher.update(&body);
            }
            ensure!(hasher.finalize().as_bytes() == hash.as_bytes(),
                "legacy model CAS index does not match its BLAKE3 name");
        }
        Ok(file)
    }

    async fn resolve(&self, hash: BlakeHash) -> Result<Option<(INodeNo, ChunkFile)>> {
        {
            let entries = self.entries.read().unwrap();
            if let Some(&ino) = entries.inodes.get(&hash) {
                if let Some(file) = &entries.files[(ino.0 - 2) as usize].1 {
                    return Ok(Some((ino, file.clone())));
                }
            }
        }
        let key = format!("{MODEL_INDEX_PREFIX}{hash}");
        let Some(bytes) = self.class.read_origin_object(&key, CAS_INDEX_LIMIT).await? else { return Ok(None); };
        let file = self.decode(hash, &bytes).await?;
        let mut entries = self.entries.write().unwrap();
        if let Some(&ino) = entries.inodes.get(&hash) {
            let stored = entries.files[(ino.0 - 2) as usize].1.get_or_insert(file);
            return Ok(Some((ino, stored.clone())));
        }
        let ino = INodeNo(entries.files.len() as u64 + 2);
        entries.inodes.insert(hash, ino);
        entries.files.push((hash, Some(file.clone())));
        Ok(Some((ino, file)))
    }
}

/// FUSE INIT can only lower the kernel's default readahead, so raise the
/// mount's window through its backing device.
// [impl -> dsn~xlb-fuse-snapshots~2]
fn raise_readahead(root: &Path) -> Result<()> {
    use std::os::unix::fs::MetadataExt;
    let device = std::fs::metadata(root).with_context(|| format!("stat XLB model mount {}", root.display()))?.dev();
    let setting = format!("/sys/class/bdi/{}:{}/read_ahead_kb", libc::major(device), libc::minor(device));
    std::fs::write(&setting, (READAHEAD_BYTES / 1024).to_string())
        .with_context(|| format!("set the XLB model mount readahead at {setting}"))
}

/// The kernel caps each FUSE request at this many pages when it creates a
/// mount, so raise it to one CAS chunk before mounting.
// [impl -> dsn~xlb-fuse-request-size~1]
pub(crate) fn raise_fuse_request_limit() -> Result<()> {
    const SETTING: &str = "/proc/sys/fs/fuse/max_pages_limit";
    // SAFETY: sysconf reads a system constant and has no preconditions.
    let page_bytes = u64::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).context("query the page size")?;
    let chunk_pages = CAS_CHUNK_BYTES.div_ceil(page_bytes);
    let current = match std::fs::read_to_string(SETTING) {
        Ok(value) => value.trim().parse::<u64>().with_context(|| format!("parse {SETTING}"))?,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            tracing::info!("the kernel has no {SETTING}; FUSE mounts keep its fixed request size");
            return Ok(());
        }
        Err(error) => return Err(error).with_context(|| format!("read {SETTING}")),
    };
    if current < chunk_pages {
        std::fs::write(SETTING, chunk_pages.to_string())
            .with_context(|| format!("raise the FUSE request limit at {SETTING}"))?;
        tracing::info!(previous = current, pages = chunk_pages, "raised the FUSE request limit to one CAS chunk");
    }
    Ok(())
}

fn fetch_tier(peer_bytes: u64, origin_bytes: u64) -> FetchTier {
    match (peer_bytes, origin_bytes) {
        (0, 0) => FetchTier::Cache,
        (peer, origin) if peer > origin => FetchTier::Peer,
        _ => FetchTier::Origin,
    }
}

fn attr(ino: INodeNo, size: u64) -> FileAttr {
    let root = ino == INodeNo::ROOT;
    FileAttr {
        ino, size, blocks: size.div_ceil(512),
        atime: UNIX_EPOCH, mtime: UNIX_EPOCH, ctime: UNIX_EPOCH, crtime: UNIX_EPOCH,
        kind: if root { FileType::Directory } else { FileType::RegularFile },
        perm: if root { 0o555 } else { 0o444 },
        nlink: if root { 2 } else { 1 }, uid: 0, gid: 0, rdev: 0, blksize: 4096, flags: 0,
    }
}

// [impl -> dsn~xlb-fuse-snapshots~2]
impl Filesystem for ModelMount {
    fn init(&mut self, _request: &Request, config: &mut KernelConfig) -> std::io::Result<()> {
        config.set_max_background(BACKGROUND_REQUESTS).map_err(|_| std::io::Error::other("FUSE background request limit"))?;
        config.set_congestion_threshold(BACKGROUND_REQUESTS).map_err(|_| std::io::Error::other("FUSE congestion threshold"))?;
        Ok(())
    }

    /// Model files are immutable and named by their digest, so their page
    /// cache stays valid across opens.
    fn open(&self, _request: &Request, _ino: INodeNo, _flags: OpenFlags, reply: ReplyOpen) {
        reply.opened(FileHandle(0), FopenFlags::FOPEN_KEEP_CACHE);
    }

    fn lookup(&self, _request: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        let Some(hash) = name.to_str().and_then(|name| BlakeHash::from_hex(name).ok()) else {
            return reply.error(Errno::ENOENT);
        };
        if parent != INodeNo::ROOT {
            return reply.error(Errno::ENOTDIR);
        }
        let mount = self.clone();
        self.runtime.spawn(async move {
            match mount.resolve(hash).await {
                Ok(Some((ino, file))) => reply.entry(&ENTRY_TTL, &attr(ino, file.index.size_bytes), Generation(0)),
                Ok(None) => reply.error(Errno::ENOENT),
                Err(error) => {
                    tracing::warn!(%hash, %error, "resolve mounted model");
                    reply.error(Errno::EIO);
                }
            }
        });
    }

    fn getattr(&self, _request: &Request, ino: INodeNo, _file: Option<FileHandle>, reply: ReplyAttr) {
        if ino == INodeNo::ROOT {
            return reply.attr(&ENTRY_TTL, &attr(ino, 0));
        }
        let Some(hash) = self.hash(ino) else { return reply.error(Errno::ENOENT); };
        let mount = self.clone();
        self.runtime.spawn(async move {
            match mount.resolve(hash).await {
                Ok(Some((_, file))) => reply.attr(&ENTRY_TTL, &attr(ino, file.index.size_bytes)),
                Ok(None) => reply.error(Errno::ENOENT),
                Err(error) => {
                    tracing::warn!(%hash, %error, "resolve mounted model attributes");
                    reply.error(Errno::EIO);
                }
            }
        });
    }

    fn readdir(&self, _request: &Request, ino: INodeNo, _file: FileHandle, offset: u64, mut reply: ReplyDirectory) {
        if ino != INodeNo::ROOT {
            return reply.error(Errno::ENOTDIR);
        }
        let entries = self.entries.read().unwrap();
        let names = [".".into(), "..".into()].into_iter()
            .chain(entries.files.iter().map(|(hash, _)| hash.to_hex()));
        for (position, name) in names.enumerate().skip(offset as usize) {
            let (ino, kind) = if position < 2 {
                (INodeNo::ROOT, FileType::Directory)
            } else {
                (INodeNo(position as u64), FileType::RegularFile)
            };
            if reply.add(ino, position as u64 + 1, kind, name) {
                break;
            }
        }
        reply.ok();
    }

    fn read(&self, _request: &Request, ino: INodeNo, _file: FileHandle, offset: u64, size: u32,
        _flags: OpenFlags, _lock: Option<LockOwner>, reply: ReplyData,
    ) {
        let Some(hash) = self.hash(ino) else {
            return reply.error(Errno::ENOENT);
        };
        let mount = self.clone();
        self.runtime.spawn(async move {
            let result = async {
                let (_, file) = mount.resolve(hash).await?.context("model has no CAS index")?;
                file.read(offset, size).await.map_err(|error| mount.check_read(ino, &file, error))
            }.await;
            match result {
                Ok(bytes) => reply.data(&bytes),
                Err(error) => {
                    tracing::warn!(%ino, %error, "read mounted model");
                    reply.error(Errno::EIO);
                }
            }
        });
    }
}

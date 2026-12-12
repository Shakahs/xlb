//! The node's complete chunk cache and its discovery checkpoint.

use std::{
    ffi::CString,
    fs,
    hash::{BuildHasherDefault, Hash, Hasher},
    io,
    mem::MaybeUninit,
    os::unix::{ffi::OsStrExt, fs::MetadataExt},
    path::{Path, PathBuf},
    sync::{Arc, atomic::{AtomicBool, AtomicU64, Ordering}},
};

use bytes::Bytes;
use dashmap::DashSet;
use foyer::{
    BlockEngineConfig, DeviceBuilder, Event, EventListener, FsDeviceBuilder, HybridCache, HybridCacheBuilder,
    HybridCachePolicy, RecoverMode, UringIoEngineConfig,
};
use mixtrics::registry::opentelemetry_0_32::OpenTelemetryMetricsRegistry;
use serde::{Deserialize, Serialize};
use tokio::sync::{RwLock, Semaphore};
use xlb_core::{BlakeHash, chunks::CAS_CHUNK_BYTES};

use crate::{Error, Result};

const MIB: usize = 1024 * 1024;
// Foyer page-aligns each framed entry and reserves a page for the blob index.
const FOYER_PAGE: usize = 4096;
const FRAMED_CHUNK: usize = CAS_CHUNK_BYTES as usize + FOYER_PAGE;
const CACHE_BLOCK_BYTES: usize = 4 * FRAMED_CHUNK + FOYER_PAGE;
const WRITER_BYTES: usize = 32 * MIB;
const MEMORY_SHARDS: usize = 8;
const DEVICE_PATH: &str = ".foyer/whole-chunks";

fn cache_directory(root: &Path) -> io::Result<PathBuf> {
    let path = root.join(DEVICE_PATH);
    match fs::symlink_metadata(&path) {
        Ok(metadata) if metadata.is_dir() => return Ok(path),
        Ok(_) => return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid Foyer cache path")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {},
        Err(error) => return Err(error),
    }
    fs::create_dir_all(&path)?;
    Ok(path)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum CasKey {
    Chunk([u8; 32]),
    RootManifest,
}

impl Hash for CasKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::Chunk(digest) => state.write(digest),
            Self::RootManifest => state.write(b"xlb-cas-root"),
        }
    }
}

#[derive(Debug, Default)]
struct CasHasher(blake3::Hasher);

impl Hasher for CasHasher {
    fn finish(&self) -> u64 {
        let digest = self.0.finalize();
        let mut index_hash = [0; 8];
        index_hash.copy_from_slice(&digest.as_bytes()[..8]);
        u64::from_le_bytes(index_hash)
    }

    fn write(&mut self, bytes: &[u8]) {
        self.0.update(bytes);
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifiedChunk {
    digest: [u8; 32],
    body: Bytes,
}

impl VerifiedChunk {
    pub fn body(&self) -> &Bytes {
        &self.body
    }

    pub(crate) fn into_body(self) -> Bytes {
        self.body
    }

    pub(crate) async fn verify(hash: BlakeHash, length: u64, body: Bytes) -> Result<Self> {
        if length == 0 || length > CAS_CHUNK_BYTES || length != body.len() as u64 {
            return Err(Error::Store(format!("CAS chunk {hash} has an unexpected length")));
        }
        tokio::task::spawn_blocking(move || {
            let actual = BlakeHash::hash(&body);
            if actual != hash {
                return Err(Error::HashMismatch { expected: hash, actual });
            }
            Ok(Self { digest: *hash.as_bytes(), body })
        }).await.map_err(|error| Error::Store(format!("verify CAS chunk: {error}")))?
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum CasValue {
    Chunk(VerifiedChunk),
    RootManifest(Bytes),
}

impl CasValue {
    fn weight(&self) -> usize {
        match self {
            Self::Chunk(chunk) => chunk.body.len(),
            Self::RootManifest(digests) => digests.len(),
        }
    }
}

#[derive(Default)]
struct CacheEvictions(AtomicU64);

impl EventListener for CacheEvictions {
    type Key = CasKey;
    type Value = CasValue;

    fn on_leave(&self, event: Event, _: &CasKey, _: &CasValue) {
        if event == Event::Evict {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Foyer owns payload retention. Candidate digests are used for announcements.
pub struct CasCache {
    cache: HybridCache<CasKey, CasValue, BuildHasherDefault<CasHasher>>,
    evictions: Arc<CacheEvictions>,
    writers: Vec<RwLock<Semaphore>>,
    spill_batch: usize,
    candidates: DashSet<[u8; 32]>,
    dirty: AtomicBool,
}

// [impl -> dsn~xlb-foyer-cas~1]
impl CasCache {
    /// Size the cache from the scratch filesystem and installed RAM.
    pub fn talos_budgets(cache_dir: &Path) -> Result<(usize, u64)> {
        let device_path = cache_directory(cache_dir)?;
        let path = CString::new(cache_dir.as_os_str().as_bytes()).map_err(io::Error::other)?;
        let mut volume = MaybeUninit::<libc::statvfs>::uninit();
        // statvfs initializes the output on success. The pathname is NUL terminated.
        let volume = unsafe {
            if libc::statvfs(path.as_ptr(), volume.as_mut_ptr()) != 0 {
                return Err(io::Error::last_os_error().into());
            }
            volume.assume_init()
        };
        let already_allocated = fs::read_dir(&device_path)?.try_fold(0, |allocated, entry| {
            let metadata = entry?.metadata()?;
            Ok::<_, io::Error>(allocated + if metadata.is_file() { metadata.blocks() * 512 } else { 0 })
        })?;
        let capacity = volume.f_blocks * volume.f_frsize;
        let available = volume.f_bavail * volume.f_frsize + already_allocated;
        let disk = (capacity - capacity.div_ceil(4)).min(available);
        // sysconf returns -1 when a value is unavailable.
        let (pages, page_bytes) = unsafe {
            (libc::sysconf(libc::_SC_PHYS_PAGES), libc::sysconf(libc::_SC_PAGESIZE))
        };
        if pages <= 0 || page_bytes <= 0 {
            return Err(Error::Config("cannot determine total RAM for the Talos CAS".into()));
        }
        let memory = (pages as usize).checked_mul(page_bytes as usize)
            .ok_or_else(|| Error::Config("physical RAM exceeds the platform limit".into()))? / 2;
        Ok((memory, disk))
    }

    pub async fn open(root: &Path, memory: usize, disk: usize) -> Result<Self> {
        let blocks = disk / CACHE_BLOCK_BYTES;
        if blocks < 3 {
            return Err(Error::Config("Foyer disk budget must fit its write and reclaim blocks".into()));
        }
        // Two rotating buffers and one queue share per writer. Keep at
        // least one full resident chunk per shard and a block for reclaim.
        let flushers = [4, 2, 1].into_iter().find(|&count| {
            blocks > 2 * count
                && memory >= 3 * count * WRITER_BYTES + MEMORY_SHARDS * CAS_CHUNK_BYTES as usize
        }).ok_or_else(|| Error::Config("Foyer memory budget must fit its buffers and one chunk per shard".into()))?;
        let pool = flushers * WRITER_BYTES;
        let resident = memory - 3 * pool;
        let path = cache_directory(root)?;
        let builder = FsDeviceBuilder::new(&path).with_capacity(disk);
        #[cfg(target_os = "linux")]
        let builder = builder.with_direct(true);
        let device = builder.build()
            .map_err(|error| Error::Store(format!("open Foyer device at {}: {error}", root.display())))?;
        // Each full payload also needs framing and page padding. The queue
        // and the active write buffer must both accommodate a whole batch.
        let spill_batch = WRITER_BYTES / FRAMED_CHUNK;
        let evictions = Arc::new(CacheEvictions::default());
        let cache = HybridCacheBuilder::new()
            .with_event_listener(evictions.clone())
            .with_metrics_registry(Box::new(OpenTelemetryMetricsRegistry::new(opentelemetry::global::meter("xlb.foyer"))))
            .with_policy(HybridCachePolicy::WriteOnEviction)
            .with_flush_on_close(true)
            .memory(resident)
            .with_shards(MEMORY_SHARDS)
            .with_hash_builder(BuildHasherDefault::<CasHasher>::default())
            .with_weighter(|_, value: &CasValue| value.weight())
            .storage()
            .with_io_engine_config(Box::new(UringIoEngineConfig::new()) as Box<dyn foyer::IoEngineConfig>)
            .with_engine_config(
                BlockEngineConfig::new(device)
                    .with_block_size(CACHE_BLOCK_BYTES)
                    .with_flushers(flushers)
                    .with_buffer_pool_size(pool)
                    .with_submit_queue_size_threshold(pool),
            )
            .with_recover_mode(RecoverMode::Quiet)
            .build().await
            .map_err(|error| Error::Store(format!("recover Foyer cache at {}: {error}", root.display())))?;
        let cache = Self {
            cache,
            evictions,
            writers: (0..flushers).map(|_| RwLock::new(Semaphore::new(spill_batch))).collect(),
            spill_batch,
            candidates: DashSet::new(),
            dirty: AtomicBool::new(false),
        };
        cache.restore().await;
        Ok(cache)
    }

    async fn restore(&self) {
        let result = self.cache.storage().load(&CasKey::RootManifest).await;
        let manifest = match result {
            Ok(result) => result.kv(),
            Err(error) => {
                tracing::warn!(%error, "read XLB CAS root manifest");
                return;
            }
        };
        let Some((CasKey::RootManifest, CasValue::RootManifest(body))) = manifest else {
            return;
        };
        let (digests, remainder) = body.as_chunks::<32>();
        if !remainder.is_empty() {
            tracing::warn!("invalid XLB CAS root manifest length");
            return;
        }
        for &digest in digests {
            if self.cache.contains(&CasKey::Chunk(digest)) {
                self.candidates.insert(digest);
            } else {
                self.dirty.store(true, Ordering::Relaxed);
            }
        }
    }

    fn remember(&self, digest: [u8; 32]) {
        if self.candidates.insert(digest) {
            self.dirty.store(true, Ordering::Release);
        }
    }

    pub(crate) fn resident_chunk(&self, hash: BlakeHash) -> Option<VerifiedChunk> {
        let entry = self.cache.memory().get(&CasKey::Chunk(*hash.as_bytes()))?;
        match entry.value() {
            CasValue::Chunk(chunk) => Some(chunk.clone()),
            CasValue::RootManifest(_) => None,
        }
    }

    fn writer_index(&self, key: &CasKey) -> usize {
        // Foyer routes both memory shards and flushers by hash modulo
        // count. Each shard's victims therefore share the incoming writer.
        self.cache.memory().hash(key) as usize % self.writers.len()
    }

    // Both disk promotions and insertions can evict resident data. Only
    // wait when the next admission cannot fit in this writer's buffer.
    async fn admit<T>(&self, key: &CasKey, operation: impl std::future::Future<Output = T>) -> T {
        let writer = &self.writers[self.writer_index(key)];
        loop {
            {
                let slots = writer.read().await;
                if let Ok(slot) = slots.try_acquire() {
                    let before = self.evictions.0.load(Ordering::Relaxed);
                    let result = operation.await;
                    if self.evictions.0.load(Ordering::Relaxed) != before {
                        slot.forget();
                    }
                    return result;
                };
            }
            let slots = writer.write().await;
            if slots.available_permits() == 0 {
                self.cache.storage().wait().await;
                slots.add_permits(self.spill_batch);
            }
        }
    }

    pub async fn get(&self, hash: BlakeHash) -> Result<Option<VerifiedChunk>> {
        if let Some(chunk) = self.resident_chunk(hash) {
            return Ok(Some(chunk));
        }
        let digest = *hash.as_bytes();
        let key = CasKey::Chunk(digest);
        let entry = self.admit(&key, async { self.cache.get(&key).await }).await
            .map_err(|error| Error::Store(format!("read Foyer chunk {hash}: {error}")))?;
        let Some(entry) = entry else {
            if self.candidates.remove(&digest).is_some() {
                self.dirty.store(true, Ordering::Release);
            }
            return Ok(None);
        };
        let CasValue::Chunk(chunk) = entry.value() else {
            return Err(Error::Store(format!("unexpected Foyer value for chunk {hash}")));
        };
        self.remember(digest);
        Ok(Some(chunk.clone()))
    }

    pub async fn insert(&self, hash: BlakeHash, length: u64, body: Bytes) -> Result<VerifiedChunk> {
        let chunk = VerifiedChunk::verify(hash, length, body).await?;
        self.insert_verified(chunk.clone()).await;
        Ok(chunk)
    }

    pub(crate) async fn insert_verified(&self, chunk: VerifiedChunk) {
        let digest = chunk.digest;
        let key = CasKey::Chunk(digest);
        self.admit(&key, async {
            self.cache.insert(key, CasValue::Chunk(chunk));
        }).await;
        self.remember(digest);
    }

    /// Return candidates without loading the chunk payloads from disk.
    pub fn complete_hashes(&self) -> Vec<BlakeHash> {
        self.prune();
        self.candidates.iter().map(|digest| BlakeHash::from_bytes(*digest)).collect()
    }

    fn prune(&self) {
        self.candidates.retain(|digest| {
            let present = self.cache.contains(&CasKey::Chunk(*digest));
            if !present {
                self.dirty.store(true, Ordering::Release);
            }
            present
        });
    }

    pub(crate) fn occupancy(&self) -> (u64, u64) {
        (self.cache.memory().entries() as u64, self.cache.memory().usage() as u64)
    }

    pub(crate) fn may_hold(&self, hash: BlakeHash) -> bool {
        self.cache.contains(&CasKey::Chunk(*hash.as_bytes()))
    }

    #[cfg(test)]
    pub(super) fn evict_for_test(&self, hash: BlakeHash) {
        self.cache.remove(&CasKey::Chunk(*hash.as_bytes()));
    }

    /// Wait until Foyer has written every queued eviction to disk.
    #[cfg(test)]
    pub(super) async fn wait_for_storage(&self) {
        self.cache.storage().wait().await;
    }

    /// Checkpoint only on the discovery task or after it has stopped.
    pub async fn checkpoint(&self) -> Result<()> {
        self.prune();
        if !self.dirty.swap(false, Ordering::AcqRel) {
            return Ok(());
        }
        let mut bytes = Vec::with_capacity(self.candidates.len() * 32);
        for digest in self.candidates.iter() {
            bytes.extend_from_slice(&*digest);
        }
        let bytes = Bytes::from(bytes);
        let slots = self.writers[self.writer_index(&CasKey::RootManifest)].write().await;
        if slots.available_permits() < self.spill_batch {
            self.cache.storage().wait().await;
            slots.add_permits(self.spill_batch - slots.available_permits());
        }
        self.cache.storage_writer(CasKey::RootManifest).force()
            .insert(CasValue::RootManifest(bytes.clone()));
        self.cache.storage().wait().await;
        let saved = self.cache.storage().load(&CasKey::RootManifest).await
            .ok().and_then(|load| load.kv());
        match saved {
            Some((_, CasValue::RootManifest(saved))) if saved == bytes => Ok(()),
            _ => {
                self.dirty.store(true, Ordering::Release);
                Err(Error::Store("Foyer did not persist the CAS root manifest".into()))
            }
        }
    }

    pub async fn close(&self) -> Result<()> {
        // A single flush_if of all residents can overflow the same queue.
        // Visit each candidate once and let Foyer admit its resident piece.
        self.cache.storage().wait().await;
        let mut pending = vec![0; self.writers.len()];
        for hash in self.complete_hashes() {
            let key = CasKey::Chunk(*hash.as_bytes());
            if let Some(entry) = self.cache.memory().remove(&key) {
                let writer = self.writer_index(&key);
                if pending[writer] == self.spill_batch {
                    self.cache.storage().wait().await;
                    pending.fill(0);
                }
                self.cache.storage().enqueue(entry.piece(), false);
                pending[writer] += 1;
            }
        }
        self.cache.storage().wait().await;
        self.dirty.store(true, Ordering::Release);
        let checkpoint = self.checkpoint().await;
        self.cache.close().await
            .map_err(|error| Error::Store(format!("close Foyer cache: {error}")))?;
        checkpoint
    }
}

/// Process memory readings for tests that hold XLB to its CAS memory budget.
/// Each such test runs in its own Bazel action, so the readings are the
/// test's alone.
#[cfg(test)]
pub(crate) mod resident_memory {
    /// Anonymous resident memory of this process, from procfs.
    pub(crate) fn anonymous_bytes() -> u64 {
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let kib = status.lines().find_map(|line| line.strip_prefix("RssAnon:"))
            .and_then(|value| value.trim().strip_suffix("kB"))
            .and_then(|value| value.trim().parse::<u64>().ok())
            .expect("RssAnon in /proc/self/status");
        kib << 10
    }

    /// Return freed arena pages to the kernel and read the remaining growth.
    /// Growth that disappears here was freed memory glibc had retained.
    pub(crate) fn growth_after_trim(baseline: u64) -> u64 {
        // SAFETY: malloc_trim only releases free pages held by glibc.
        unsafe { libc::malloc_trim(0) };
        anonymous_bytes().saturating_sub(baseline)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Fixed process growth outside the CAS budget: runtime, io_uring rings,
    /// and allocator bookkeeping.
    const BUDGET_OVERHEAD: u64 = 64 * MIB as u64;

    fn churn_chunk(ordinal: usize) -> Bytes {
        let mut body = vec![ordinal as u8; CAS_CHUNK_BYTES as usize];
        body[..8].copy_from_slice(&(ordinal as u64).to_le_bytes());
        Bytes::from(body)
    }

    /// Production opens Foyer with io_uring and receives chunks on many
    /// threads while readers take chunks back out. Resident memory after the
    /// work settles must stay within the configured CAS memory.
    // [utest -> dsn~xlb-foyer-cas~1]
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    #[ignore = "run as the separate uring_cas_memory_budget_test Bazel action"]
    async fn uring_cache_stays_within_its_memory_budget_under_chunk_churn() {
        let _ = tracing_subscriber::fmt().with_max_level(tracing::Level::WARN).try_init();
        const MEMORY: usize = 512 * MIB;
        const DISK: usize = 1024 * MIB;
        const CHUNKS: usize = 128;
        const ROUNDS: usize = 4;
        const CONCURRENCY: usize = 100;
        crate::allocator::map_chunk_buffers().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let cache = Arc::new(CasCache::open(directory.path(), MEMORY, DISK).await.unwrap());
        let hashes: Arc<Vec<BlakeHash>> = Arc::new((0..CHUNKS).map(|ordinal| BlakeHash::hash(&churn_chunk(ordinal))).collect());
        let baseline = resident_memory::anonymous_bytes();
        let slots = Arc::new(tokio::sync::Semaphore::new(CONCURRENCY));
        for round in 1..=ROUNDS {
            let statistics = cache.cache.storage().statistics();
            let written = statistics.disk_write_bytes();
            let started = std::time::Instant::now();
            let mut transfers = tokio::task::JoinSet::new();
            for ordinal in 0..CHUNKS {
                let (cache, hashes, slots) = (cache.clone(), hashes.clone(), slots.clone());
                transfers.spawn(async move {
                    let _slot = slots.acquire_owned().await.unwrap();
                    let hash = hashes[ordinal];
                    let hit = cache.get(hash).await.unwrap().is_some();
                    if !hit {
                        cache.insert(hash, CAS_CHUNK_BYTES, churn_chunk(ordinal)).await.unwrap();
                    }
                    hit
                });
            }
            let mut hits = 0;
            while let Some(transfer) = transfers.join_next().await {
                hits += usize::from(transfer.unwrap());
            }
            let admitted = started.elapsed();
            cache.wait_for_storage().await;
            let elapsed = started.elapsed();
            let write_mib = (statistics.disk_write_bytes() - written) as f64 / MIB as f64;
            println!(
                "round {round}: admitted {admitted:?}, drained {elapsed:?}, {write_mib:.1} MiB written at {:.1} MiB/s, {hits}/{CHUNKS} cache hits, resident growth {} MiB, Foyer memory {} MiB",
                write_mib / elapsed.as_secs_f64(),
                resident_memory::anonymous_bytes().saturating_sub(baseline) >> 20,
                cache.occupancy().1 >> 20,
            );
        }
        let usage = cache.occupancy().1;
        let settled = resident_memory::anonymous_bytes().saturating_sub(baseline);
        let trimmed = resident_memory::growth_after_trim(baseline);
        println!("settled growth {} MiB, after malloc_trim {} MiB, Foyer memory {} MiB of {} MiB",
            settled >> 20, trimmed >> 20, usage >> 20, MEMORY >> 20);
        cache.close().await.unwrap();
        assert!(usage <= MEMORY as u64, "Foyer weighs {usage} bytes against a {MEMORY} byte budget");
        assert!(settled <= MEMORY as u64 + BUDGET_OVERHEAD,
            "resident memory grew {} MiB for a {} MiB CAS budget", settled >> 20, MEMORY >> 20);
    }

    // [utest -> dsn~xlb-foyer-cas~1]
    #[tokio::test]
    async fn root_restores_only_complete_verified_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let open = || CasCache::open(dir.path(), 160 * MIB, 128 * MIB);
        let cache = open().await.unwrap();
        let full = Bytes::from(vec![13; CAS_CHUNK_BYTES as usize]);
        let hash = BlakeHash::hash(&full);
        assert!(cache.insert(hash, CAS_CHUNK_BYTES, full.slice(..100)).await.is_err());
        assert!(cache.get(hash).await.unwrap().is_none());
        let held = cache.insert(hash, CAS_CHUNK_BYTES, full.clone()).await.unwrap();
        let tail = Bytes::from_static(b"complete final chunk");
        let tail_hash = BlakeHash::hash(&tail);
        cache.insert(tail_hash, tail.len() as u64, tail.clone()).await.unwrap();
        cache.checkpoint().await.unwrap();
        let hot = cache.cache.storage().load(&CasKey::Chunk(*hash.as_bytes())).await.unwrap();
        assert!(hot.is_miss(), "checkpointing does not spill a hot chunk");

        let shard = |digest: BlakeHash| {
            cache.cache.memory().hash(&CasKey::Chunk(*digest.as_bytes())) as usize % MEMORY_SHARDS
        };
        let mut pressure = full.to_vec();
        let replacement = (0..=u8::MAX).find_map(|byte| {
            pressure[0] = byte;
            let digest = BlakeHash::hash(&pressure);
            (digest != hash && shard(digest) == shard(hash)).then_some(digest)
        }).expect("a distinct chunk in the same cache shard");
        cache.insert(replacement, CAS_CHUNK_BYTES, Bytes::from(pressure)).await.unwrap();
        assert!(!cache.cache.memory().contains(&CasKey::Chunk(*hash.as_bytes())));
        cache.cache.storage().wait().await;
        assert!(cache.cache.storage().load(&CasKey::Chunk(*hash.as_bytes())).await.unwrap().kv().is_some());
        assert_eq!(held.body(), &full);

        cache.close().await.unwrap();
        drop(cache);
        assert_eq!(held.body(), &full);

        let reopened = open().await.unwrap();
        let digests = reopened.complete_hashes();
        assert_eq!(digests.len(), 3);
        assert!(digests.contains(&hash));
        assert!(digests.contains(&tail_hash));
        assert_eq!(reopened.get(hash).await.unwrap().unwrap().body(), &full);
        assert_eq!(reopened.get(tail_hash).await.unwrap().unwrap().body(), &tail);
        reopened.close().await.unwrap();
    }

    // [utest -> dsn~xlb-foyer-cas~1]
    #[tokio::test]
    async fn a_malformed_root_manifest_does_not_destroy_verified_payloads() {
        let directory = tempfile::tempdir().unwrap();
        let open = || CasCache::open(directory.path(), 160 * MIB, 128 * MIB);
        let cache = open().await.unwrap();
        let payload = Bytes::from_static(b"this complete tail has a valid digest");
        let digest = BlakeHash::hash(&payload);
        cache.insert(digest, payload.len() as u64, payload.clone()).await.unwrap();
        cache.cache.flush_if(|key, _| matches!(key, CasKey::Chunk(_))).await;
        cache.cache.storage().wait().await;

        // Commit a malformed manifest through Foyer so its storage checksum
        // remains valid. Model the process stopping before XLB can replace it.
        cache.cache.storage_writer(CasKey::RootManifest).force()
            .insert(CasValue::RootManifest(Bytes::from_static(b"not a list of digests")));
        cache.cache.storage().wait().await;
        cache.cache.close().await.unwrap();
        drop(cache);

        let reopened = open().await.unwrap();
        assert!(reopened.complete_hashes().is_empty());
        assert_eq!(reopened.get(digest).await.unwrap().unwrap().body(), &payload);
        assert_eq!(reopened.complete_hashes(), [digest]);
        reopened.close().await.unwrap();
    }

    // [utest -> dsn~xlb-foyer-cas~1]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn full_cache_recovers_verified_entries_after_reclaim() {
        for (memory, disk, chunk_count) in [(160 * MIB, 128 * MIB, 32u8), (256 * MIB, 256 * MIB, 56)] {
            let directory = tempfile::tempdir().unwrap();
            let device = directory.path().join(DEVICE_PATH);
            let cache = CasCache::open(directory.path(), memory, disk).await.unwrap();
            assert!(device.is_dir());
            let chunk = |id| Bytes::from(vec![id; CAS_CHUNK_BYTES as usize]);
            let first = chunk(0);
            let first_hash = BlakeHash::hash(&first);
            let held = cache.insert(first_hash, CAS_CHUNK_BYTES, first.clone()).await.unwrap();
            assert!(matches!(cache.insert(first_hash, CAS_CHUNK_BYTES, chunk(1)).await,
                Err(Error::HashMismatch { .. })));
            assert_eq!(cache.get(first_hash).await.unwrap().unwrap().body(), &first);

            let mut hashes = vec![(0, first_hash)];
            for id in 1..chunk_count {
                let body = chunk(id);
                let digest = BlakeHash::hash(&body);
                cache.insert(digest, CAS_CHUNK_BYTES, body).await.unwrap();
                cache.cache.storage().wait().await;
                hashes.push((id, digest));
            }
            assert!(cache.occupancy().1 <= memory as u64);
            assert_eq!(held.body(), &first);
            cache.close().await.unwrap();
            drop(cache);
            let partition_bytes = fs::read_dir(&device).unwrap()
                .map(|entry| entry.unwrap().metadata().unwrap().len()).sum::<u64>();
            assert_eq!(partition_bytes, (disk / CACHE_BLOCK_BYTES * CACHE_BLOCK_BYTES) as u64);

            let reopened = CasCache::open(directory.path(), memory, disk).await.unwrap();
            let recovered = reopened.complete_hashes();
            assert!(!recovered.is_empty());
            assert!(recovered.len() < hashes.len(), "disk capacity cannot hold the full working set");
            for group in hashes.chunks(4) {
                let reads = futures::future::join_all(group.iter().map(|&(id, digest)| {
                    let reopened = &reopened;
                    async move { (id, digest, reopened.get(digest).await.unwrap()) }
                })).await;
                for (id, digest, read) in reads {
                    if let Some(read) = read {
                        assert_eq!(read.body(), &chunk(id));
                        assert_eq!(BlakeHash::hash(read.body()), digest);
                    }
                }
            }
            assert_eq!(held.body(), &first);
            reopened.close().await.unwrap();
        }
    }
}

//! S3 reads for the chunk cache through the S3 transfer manager.

use std::{
    num::NonZeroUsize,
    sync::{Arc, OnceLock, atomic::{AtomicU64, AtomicUsize, Ordering}},
    time::{Duration, Instant},
};

use bytes::Bytes;
use opentelemetry::{KeyValue, global, metrics::{Counter, UpDownCounter}};
use tokio::sync::{Notify, mpsc};
use xlb_s3::{BucketLocation, CasBucket, RequestObserver, RequestRecord, S3Error, TransferMemory};

use crate::{BlakeHash, Error, Result, TransferPriority};

pub use xlb_s3::{Credentials, S3Timeouts};

const HASH_TOKEN: &str = "{blake3}";

fn active_s3_requests() -> &'static UpDownCounter<i64> {
    static ACTIVE: OnceLock<UpDownCounter<i64>> = OnceLock::new();
    ACTIVE.get_or_init(|| global::meter("imgcloud.xlb").i64_up_down_counter("xlb.s3.requests.active")
        .with_description("S3 HTTP requests in flight, including streaming their response bodies").build())
}

fn s3_transfer_bytes() -> &'static Counter<u64> {
    static TRANSFERRED: OnceLock<Counter<u64>> = OnceLock::new();
    TRANSFERRED.get_or_init(|| global::meter("imgcloud.xlb").u64_counter("xlb.transfer.bytes").with_unit("By").build())
}

pub const DEFAULT_KEY_TEMPLATE: &str = "models/blake3/{blake3}";

pub struct OriginConfig {
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub key_template: String,
    pub credentials: Credentials,
    pub timeouts: S3Timeouts,
}

/// The type of one S3 request, without credentials or a signed URL.
#[derive(Clone, Copy, Debug)]
pub enum S3RequestKind {
    ObjectRead,
    ChunkRead,
}

/// One request from transmit through release of its response.
#[derive(Clone, Copy, Debug)]
pub struct S3RequestEvent {
    pub kind: S3RequestKind,
    pub status: Option<u16>,
    pub elapsed: Duration,
}

/// S3 request overlap for one asset class since the origin client started.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct S3RequestStats {
    pub active: usize,
    pub peak: usize,
    pub active_chunks: usize,
    pub peak_chunks: usize,
    pub dropped_records: u64,
}

#[derive(Default)]
struct RequestCounter {
    active: AtomicUsize,
    peak: AtomicUsize,
}

impl RequestCounter {
    fn start(&self) {
        let active = self.active.fetch_add(1, Ordering::Relaxed) + 1;
        if active > self.peak.load(Ordering::Relaxed) {
            self.peak.fetch_max(active, Ordering::Relaxed);
        }
    }
}

#[derive(Default)]
struct RequestCounts {
    all: RequestCounter,
    chunks: RequestCounter,
    events: OnceLock<mpsc::Sender<S3RequestEvent>>,
    dropped_records: AtomicU64,
}

/// Counts the S3 requests of one asset class.
struct OriginRequests {
    counts: Arc<RequestCounts>,
    chunk_prefix: String,
}

impl RequestObserver for OriginRequests {
    // [impl -> dsn~xlb-connection-transfer-metrics~1]
    fn start(&self, path: &str) -> Box<dyn RequestRecord> {
        let kind = if path.contains(&self.chunk_prefix) { S3RequestKind::ChunkRead } else { S3RequestKind::ObjectRead };
        let counts = &self.counts;
        counts.all.start();
        active_s3_requests().add(1, &[]);
        if matches!(kind, S3RequestKind::ChunkRead) {
            counts.chunks.start();
        }
        Box::new(RequestGuard {
            counts: counts.clone(),
            kind,
            started: counts.events.get().map(|_| Instant::now()),
            status: None,
        })
    }
}

struct RequestGuard {
    counts: Arc<RequestCounts>,
    kind: S3RequestKind,
    started: Option<Instant>,
    status: Option<u16>,
}

impl RequestRecord for RequestGuard {
    fn response(&mut self, status: u16) {
        self.status = Some(status);
    }

    fn received(&mut self, bytes: usize) {
        s3_transfer_bytes().add(bytes as u64, &[KeyValue::new("source", "s3"), KeyValue::new("direction", "download")]);
    }
}

impl Drop for RequestGuard {
    fn drop(&mut self) {
        active_s3_requests().add(-1, &[]);
        if matches!(self.kind, S3RequestKind::ChunkRead) {
            self.counts.chunks.active.fetch_sub(1, Ordering::Relaxed);
        }
        self.counts.all.active.fetch_sub(1, Ordering::Relaxed);
        if let (Some(started), Some(events)) = (self.started, self.counts.events.get()) {
            let event = S3RequestEvent { kind: self.kind, status: self.status, elapsed: started.elapsed() };
            if matches!(events.try_send(event), Err(mpsc::error::TrySendError::Full(_))) {
                self.counts.dropped_records.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

pub(crate) struct Origin {
    bucket: CasBucket,
    key_template: String,
    requests: Arc<RequestCounts>,
}

impl Origin {
    pub(crate) fn new(config: OriginConfig, memory: &TransferMemory) -> Result<Self> {
        let (chunk_prefix, _) = config.key_template.split_once(HASH_TOKEN)
            .ok_or_else(|| Error::Config("CAS key template must include {blake3}".into()))?;
        let requests = Arc::new(RequestCounts::default());
        let observer = OriginRequests { counts: requests.clone(), chunk_prefix: chunk_prefix.to_owned() };
        let location = BucketLocation {
            endpoint: config.endpoint, bucket: config.bucket, region: config.region,
            credentials: config.credentials, timeouts: config.timeouts,
        };
        let bucket = CasBucket::new(&location, memory, Some(Arc::new(observer)))
            .map_err(|error| Error::Config(format!("configure S3 origin: {error}")))?;
        Ok(Self { bucket, key_template: config.key_template, requests })
    }

    pub(crate) fn s3_request_stats(&self) -> S3RequestStats {
        let counts = &self.requests;
        S3RequestStats {
            active: counts.all.active.load(Ordering::Relaxed),
            peak: counts.all.peak.load(Ordering::Relaxed),
            active_chunks: counts.chunks.active.load(Ordering::Relaxed),
            peak_chunks: counts.chunks.peak.load(Ordering::Relaxed),
            dropped_records: counts.dropped_records.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn subscribe_s3_requests(&self, capacity: NonZeroUsize) -> Option<mpsc::Receiver<S3RequestEvent>> {
        let (sender, receiver) = mpsc::channel(capacity.get());
        self.requests.events.set(sender).ok().map(|()| receiver)
    }

    /// Read an object of unknown length, stopping as soon as it passes
    /// `limit`. A missing object reads as `None`.
    pub(crate) async fn read_object(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, S3Error> {
        self.bucket.read_bounded(key, limit).await
    }

    /// Read one CAS chunk into a buffer of its indexed length. The S3
    /// transfer manager retries throttled and temporary failures and
    /// re-issues an interrupted body.
    // [impl -> dsn~xlb-swarm-fetch~1]
    // [impl -> dsn~xlb-foyer-cas~1]
    // [impl -> dsn~xlb-s3-transfers~1]
    pub(crate) async fn read_chunk(&self, hash: BlakeHash, length: usize, priority: TransferPriority, promotion: &Notify) -> Result<Bytes, S3Error> {
        let key = self.key_template.replace(HASH_TOKEN, &hash.to_hex());
        self.bucket.read_exact(&key, length, priority.s3_priority(), Some(promotion)).await
    }
}

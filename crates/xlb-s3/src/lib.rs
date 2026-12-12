//! XLB's transfers to and from its S3 CAS bucket.
//!
//! The AWS Transfer Manager for Amazon S3 owns the transport, request
//! concurrency, retries and transfer memory. XLB configures no request or
//! connection count: the transfer manager's controller adapts the number of
//! requests in flight and its buffer pool applies memory backpressure.
// [impl -> dsn~xlb-s3-transfers~1]

mod request_observer;

use std::{num::NonZeroU64, sync::{Arc, OnceLock}, time::Duration};

use aws_s3_transfer::{
    config::{ConcurrencyMode, MemoryConfig, PartSize},
    io::InputStream,
    memory::{BufferPool, BufferPoolBuildError},
    types::ByteSize,
};
use aws_sdk_s3::config::{
    BehaviorVersion, Credentials as SdkCredentials, Region, RequestChecksumCalculation, ResponseChecksumValidation,
};
use aws_smithy_types::{error::display::DisplayErrorContext, timeout::TimeoutConfig};
use bytes::Bytes;
use tokio::sync::Notify;
use xlb_core::chunks::CAS_CHUNK_BYTES;

pub use request_observer::{RequestObserver, RequestRecord};

/// The transfer manager's highest scheduling priority, for a transfer a
/// reader waits for.
pub const DEMAND_PRIORITY: u8 = u8::MAX;
/// The transfer manager's lowest scheduling priority, for a transfer that
/// fetches ahead of reads.
pub const BACKGROUND_PRIORITY: u8 = 1;

/// The timeouts of each S3 request, from deployment settings. A request that
/// misses one fails its attempt, which the transfer manager re-issues.
// [impl -> dsn~xlb-s3-transfers~1]
#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct S3Timeouts {
    pub connect_milliseconds: NonZeroU64,
    /// Bounds each read of a response, so a stalled chunk transfer fails its
    /// attempt.
    pub read_milliseconds: NonZeroU64,
    pub attempt_milliseconds: NonZeroU64,
}

/// The deployed `xlb.s3Timeouts`, for a daemon settings file written before
/// it carried them: the node's OS image is upgraded before its configuration.
impl Default for S3Timeouts {
    fn default() -> Self {
        Self {
            connect_milliseconds: NonZeroU64::new(500).expect("non-zero"),
            read_milliseconds: NonZeroU64::new(5_000).expect("non-zero"),
            attempt_milliseconds: NonZeroU64::new(30_000).expect("non-zero"),
        }
    }
}

impl S3Timeouts {
    fn timeout_config(&self) -> TimeoutConfig {
        TimeoutConfig::builder()
            .connect_timeout(Duration::from_millis(self.connect_milliseconds.get()))
            .read_timeout(Duration::from_millis(self.read_milliseconds.get()))
            .operation_attempt_timeout(Duration::from_millis(self.attempt_milliseconds.get()))
            .build()
    }
}

#[derive(Clone)]
pub struct Credentials {
    pub access_key_id: String,
    pub secret_access_key: String,
}

/// An S3-compatible bucket and the identity that reads and writes it.
#[derive(Clone)]
pub struct BucketLocation {
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub credentials: Credentials,
    pub timeouts: S3Timeouts,
}

impl std::fmt::Debug for BucketLocation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BucketLocation")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("timeouts", &self.timeouts)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum S3Error {
    #[error("S3 transfer of {key}: {detail}")]
    Transfer { key: String, detail: String, not_found: bool },
    #[error("S3 HeadObject of {key}: {detail}")]
    Metadata { key: String, detail: String },
    #[error("S3 object {key} is {actual} bytes, not {expected}")]
    Length { key: String, expected: u64, actual: u64 },
    #[error("S3 object {key} exceeds the {limit}-byte read limit")]
    TooLarge { key: String, limit: usize },
    #[error("S3 transfer configuration: {0}")]
    Config(String),
}

impl S3Error {
    /// A transfer the S3 transfer manager ended with a permanent failure,
    /// led by the S3 error code when the service sent one.
    fn transfer(key: &str, error: &aws_s3_transfer::error::Error) -> Self {
        let context = DisplayErrorContext(error);
        let detail = match error.code() {
            Some(code) => format!("{code}: {context}"),
            None => context.to_string(),
        };
        Self::Transfer { key: key.to_owned(), detail, not_found: error.is_not_found() }
    }

    /// Whether the object does not exist.
    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::Transfer { not_found: true, .. })
    }
}

/// The transfer manager's payload-memory pool, shared by every bucket client
/// a process creates. The transfer manager sizes it from the machine's
/// effective memory.
#[derive(Clone)]
pub struct TransferMemory(BufferPool);

impl TransferMemory {
    pub fn automatic() -> Result<Self, BufferPoolBuildError> {
        BufferPool::builder().build().map(Self)
    }
    pub fn capacity_bytes(&self) -> u64 {
        self.0.metrics().capacity_bytes()
    }

    /// The memory the transfer manager's pool holds ready, in use or kept for
    /// reuse.
    pub fn committed_bytes(&self) -> u64 {
        self.0.metrics().committed_bytes().unwrap_or(0)
    }

    /// How many CAS chunks the pool holds: the number of chunk transfers a
    /// caller keeps in flight.
    pub fn chunk_window(&self) -> usize {
        usize::try_from(self.capacity_bytes() / CAS_CHUNK_BYTES).unwrap_or(usize::MAX).max(1)
    }
}

/// The outcome of a create-only write.
#[derive(Debug)]
pub enum Creation {
    Stored,
    /// The bucket answered that the precondition failed or conflicted with
    /// another conditional write: an object exists, or is being written, at
    /// the key.
    Conflict(S3Error),
}

/// A client for one bucket. Clones share the transfer manager client.
#[derive(Clone)]
pub struct CasBucket(Arc<BucketClients>);

struct BucketClients {
    transfers: aws_s3_transfer::Client,
    metadata_config: aws_sdk_s3::config::Config,
    metadata: OnceLock<aws_sdk_s3::Client>,
    bucket: String,
    memory: TransferMemory,
}

impl CasBucket {
    pub fn new(location: &BucketLocation, memory: &TransferMemory, observer: Option<Arc<dyn RequestObserver>>) -> Result<Self, S3Error> {
        let credentials = SdkCredentials::new(
            &location.credentials.access_key_id, &location.credentials.secret_access_key, None, None, "xlb",
        );
        let mut s3 = aws_sdk_s3::config::Builder::new()
            .behavior_version(BehaviorVersion::latest())
            .endpoint_url(&location.endpoint)
            .region(Region::new(location.region.clone()))
            .credentials_provider(credentials)
            .force_path_style(true)
            // XLB verifies each chunk's BLAKE3 itself.
            .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
            .response_checksum_validation(ResponseChecksumValidation::WhenRequired)
            .timeout_config(location.timeouts.timeout_config());
        if let Some(observer) = observer {
            s3 = s3.interceptor(request_observer::RequestInterceptor::new(observer));
        }
        let config = aws_s3_transfer::Config::builder()
            .s3_config(s3.clone())
            .concurrency(ConcurrencyMode::Auto)
            .memory(MemoryConfig::Explicit(memory.0.clone()))
            // A whole CAS chunk goes in one PutObject, which carries its
            // If-None-Match condition.
            .multipart_threshold(PartSize::Target(ByteSize::new(CAS_CHUNK_BYTES + 1)))
            .build()
            .map_err(|error| S3Error::Config(DisplayErrorContext(&error).to_string()))?;
        Ok(Self(Arc::new(BucketClients {
            transfers: aws_s3_transfer::Client::new(config),
            metadata_config: s3.build(),
            metadata: OnceLock::new(),
            bucket: location.bucket.clone(),
            memory: memory.clone(),
        })))
    }

    /// How many CAS chunk transfers a caller keeps in flight on this bucket:
    /// as many as the shared memory pool holds.
    pub fn chunk_window(&self) -> usize {
        self.0.memory.chunk_window()
    }

    /// Read a whole object of the given length. The transfer runs at
    /// `priority` and rises to [`DEMAND_PRIORITY`] when `promotion` is
    /// notified. The body is copied out of the transfer manager's pool.
    pub async fn read_exact(&self, key: &str, length: usize, priority: u8, promotion: Option<&Notify>) -> Result<Bytes, S3Error> {
        let mut handle = self.0.transfers.download().bucket(&self.0.bucket).key(key).initiate()
            .map_err(|error| S3Error::transfer(key, &error))?;
        handle.scheduling().set_priority(priority);
        let mut promotion = promotion.filter(|_| priority != DEMAND_PRIORITY);
        // Queued requests need no CAS allocation until the first data arrives.
        let mut body = Vec::new();
        loop {
            let next = match promotion {
                // Body::next takes nothing until it returns a chunk, so the
                // promotion branch can drop it.
                Some(signal) => tokio::select! {
                    next = handle.body_mut().next() => Some(next),
                    () = signal.notified() => None,
                },
                None => Some(handle.body_mut().next().await),
            };
            let Some(next) = next else {
                handle.scheduling().set_priority(DEMAND_PRIORITY);
                promotion = None;
                continue;
            };
            match next {
                Some(Ok(chunk)) => {
                    if body.is_empty() {
                        body.reserve_exact(length);
                    }
                    for segment in chunk.data.into_segments() {
                        if body.len() + segment.len() > length {
                            return Err(S3Error::Length { key: key.to_owned(), expected: length as u64, actual: (body.len() + segment.len()) as u64 });
                        }
                        body.extend_from_slice(&segment);
                    }
                }
                Some(Err(_)) | None => break,
            }
        }
        handle.join().await.map_err(|error| S3Error::transfer(key, &error))?;
        if body.len() != length {
            return Err(S3Error::Length { key: key.to_owned(), expected: length as u64, actual: body.len() as u64 });
        }
        Ok(Bytes::from(body))
    }

    /// Read an object of unknown length, stopping as soon as it passes
    /// `limit`. A missing object reads as `None`.
    pub async fn read_bounded(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, S3Error> {
        let mut handle = self.0.transfers.download().bucket(&self.0.bucket).key(key).initiate()
            .map_err(|error| S3Error::transfer(key, &error))?;
        let mut body = Vec::new();
        while let Some(Ok(chunk)) = handle.body_mut().next().await {
            for segment in chunk.data.into_segments() {
                if body.len() + segment.len() > limit {
                    return Err(S3Error::TooLarge { key: key.to_owned(), limit });
                }
                body.extend_from_slice(&segment);
            }
        }
        match handle.join().await {
            Ok(_) => Ok(Some(body)),
            Err(error) if error.is_not_found() => Ok(None),
            Err(error) => Err(S3Error::transfer(key, &error)),
        }
    }

    /// The stored object's length, or `None` when no object exists.
    pub async fn object_length(&self, key: &str) -> Result<Option<u64>, S3Error> {
        let metadata = self.0.metadata.get_or_init(|| aws_sdk_s3::Client::from_conf(self.0.metadata_config.clone()));
        match metadata.head_object().bucket(&self.0.bucket).key(key).send().await {
            Ok(head) => Ok(Some(head.content_length().and_then(|length| u64::try_from(length).ok()).unwrap_or(0))),
            Err(error) if error.as_service_error().is_some_and(|service| service.is_not_found()) => Ok(None),
            Err(error) => Err(S3Error::Metadata { key: key.to_owned(), detail: DisplayErrorContext(&error).to_string() }),
        }
    }

    /// Write an object only if none exists at the key (`If-None-Match: *`).
    pub async fn create(&self, key: &str, bytes: Bytes) -> Result<Creation, S3Error> {
        let upload = self.0.transfers.upload().bucket(&self.0.bucket).key(key).if_none_match("*")
            .body(InputStream::from(bytes)).initiate().map_err(|error| S3Error::transfer(key, &error))?;
        match upload.join().await {
            Ok(_) => Ok(Creation::Stored),
            Err(error) if matches!(error.code(), Some("PreconditionFailed" | "ConditionalRequestConflict")) => {
                Ok(Creation::Conflict(S3Error::transfer(key, &error)))
            }
            Err(error) => Err(S3Error::transfer(key, &error)),
        }
    }

    /// Write an object, replacing any object at the key.
    pub async fn put(&self, key: &str, bytes: Bytes) -> Result<(), S3Error> {
        self.0.transfers.upload().bucket(&self.0.bucket).key(key).body(InputStream::from(bytes)).initiate()
            .map_err(|error| S3Error::transfer(key, &error))?
            .join().await.map(|_| ()).map_err(|error| S3Error::transfer(key, &error))
    }
}

//! The swarm tests' S3 origin: s3s serving its s3s-fs file-system backend,
//! which verifies SigV4 signatures and serves the objects. A layer in front
//! of s3s-fs counts GETs, holds them while paused, and denies them on demand.

use std::{
    path::PathBuf,
    sync::{Arc, atomic::{AtomicBool, AtomicUsize, Ordering}},
    time::Duration,
};

use bytes::Bytes;
use s3s::{S3, S3Error, S3ErrorCode, S3Request, S3Response, S3Result, auth::SimpleAuth, dto::*, service::{S3Service, S3ServiceBuilder}};
use tokio::sync::watch;

use crate::{origin::S3Timeouts, BlakeHash, Credentials, OriginConfig};

const BUCKET: &str = "artifacts";
const REGION: &str = "auto";
const ACCESS_KEY_ID: &str = "test-key-id";
const SECRET_ACCESS_KEY: &str = "test-secret-access-key";
const KEY_TEMPLATE: &str = "models/blake3/{blake3}";

fn credentials() -> Credentials {
    Credentials {
        access_key_id: ACCESS_KEY_ID.into(),
        secret_access_key: SECRET_ACCESS_KEY.into(),
    }
}

/// Longer than any test holds a paused GET, so no request times out.
fn timeouts() -> S3Timeouts {
    let minute = std::num::NonZeroU64::new(60_000).expect("nonzero");
    S3Timeouts { connect_milliseconds: minute, read_milliseconds: minute, attempt_milliseconds: minute }
}

pub fn test_data(len: usize) -> Vec<u8> {
    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

/// What the layer does to GETs, shared with the test.
struct ReadControl {
    paused: watch::Sender<bool>,
    denied: AtomicBool,
    gets: AtomicUsize,
}

/// Counts, holds and denies GETs before s3s-fs serves them.
struct ReadLayer {
    backend: s3s_fs::FileSystem,
    control: Arc<ReadControl>,
}

#[async_trait::async_trait]
impl S3 for ReadLayer {
    async fn get_object(&self, req: S3Request<GetObjectInput>) -> S3Result<S3Response<GetObjectOutput>> {
        self.control.gets.fetch_add(1, Ordering::Relaxed);
        let mut paused = self.control.paused.subscribe();
        let _ = paused.wait_for(|paused| !paused).await;
        if self.control.denied.load(Ordering::Relaxed) {
            return Err(S3Error::with_message(S3ErrorCode::AccessDenied, "reads denied by the test"));
        }
        self.backend.get_object(req).await
    }

    async fn head_object(&self, req: S3Request<HeadObjectInput>) -> S3Result<S3Response<HeadObjectOutput>> {
        self.backend.head_object(req).await
    }

    async fn put_object(&self, req: S3Request<PutObjectInput>) -> S3Result<S3Response<PutObjectOutput>> {
        self.backend.put_object(req).await
    }
}

pub struct OriginServer {
    control: Arc<ReadControl>,
    endpoint: String,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    server: Option<std::thread::JoinHandle<()>>,
    _directory: tempfile::TempDir,
}

impl OriginServer {
    pub async fn start(hash: BlakeHash, body: Vec<u8>) -> Self {
        Self::start_many(vec![(hash, Bytes::from(body))]).await
    }

    /// Stores each body under its CAS key through the S3 API.
    pub async fn start_many(bodies: Vec<(BlakeHash, Bytes)>) -> Self {
        let tests_root = std::env::var_os("TEST_TMPDIR").map(PathBuf::from).unwrap_or_else(std::env::temp_dir);
        let directory = tempfile::Builder::new().prefix("s3s-fs-").tempdir_in(tests_root).unwrap();
        std::fs::create_dir_all(directory.path().join(BUCKET)).unwrap();
        let control = Arc::new(ReadControl {
            paused: watch::Sender::new(false), denied: AtomicBool::new(false), gets: AtomicUsize::new(0),
        });
        let backend = s3s_fs::FileSystem::new(directory.path()).expect("open the s3s-fs root");
        let mut builder = S3ServiceBuilder::new(ReadLayer { backend, control: control.clone() });
        builder.set_auth(SimpleAuth::from_single(ACCESS_KEY_ID, SECRET_ACCESS_KEY));
        let listener = bind_listener().unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (shutdown, stopped) = tokio::sync::oneshot::channel();
        let service = builder.build();
        let server = std::thread::Builder::new().name("s3s-fs".into())
            .spawn(move || serve(listener, service, stopped)).unwrap();
        let origin = Self { control, endpoint, shutdown: Some(shutdown), server: Some(server), _directory: directory };
        origin.store(bodies).await;
        origin
    }

    async fn store(&self, bodies: Vec<(BlakeHash, Bytes)>) {
        let location = xlb_s3::BucketLocation {
            endpoint: self.endpoint.clone(), bucket: BUCKET.into(), region: REGION.into(),
            credentials: credentials(), timeouts: timeouts(),
        };
        let memory = crate::TransferMemory::automatic().expect("size the S3 transfer memory pool");
        let bucket = xlb_s3::CasBucket::new(&location, &memory, None).expect("configure the S3 client");
        for (hash, body) in bodies {
            let key = KEY_TEMPLATE.replace("{blake3}", &hash.to_hex());
            bucket.put(&key, body).await.unwrap_or_else(|error| panic!("store {key}: {error}"));
        }
    }

    pub fn gets(&self) -> usize {
        self.control.gets.load(Ordering::Relaxed)
    }

    pub fn pause(&self, paused: bool) {
        self.control.paused.send_replace(paused);
    }

    /// Answer every later GET with S3's AccessDenied.
    pub fn deny_reads(&self) {
        self.control.denied.store(true, Ordering::Relaxed);
    }

    pub fn config(&self) -> OriginConfig {
        OriginConfig {
            endpoint: self.endpoint.clone(),
            bucket: BUCKET.into(),
            region: REGION.into(),
            key_template: KEY_TEMPLATE.into(),
            credentials: credentials(),
            timeouts: timeouts(),
        }
    }
}

impl Drop for OriginServer {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(server) = self.server.take() {
            let _ = server.join();
        }
    }
}

#[expect(clippy::disallowed_methods, reason = "the listener of the s3s-fs test server")]
fn bind_listener() -> std::io::Result<std::net::TcpListener> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    listener.set_nonblocking(true)?;
    Ok(listener)
}

/// Serves `service` on its own runtime until `stopped` resolves, so the
/// server depends on no test's runtime.
fn serve(listener: std::net::TcpListener, service: S3Service, stopped: tokio::sync::oneshot::Receiver<()>) {
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("the origin's runtime");
    runtime.block_on(async move {
        let listener = tokio::net::TcpListener::from_std(listener).expect("the origin's listener");
        let connections = hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
        let mut stopped = std::pin::pin!(stopped);
        loop {
            let socket = tokio::select! {
                accepted = listener.accept() => match accepted {
                    Ok((socket, _)) => socket,
                    Err(_) => continue,
                },
                _ = &mut stopped => break,
            };
            let connection = connections.serve_connection(hyper_util::rt::TokioIo::new(socket), service.clone()).into_owned();
            tokio::spawn(async move {
                let _ = connection.await;
            });
        }
    });
    runtime.shutdown_timeout(Duration::ZERO);
}

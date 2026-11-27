//! Turn `xlb::FetchReport`s into [`FetchMetric`] rows on two transports
//! (R423-T7): the control socket's broadcast channel, and an optional
//! newline-delimited JSON file.
//!
//! ## Why a file and a channel, and not a vendor client
//!
//! R423-T7 says to route metrics "into envoy-test or whatever the current
//! observability sink is". There is no `envoy-test` in this tree — the name
//! appears nowhere outside that ticket's own annotation, and `envoy` in this
//! codebase means the cloud floating-IP/VPS abstraction, which is not a metrics
//! sink at all. Rather than pick a vendor on the ticket's behalf, this emits to
//! the two sinks that commit us to nothing:
//!
//!   * the broadcast channel `xlb inspect`/`SubscribeEvents` already drains,
//!     for live watching;
//!   * NDJSON appended to `node.metrics_path`, which every collector on earth
//!     can tail, and which survives the collector being chosen later.
//!
//! When a real sink is picked, it consumes one of these two; nothing in `xlb`
//! core has to change, because core only knows about
//! [`xlb::FetchObserver`].
//!
//! Optional file writes use a bounded channel and a dedicated writer so disk
//! I/O never holds up a transfer.

use std::collections::{HashMap, VecDeque};
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::broadcast;
use opentelemetry::{global, KeyValue, metrics::{Counter, Histogram}};
use xlb::{FetchObserver, FetchReport, FetchTier};

use xlb_client::{ClassTotals, FetchMetric, NodeEvent};

/// How many recent fetch rows the node keeps per process, across all classes.
///
/// Bounded on purpose: this is a live-inspection tail, not storage. The
/// durable record is the NDJSON file; anything that needs history reads that.
const RECENT_CAP: usize = 256;

/// How often the transfer rate record is logged.
const RATE_LOG_INTERVAL: Duration = Duration::from_secs(1);

/// Bytes completed fetches moved since the rate log last took them, by source.
#[derive(Default)]
struct TransferCounters {
    s3_bytes: AtomicU64,
    peer_bytes: AtomicU64,
    disk_bytes: AtomicU64,
}

/// The bytes one rate interval moved, by source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TransferTotals {
    s3_bytes: u64,
    peer_bytes: u64,
    disk_bytes: u64,
}

impl TransferCounters {
    /// Adds a fetch's bytes: those it fetched from S3 and from peers, and
    /// those a cache read served from disk.
    fn record(&self, report: &FetchReport) {
        self.s3_bytes.fetch_add(report.origin_bytes, Ordering::Relaxed);
        self.peer_bytes.fetch_add(report.peer_bytes, Ordering::Relaxed);
        if report.tier == Some(FetchTier::Cache) {
            self.disk_bytes.fetch_add(report.bytes_served, Ordering::Relaxed);
        }
    }

    /// The bytes recorded since the last call, which it resets.
    fn take(&self) -> TransferTotals {
        TransferTotals {
            s3_bytes: self.s3_bytes.swap(0, Ordering::Relaxed),
            peer_bytes: self.peer_bytes.swap(0, Ordering::Relaxed),
            disk_bytes: self.disk_bytes.swap(0, Ordering::Relaxed),
        }
    }
}

impl TransferTotals {
    fn is_idle(&self) -> bool {
        self.s3_bytes == 0 && self.peer_bytes == 0 && self.disk_bytes == 0
    }
}

/// `bytes` moved over `elapsed`, per second.
fn bytes_per_second(bytes: u64, elapsed: Duration) -> u64 {
    (bytes as f64 / elapsed.as_secs_f64().max(f64::EPSILON)) as u64
}

/// Everything the emitter needs that a [`FetchReport`] does not carry: who is
/// reporting, and where to put it.
#[derive(Clone)]
pub struct MetricsSink {
    /// Set once the first class has bound its peer endpoint.
    node_id: Arc<Mutex<String>>,
    peer_class: String,
    event_tx: broadcast::Sender<NodeEvent>,
    /// `None` when no `metrics_path` is configured. The writer serializes appends.
    file: Option<std::sync::mpsc::SyncSender<String>>,
    /// R423-T6: in-process tail + cumulative counters, so `ClassStats` can
    /// answer "how many fetches, how many hits, who served them" without a
    /// collector being deployed first. `std::sync::Mutex` rather than tokio's
    /// because [`MetricsSink::emit`] is called from a synchronous
    /// [`FetchObserver`] and must not await; every critical section here is a
    /// push and a couple of adds.
    recent: Arc<Mutex<Recent>>,
    /// The bytes the next transfer rate record reports.
    transfers: Arc<TransferCounters>,
    fetches: Counter<u64>,
    bytes: Counter<u64>,
    duration: Histogram<f64>,
}

#[derive(Default)]
struct Recent {
    /// Oldest at the front. Capped at [`RECENT_CAP`] rows total.
    rows: VecDeque<FetchMetric>,
    /// Cumulative, uncapped, keyed by class name.
    totals: HashMap<String, ClassTotals>,
}

impl MetricsSink {
    /// Open the sink. A `metrics_path` that cannot be opened is an error rather
    /// than a silent downgrade to channel-only: a node told to record metrics
    /// and quietly recording none is the failure this ticket exists to remove.
    pub fn new(
        node_id: String,
        peer_class: String,
        event_tx: broadcast::Sender<NodeEvent>,
        metrics_path: Option<&str>,
    ) -> anyhow::Result<Self> {
        let file = match metrics_path {
            None => None,
            Some(path) => {
                let expanded = crate::config::expand_tilde(path);
                if let Some(parent) = std::path::Path::new(&expanded).parent() {
                    if !parent.as_os_str().is_empty() {
                        std::fs::create_dir_all(parent).map_err(|e| {
                            anyhow::anyhow!(
                                "metrics_path {expanded}: creating {}: {e}",
                                parent.display()
                            )
                        })?;
                    }
                }
                let f = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&expanded)
                    .map_err(|e| anyhow::anyhow!("metrics_path {expanded}: {e}"))?;
                let (sender, receiver) = std::sync::mpsc::sync_channel::<String>(256);
                std::thread::spawn(move || {
                    let mut file = f;
                    while let Ok(line) = receiver.recv() {
                        if let Err(error) = file.write_all(line.as_bytes()) {
                            tracing::warn!(%error, "metrics append failed");
                        }
                    }
                });
                Some(sender)
            }
        };
        Ok(Self {
            node_id: Arc::new(Mutex::new(node_id)),
            peer_class,
            event_tx,
            file,
            recent: Arc::new(Mutex::new(Recent::default())),
            transfers: Arc::default(),
            fetches: global::meter("imgcloud.xlb").u64_counter("xlb.fetches").build(),
            bytes: global::meter("imgcloud.xlb").u64_counter("xlb.fetch.bytes").with_unit("By").build(),
            duration: global::meter("imgcloud.xlb").f64_histogram("xlb.fetch.duration").with_unit("s").build(),
        })
    }

    /// Cumulative counters for `class` since node start. A class that has
    /// served nothing yet reports all zeros — which is a true statement about
    /// it, unlike the hard-coded zeros this replaced.
    /// Name the reporting node. The node ID exists only after a class has
    /// bound its peer endpoint, which is after the sink is handed to it.
    pub fn set_node_id(&self, node_id: String) {
        *self.node_id.lock().unwrap_or_else(|e| e.into_inner()) = node_id;
    }

    pub fn totals_for(&self, class: &str) -> ClassTotals {
        self.with_recent(|r| r.totals.get(class).copied().unwrap_or_default())
    }

    /// The most recent `limit` fetch rows for `class`, oldest first.
    pub fn recent_for(&self, class: &str, limit: usize) -> Vec<FetchMetric> {
        self.with_recent(|r| {
            let matching: Vec<FetchMetric> =
                r.rows.iter().filter(|m| m.class == class).cloned().collect();
            let skip = matching.len().saturating_sub(limit);
            matching[skip..].to_vec()
        })
    }

    /// A poisoned lock must not take the daemon down over telemetry — the
    /// same call this module already makes for the file handle.
    fn with_recent<T>(&self, f: impl FnOnce(&mut Recent) -> T) -> T {
        let mut guard = match self.recent.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        f(&mut guard)
    }

    /// Project a core [`FetchReport`] into the wire row.
    pub fn to_metric(&self, report: &FetchReport) -> FetchMetric {
        FetchMetric {
            timestamp_secs: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0),
            node_id: self.node_id.lock().unwrap_or_else(|e| e.into_inner()).clone(),
            peer_class: self.peer_class.clone(),
            class: report.class.to_string(),
            blake3: report.hash.to_hex(),
            tier_source: report.tier_label().to_string(),
            bytes_served: report.bytes_served,
            peer_bytes: report.peer_bytes,
            origin_bytes: report.origin_bytes,
            peer_id: report.peer_id.clone(),
            duration_ms: report.duration_ms,
        }
    }

    /// Emit one report to both transports.
    // [impl -> dsn~xlb-swarm-fetch~1]
    pub fn emit(&self, report: &FetchReport) {
        let metric = self.to_metric(report);
        let labels = [KeyValue::new("class", metric.class.clone()), KeyValue::new("source", metric.tier_source.clone()), KeyValue::new("failure.kind", report.failure_kind.unwrap_or("none"))];
        self.fetches.add(1, &labels);
        self.bytes.add(metric.bytes_served, &labels);
        self.duration.record(metric.duration_ms as f64 / 1000.0, &labels);
        self.transfers.record(report);

        // R423-T6: record BEFORE the transports. The in-process tail is what
        // `xlb inspect` and the desktop card read, and it is the only one that
        // works with no collector and no subscriber attached.
        self.with_recent(|r| {
            let t = r.totals.entry(metric.class.clone()).or_default();
            t.fetches += 1;
            // `tier_source` is "miss" exactly when no tier served the blob —
            // see FetchReport::tier_label.
            if metric.tier_source != "miss" {
                t.hits += 1;
            }
            t.bytes_served += metric.bytes_served;

            if r.rows.len() == RECENT_CAP {
                r.rows.pop_front();
            }
            r.rows.push_back(metric.clone());
        });

        // A send with no subscribers is an Err and is entirely normal — nobody
        // is watching most of the time. Dropping it is correct; the file sink
        // is the durable one.
        let _ = self.event_tx.send(NodeEvent::FetchMetric(metric.clone()));

        let Some(file) = &self.file else { return };
        let Ok(mut line) = serde_json::to_string(&metric) else {
            tracing::warn!("could not serialise fetch metric");
            return;
        };
        line.push('\n');
        if file.try_send(line).is_err() {
            tracing::warn!("metrics append queue full or closed");
        }
    }

    /// Logs, once a second, the bytes per second fetched from S3, fetched from
    /// peers and read from disk, skipping seconds that moved nothing. Runs
    /// until its task is dropped.
    // [impl -> dsn~xlb-swarm-fetch~1]
    pub async fn log_transfer_rates(&self) {
        let mut interval = tokio::time::interval(RATE_LOG_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        interval.tick().await;
        let mut started = Instant::now();
        loop {
            interval.tick().await;
            let elapsed = started.elapsed();
            started = Instant::now();
            let totals = self.transfers.take();
            if totals.is_idle() {
                continue;
            }
            tracing::info!(s3_bytes_per_second = bytes_per_second(totals.s3_bytes, elapsed),
                peer_bytes_per_second = bytes_per_second(totals.peer_bytes, elapsed),
                disk_bytes_per_second = bytes_per_second(totals.disk_bytes, elapsed), "transfer rates");
        }
    }

    /// The [`FetchObserver`] to hand to `AssetClassConfig::observer`.
    pub fn observer(&self) -> FetchObserver {
        let me = self.clone();
        Arc::new(move |report: &FetchReport| me.emit(report))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use xlb::{BlakeHash, FetchTier};

    fn await_lines(path: &std::path::Path, count: usize) -> String {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let body = std::fs::read_to_string(path).unwrap_or_default();
            if body.lines().count() >= count { return body; }
            assert!(std::time::Instant::now() < deadline, "metrics were not written");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    fn sink(path: Option<&str>) -> (MetricsSink, broadcast::Receiver<NodeEvent>) {
        let (tx, rx) = broadcast::channel(16);
        let s = MetricsSink::new("node-abc".into(), "yah-castle".into(), tx, path).unwrap();
        (s, rx)
    }

    fn report(tier: Option<FetchTier>, peer: Option<&str>, bytes: u64) -> FetchReport {
        FetchReport {
            class: "yah-cli",
            hash: BlakeHash::hash(b"payload"),
            tier,
            peer_id: peer.map(String::from),
            bytes_served: bytes,
            peer_bytes: 0,
            origin_bytes: 0,
            peers: Default::default(),
            duration_ms: 42,
            failure_kind: None,
        }
    }

    #[test]
    fn a_seed_hit_carries_the_whole_r423_t7_tuple() {
        let (s, _rx) = sink(None);
        let m = s.to_metric(&report(Some(FetchTier::Peer), Some("peer-xyz"), 4096));
        assert_eq!(m.class, "yah-cli");
        assert_eq!(m.blake3, BlakeHash::hash(b"payload").to_hex());
        assert_eq!(m.tier_source, "peer");
        assert_eq!(m.bytes_served, 4096);
        assert_eq!(m.peer_id.as_deref(), Some("peer-xyz"));
        assert_eq!(m.duration_ms, 42);
        // …plus the reporting node's own identity + cohort.
        assert_eq!(m.node_id, "node-abc");
        assert_eq!(m.peer_class, "yah-castle");
    }

    #[test]
    fn a_miss_is_emitted_as_a_row_with_tier_miss() {
        // The denominator. A hit rate built only from hits is not a hit rate.
        let (s, _rx) = sink(None);
        let m = s.to_metric(&report(None, None, 0));
        assert_eq!(m.tier_source, "miss");
        assert_eq!(m.bytes_served, 0);
        assert!(m.peer_id.is_none());
    }

    #[test]
    fn a_cdn_hit_reports_no_peer_id() {
        // Attribution must not invent a peer for a tier that has none.
        let (s, _rx) = sink(None);
        let m = s.to_metric(&report(Some(FetchTier::Origin), None, 10));
        assert_eq!(m.tier_source, "origin");
        assert!(m.peer_id.is_none());
    }

    #[test]
    fn emitting_reaches_the_broadcast_channel() {
        let (s, mut rx) = sink(None);
        s.emit(&report(Some(FetchTier::Peer), Some("p"), 7));
        match rx.try_recv().expect("an event") {
            NodeEvent::FetchMetric(m) => {
                assert_eq!(m.tier_source, "peer");
                assert_eq!(m.bytes_served, 7);
            }
            other => panic!("wrong event: {other:?}"),
        }
    }

    #[test]
    fn the_file_sink_appends_one_json_row_per_fetch() {
        let dir = tempfile::tempdir().unwrap();
        // A nested path also proves the parent dir is created.
        let path = dir.path().join("nested/metrics.ndjson");
        let (s, _rx) = sink(Some(path.to_str().unwrap()));

        s.emit(&report(Some(FetchTier::Peer), Some("p1"), 1));
        s.emit(&report(None, None, 0));

        let body = await_lines(&path, 2);
        let lines: Vec<&str> = body.lines().collect();
        assert_eq!(lines.len(), 2, "one row per fetch: {body}");
        let first: FetchMetric = serde_json::from_str(lines[0]).unwrap();
        let second: FetchMetric = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(first.tier_source, "peer");
        assert_eq!(second.tier_source, "miss");
    }

    #[test]
    fn the_file_sink_appends_rather_than_truncating_across_restarts() {
        // A daemon restart must not erase the day's readings — the egress
        // reconciliation this ticket exists for is a cumulative number.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("metrics.ndjson");
        let p = path.to_str().unwrap();

        let (s1, _r1) = sink(Some(p));
        s1.emit(&report(Some(FetchTier::Peer), Some("p"), 1));
        drop(s1);

        let (s2, _r2) = sink(Some(p));
        s2.emit(&report(Some(FetchTier::Origin), None, 2));

        assert_eq!(await_lines(&path, 2).lines().count(), 2);
    }

    #[test]
    fn an_unopenable_metrics_path_fails_loudly() {
        // Told to record and silently recording nothing is the exact shape
        // R423 is trying to remove from this system.
        let dir = tempfile::tempdir().unwrap();
        let blocker = dir.path().join("not-a-dir");
        std::fs::write(&blocker, b"x").unwrap();
        let path = blocker.join("metrics.ndjson");
        let (tx, _rx) = broadcast::channel(4);
        assert!(
            MetricsSink::new("n".into(), "c".into(), tx, path.to_str()).is_err(),
            "a metrics_path under a regular file must not open"
        );
    }

    #[test]
    fn no_metrics_path_means_channel_only_and_no_error() {
        let (s, mut rx) = sink(None);
        s.emit(&report(Some(FetchTier::Cache), None, 3));
        assert!(matches!(rx.try_recv(), Ok(NodeEvent::FetchMetric(_))));
    }

    #[test]
    fn the_ndjson_row_and_the_socket_row_are_the_same_bytes() {
        // Two transports, one meaning. If these ever diverge, a dashboard built
        // on one silently mis-reads the other.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("metrics.ndjson");
        let (s, mut rx) = sink(Some(path.to_str().unwrap()));
        s.emit(&report(Some(FetchTier::Peer), Some("p9"), 128));

        let from_socket = match rx.try_recv().unwrap() {
            NodeEvent::FetchMetric(m) => m,
            other => panic!("wrong event: {other:?}"),
        };
        let from_file: FetchMetric =
            serde_json::from_str(await_lines(&path, 1).trim()).unwrap();
        assert_eq!(from_socket, from_file);
    }

    // ── in-process tail + totals (R423-T6) ─────────────────────────────────

    #[test]
    fn totals_count_fetches_hits_and_bytes_separately() {
        // The hit RATE is the point: counting only hits gives a numerator with
        // no denominator, which is what ClassStats used to report.
        let (s, _rx) = sink(None);
        s.emit(&report(Some(FetchTier::Peer), Some("p1"), 100));
        s.emit(&report(Some(FetchTier::Cache), None, 50));
        s.emit(&report(None, None, 0)); // miss

        let t = s.totals_for("yah-cli");
        assert_eq!(t.fetches, 3);
        assert_eq!(t.hits, 2);
        assert_eq!(t.bytes_served, 150);
    }

    #[test]
    fn totals_are_per_class_and_unknown_classes_read_zero() {
        let (s, _rx) = sink(None);
        s.emit(&report(Some(FetchTier::Origin), None, 7));
        assert_eq!(s.totals_for("yah-cli").fetches, 1);
        // Not "no data" dressed up as activity — a class nobody has fetched
        // from reports zeros, and that is a true statement about it.
        assert_eq!(s.totals_for("whisper-ggml"), Default::default());
    }

    #[test]
    fn the_recent_tail_keeps_the_newest_rows_and_stays_bounded() {
        let (s, _rx) = sink(None);
        for i in 0..(RECENT_CAP + 10) {
            s.emit(&report(Some(FetchTier::Peer), Some("p"), i as u64));
        }
        // Cumulative counters are NOT capped by the tail.
        assert_eq!(s.totals_for("yah-cli").fetches, (RECENT_CAP + 10) as u64);

        let tail = s.recent_for("yah-cli", RECENT_CAP * 2);
        assert_eq!(tail.len(), RECENT_CAP, "the ring is bounded");
        assert_eq!(
            tail.last().unwrap().bytes_served,
            (RECENT_CAP + 9) as u64,
            "newest row is last"
        );
        assert_eq!(
            tail.first().unwrap().bytes_served,
            10,
            "the ten oldest rows were dropped, not the ten newest"
        );
    }

    #[test]
    fn the_recent_tail_filters_by_class_before_limiting() {
        // Limiting first and filtering second would let a busy class starve a
        // quiet one out of its own card.
        let (s, _rx) = sink(None);
        let mut other = report(Some(FetchTier::Peer), Some("p"), 1);
        other.class = "whisper-ggml";
        for _ in 0..50 {
            s.emit(&other);
        }
        s.emit(&report(Some(FetchTier::Peer), Some("p9"), 999));

        let tail = s.recent_for("yah-cli", 20);
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0].bytes_served, 999);
        assert_eq!(tail[0].peer_id.as_deref(), Some("p9"));
    }

    #[test]
    fn a_miss_lands_in_the_tail_too() {
        let (s, _rx) = sink(None);
        s.emit(&report(None, None, 0));
        let tail = s.recent_for("yah-cli", 5);
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0].tier_source, "miss");
        assert!(tail[0].peer_id.is_none());
    }
}

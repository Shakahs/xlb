use std::{convert::Infallible, future::Ready, num::NonZeroUsize, sync::{Arc, atomic::{AtomicUsize, Ordering}}};

use opentelemetry::{KeyValue, global, metrics::UpDownCounter};

use tower::{
    limit::{ConcurrencyLimit, GlobalConcurrencyLimitLayer},
    service_fn,
    util::ServiceFn,
    Layer, ServiceExt,
};

use crate::Error;

/// The daemon-wide limit on outgoing peer requests, shared by its asset
/// classes. The S3 transfer manager owns S3 request concurrency.
#[derive(Clone)]
pub struct RequestLimits {
    peer: GlobalConcurrencyLimitLayer,
    counts: Arc<RequestCounts>,
    metric: UpDownCounter<i64>,
}

#[derive(Default)]
struct RequestCounts {
    peer: AtomicUsize,
    peer_peak: AtomicUsize,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct RequestStats {
    pub peer: usize,
    pub peer_peak: usize,
}

type Admission = fn(()) -> Ready<Result<(), Infallible>>;
type LimitedAdmission = ConcurrencyLimit<ServiceFn<Admission>>;

/// A ready Tower service retains its reservation until it is dropped.
pub(crate) struct RequestSlot {
    _admission: LimitedAdmission,
    counts: Arc<RequestCounts>,
    metric: UpDownCounter<i64>,
}

impl Drop for RequestSlot {
    fn drop(&mut self) {
        self.counts.peer.fetch_sub(1, Ordering::Relaxed);
        self.metric.add(-1, &[KeyValue::new("source", "peer")]);
    }
}

impl RequestLimits {
    pub fn new(peer: NonZeroUsize) -> Result<Self, Error> {
        if peer.get() > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(Error::Config("XLB peer request limit exceeds Tower capacity".into()));
        }
        // [impl -> dsn~xlb-connection-transfer-metrics~1]
        Ok(Self {
            peer: GlobalConcurrencyLimitLayer::new(peer.get()),
            counts: Arc::new(RequestCounts::default()),
            metric: global::meter("imgcloud.xlb").i64_up_down_counter("xlb.requests.active").build(),
        })
    }

    pub(crate) async fn peer(&self) -> RequestSlot {
        let empty: Admission = |()| std::future::ready(Ok(()));
        let admission = self.peer.layer(service_fn(empty)).ready_oneshot().await.expect("infallible admission");
        let current = self.counts.peer.fetch_add(1, Ordering::Relaxed) + 1;
        self.counts.peer_peak.fetch_max(current, Ordering::Relaxed);
        self.metric.add(1, &[KeyValue::new("source", "peer")]);
        RequestSlot { _admission: admission, counts: self.counts.clone(), metric: self.metric.clone() }
    }

    pub fn stats(&self) -> RequestStats {
        RequestStats { peer: self.counts.peer.load(Ordering::Relaxed), peer_peak: self.counts.peer_peak.load(Ordering::Relaxed) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn classes_share_the_peer_request_limit() {
        let limits = RequestLimits::new(NonZeroUsize::new(2).unwrap()).unwrap();
        let other_class = limits.clone();

        let first = limits.peer().await;
        let second = other_class.peer().await;
        let mut third = Box::pin(limits.peer());
        assert!(futures::poll!(&mut third).is_pending());
        assert_eq!((limits.stats().peer, limits.stats().peer_peak), (2, 2));

        drop(first);
        let third = third.await;
        drop((second, third));
        let stats = limits.stats();
        assert_eq!((stats.peer, stats.peer_peak), (0, 2));
    }
}

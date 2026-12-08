//! An interceptor that reports each S3 request attempt from transmit until
//! its response body is released or the attempt ends.

use std::{
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use aws_smithy_runtime_api::{
    box_error::BoxError,
    client::{
        interceptors::{
            Intercept,
            context::{BeforeDeserializationInterceptorContextMut, BeforeTransmitInterceptorContextRef},
        },
        runtime_components::RuntimeComponents,
    },
};
use aws_smithy_types::{
    body::SdkBody,
    config_bag::{ConfigBag, Storable, StoreReplace},
};
use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};

/// Receives each S3 request attempt.
pub trait RequestObserver: Send + Sync + 'static {
    /// A request for `path` (the request URI) is being transmitted.
    fn start(&self, path: &str) -> Box<dyn RequestRecord>;
}

/// One request attempt. Dropping it ends the request: the attempt failed
/// without a response or its response body was released.
pub trait RequestRecord: Send + Sync + 'static {
    fn response(&mut self, status: u16);
    fn received(&mut self, bytes: usize);
}

#[derive(Debug)]
pub(crate) struct RequestInterceptor(Arc<dyn RequestObserver>);

impl std::fmt::Debug for dyn RequestObserver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RequestObserver")
    }
}

impl RequestInterceptor {
    pub(crate) fn new(observer: Arc<dyn RequestObserver>) -> Self {
        Self(observer)
    }
}

/// The current attempt's record, until its response body takes it.
struct PendingRecord(Mutex<Option<Box<dyn RequestRecord>>>);

impl std::fmt::Debug for PendingRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PendingRecord")
    }
}

impl Storable for PendingRecord {
    type Storer = StoreReplace<Self>;
}

impl Intercept for RequestInterceptor {
    fn name(&self) -> &'static str {
        "XlbRequestObserver"
    }

    // Storing the next attempt's record replaces, and so ends, the previous
    // attempt's record if no response took it.
    fn read_before_transmit(
        &self, context: &BeforeTransmitInterceptorContextRef<'_>, _: &RuntimeComponents, cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let record = self.0.start(context.request().uri());
        cfg.interceptor_state().store_put(PendingRecord(Mutex::new(Some(record))));
        Ok(())
    }

    fn modify_before_deserialization(
        &self, context: &mut BeforeDeserializationInterceptorContextMut<'_>, _: &RuntimeComponents, cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let Some(mut record) = cfg.load::<PendingRecord>().and_then(|pending| pending.0.lock().ok()?.take()) else {
            return Ok(());
        };
        let response = context.response_mut();
        record.response(response.status().as_u16());
        let inner = Box::pin(response.take_body());
        *response.body_mut() = SdkBody::from_body_1_x(ObservedBody { inner, record });
        Ok(())
    }
}

/// A response body that reports its payload and ends its request when
/// released.
struct ObservedBody {
    inner: Pin<Box<SdkBody>>,
    record: Box<dyn RequestRecord>,
}

impl Body for ObservedBody {
    type Data = Bytes;
    type Error = aws_smithy_types::body::Error;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let polled = self.inner.as_mut().poll_frame(cx);
        if let Poll::Ready(Some(Ok(frame))) = &polled {
            if let Some(data) = frame.data_ref() {
                self.record.received(data.len());
            }
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

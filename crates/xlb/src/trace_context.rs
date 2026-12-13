//! W3C traceparent on model fetches, without unrelated process baggage.
use std::collections::HashMap;
use opentelemetry::{Context, propagation::TextMapPropagator, trace::TraceContextExt};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt;

/// Apply the remote parent before the new span is entered. Invalid
/// telemetry cannot prevent a model or chunk from being served.
pub fn continue_trace(span: &Span, traceparent: Option<&str>) {
    let Some(parent) = traceparent else { return };
    let headers = HashMap::from([("traceparent".to_owned(), parent.to_owned())]);
    let context = TraceContextPropagator::new().extract_with_context(&Context::new(), &headers);
    if context.span().span_context().is_valid() {
        let _ = span.set_parent(context);
    }
}

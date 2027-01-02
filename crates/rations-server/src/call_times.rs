//! How long the calls of clients take, with their method and status: a service around the gRPC
//! services of [`serve`](crate::serve) that records each call in the histograms of the node.
//!
//! A call is measured from its headers to the end of the reply's body, because the status of a
//! call that did not fail at once is in the trailers. Calls between pods and health probes are
//! left out: they would drown the others.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};
use std::time::Instant;

use futures::future::Either;
use http_body::{Frame, SizeHint};
use opentelemetry::metrics::Histogram;
use opentelemetry::KeyValue;
use tonic::body::Body;
use tonic::codegen::{http, BoxFuture, Bytes, Service};
use tonic::{Code, Status};

use crate::router::FORWARDED;

/// The header, or trailer, with the status of a call.
const STATUS: &str = "grpc-status";

/// The services that clients call, as their paths begin.
const CLIENT_SERVICES: [&str; 3] = [
    "rations.v1.Admin/",
    "rations.v1.Data/",
    "rations.v1.Rations/",
];

/// Every call of these services, sorted. Any other name counts as `_OTHER`, or whoever calls could
/// make as many time series as they like.
const METHODS: [&str; 63] = [
    "rations.v1.Admin/ClusterStatus",
    "rations.v1.Admin/CreateCollection",
    "rations.v1.Admin/DropCollection",
    "rations.v1.Admin/ListCollections",
    "rations.v1.Data/Count",
    "rations.v1.Data/Delete",
    "rations.v1.Data/Exists",
    "rations.v1.Data/Expire",
    "rations.v1.Data/Get",
    "rations.v1.Data/Insert",
    "rations.v1.Data/Persist",
    "rations.v1.Data/Query",
    "rations.v1.Data/RemoveFields",
    "rations.v1.Data/Replace",
    "rations.v1.Data/SetFields",
    "rations.v1.Data/Ttl",
    "rations.v1.Data/WriteBatch",
    "rations.v1.Rations/AddAlias",
    "rations.v1.Rations/Aggregate",
    "rations.v1.Rations/AggregateCursor",
    "rations.v1.Rations/AlterIndex",
    "rations.v1.Rations/Analyze",
    "rations.v1.Rations/CreateIndex",
    "rations.v1.Rations/CursorDelete",
    "rations.v1.Rations/CursorRead",
    "rations.v1.Rations/CursorSweep",
    "rations.v1.Rations/DeleteAlias",
    "rations.v1.Rations/DeleteKeys",
    "rations.v1.Rations/DeleteSynonymGroup",
    "rations.v1.Rations/DropIndex",
    "rations.v1.Rations/ExpireKey",
    "rations.v1.Rations/ExpireKeyAt",
    "rations.v1.Rations/GetIndex",
    "rations.v1.Rations/HashFieldLen",
    "rations.v1.Rations/HashFieldNames",
    "rations.v1.Rations/HashFieldValues",
    "rations.v1.Rations/HashFieldsMatching",
    "rations.v1.Rations/HashGet",
    "rations.v1.Rations/HashGetAll",
    "rations.v1.Rations/HashGetMany",
    "rations.v1.Rations/HashHas",
    "rations.v1.Rations/HashIncrement",
    "rations.v1.Rations/HashIncrementFloat",
    "rations.v1.Rations/HashLen",
    "rations.v1.Rations/HashRandomFields",
    "rations.v1.Rations/HashRemove",
    "rations.v1.Rations/HashSet",
    "rations.v1.Rations/HashSetIfAbsent",
    "rations.v1.Rations/HashSetMany",
    "rations.v1.Rations/KeyExists",
    "rations.v1.Rations/KeyTtl",
    "rations.v1.Rations/ListIndexes",
    "rations.v1.Rations/ListKeys",
    "rations.v1.Rations/PersistKey",
    "rations.v1.Rations/Search",
    "rations.v1.Rations/SetSynonymGroup",
    "rations.v1.Rations/SuggestAdd",
    "rations.v1.Rations/SuggestDelete",
    "rations.v1.Rations/SuggestGet",
    "rations.v1.Rations/SuggestLen",
    "rations.v1.Rations/SynonymGroups",
    "rations.v1.Rations/TagValues",
    "rations.v1.Rations/UpdateAlias",
];

/// Records the calls that go through `S`, in each of the histograms; without one it only passes them
/// on.
#[derive(Clone, Debug)]
pub(crate) struct CallTimes<S> {
    inner: S,
    times: Arc<[Histogram<f64>]>,
}

impl<S> CallTimes<S> {
    pub(crate) fn new(inner: S, times: Arc<[Histogram<f64>]>) -> Self {
        Self { inner, times }
    }

    /// The path of a call that may have to be recorded.
    fn measured<'a>(&self, request: &'a http::Request<Body>) -> Option<&'a str> {
        let wanted = !self.times.is_empty() && !request.headers().contains_key(FORWARDED);
        wanted.then(|| request.uri().path())
    }
}

impl<S> Service<http::Request<Body>> for CallTimes<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>>,
    S::Future: Send + 'static,
    S::Error: 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Either<S::Future, BoxFuture<S::Response, S::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let running = self
            .measured(&request)
            .and_then(|path| Running::start(&self.times, path));
        let reply = self.inner.call(request);
        match running {
            None => Either::Left(reply),
            Some(running) => {
                Either::Right(Box::pin(async move { Ok(running.follow(reply.await?)) }))
            }
        }
    }
}

/// A call that is not over. One that is dropped counts as `CANCELLED`: the client gave it up, or
/// its deadline passed.
#[derive(Debug)]
struct Running {
    times: Arc<[Histogram<f64>]>,
    method: &'static str,
    since: Instant,
    over: bool,
}

impl Running {
    /// `None` if `path` is not of a service that clients call.
    fn start(times: &Arc<[Histogram<f64>]>, path: &str) -> Option<Self> {
        let method = method(path)?;
        Some(Self {
            times: Arc::clone(times),
            method,
            since: Instant::now(),
            over: false,
        })
    }

    /// Records the call when its reply is over: now if the status is in the headers, else at the
    /// end of the body.
    fn follow(mut self, reply: http::Response<Body>) -> http::Response<Body> {
        if let Some(code) = code_in(reply.headers()) {
            self.end(code);
            return reply;
        }
        reply.map(|body| {
            Body::new(Followed {
                body,
                running: self,
            })
        })
    }

    fn end(&mut self, code: Code) {
        if std::mem::replace(&mut self.over, true) {
            return;
        }
        let status = code_name(code);
        let attributes = [
            KeyValue::new("rpc.system.name", "grpc"),
            KeyValue::new("rpc.method", self.method),
            KeyValue::new("rpc.response.status_code", status),
            KeyValue::new("error.type", status),
        ];
        // The last one is for failures only.
        let given = attributes.len() - usize::from(code == Code::Ok);
        let took = self.since.elapsed().as_secs_f64();
        for times in self.times.iter() {
            times.record(took, &attributes[..given]);
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.end(Code::Cancelled);
    }
}

/// The body of a reply, which ends its call.
#[derive(Debug)]
struct Followed {
    body: Body,
    running: Running,
}

impl http_body::Body for Followed {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        let frame = ready!(Pin::new(&mut self.body).poll_frame(cx));
        match &frame {
            Some(Ok(frame)) => {
                if let Some(trailers) = frame.trailers_ref() {
                    self.running.end(code_in(trailers).unwrap_or(Code::Unknown));
                }
            }
            Some(Err(status)) => self.running.end(status.code()),
            // An end without a status.
            None => self.running.end(Code::Unknown),
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

/// The full name of the method that `path` calls, `_OTHER` if its service has no such method;
/// `None` if clients do not call that service.
fn method(path: &str) -> Option<&'static str> {
    let name = path.strip_prefix('/')?;
    if !CLIENT_SERVICES.iter().any(|s| name.starts_with(s)) {
        return None;
    }
    Some(
        METHODS
            .binary_search(&name)
            .map_or("_OTHER", |i| METHODS[i]),
    )
}

/// The status of a reply, if these headers or trailers have it.
pub(crate) fn code_in(headers: &http::HeaderMap) -> Option<Code> {
    headers
        .get(STATUS)
        .map(|value| Code::from_bytes(value.as_bytes()))
}

/// The name of `code` in the gRPC specification.
fn code_name(code: Code) -> &'static str {
    match code {
        Code::Ok => "OK",
        Code::Cancelled => "CANCELLED",
        Code::Unknown => "UNKNOWN",
        Code::InvalidArgument => "INVALID_ARGUMENT",
        Code::DeadlineExceeded => "DEADLINE_EXCEEDED",
        Code::NotFound => "NOT_FOUND",
        Code::AlreadyExists => "ALREADY_EXISTS",
        Code::PermissionDenied => "PERMISSION_DENIED",
        Code::ResourceExhausted => "RESOURCE_EXHAUSTED",
        Code::FailedPrecondition => "FAILED_PRECONDITION",
        Code::Aborted => "ABORTED",
        Code::OutOfRange => "OUT_OF_RANGE",
        Code::Unimplemented => "UNIMPLEMENTED",
        Code::Internal => "INTERNAL",
        Code::Unavailable => "UNAVAILABLE",
        Code::DataLoss => "DATA_LOSS",
        Code::Unauthenticated => "UNAUTHENTICATED",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::future::poll_fn;
    use http_body::Body as _;
    use opentelemetry::metrics::MeterProvider;
    use opentelemetry_sdk::error::OTelSdkResult;
    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
    use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
    use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider, Temporality};
    use std::collections::{BTreeMap, VecDeque};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    /// Keeps how many calls of each status the last export had.
    #[derive(Clone, Default)]
    struct Counts(Arc<Mutex<BTreeMap<String, u64>>>);

    impl PushMetricExporter for Counts {
        async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
            let mut counts = BTreeMap::new();
            for metric in metrics.scope_metrics().flat_map(|scope| scope.metrics()) {
                let AggregatedMetrics::F64(MetricData::Histogram(times)) = metric.data() else {
                    panic!("not a histogram: {metric:?}");
                };
                for point in times.data_points() {
                    let status = point
                        .attributes()
                        .find(|a| a.key.as_str() == "rpc.response.status_code")
                        .unwrap();
                    *counts.entry(status.value.to_string()).or_default() += point.count();
                }
            }
            *self.0.lock().unwrap() = counts;
            Ok(())
        }

        fn force_flush(&self) -> OTelSdkResult {
            Ok(())
        }

        fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
            Ok(())
        }

        fn temporality(&self) -> Temporality {
            Temporality::Cumulative
        }
    }

    /// A body of these frames.
    struct Frames(VecDeque<Frame<Bytes>>);

    impl http_body::Body for Frames {
        type Data = Bytes;
        type Error = Status;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
            Poll::Ready(self.0.pop_front().map(Ok))
        }
    }

    /// The calls recorded for a reply of `frames` that is dropped once `read` of them are read.
    async fn recorded<const N: usize>(
        frames: [Frame<Bytes>; N],
        read: usize,
    ) -> Vec<(String, u64)> {
        let counts = Counts::default();
        let provider = SdkMeterProvider::builder()
            .with_reader(PeriodicReader::builder(counts.clone()).build())
            .build();
        let times = provider.meter("test").f64_histogram("calls").build();
        let times: Arc<[_]> = Arc::new([times]);
        let running = Running::start(&times, "/rations.v1.Data/Get").unwrap();
        let mut body = running
            .follow(http::Response::new(Body::new(Frames(frames.into()))))
            .into_body();
        for _ in 0..read {
            let frame = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await;
            assert!(matches!(frame, Some(Ok(_))));
        }
        drop(body);
        provider.force_flush().unwrap();
        let counts = counts.0.lock().unwrap().clone();
        counts.into_iter().collect()
    }

    #[tokio::test]
    async fn the_status_in_the_trailers_is_recorded_once() {
        let mut trailers = http::HeaderMap::new();
        trailers.insert(STATUS, http::HeaderValue::from_static("8"));
        let frames = [
            Frame::data(Bytes::from_static(b"reply")),
            Frame::trailers(trailers),
        ];
        assert_eq!(
            recorded(frames, 2).await,
            [("RESOURCE_EXHAUSTED".to_owned(), 1)]
        );
    }

    #[tokio::test]
    async fn a_reply_dropped_before_its_trailers_is_cancelled() {
        let frames = [
            Frame::data(Bytes::from_static(b"one")),
            Frame::data(Bytes::from_static(b"two")),
        ];
        assert_eq!(recorded(frames, 1).await, [("CANCELLED".to_owned(), 1)]);
    }

    /// A call added to the proto file without its name here would count as `_OTHER`.
    #[test]
    fn every_call_of_a_client_has_its_name() {
        let proto = include_str!("../../rations-proto/proto/rations/v1/rations.proto");
        let mut service = "";
        let mut names = Vec::new();
        for line in proto.lines() {
            if let Some(rest) = line.strip_prefix("service ") {
                service = rest.trim_end_matches(" {");
            } else if let Some(rest) = line.trim_start().strip_prefix("rpc ") {
                if ["Data", "Admin", "Rations"].contains(&service) {
                    let name = rest.split('(').next().unwrap();
                    names.push(format!("rations.v1.{service}/{name}"));
                }
            }
        }
        names.sort();
        assert_eq!(names, METHODS);
    }

    #[test]
    fn only_the_services_of_clients_are_measured() {
        assert_eq!(method("/rations.v1.Data/Get"), Some("rations.v1.Data/Get"));
        assert_eq!(method("/rations.v1.Data/Nope"), Some("_OTHER"));
        assert_eq!(method("/rations.v1.Internal/Forward"), None);
        assert_eq!(method("/grpc.health.v1.Health/Check"), None);
        assert_eq!(method("/rations.v1.DataX/Get"), None);
    }
}

//! `GET /metrics` for a Prometheus that scrapes the pod, on a port of its own.
//!
//! The port is open from the start, and answers 503 until [`ScrapePort::offer`] gives it a node. The
//! numbers are those of [`Metrics`], written in the text format 0.0.4 under the names that Prometheus
//! gives them when they come by OTLP.

use std::convert::Infallible;
use std::fmt::{Display, Write};
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use opentelemetry::KeyValue;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, Metric, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::metrics::Temporality;
use parking_lot::Mutex;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tonic::codegen::http::{header, Method, Request, Response, StatusCode};

use crate::metrics::{Metrics, MetricsError};
use crate::Node;

/// The longest that a connection lasts. Each has one request, so only a client that sends or reads
/// nothing takes this long.
const CONNECTION_MAX: Duration = Duration::from_secs(10);

/// The most connections at once. They share the open files and the memory of the process with the gRPC
/// port, and a few Prometheus servers need far fewer.
const CONNECTIONS_MAX: usize = 32;

/// How long to wait when no connection can be accepted, as when the process has too many files open.
const ACCEPT_AGAIN: Duration = Duration::from_millis(100);

/// The numbers are read when somebody asks. OpenTelemetry also wants an interval: a day.
const INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);

const TEXT_FORMAT: &str = "text/plain; version=0.0.4; charset=utf-8";

/// The port for Prometheus. It is open for as long as the runtime runs.
///
/// ```
/// # tokio::runtime::Runtime::new()?.block_on(async {
/// use std::sync::Arc;
/// use rations::db::{Config, Database};
/// use rations_server::{scrape::ScrapePort, Node};
///
/// let port = ScrapePort::open("127.0.0.1:0".parse()?).await?;
/// // Until now it answers 503.
/// let node = Arc::new(Node::new(Database::new(Config::default()), "node-0"));
/// port.offer(&node);
/// println!("http://{}/metrics", port.address());
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// # })?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug)]
pub struct ScrapePort {
    address: SocketAddr,
    source: Arc<OnceLock<Source>>,
}

impl ScrapePort {
    /// Opens the port at `address`, or says why it cannot.
    pub async fn open(address: SocketAddr) -> Result<Self, MetricsError> {
        let unusable = |why| {
            MetricsError(format!(
                "--metrics-listen: cannot listen at {address}: {why}"
            ))
        };
        let listener = TcpListener::bind(address).await.map_err(unusable)?;
        let address = listener.local_addr().map_err(unusable)?;
        let source = Arc::new(OnceLock::new());
        tokio::spawn(accept(listener, Arc::clone(&source)));
        Ok(Self { address, source })
    }

    /// Where the port is; with port 0 the one that the system chose.
    #[must_use]
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Answers with the metrics of `node` from now on; only the first node counts. Call it before
    /// [`serve`](crate::serve), or no call is measured.
    pub fn offer(&self, node: &Arc<Node>) {
        self.source.get_or_init(|| Source::new(node));
    }
}

/// Answers every connection in a task of its own, so that none waits for another. One more than
/// [`CONNECTIONS_MAX`] is closed at once: if it waited, silent clients could queue up for minutes.
async fn accept(listener: TcpListener, source: Arc<OnceLock<Source>>) {
    let places = Arc::new(Semaphore::new(CONNECTIONS_MAX));
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            tokio::time::sleep(ACCEPT_AGAIN).await;
            continue;
        };
        let Ok(place) = Arc::clone(&places).try_acquire_owned() else {
            continue;
        };
        let source = Arc::clone(&source);
        tokio::spawn(async move {
            let service = service_fn(|request| answer(request, &source));
            let connection = http1::Builder::new()
                .keep_alive(false)
                .serve_connection(TokioIo::new(stream), service);
            // A client that goes away is no error of ours.
            let _ = tokio::time::timeout(CONNECTION_MAX, connection).await;
            // By now the connection is closed.
            drop(place);
        });
    }
}

async fn answer<B>(
    request: Request<B>,
    source: &OnceLock<Source>,
) -> Result<Response<String>, Infallible> {
    let (status, body) = if request.uri().path() != "/metrics" {
        (
            StatusCode::NOT_FOUND,
            "the metrics are at /metrics\n".into(),
        )
    } else if request.method() != Method::GET {
        (StatusCode::METHOD_NOT_ALLOWED, "only GET\n".into())
    } else {
        match source.get() {
            None => (
                StatusCode::SERVICE_UNAVAILABLE,
                "the server is starting\n".into(),
            ),
            Some(source) => match source.read().await {
                Some(text) => (StatusCode::OK, text),
                None => (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "the metrics cannot be read\n".into(),
                ),
            },
        }
    };
    let mut response = Response::new(body);
    *response.status_mut() = status;
    let headers = response.headers_mut();
    let format = header::HeaderValue::from_static(TEXT_FORMAT);
    headers.insert(header::CONTENT_TYPE, format);
    if status == StatusCode::METHOD_NOT_ALLOWED {
        headers.insert(header::ALLOW, header::HeaderValue::from_static("GET"));
    }
    Ok(response)
}

/// The metrics of a node as text, read when somebody asks.
#[derive(Debug)]
struct Source {
    /// One reads at a time: the text is that of the latest read.
    metrics: Arc<tokio::sync::Mutex<Metrics>>,
    text: Text,
}

impl Source {
    fn new(node: &Arc<Node>) -> Self {
        let text = Text::default();
        let metrics = Metrics::start(node, text.clone(), INTERVAL);
        Self {
            metrics: Arc::new(tokio::sync::Mutex::new(metrics)),
            text,
        }
    }

    /// The numbers of now; `None` if they cannot be read.
    async fn read(&self) -> Option<String> {
        let metrics = Arc::clone(&self.metrics).lock_owned().await;
        let text = self.text.clone();
        // It waits for the thread of the metrics, and goes on if the client does not wait for it.
        let read = tokio::task::spawn_blocking(move || {
            text.0.lock().clear();
            let read = metrics.flush();
            let text = std::mem::take(&mut *text.0.lock());
            (read && !text.is_empty()).then_some(text)
        });
        read.await.ok().flatten()
    }
}

/// An exporter that keeps the latest numbers in the text format.
#[derive(Clone, Debug, Default)]
struct Text(Arc<Mutex<String>>);

impl PushMetricExporter for Text {
    async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
        let mut text = String::new();
        for metric in metrics.scope_metrics().flat_map(|scope| scope.metrics()) {
            write_metric(&mut text, metric);
        }
        *self.0.lock() = text;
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

fn write_metric(text: &mut String, metric: &Metric) {
    match metric.data() {
        AggregatedMetrics::F64(data) => write_data(text, metric, data),
        AggregatedMetrics::U64(data) => write_data(text, metric, data),
        AggregatedMetrics::I64(data) => write_data(text, metric, data),
    }
}

fn write_data<T: Copy + Display>(text: &mut String, metric: &Metric, data: &MetricData<T>) {
    let name = prometheus_name(metric.name(), metric.unit());
    match data {
        MetricData::Gauge(gauge) => {
            write_head(text, &name, metric, "gauge");
            for point in gauge.data_points() {
                write_sample(text, &name, &labels(point.attributes()), point.value());
            }
        }
        MetricData::Sum(sum) => {
            let (name, kind) = match sum.is_monotonic() {
                true => (format!("{name}_total"), "counter"),
                false => (name, "gauge"),
            };
            write_head(text, &name, metric, kind);
            for point in sum.data_points() {
                write_sample(text, &name, &labels(point.attributes()), point.value());
            }
        }
        MetricData::Histogram(histogram) => {
            write_head(text, &name, metric, "histogram");
            let (bucket, sum, count) = (
                format!("{name}_bucket"),
                format!("{name}_sum"),
                format!("{name}_count"),
            );
            for point in histogram.data_points() {
                let labels = labels(point.attributes());
                let upto = |bound: &dyn Display| {
                    let comma = if labels.is_empty() { "" } else { "," };
                    format!("{labels}{comma}le=\"{bound}\"")
                };
                let mut below = 0;
                // The last bucket has no bound: it is `+Inf`.
                for (bound, calls) in point.bounds().zip(point.bucket_counts()) {
                    below += calls;
                    write_sample(text, &bucket, &upto(&bound), below);
                }
                write_sample(text, &bucket, &upto(&"+Inf"), point.count());
                write_sample(text, &sum, &labels, point.sum());
                write_sample(text, &count, &labels, point.count());
            }
        }
        // No instrument of a node makes one, and the format has nothing for it.
        MetricData::ExponentialHistogram(_) => {}
    }
}

fn write_head(text: &mut String, name: &str, metric: &Metric, kind: &str) {
    let help = metric.description();
    let help = help.replace('\\', "\\\\").replace('\n', "\\n");
    // Writing to a `String` does not fail, here and below.
    let _ = writeln!(text, "# HELP {name} {help}\n# TYPE {name} {kind}");
}

fn write_sample(text: &mut String, name: &str, labels: &str, value: impl Display) {
    let _ = match labels {
        "" => writeln!(text, "{name} {value}"),
        _ => writeln!(text, "{name}{{{labels}}} {value}"),
    };
}

/// The name that Prometheus gives a metric that comes by OTLP, without the `_total` of a counter.
fn prometheus_name(name: &str, unit: &str) -> String {
    let unit = match unit {
        "By" => "_bytes",
        "s" => "_seconds",
        // None, or one in braces, which is left out.
        _ => "",
    };
    format!("{}{unit}", name.replace('.', "_"))
}

/// The attributes as labels, without the braces.
fn labels<'a>(attributes: impl Iterator<Item = &'a KeyValue>) -> String {
    let labels = attributes.map(|attribute| {
        let name = attribute.key.as_str().replace('.', "_");
        format!("{name}=\"{}\"", escaped(&attribute.value.to_string()))
    });
    labels.collect::<Vec<_>>().join(",")
}

/// The value of a label as the format wants it between its quotes.
fn escaped(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry::metrics::MeterProvider;
    use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};

    #[test]
    fn quotes_backslashes_and_line_breaks_are_escaped() {
        assert_eq!(escaped("rations-p0-1 é {},="), "rations-p0-1 é {},=");
        assert_eq!(escaped("a\"b"), r#"a\"b"#);
        assert_eq!(escaped("a\nb"), r"a\nb");
        // A backslash before an n is no line break.
        assert_eq!(escaped(r"a\nb"), r"a\\nb");
        assert_eq!(escaped("\\\"\n"), r#"\\\"\n"#);
    }

    #[test]
    fn a_metric_is_written_with_its_type_and_its_buckets() {
        let text = Text::default();
        let provider = SdkMeterProvider::builder()
            .with_reader(PeriodicReader::builder(text.clone()).build())
            .build();
        let meter = provider.meter("test");
        let times = meter
            .f64_histogram("a.time")
            .with_unit("s")
            .with_description("One\\two\nthree")
            .with_boundaries(vec![0.0001, 1.0])
            .build();
        for seconds in [0.5, 0.25, 4.0] {
            times.record(seconds, &[KeyValue::new("a.b", "c\"")]);
        }
        provider.force_flush().unwrap();
        let expected = r#"# HELP a_time_seconds One\\two\nthree
# TYPE a_time_seconds histogram
a_time_seconds_bucket{a_b="c\"",le="0.0001"} 0
a_time_seconds_bucket{a_b="c\"",le="1"} 2
a_time_seconds_bucket{a_b="c\"",le="+Inf"} 3
a_time_seconds_sum{a_b="c\""} 4.75
a_time_seconds_count{a_b="c\""} 3
"#;
        assert_eq!(*text.0.lock(), expected);
    }
}

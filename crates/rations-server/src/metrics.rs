//! The OpenTelemetry metrics of a node: what `ClusterStatus` says about its partition, and how
//! long the calls of clients take.
//!
//! [`Metrics::start`] registers the instruments of a [`Node`] and hands what they read to an
//! exporter. The `rations-server` binary gives it an [`OtlpExporter`], and [`scrape`](crate::scrape) one
//! that writes them as text; tests give one that keeps the numbers. Each exporter has instruments of
//! its own, all from the same lists: OpenTelemetry would otherwise let the reading for one leave numbers
//! behind for the other, which it then sends although they are gone. [`instruments`] lists all of them, as `docs/OPERATIONS.md` does.
//!
//! All but the histogram of the calls are read once per export, from one look at the node, so they
//! cost a call nothing.

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, UNIX_EPOCH};

use opentelemetry::metrics::{Meter, MeterProvider};
use opentelemetry::KeyValue;
use opentelemetry_otlp::{MetricExporter, WithExportConfig};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::metrics::data::ResourceMetrics;
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider, Temporality};
use opentelemetry_sdk::resource::{EnvResourceDetector, TelemetryResourceDetector};
use opentelemetry_sdk::Resource;
use parking_lot::Mutex;
use rations::db::LastSnapshot;
use tonic::codegen::http::Uri;

use crate::memory::Warned;
use crate::pb::split_status::Step;
use crate::{Node, PartitionView};

/// The histogram of the calls: its name, unit and description.
const CALLS: (&str, &str, &str) = (
    "rpc.server.call.duration",
    "s",
    "How long the calls of clients take",
);

/// The bounds of its buckets in seconds. The usual ones begin at 5 ms, and a call takes 0.2 ms.
const CALL_BUCKETS: [f64; 16] = [
    0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5,
    5.0, 10.0,
];

/// What an instrument reads: its numbers, each with an attribute of its own or none. No number:
/// it is unknown, or not for this pod to tell.
type Points<T> = Vec<(T, Option<KeyValue>)>;

/// The kind of an instrument that is read once per export, and how it is read.
#[derive(Clone, Copy)]
enum Read {
    Counter(fn(&Reading) -> Points<u64>),
    UpDownCounter(fn(&Reading) -> Points<i64>),
    Gauge(fn(&Reading) -> Points<f64>),
}

/// An instrument that is read once per export.
struct Observed {
    name: &'static str,
    unit: &'static str,
    description: &'static str,
    read: Read,
}

/// The instruments that are read once per export. Those named `rations.*` also get the partition as
/// an attribute.
const OBSERVED: [Observed; 18] = [
    Observed {
        name: "rations.partition.data.usage",
        unit: "By",
        description: "Live bytes without the write log",
        read: Read::UpDownCounter(|r| match r.view.own.usage.live_bytes {
            0 => Vec::new(),
            _ => one(signed(r.view.own.used())),
        }),
    },
    Observed {
        name: "rations.partition.data.limit",
        unit: "By",
        description: "The data above which a master refuses new data",
        read: Read::UpDownCounter(|r| known(r.view.own_guard_bytes)),
    },
    Observed {
        name: "rations.partition.nearly_full",
        unit: "",
        description: "1 while the partition is nearly full, else 0",
        read: Read::Gauge(|r| r.warned(|warned| warned.nearly_full)),
    },
    Observed {
        name: "rations.partition.cleaning",
        unit: "",
        description: "1 while the partition has memory to free, else 0",
        read: Read::Gauge(|r| r.warned(|warned| warned.cleaning)),
    },
    Observed {
        name: "rations.log.usage",
        unit: "By",
        description: "Memory of the write log",
        read: Read::UpDownCounter(|r| one(signed(r.view.own.log_bytes))),
    },
    Observed {
        name: "process.memory.usage",
        unit: "By",
        description: "Resident memory of the process",
        read: Read::UpDownCounter(|r| known(r.view.own.usage.process_bytes)),
    },
    Observed {
        name: "rations.memory.limit",
        unit: "By",
        description: "The most memory that the process may use",
        read: Read::UpDownCounter(|r| known(r.view.own.usage.limit_bytes)),
    },
    Observed {
        name: "rations.write.refusals",
        unit: "{call}",
        description: "Calls refused because the partition is nearly full",
        read: Read::Counter(|r| one(r.refusals)),
    },
    Observed {
        name: "rations.snapshot.last.timestamp",
        unit: "s",
        description: "When the last local snapshot was written, since the Unix epoch",
        read: Read::Gauge(|r| {
            let written = r.snapshots.as_ref().and_then(|s| s.last.written);
            let since = written.and_then(|at| at.duration_since(UNIX_EPOCH).ok());
            since.map_or_else(Vec::new, |since| one(since.as_secs_f64()))
        }),
    },
    Observed {
        name: "rations.snapshot.failures",
        unit: "{snapshot}",
        description: "Local snapshots that failed",
        read: Read::Counter(|r| {
            let snapshots = r.snapshots.as_ref();
            snapshots.map_or_else(Vec::new, |s| one(s.failures))
        }),
    },
    Observed {
        name: "rations.partition.leader",
        unit: "",
        description: "1 on the pod that leads the partition, else 0",
        read: Read::Gauge(|r| one(flag(r.view.leads))),
    },
    Observed {
        name: "rations.partition.generation",
        unit: "",
        description: "The generation of the partition",
        // Exact up to 2^53 failovers.
        read: Read::Gauge(|r| r.led(|view| one(view.generation as f64))),
    },
    Observed {
        name: "rations.replication.lag",
        unit: "s",
        description: "How long the master has had writes that the replica has not applied",
        read: Read::Gauge(|r| {
            r.led(|view| {
                let lag = |replica: &crate::pb::ReplicaStatus| {
                    let name = KeyValue::new("rations.replica", replica.node.clone());
                    let lag = Duration::from_millis(replica.lag_ms);
                    (lag.as_secs_f64(), Some(name))
                };
                view.replicas.iter().map(lag).collect()
            })
        }),
    },
    Observed {
        name: "rations.replication.in_sync",
        unit: "{replica}",
        description: "Replicas in sync",
        read: Read::UpDownCounter(|r| {
            r.led(|view| {
                let in_sync = view.replicas.iter().filter(|replica| replica.in_sync);
                one(signed(in_sync.count() as u64))
            })
        }),
    },
    Observed {
        name: "rations.partition.slots",
        unit: "{slot}",
        description: "Slots that the partition holds",
        read: Read::UpDownCounter(|r| r.led(|view| one(i64::from(view.slots)))),
    },
    Observed {
        name: "rations.split.active",
        unit: "",
        description: "1 while the partition gives slots to a new one",
        read: Read::Gauge(|r| {
            r.led(|view| {
                let step = match view.split.map(|split| split.step()) {
                    Some(Step::Copying) => "copying",
                    Some(Step::Switching) => "switching",
                    Some(Step::Cleaning) => "cleaning",
                    Some(Step::Unspecified) | None => return Vec::new(),
                };
                vec![(1.0, Some(KeyValue::new("rations.split.step", step)))]
            })
        }),
    },
    Observed {
        name: "rations.s3.upload.errors",
        unit: "{error}",
        description: "Uploads to S3 that failed",
        read: Read::Counter(|r| {
            r.led(|_| {
                r.uploads
                    .map_or_else(Vec::new, |uploads| one(uploads.errors))
            })
        }),
    },
    Observed {
        name: "rations.s3.upload.lag",
        unit: "{entry}",
        description: "Log entries that are not in S3 yet",
        read: Read::UpDownCounter(|r| {
            r.led(|view| {
                r.uploads.map_or_else(Vec::new, |uploads| {
                    one(signed(view.master_lsn.saturating_sub(uploads.stored_lsn)))
                })
            })
        }),
    },
];

fn flag(value: bool) -> f64 {
    f64::from(u8::from(value))
}

fn one<T>(value: T) -> Points<T> {
    vec![(value, None)]
}

/// `bytes`, unless they are 0: unknown.
fn known(bytes: u64) -> Points<i64> {
    match bytes {
        0 => Vec::new(),
        _ => one(signed(bytes)),
    }
}

fn signed(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

/// What the S3 sink of a node has done.
#[derive(Clone, Copy)]
struct Uploads {
    errors: u64,
    stored_lsn: u64,
}

/// The local snapshots of a node.
struct Snapshots {
    last: LastSnapshot,
    failures: u64,
}

/// One look at a node.
struct Reading {
    view: PartitionView,
    refusals: u64,
    /// `None` without a snapshot directory.
    snapshots: Option<Snapshots>,
    /// `None` without a bucket.
    uploads: Option<Uploads>,
    /// What the last look at the memory of the master found.
    warned: Option<Warned>,
}

impl Reading {
    fn of(node: &Node) -> Self {
        // Before the view: entries written in between must not make the lag negative.
        let uploads = node.sink.is_on().then(|| Uploads {
            errors: node.upload_errors(),
            stored_lsn: node.last_uploaded_lsn(),
        });
        Self {
            view: node.quick_partition_view(),
            refusals: node.refusals.load(Ordering::Relaxed),
            snapshots: node.db.last_snapshot().map(|last| Snapshots {
                last,
                failures: node.snapshot_failures.count(),
            }),
            uploads,
            warned: node.warned(),
        }
    }

    /// What `read` finds if the node leads its partition: only the master may tell it.
    fn led<T>(&self, read: impl FnOnce(&PartitionView) -> Points<T>) -> Points<T> {
        if self.view.leads {
            read(&self.view)
        } else {
            Vec::new()
        }
    }

    /// What `read` says of the last look at the memory, if the node still leads as it did then and
    /// serves.
    fn warned(&self, read: impl FnOnce(&Warned) -> bool) -> Points<f64> {
        self.led(|view| {
            let warned = self.warned.as_ref();
            let warned = warned.filter(|w| w.term == view.term && !view.restoring);
            warned.map_or_else(Vec::new, |warned| one(flag(read(warned))))
        })
    }
}

/// Gives all instruments of one export the same reading.
struct Readings {
    /// Weak, because the exporter's thread holds the instruments.
    node: Weak<Node>,
    /// The latest reading, and which instruments have used it, a bit for each.
    last: Mutex<Option<(Arc<Reading>, u32)>>,
}

impl Readings {
    /// The reading for the instrument at `place` in [`OBSERVED`]: a new one when it has used the
    /// latest one, because an export asks each instrument once. `None` when the node is gone.
    fn next(&self, place: usize) -> Option<Arc<Reading>> {
        let mut last = self.last.lock();
        let bit = 1 << place;
        let (reading, used) = match last.take() {
            Some((reading, used)) if used & bit == 0 => (reading, used),
            _ => (Arc::new(Reading::of(&*self.node.upgrade()?)), 0),
        };
        *last = Some((Arc::clone(&reading), used | bit));
        Some(reading)
    }
}

/// Registers the instruments of `node`, whoever reads them. [`crate::serve`] asks once at its start
/// which histograms of the calls the node has.
fn register(meter: &Meter, node: &Arc<Node>) {
    let readings = Arc::new(Readings {
        node: Arc::downgrade(node),
        last: Mutex::new(None),
    });
    let partition = i64::from(node.partition());
    for (place, observed) in OBSERVED.iter().enumerate() {
        let common: Vec<KeyValue> = observed
            .name
            .starts_with("rations.")
            .then(|| KeyValue::new("rations.partition", partition))
            .into_iter()
            .collect();
        let readings = Arc::clone(&readings);
        // The instruments live in the meter; what `build` gives back only stands for them.
        macro_rules! observe {
            ($instrument:ident, $read:expr) => {{
                let read = $read;
                meter
                    .$instrument(observed.name)
                    .with_unit(observed.unit)
                    .with_description(observed.description)
                    .with_callback(move |observer| {
                        let Some(reading) = readings.next(place) else {
                            return;
                        };
                        for (value, own) in read(&reading) {
                            let mut attributes = common.clone();
                            attributes.extend(own);
                            observer.observe(value, &attributes);
                        }
                    })
                    .build();
            }};
        }
        match observed.read {
            Read::Counter(read) => observe!(u64_observable_counter, read),
            Read::UpDownCounter(read) => observe!(i64_observable_up_down_counter, read),
            Read::Gauge(read) => observe!(f64_observable_gauge, read),
        }
    }
    let (name, unit, description) = CALLS;
    let calls = meter
        .f64_histogram(name)
        .with_unit(unit)
        .with_description(description)
        .with_boundaries(CALL_BUCKETS.to_vec())
        .build();
    node.call_times.lock().push(calls);
}

/// An instrument of a node, for the test that compares them with the guide.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Instrument {
    /// Its name in OpenTelemetry.
    pub name: &'static str,
    /// `counter`, `up-down counter`, `gauge` or `histogram`.
    pub kind: &'static str,
    /// Its unit, empty if it has none.
    pub unit: &'static str,
}

/// Every instrument of a node.
///
/// ```
/// let names: Vec<&str> = rations_server::metrics::instruments().iter().map(|i| i.name).collect();
/// assert!(names.contains(&"rations.partition.data.usage"));
/// ```
#[must_use]
pub fn instruments() -> Vec<Instrument> {
    let (name, unit, _) = CALLS;
    let calls = Instrument {
        name,
        kind: "histogram",
        unit,
    };
    let observed = OBSERVED.iter().map(|observed| Instrument {
        name: observed.name,
        kind: match observed.read {
            Read::Counter(_) => "counter",
            Read::UpDownCounter(_) => "up-down counter",
            Read::Gauge(_) => "gauge",
        },
        unit: observed.unit,
    });
    observed.chain([calls]).collect()
}

/// The metrics of a node on their way to an exporter.
#[derive(Debug)]
pub struct Metrics {
    provider: SdkMeterProvider,
}

impl Metrics {
    /// Registers the instruments of `node` and gives `exporter` their numbers every `interval`, on
    /// a thread of its own. Call it before [`serve`](crate::serve), or no call is measured.
    pub fn start(node: &Arc<Node>, exporter: impl PushMetricExporter, interval: Duration) -> Self {
        let reader = PeriodicReader::builder(exporter)
            .with_interval(interval)
            .build();
        let provider = SdkMeterProvider::builder()
            .with_resource(resource(node.name()))
            .with_reader(reader)
            .build();
        register(&provider.meter("rations-server"), node);
        Self { provider }
    }

    /// Exports the numbers now and waits for it; `false` if that failed.
    pub fn flush(&self) -> bool {
        self.provider.force_flush().is_ok()
    }

    /// Exports the last numbers and ends, but waits for that for at most `longest`: then a thread
    /// that still tries is left behind.
    pub async fn stop(self, longest: Duration) {
        let (done, stopped) = tokio::sync::oneshot::channel();
        // Not a blocking task of the runtime, which would wait for it at its end.
        let thread = std::thread::Builder::new()
            .name("metrics-stop".to_owned())
            .spawn(move || {
                let _ = self.provider.shutdown();
                let _ = done.send(());
            });
        if thread.is_ok() {
            let _ = tokio::time::timeout(longest, stopped).await;
        }
    }
}

/// Who sends the metrics. What the variables of OpenTelemetry say wins.
fn resource(node: &str) -> Resource {
    let resource = Resource::builder_empty()
        .with_detector(Box::new(TelemetryResourceDetector))
        .with_attributes([
            KeyValue::new("service.name", "rations-server"),
            KeyValue::new("service.version", env!("CARGO_PKG_VERSION")),
            KeyValue::new("service.instance.id", node.to_owned()),
        ])
        .with_detector(Box::new(EnvResourceDetector::new()));
    match std::env::var("OTEL_SERVICE_NAME") {
        Ok(name) if !name.is_empty() => resource.with_service_name(name),
        _ => resource,
    }
    .build()
}

/// Why metrics cannot be sent or offered.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MetricsError(pub String);

impl fmt::Display for MetricsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for MetricsError {}

/// Sends metrics to a collector by OTLP over HTTP. It says on stderr when that begins to fail, and
/// when it works again: OpenTelemetry says it only through `tracing`, which the server does not use.
#[derive(Debug)]
pub struct OtlpExporter {
    inner: MetricExporter,
    /// The endpoint as it may be shown in a log.
    endpoint: String,
    failing: AtomicBool,
}

impl OtlpExporter {
    /// Sends to `endpoint`, a full URL. It fails if that is not one of `http` or `https`; whether
    /// anybody answers there shows only later.
    ///
    /// ```
    /// use rations_server::metrics::OtlpExporter;
    ///
    /// assert!(OtlpExporter::new("http://otel-collector:4318/v1/metrics").is_ok());
    /// assert!(OtlpExporter::new("otel-collector:4318").is_err());
    /// ```
    pub fn new(endpoint: &str) -> Result<Self, MetricsError> {
        let unusable = |why: &dyn fmt::Display| {
            MetricsError(format!(
                "--metrics-otlp-endpoint must be a full URL such as \
                 http://otel-collector:4318/v1/metrics: {why}"
            ))
        };
        let uri: Uri = endpoint.parse().map_err(|e| unusable(&e))?;
        let (Some(scheme @ ("http" | "https")), Some(host)) = (uri.scheme_str(), uri.host()) else {
            return Err(unusable(
                &"it does not begin with http:// or https:// and a host",
            ));
        };
        // Without a user, a password or a query: they may be secret.
        let port = uri.port().map(|p| format!(":{p}")).unwrap_or_default();
        let shown = format!("{scheme}://{host}{port}{}", uri.path());
        let inner = MetricExporter::builder()
            .with_http()
            .with_endpoint(endpoint)
            .build()
            .map_err(|e| MetricsError(format!("metrics cannot be sent to {shown}: {e}")))?;
        Ok(Self {
            inner,
            endpoint: shown,
            failing: AtomicBool::new(false),
        })
    }
}

impl PushMetricExporter for OtlpExporter {
    async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
        let result = self.inner.export(metrics).await;
        let failed_before = self.failing.swap(result.is_err(), Ordering::Relaxed);
        match &result {
            Err(why) if !failed_before => eprintln!(
                "rations-server: metrics do not reach {}: {why}; it goes on trying and says when \
                 they do",
                self.endpoint
            ),
            Ok(()) if failed_before => {
                eprintln!("rations-server: metrics reach {} again", self.endpoint);
            }
            _ => {}
        }
        result
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.inner.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.inner.shutdown_with_timeout(timeout)
    }

    fn temporality(&self) -> Temporality {
        self.inner.temporality()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rations::db::{Config, Database};

    #[test]
    fn an_export_reads_the_node_once() {
        let node = Arc::new(Node::new(Database::new(Config::default()), "n"));
        let readings = Readings {
            node: Arc::downgrade(&node),
            last: Mutex::new(None),
        };
        let export = || -> Vec<Arc<Reading>> {
            (0..OBSERVED.len())
                .map(|place| readings.next(place).unwrap())
                .collect()
        };
        let (first, second) = (export(), export());
        assert!(first.iter().all(|r| Arc::ptr_eq(r, &first[0])));
        assert!(second.iter().all(|r| Arc::ptr_eq(r, &second[0])));
        assert!(!Arc::ptr_eq(&first[0], &second[0]));
        drop((first, second, node));
        assert!(readings.next(0).is_none());
    }

    #[test]
    fn an_endpoint_that_cannot_be_used_is_refused_and_no_secret_is_shown() {
        for bad in [
            "collector:4318",
            "/v1/metrics",
            "ftp://c/v1/metrics",
            "http://",
            "a b",
        ] {
            let why = OtlpExporter::new(bad).unwrap_err().to_string();
            assert!(why.contains("--metrics-otlp-endpoint must be"), "{why}");
        }
        let exporter = OtlpExporter::new("http://me:secret@c:4318/v1/metrics?key=k").unwrap();
        assert_eq!(exporter.endpoint, "http://c:4318/v1/metrics");
    }
}

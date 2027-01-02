//! Server configuration from command-line flags and environment variables.

use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;
use rations::db::Config;

use crate::memory::memory_limit;
use crate::metrics::{MetricsError, OtlpExporter};
use crate::slots::{parse_pods, SlotTable};
use crate::{
    AckConfig, AckLevel, ElectionConfig, ElectionError, RouterConfig, RouterError, SinkConfig,
    SinkError,
};

/// What a node started with `--s3-bucket` logs at startup.
pub const S3_DEPRECATION_WARNING: &str = "rations-server: warning: the S3 sink (--s3-bucket and \
     the other --s3-* flags) is deprecated and will be removed; use replicas and local snapshots \
     (--snapshot-dir) instead, see docs/OPERATIONS.md";
/// Settings of the `rations-server` binary. Every flag can also be set with the
/// environment variable named in its help; a flag wins over its variable.
#[derive(Clone, Debug, Parser)]
#[command(
    name = "rations-server",
    version,
    about = "rations gRPC server (master or replica)"
)]
pub struct ServerConfig {
    /// Address to listen on for gRPC.
    #[arg(long, env = "RATIONS_LISTEN", default_value = "0.0.0.0:50051")]
    pub listen: SocketAddr,

    /// Name this node reports in `ClusterStatus`.
    #[arg(long, env = "RATIONS_NODE_NAME", default_value = "node-0")]
    pub node_name: String,

    /// Shards per collection; the library default (twice the CPUs) if not set.
    #[arg(long, env = "RATIONS_SHARDS")]
    pub shards: Option<NonZeroUsize>,

    /// The most distinct field names the database holds.
    #[arg(long, env = "RATIONS_MAX_FIELD_NAMES")]
    pub max_field_names: Option<usize>,

    /// Directory for snapshots; without it the database is purely in memory.
    #[arg(long, env = "RATIONS_SNAPSHOT_DIR")]
    pub snapshot_dir: Option<PathBuf>,

    /// Seconds between background snapshots; 0 turns the timer off. Only used with
    /// `--snapshot-dir`.
    #[arg(long, env = "RATIONS_SNAPSHOT_INTERVAL_SECS", default_value_t = 300)]
    pub snapshot_interval_secs: u64,

    /// Directory with the dictionaries of the analyzers `japanese` (the folder `lindera-ipadic`) and
    /// `korean` (`lindera-ko-dic`); without it both are refused.
    #[arg(long, env = "RATIONS_DICTIONARY_DIR")]
    pub dictionary_dir: Option<PathBuf>,

    /// Milliseconds between expiry sweeps.
    #[arg(long, env = "RATIONS_EXPIRY_TICK_MS", default_value_t = 100)]
    pub expiry_tick_ms: u64,

    /// Run as a replica of the master at this address (`host:port`): follow its write
    /// log and reject writes. Without it the node is a master (or, with `--election`,
    /// whatever the lease says).
    #[arg(long, env = "RATIONS_REPLICA_OF", conflicts_with = "election")]
    pub replica_of: Option<String>,

    /// How the node learns its role: `none` (master unless `--replica-of`) or `kubernetes`
    ///.
    #[arg(long, env = "RATIONS_ELECTION", value_enum, default_value = "none")]
    pub election: ElectionMode,

    /// Name of the `Lease` object of this partition (`<release>-p<n>-leader`).
    #[arg(long, env = "RATIONS_LEASE_NAME", default_value = "rations-p0-leader")]
    pub lease_name: String,

    /// Namespace of the `Lease` and of the slot table; the pod's own namespace if not set.
    #[arg(long, env = "RATIONS_LEASE_NAMESPACE")]
    pub lease_namespace: Option<String>,

    /// Milliseconds a lease lasts after its last renewal: a master that cannot renew in
    /// that time stops writing and a replica takes over.
    #[arg(long, env = "RATIONS_LEASE_DURATION_MS", default_value_t = 2_000)]
    pub lease_duration_ms: u64,

    /// Milliseconds between lease renewals (and between a replica's looks at the lease, which it
    /// also looks at when it runs out).
    #[arg(long, env = "RATIONS_LEASE_RENEW_MS", default_value_t = 500)]
    pub lease_renew_ms: u64,

    /// Deprecated with the S3 sink. Milliseconds a partition may have no master that any pod may take (the master died
    /// while no replica was in sync) before a pod that holds data restores the partition
    /// from S3 and discards its own data. Needs `--s3-bucket`; never below the lease duration.
    #[arg(long, env = "RATIONS_ORPHAN_RESTORE_MS", default_value_t = 60_000)]
    pub orphan_restore_ms: u64,

    /// Deprecated with the S3 sink. S3 bucket to ship log segments and snapshots to; without it nothing is
    /// uploaded. Credentials come from the usual `AWS_*` environment variables or the
    /// pod's IAM role.
    #[arg(long, env = "RATIONS_S3_BUCKET")]
    pub s3_bucket: Option<String>,

    /// Deprecated with the S3 sink. Path prefix inside the bucket.
    #[arg(long, env = "RATIONS_S3_PREFIX", default_value = "")]
    pub s3_prefix: String,

    /// Deprecated with the S3 sink. AWS region of the bucket.
    #[arg(long, env = "RATIONS_S3_REGION")]
    pub s3_region: Option<String>,

    /// Deprecated with the S3 sink. Endpoint of an S3-compatible store such as MinIO (`http://host:9000`).
    #[arg(long, env = "RATIONS_S3_ENDPOINT")]
    pub s3_endpoint: Option<String>,

    /// Deprecated with the S3 sink. The cluster's name, the second path level in the bucket.
    #[arg(long, env = "RATIONS_CLUSTER_NAME", default_value = "rations")]
    pub cluster_name: String,

    /// The partition this node serves (`p<n>` in the bucket; its place in
    /// `--partition-peers`).
    #[arg(long, env = "RATIONS_PARTITION", default_value_t = 0)]
    pub partition: u32,

    /// The number of partitions, `P` (at most 5040): at first a key belongs to
    /// partition `(crc32(key) mod 5040) mod P`. Only used with `--partition-peers` and
    /// `--layout-peers`.
    #[arg(long, env = "RATIONS_PARTITIONS", default_value_t = 1)]
    pub partitions: u32,

    /// How this pod reaches the pods of every partition, to route requests: the addresses
    /// of the pods of partition 0, then `;`, then those of partition 1, and so on (pods
    /// separated by `,`, each `host:port`; in a cluster the pods' names under the
    /// partitions' headless Services). There must be `--partitions` groups. Without it the
    /// node answers only for its own database.
    #[arg(long, env = "RATIONS_PARTITION_PEERS")]
    pub partition_peers: Option<String>,

    /// Name of the `ConfigMap` with the cluster's slot table (`<release>-slots`): the partitions,
    /// the addresses of their pods and which partition holds each slot. The pod reads it before
    /// it serves and follows its changes. Needs `--layout-peers`; replaces `--partition-peers`.
    #[arg(
        long,
        env = "RATIONS_SLOT_TABLE_NAME",
        requires = "layout_peers",
        conflicts_with = "partition_peers"
    )]
    pub slot_table_name: Option<String>,

    /// The pods of every partition, written as for `--partition-peers`, for the slot table: the
    /// first one is made of it, and a starting pod writes the addresses that changed into it.
    #[arg(long, env = "RATIONS_LAYOUT_PEERS", requires = "slot_table_name")]
    pub layout_peers: Option<String>,

    /// The pods of the first partitions, those of the Helm chart, written as for `--layout-peers`: for
    /// these they count, not what `--layout-peers` says. For a pod of a partition that the
    /// controller added: its `--layout-peers` is not kept up to date while no controller runs.
    #[arg(long, env = "RATIONS_CHART_PEERS", requires = "layout_peers")]
    pub chart_peers: Option<String>,

    /// The longest, in milliseconds, that writes wait while their keys are handed over to a new
    /// partition. If it does not have everything by then, they go on where they were and the
    /// hand-over is tried again later.
    #[arg(
        long,
        env = "RATIONS_HANDOVER_PAUSE_MAX_MS",
        default_value_t = 2_000,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub handover_pause_max_ms: u64,

    /// Milliseconds a forwarded request waits before the pods of a partition are tried a
    /// second time, when none took it (a master that just failed over).
    #[arg(long, env = "RATIONS_FORWARD_RETRY_MS", default_value_t = 300)]
    pub forward_retry_ms: u64,

    /// Deprecated with the S3 sink. Milliseconds a log entry may wait before it is uploaded in a segment.
    #[arg(long, env = "RATIONS_SEGMENT_INTERVAL_MS", default_value_t = 1_000)]
    pub segment_interval_ms: u64,

    /// Deprecated with the S3 sink. Upload a segment as soon as this many bytes of entries wait.
    #[arg(long, env = "RATIONS_SEGMENT_BYTES", default_value_t = 8 << 20)]
    pub segment_bytes: usize,

    /// Deprecated with the S3 sink. Seconds between snapshots uploaded to S3.
    #[arg(long, env = "RATIONS_S3_SNAPSHOT_INTERVAL_SECS", default_value_t = 300)]
    pub s3_snapshot_interval_secs: u64,

    /// Deprecated with the S3 sink. How many snapshots stay in S3 (at least 1); older objects are deleted.
    #[arg(long, env = "RATIONS_SNAPSHOTS_KEPT", default_value_t = 3)]
    pub snapshots_kept: usize,

    /// The `host:port` other pods reach this pod on (replicas follow the master at it);
    /// `<node-name>:<port of --listen>` if not set.
    #[arg(long, env = "RATIONS_ADVERTISE_ADDR")]
    pub advertise_addr: Option<String>,

    /// Bytes of memory the recent write log may take, for replicas to stream from; a replica
    /// further behind does a full sync. 256 MiB if not set, but at most a quarter of the memory
    /// limit.
    #[arg(long, env = "RATIONS_LOG_BUFFER_BYTES")]
    pub log_buffer_bytes: Option<usize>,

    /// The most calls of clients that this pod runs at once; more are refused with
    /// `RESOURCE_EXHAUSTED` before anything is done. Calls passed on by other pods, replication,
    /// health and `ClusterStatus` do not count. 0 turns the limit off.
    #[arg(long, env = "RATIONS_MAX_CALLS", default_value_t = 2048)]
    pub max_calls: u32,

    /// Bytes that the reply to a search or a key listing may take, on each partition and merged;
    /// above that the call fails with `RESOURCE_EXHAUSTED`. 0 turns the limit off.
    #[arg(long, env = "RATIONS_MAX_REPLY_BYTES", default_value_t = 64 << 20)]
    pub max_reply_bytes: usize,

    /// Bytes of memory that the open aggregation cursors of this pod may take together; a new one
    /// above that is refused with `RESOURCE_EXHAUSTED`. 256 MiB if not set, but at most a quarter of
    /// the memory limit. 0 turns the limit off.
    #[arg(long, env = "RATIONS_MAX_CURSOR_BYTES")]
    pub max_cursor_bytes: Option<usize>,

    /// Bytes of memory this process may use, as `ClusterStatus` reports it; the container's
    /// memory limit if not set. 0 means unknown.
    #[arg(long, env = "RATIONS_MEMORY_LIMIT_BYTES")]
    pub memory_limit_bytes: Option<u64>,

    /// Percent of the memory limit above which a master refuses calls that add data, so that it
    /// is not killed for lack of memory, until its memory in use is 5 points lower again. The
    /// write log counts on neither side: this is a share of the limit less --log-buffer-bytes. 0
    /// turns the guard off; so does an unknown limit, or a log buffer that leaves nothing of it.
    #[arg(
        long,
        env = "RATIONS_MEMORY_GUARD_PERCENT",
        default_value_t = 25,
        value_parser = clap::value_parser!(u8).range(0..=100)
    )]
    pub memory_guard_percent: u8,

    /// Percent of the guard's threshold (--memory-guard-percent) above which a master warns that
    /// it is nearly full, in its log and as a metric: once its data was above it for about 10 s, or
    /// at once when it refuses new data. The warning ends 5 points lower. 0 turns it off.
    #[arg(
        long,
        env = "RATIONS_MEMORY_WARN_PERCENT",
        default_value_t = 70,
        value_parser = clap::value_parser!(u8).range(0..=100)
    )]
    pub memory_warn_percent: u8,

    /// Acks of a write request that names none: `none`, `leader` or `all`.
    #[arg(
        long,
        env = "RATIONS_DEFAULT_ACKS",
        value_enum,
        default_value = "leader"
    )]
    pub default_acks: AckLevel,

    /// The fewest in-sync replicas (not counting the master) an `ALL` write needs;
    /// with fewer it fails with NOT_ENOUGH_REPLICAS and is not applied.
    #[arg(long, env = "RATIONS_MIN_INSYNC_REPLICAS", default_value_t = 1)]
    pub min_insync_replicas: usize,

    /// Milliseconds a replica may be behind the master and still count as in sync. With a lease,
    /// a value below the lease duration counts as the lease duration.
    #[arg(long, env = "RATIONS_REPLICA_LAG_MAX_MS", default_value_t = 10_000)]
    pub replica_lag_max_ms: u64,

    /// Milliseconds an `ALL` write waits for its acks before DEADLINE_EXCEEDED (a
    /// shorter client deadline wins).
    #[arg(long, env = "RATIONS_ACK_TIMEOUT_MS", default_value_t = 30_000)]
    pub ack_timeout_ms: u64,

    /// Where this node sends its OpenTelemetry metrics, by OTLP over HTTP: the full URL, such as
    /// `http://otel-collector:4318/v1/metrics`. Without it, or if it is empty, nothing is sent.
    #[arg(long, env = "RATIONS_METRICS_OTLP_ENDPOINT")]
    pub metrics_otlp_endpoint: Option<String>,

    /// Seconds between two sends of the metrics. Only used with `--metrics-otlp-endpoint`.
    #[arg(
        long,
        env = "RATIONS_METRICS_INTERVAL_SECS",
        default_value_t = 15,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub metrics_interval_secs: u64,

    /// Address (`ip:port`) where Prometheus can scrape the metrics of this node, with
    /// `GET /metrics`. It has no login. Without it, or if it is empty, there is no such port.
    #[arg(long, env = "RATIONS_METRICS_LISTEN")]
    pub metrics_listen: Option<String>,
}

/// How a node learns whether it is the master.
#[derive(Clone, Copy, Debug, Eq, PartialEq, clap::ValueEnum)]
pub enum ElectionMode {
    /// No elections: the node is a master, or a replica of `--replica-of`.
    None,
    /// A Kubernetes `Lease` elects the master.
    Kubernetes,
}

impl ServerConfig {
    /// The election timing these flags describe, or why it is not valid: the renew
    /// interval must be shorter than the lease, or a healthy master would lose it.
    pub fn election_config(&self) -> Result<ElectionConfig, ElectionError> {
        if self.lease_renew_ms == 0 || self.lease_renew_ms >= self.lease_duration_ms {
            return Err(ElectionError(format!(
                "--lease-renew-ms ({}) must be above 0 and below --lease-duration-ms ({})",
                self.lease_renew_ms, self.lease_duration_ms
            )));
        }
        Ok(ElectionConfig {
            lease_duration: Duration::from_millis(self.lease_duration_ms),
            renew_interval: Duration::from_millis(self.lease_renew_ms),
            orphan_restore_after: Duration::from_millis(self.orphan_restore_ms),
        })
    }

    /// The exporter that sends metrics to `--metrics-otlp-endpoint`, `None` without one, or why
    /// that URL cannot be used.
    pub fn metrics_exporter(&self) -> Result<Option<OtlpExporter>, MetricsError> {
        self.metrics_otlp_endpoint
            .as_deref()
            .filter(|endpoint| !endpoint.is_empty())
            .map(OtlpExporter::new)
            .transpose()
    }

    /// The address of `--metrics-listen`, `None` without one, or why it cannot be used.
    pub fn metrics_address(&self) -> Result<Option<SocketAddr>, MetricsError> {
        let given = self.metrics_listen.as_deref();
        let Some(given) = given.filter(|address| !address.is_empty()) else {
            return Ok(None);
        };
        let address: SocketAddr = given.parse().map_err(|_| {
            MetricsError(format!(
                "--metrics-listen must be an address and a port such as 0.0.0.0:9464, not {given:?}"
            ))
        })?;
        let (ip, grpc) = (address.ip(), self.listen.ip());
        let same_ip = ip == grpc || ip.is_unspecified() || grpc.is_unspecified();
        // Port 0 is any free one.
        if same_ip && address.port() != 0 && address.port() == self.listen.port() {
            return Err(MetricsError(format!(
                "--metrics-listen ({address}) must have another port than --listen ({})",
                self.listen
            )));
        }
        Ok(Some(address))
    }

    /// The routing layout these flags describe: `None` without `--partition-peers`, else
    /// the pods of every partition, or why the flags do not fit together.
    pub fn router_config(&self) -> Result<Option<RouterConfig>, RouterError> {
        let Some(peers) = &self.partition_peers else {
            return Ok(None);
        };
        let groups = self.pods_of("--partition-peers", peers)?;
        Ok(Some(self.routed(RouterConfig::new(self.partition, groups))))
    }

    /// The pods of every partition for the slot table, from `--layout-peers` and `--chart-peers`:
    /// `None` without the first, or why the flags do not fit together.
    pub fn layout(&self) -> Result<Option<Vec<Vec<String>>>, RouterError> {
        let Some(peers) = &self.layout_peers else {
            return Ok(None);
        };
        let mut groups = self.pods_of("--layout-peers", peers)?;
        let chart = parse_pods(self.chart_peers.as_deref().unwrap_or_default());
        for (group, pods) in groups.iter_mut().zip(chart) {
            if !pods.is_empty() {
                *group = pods;
            }
        }
        Ok(Some(groups))
    }

    /// The routing layout of `table`, with these flags' timing and this pod's place in it.
    pub fn table_config(&self, table: &SlotTable) -> RouterConfig {
        self.routed(RouterConfig::of_table(self.partition, table))
    }

    fn pods_of(&self, flag: &str, peers: &str) -> Result<Vec<Vec<String>>, RouterError> {
        let groups = parse_pods(peers);
        if groups.len() != self.partitions as usize {
            return Err(RouterError(format!(
                "{flag} lists {} partitions but --partitions is {}",
                groups.len(),
                self.partitions
            )));
        }
        Ok(groups)
    }

    fn routed(&self, mut config: RouterConfig) -> RouterConfig {
        // This pod is the one listed at its advertised address or at its gRPC address.
        let bare = |address: &str| {
            let address = address.split_once("://").map_or(address, |(_, rest)| rest);
            address.trim_end_matches('/').to_owned()
        };
        let own = [bare(&self.advertise_addr()), self.listen.to_string()];
        config.member = config.peers.get(self.partition as usize).and_then(|pods| {
            // Host names are compared ignoring case, as DNS does.
            pods.iter()
                .position(|pod| own.iter().any(|own| own.eq_ignore_ascii_case(&bare(pod))))
        });
        config.retry_delay = Duration::from_millis(self.forward_retry_ms);
        config
    }

    /// The deprecation warnings a node started with these settings logs once at startup:
    /// the S3 sink is deprecated.
    pub fn deprecation_warnings(&self) -> Vec<&'static str> {
        if self.s3_bucket.is_some() {
            vec![S3_DEPRECATION_WARNING]
        } else {
            Vec::new()
        }
    }

    /// The S3 sink settings these flags describe, or why they are not valid.
    pub fn sink_config(&self) -> Result<SinkConfig, SinkError> {
        if self.snapshots_kept == 0
            || self.segment_bytes == 0
            || self.segment_interval_ms == 0
            || self.s3_snapshot_interval_secs == 0
        {
            return Err(SinkError(
                "--snapshots-kept, --segment-bytes, --segment-interval-ms and \
                 --s3-snapshot-interval-secs must be above 0"
                    .to_owned(),
            ));
        }
        Ok(SinkConfig {
            prefix: self.s3_prefix.clone(),
            cluster: self.cluster_name.clone(),
            partition: self.partition,
            segment_interval: Duration::from_millis(self.segment_interval_ms),
            segment_bytes: self.segment_bytes,
            snapshot_interval: Duration::from_secs(self.s3_snapshot_interval_secs),
            snapshots_kept: self.snapshots_kept,
        })
    }

    /// The address other pods use to reach this one.
    pub fn advertise_addr(&self) -> String {
        self.advertise_addr
            .clone()
            .unwrap_or_else(|| format!("{}:{}", self.node_name, self.listen.port()))
    }

    /// The write acknowledgement settings these flags describe.
    pub fn ack_config(&self) -> AckConfig {
        AckConfig {
            default_acks: self.default_acks,
            min_insync_replicas: self.min_insync_replicas,
            replica_lag_max: Duration::from_millis(self.replica_lag_max_ms),
            ack_timeout: Duration::from_millis(self.ack_timeout_ms),
        }
    }

    /// The most bytes that open aggregation cursors may take, for
    /// [`Node::with_max_cursor_bytes`](crate::Node::with_max_cursor_bytes); 0: no limit.
    pub fn cursor_bytes(&self) -> usize {
        self.max_cursor_bytes.unwrap_or_else(|| {
            at_most_a_quarter(DEFAULT_CURSOR_BYTES, memory_limit(self.memory_limit_bytes))
        })
    }

    /// The library [`Config`] these settings describe. Its `snapshot_failed` is left empty: see
    /// [`SnapshotFailures::report`](crate::SnapshotFailures::report).
    pub fn database_config(&self) -> Config {
        let mut config = Config::default();
        if let Some(shards) = self.shards {
            config.shards_per_collection = shards;
        }
        if let Some(max) = self.max_field_names {
            config.max_field_names = max;
        }
        config.snapshot_dir = self.snapshot_dir.clone();
        config.dictionary_dir = self.dictionary_dir.clone();
        config.snapshot_interval = (self.snapshot_interval_secs > 0)
            .then(|| Duration::from_secs(self.snapshot_interval_secs));
        config.expiry_tick = Duration::from_millis(self.expiry_tick_ms);
        // Every node keeps the log: a master streams it, and a replica may become one.
        config.log_enabled = true;
        config.log_buffer_bytes = self.log_buffer_bytes.unwrap_or_else(|| {
            at_most_a_quarter(
                config.log_buffer_bytes,
                memory_limit(self.memory_limit_bytes),
            )
        });
        config
    }
}

/// The bytes that open cursors may take when no limit is set and the memory limit is large enough.
const DEFAULT_CURSOR_BYTES: usize = 256 << 20;

/// The size of the log buffer, or the limit of the cursors, when none is set: `usual`, but at most a
/// quarter of `memory_limit` (0: unknown), so that a small pod keeps most of its memory for its data.
fn at_most_a_quarter(usual: usize, memory_limit: u64) -> usize {
    match usize::try_from(memory_limit / 4) {
        Ok(quarter) if memory_limit > 0 => usual.min(quarter),
        _ => usual,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_s3_bucket_brings_the_deprecation_warning() {
        let plain = ServerConfig::parse_from(["rations-server"]);
        assert!(plain.deprecation_warnings().is_empty());
        let s3 = ServerConfig::parse_from(["rations-server", "--s3-bucket", "b"]);
        assert_eq!(s3.deprecation_warnings(), vec![S3_DEPRECATION_WARNING]);
    }

    #[test]
    fn defaults() {
        let config = ServerConfig::parse_from(["rations-server"]);
        assert_eq!(
            config.listen,
            "0.0.0.0:50051".parse::<SocketAddr>().unwrap()
        );
        let db = config.database_config();
        assert_eq!(db.snapshot_interval, Some(Duration::from_secs(300)));
        assert!(db.snapshot_dir.is_none());
        assert!(db.log_enabled);
        assert_eq!(config.replica_of, None);
        assert_eq!(config.memory_limit_bytes, None);
        assert_eq!(config.memory_guard_percent, 25);
        assert_eq!(config.memory_warn_percent, 70);
        assert_eq!(config.handover_pause_max_ms, 2000);
    }

    #[test]
    fn the_dictionary_directory_reaches_the_database() {
        let dir = |flags: &[&str]| {
            let flags = [&["rations-server"], flags].concat();
            ServerConfig::parse_from(flags)
                .database_config()
                .dictionary_dir
        };
        assert_eq!(dir(&[]), None);
        let set = dir(&["--dictionary-dir=/dictionaries"]);
        assert_eq!(set, Some(PathBuf::from("/dictionaries")));
    }

    #[test]
    fn the_log_buffer_is_at_most_a_quarter_of_the_memory_unless_it_is_set() {
        let buffer = |flags: &[&str]| {
            let flags = [&["rations-server"], flags].concat();
            let config = ServerConfig::parse_from(flags).database_config();
            config.log_buffer_bytes
        };
        // An unknown limit, a large one, one where a quarter is the usual size, a small one.
        assert_eq!(buffer(&["--memory-limit-bytes=0"]), 256 << 20);
        assert_eq!(buffer(&["--memory-limit-bytes=8589934592"]), 256 << 20);
        assert_eq!(buffer(&["--memory-limit-bytes=1073741824"]), 256 << 20);
        assert_eq!(buffer(&["--memory-limit-bytes=268435456"]), 64 << 20);
        // A size that is set is taken as it is, also one above the limit.
        for set in [4096, 1 << 30] {
            let flag = format!("--log-buffer-bytes={set}");
            assert_eq!(buffer(&["--memory-limit-bytes=268435456", &flag]), set);
        }
        assert_eq!(at_most_a_quarter(256 << 20, u64::MAX), 256 << 20);
    }

    #[test]
    fn the_limits_and_their_defaults() {
        let config = |flags: &[&str]| {
            let flags = [&["rations-server"], flags].concat();
            ServerConfig::try_parse_from(flags)
        };
        let calls = |flags: &[&str]| config(flags).unwrap().max_calls;
        assert_eq!(calls(&[]), 2048);
        assert_eq!(calls(&["--max-calls=7"]), 7);
        assert_eq!(calls(&["--max-calls=0"]), 0);

        let bytes = |flags: &[&str]| config(flags).unwrap().cursor_bytes();
        // An unknown limit, a large one, a small one.
        assert_eq!(bytes(&["--memory-limit-bytes=0"]), 256 << 20);
        assert_eq!(bytes(&["--memory-limit-bytes=8589934592"]), 256 << 20);
        let small = "--memory-limit-bytes=268435456";
        assert_eq!(bytes(&[small]), 64 << 20);
        // What is set is taken as it is, also above the memory limit, and 0 stays off.
        assert_eq!(bytes(&[small, "--max-cursor-bytes=1073741824"]), 1 << 30);
        assert_eq!(bytes(&[small, "--max-cursor-bytes=0"]), 0);

        for bad in ["--max-calls=-1", "--max-calls=x", "--max-cursor-bytes=1Mi"] {
            assert!(config(&[bad]).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_memory_guard_and_the_warning_take_a_percentage() {
        type Percent = fn(ServerConfig) -> u8;
        let flags: [(&str, Percent); 2] = [
            ("--memory-guard-percent", |c| c.memory_guard_percent),
            ("--memory-warn-percent", |c| c.memory_warn_percent),
        ];
        for (flag, percent) in flags {
            let parse =
                |text| ServerConfig::try_parse_from(["rations-server", flag, text]).map(percent);
            assert_eq!(parse("0").unwrap(), 0);
            assert_eq!(parse("100").unwrap(), 100);
            assert!(parse("101").is_err() && parse("-1").is_err() && parse("x").is_err());
        }
    }

    #[test]
    fn the_metrics_address_is_checked() {
        let address = |flags: &[&str]| {
            let flags = [&["rations-server"], flags].concat();
            ServerConfig::parse_from(flags).metrics_address()
        };
        assert_eq!(address(&[]), Ok(None));
        assert_eq!(address(&["--metrics-listen="]), Ok(None));
        for fine in ["0.0.0.0:9464", "127.0.0.1:0", "[::1]:9464"] {
            let given = format!("--metrics-listen={fine}");
            assert_eq!(address(&[&given]), Ok(Some(fine.parse().unwrap())));
        }
        // The port of gRPC, which is then in use; not if each has an address of its own.
        for taken in ["0.0.0.0:50051", "127.0.0.1:50051"] {
            let why = address(&[&format!("--metrics-listen={taken}")]).unwrap_err();
            assert!(why.to_string().contains("--metrics-listen"), "{why}");
        }
        let own = ["--listen=127.0.0.1:7000", "--metrics-listen=127.0.0.2:7000"];
        assert!(address(&own).is_ok());
        let any = ["--listen=127.0.0.1:0", "--metrics-listen=127.0.0.1:0"];
        assert!(address(&any).is_ok());
    }

    #[test]
    fn replica_flags() {
        let config = ServerConfig::parse_from([
            "rations-server",
            "--replica-of=master:50051",
            "--log-buffer-bytes=4096",
        ]);
        assert_eq!(config.replica_of.as_deref(), Some("master:50051"));
        assert_eq!(config.database_config().log_buffer_bytes, 4096);
    }

    #[test]
    fn ack_flags() {
        let defaults = ServerConfig::parse_from(["rations-server"]).ack_config();
        assert_eq!(defaults.default_acks, AckLevel::Leader);
        assert_eq!(defaults.min_insync_replicas, 1);
        assert_eq!(defaults.replica_lag_max, Duration::from_secs(10));
        assert_eq!(defaults.ack_timeout, Duration::from_secs(30));
        let set = ServerConfig::parse_from([
            "rations-server",
            "--default-acks=all",
            "--min-insync-replicas=2",
            "--replica-lag-max-ms=500",
            "--ack-timeout-ms=2000",
        ])
        .ack_config();
        assert_eq!(set.default_acks, AckLevel::All);
        assert_eq!(set.min_insync_replicas, 2);
        assert_eq!(set.replica_lag_max, Duration::from_millis(500));
        assert_eq!(set.ack_timeout, Duration::from_secs(2));
    }

    #[test]
    fn election_flags() {
        let config = ServerConfig::parse_from(["rations-server", "--node-name=pod-1"]);
        assert_eq!(config.election, ElectionMode::None);
        let timing = config.election_config().unwrap();
        assert_eq!(timing.lease_duration, Duration::from_secs(2));
        assert_eq!(timing.renew_interval, Duration::from_millis(500));
        assert_eq!(config.advertise_addr(), "pod-1:50051");
        let set = ServerConfig::parse_from([
            "rations-server",
            "--election=kubernetes",
            "--lease-name=r-p1-leader",
            "--lease-namespace=prod",
            "--lease-duration-ms=6000",
            "--lease-renew-ms=1000",
            "--advertise-addr=pod-1.svc:9000",
        ]);
        assert_eq!(set.election, ElectionMode::Kubernetes);
        assert_eq!(set.lease_name, "r-p1-leader");
        assert_eq!(set.lease_namespace.as_deref(), Some("prod"));
        assert_eq!(set.advertise_addr(), "pod-1.svc:9000");
        assert_eq!(
            set.election_config().unwrap().lease_duration,
            Duration::from_secs(6)
        );
        // Renewing as slowly as the lease lasts would lose a healthy master's lease.
        let bad = ServerConfig::parse_from(["rations-server", "--lease-renew-ms=2000"]);
        assert!(bad.election_config().is_err());
        // Elections and a fixed master are exclusive.
        assert!(ServerConfig::try_parse_from([
            "rations-server",
            "--election=kubernetes",
            "--replica-of=m:1"
        ])
        .is_err());
    }

    #[test]
    fn sink_flags() {
        let defaults = ServerConfig::parse_from(["rations-server"]);
        assert_eq!(defaults.s3_bucket, None);
        let sink = defaults.sink_config().unwrap();
        assert_eq!(sink.cluster, "rations");
        assert_eq!(sink.partition, 0);
        assert_eq!(sink.segment_interval, Duration::from_secs(1));
        assert_eq!(sink.segment_bytes, 8 << 20);
        assert_eq!(sink.snapshot_interval, Duration::from_secs(300));
        assert_eq!(sink.snapshots_kept, 3);
        let set = ServerConfig::parse_from([
            "rations-server",
            "--s3-bucket=b",
            "--s3-prefix=cache",
            "--s3-region=eu-west-1",
            "--s3-endpoint=http://minio:9000",
            "--cluster-name=prod",
            "--partition=2",
            "--segment-interval-ms=500",
            "--segment-bytes=1024",
            "--s3-snapshot-interval-secs=60",
            "--snapshots-kept=5",
        ]);
        assert_eq!(set.s3_bucket.as_deref(), Some("b"));
        let sink = set.sink_config().unwrap();
        assert_eq!(
            (sink.prefix.as_str(), sink.cluster.as_str(), sink.partition),
            ("cache", "prod", 2)
        );
        assert_eq!(sink.segment_interval, Duration::from_millis(500));
        assert_eq!(sink.snapshots_kept, 5);
        let bad = ServerConfig::parse_from(["rations-server", "--snapshots-kept=0"]);
        assert!(bad.sink_config().is_err());
    }

    #[test]
    fn routing_flags() {
        // No peers: no routing, whatever the partition count.
        let none = ServerConfig::parse_from(["rations-server", "--partitions=3"]);
        assert!(none.router_config().unwrap().is_none());
        let set = ServerConfig::parse_from([
            "rations-server",
            "--partitions=2",
            "--partition=1",
            "--partition-peers=a:1, b:1;c:1",
            "--forward-retry-ms=50",
        ]);
        let config = set.router_config().unwrap().unwrap();
        assert_eq!(config.partition, 1);
        assert_eq!(
            config.peers,
            vec![
                vec!["a:1".to_owned(), "b:1".to_owned()],
                vec!["c:1".to_owned()]
            ]
        );
        assert_eq!(config.retry_delay, Duration::from_millis(50));
        // Not listed at its advertised (node-name:port) or gRPC address: position unknown.
        assert_eq!(config.member, None);
        // A pod finds itself at its advertised address or at its gRPC address (T111).
        let member = |flags: &[&str]| {
            let mut all = vec![
                "rations-server",
                "--partitions=2",
                "--partition=0",
                "--partition-peers=http://p-0.svc:7000/,10.0.0.2:7000;q:7000",
            ];
            all.extend_from_slice(flags);
            ServerConfig::parse_from(all)
                .router_config()
                .unwrap()
                .unwrap()
                .member
        };
        assert_eq!(member(&["--advertise-addr=p-0.svc:7000"]), Some(0));
        assert_eq!(member(&["--listen=10.0.0.2:7000"]), Some(1));
        assert_eq!(
            member(&["--node-name=p-0.svc", "--listen=0.0.0.0:7000"]),
            Some(0)
        );
        assert_eq!(member(&["--listen=10.0.0.3:7000"]), None);
        assert_eq!(member(&["--advertise-addr=P-0.Svc:7000"]), Some(0));
        // The number of groups must match the partition count.
        let bad = ServerConfig::parse_from([
            "rations-server",
            "--partitions=3",
            "--partition-peers=a:1;b:1",
        ]);
        assert!(bad.router_config().is_err());
    }

    #[test]
    fn slot_table_flags() {
        let parse = |flags: &[&str]| {
            let flags = [
                &["rations-server", "--partitions=2", "--partition=1"],
                flags,
            ]
            .concat();
            ServerConfig::try_parse_from(flags)
        };
        let set = parse(&[
            "--slot-table-name=r-slots",
            "--layout-peers=a:1;b:1,c:1",
            "--advertise-addr=c:1",
            "--forward-retry-ms=50",
        ])
        .unwrap();
        assert!(set.router_config().unwrap().is_none());
        let layout = set.layout().unwrap().unwrap();
        assert_eq!(layout, [vec!["a:1"], vec!["b:1", "c:1"]]);
        let table = SlotTable::first(layout).unwrap();
        let config = set.table_config(&table);
        assert_eq!((config.partition, config.member), (1, Some(1)));
        assert_eq!(config.retry_delay, Duration::from_millis(50));
        assert_eq!(config.slots.as_deref(), Some(table.slots()));
        // The chart knows its own partitions best, however many it has by now.
        for (chart, want) in [
            ("a:1,a:2", "a:1,a:2;b:1,c:1"),
            ("a:2;d:1;e:1", "a:2;d:1"),
            ("", "a:1;b:1,c:1"),
        ] {
            let chart = format!("--chart-peers={chart}");
            let peers = "--layout-peers=a:1;b:1,c:1";
            let set = parse(&["--slot-table-name=r-slots", peers, &chart]).unwrap();
            assert_eq!(set.layout().unwrap(), Some(parse_pods(want)), "{chart}");
        }
        assert!(parse(&["--chart-peers=a:1"]).is_err());
        // The list must match the partition count, and each flag needs the other.
        let short = parse(&["--slot-table-name=r-slots", "--layout-peers=a:1"]).unwrap();
        let why = short.layout().unwrap_err().0;
        assert!(why.contains("--layout-peers lists 1"), "{why}");
        assert!(parse(&["--slot-table-name=r-slots"]).is_err());
        assert!(parse(&["--layout-peers=a:1;b:1"]).is_err());
        assert!(parse(&[
            "--slot-table-name=r-slots",
            "--layout-peers=a:1;b:1",
            "--partition-peers=a:1;b:1",
        ])
        .is_err());
        assert!(parse(&[]).unwrap().layout().unwrap().is_none());
    }

    #[test]
    fn flags_override() {
        let config = ServerConfig::parse_from([
            "rations-server",
            "--listen=127.0.0.1:1234",
            "--shards=3",
            "--snapshot-dir=/tmp/x",
            "--snapshot-interval-secs=0",
            "--max-field-names=10",
            "--memory-limit-bytes=1073741824",
        ]);
        assert_eq!(config.memory_limit_bytes, Some(1 << 30));
        let db = config.database_config();
        assert_eq!(db.shards_per_collection.get(), 3);
        assert_eq!(db.max_field_names, 10);
        assert_eq!(db.snapshot_interval, None);
        assert_eq!(
            db.snapshot_dir.as_deref(),
            Some(std::path::Path::new("/tmp/x"))
        );
    }
}

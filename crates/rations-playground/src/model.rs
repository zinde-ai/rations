//! The JSON the playground API returns. Field names are part of the API and are pinned by a
//! test (`tests/api.rs`); renaming one is a breaking change for the UI.

use serde::Serialize;

/// What a pod is doing, from its own `ClusterStatus`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// Leads its partition and takes writes.
    Master,
    /// A replica that is in sync with the master.
    ReplicaInSync,
    /// A replica that is catching up (or not in sync).
    ReplicaSyncing,
    /// A master that is loading its partition from S3.
    Restoring,
    /// Missing, not running or not answering.
    Down,
}

/// One pod of a partition.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PodView {
    /// Pod name.
    pub name: String,
    /// The role, see [`Role`].
    pub role: Role,
    /// `false` if the StatefulSet should have this pod but Kubernetes has none.
    pub present: bool,
    /// Kubernetes' phase (`Running`, `Pending`, ...); empty for a missing pod.
    pub phase: String,
    /// Kubernetes' readiness verdict.
    pub ready: bool,
    /// `true` while the pod is being deleted.
    pub terminating: bool,
    /// Seconds since the pod was created.
    pub age_secs: Option<u64>,
    /// The generation the pod reports for its partition.
    pub generation: Option<u64>,
    /// The last LSN the pod applied (a master: its newest).
    pub applied_lsn: Option<u64>,
    /// How many log entries the pod is behind the master (replicas).
    pub lag_entries: Option<u64>,
    /// For how long the master has had entries this replica has not applied, as the master
    /// reports it; falls back to the replica's own report.
    pub lag_ms: Option<u64>,
    /// Why the pod shows as `down`, or the reason its status call failed.
    pub error: Option<String>,
}

/// One partition with its pods.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PartitionView {
    /// Partition number.
    pub partition: u32,
    /// The pod that currently reports itself master (the lease holder if several do).
    pub master: Option<String>,
    /// The Lease's holder.
    pub lease_holder: Option<String>,
    /// The term (the Lease's transitions plus one).
    pub term: Option<u64>,
    /// Milliseconds since the Lease was last renewed.
    pub lease_renewed_ms_ago: Option<u64>,
    /// The partition's generation, from the master, or else the highest
    /// a pod reports.
    pub generation: Option<u64>,
    /// Why the generation last changed (`failover`, `restore`, empty at first).
    pub last_change_reason: String,
    /// When it last changed, Unix milliseconds (0 if never).
    pub last_change_unix_ms: u64,
    /// For a restore: the last LSN recovered.
    pub last_change_lsn: u64,
    /// The master's newest LSN.
    pub master_lsn: Option<u64>,
    /// The last LSN uploaded to S3 (the master's report).
    pub uploaded_lsn: Option<u64>,
    /// Failed S3 uploads since the master started.
    pub upload_errors: u64,
    /// The latest upload error, empty if none.
    pub last_upload_error: String,
    /// What the latest restore skipped or missed, empty if nothing.
    pub restore_note: String,
    /// True while a pod reports that the last lease expired and no pod may take it: the
    /// partition waits for `orphanRestoreMs` and then restores from S3.
    pub waiting_for_eligible_replica: bool,
    /// While it waits: about how many milliseconds until a pod starts to restore the partition from
    /// S3, 0 once that is due. `None` if it does not wait or the playground cannot tell.
    pub restore_in_ms: Option<u64>,
    /// Bytes of memory in use on the master; `None` without a master, or if it does not know.
    pub memory_used_bytes: Option<u64>,
    /// The most memory the master may use; `None` without a master, or if it does not know.
    pub memory_limit_bytes: Option<u64>,
    /// True while the master is nearly full and refuses calls that add data.
    pub writes_refused: bool,
    /// The pods, ordered by ordinal; missing ones are included as `down`.
    pub pods: Vec<PodView>,
}

/// The state of the MinIO Deployment (the S3 stand-in).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MinioView {
    /// Deployment name.
    pub deployment: String,
    /// Desired replicas (0 means stopped); `None` if the Deployment was not found.
    pub desired_replicas: Option<i32>,
    /// Ready replicas.
    pub ready_replicas: Option<i32>,
}

/// The cluster as `GET /api/cluster` returns it.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ClusterView {
    /// When the view was taken, Unix milliseconds.
    pub at_unix_ms: u64,
    /// Helm release name.
    pub release: String,
    /// Kubernetes namespace.
    pub namespace: String,
    /// Shards per collection, when the chart sets `RATIONS_SHARDS`; `None` means the library
    /// default (twice the CPUs of the pod), which the server does not report.
    pub shards_per_collection: Option<u64>,
    /// The partitions, ordered by number.
    pub partitions: Vec<PartitionView>,
    /// The MinIO Deployment, if the playground could read it.
    pub minio: Option<MinioView>,
}

/// What kind of change an [`Event`] records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    /// A partition has a different master than before (`detail` names both).
    LeaderChanged,
    /// A partition had a master and has none now.
    LeaderLost,
    /// A partition's generation changed.
    GenerationChanged,
    /// A pod stopped being reachable.
    PodLost,
    /// A pod that was lost answers again.
    PodReturned,
    /// A failure action was run through the playground.
    Action,
}

/// One entry of the timeline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Event {
    /// Increasing number, to ask for only newer events (`?since=<id>`).
    pub id: u64,
    /// When the playground observed it, Unix milliseconds.
    pub at_unix_ms: u64,
    /// The kind of change.
    pub kind: EventKind,
    /// The partition concerned, if any.
    pub partition: Option<u32>,
    /// The pod concerned, if any (for a leader change, the new master).
    pub pod: Option<String>,
    /// A sentence for people.
    pub detail: String,
}

/// The body of `GET /api/events`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct EventList {
    /// The events, oldest first (at most the last 500 are kept).
    pub events: Vec<Event>,
}

/// A pod an action could not delete.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Failure {
    /// The pod.
    pub pod: String,
    /// Why.
    pub error: String,
}

/// What a failure action did, as the `POST /api/actions/...` calls return it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ActionOutcome {
    /// The action: `delete_pod`, `delete_master`, `delete_partition`, `delete_all`,
    /// `minio_stop` or `minio_start`.
    pub action: &'static str,
    /// When it ran, Unix milliseconds.
    pub at_unix_ms: u64,
    /// The pods whose deletion was requested.
    pub deleted: Vec<String>,
    /// The pods that could not be deleted.
    pub failed: Vec<Failure>,
    /// For the MinIO actions: the Deployment and the replica count it was set to.
    pub scaled: Option<Scaled>,
}

/// The Deployment a MinIO action scaled.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Scaled {
    /// Deployment name.
    pub deployment: String,
    /// The replica count it was set to.
    pub replicas: i32,
}

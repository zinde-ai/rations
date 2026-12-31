//! The two small interfaces the playground reaches the outside world through: the
//! Kubernetes API ([`KubeApi`]) and the pods' gRPC `Admin.ClusterStatus` ([`StatusSource`]).
//! Tests plug in fakes, so the logic needs no cluster.

use std::fmt;

use rations_server::pb;

/// A failed call to Kubernetes or to a pod.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PortError(pub String);

impl fmt::Display for PortError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for PortError {}

/// One rations pod as Kubernetes reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PodInfo {
    /// The pod name, for example `rations-p0-1`.
    pub name: String,
    /// The partition the pod belongs to (label `rations.io/partition`).
    pub partition: u32,
    /// The pod IP, if it has one yet.
    pub ip: Option<String>,
    /// The pod phase (`Running`, `Pending`, ...).
    pub phase: String,
    /// Kubernetes' readiness verdict.
    pub ready: bool,
    /// Creation time, Unix milliseconds.
    pub created_unix_ms: Option<u64>,
    /// `true` while the pod is being deleted.
    pub terminating: bool,
}

/// One partition's StatefulSet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatefulSetInfo {
    /// The partition number (label `rations.io/partition`).
    pub partition: u32,
    /// The StatefulSet name, the prefix of its pod names.
    pub name: String,
    /// How many pods it should have.
    pub replicas: u32,
    /// The `RATIONS_SHARDS` setting of its pods, if the chart set one.
    pub shards: Option<u64>,
    /// The `RATIONS_LEASE_DURATION_MS` setting of its pods, if it is set.
    pub lease_duration_ms: Option<u64>,
    /// The `RATIONS_ORPHAN_RESTORE_MS` setting of its pods, if it is set.
    pub orphan_restore_ms: Option<u64>,
}

/// One partition's leader `Lease`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseInfo {
    /// The partition number, from the name `<release>-p<n>-leader`.
    pub partition: u32,
    /// Who holds the lease now (empty or absent: nobody).
    pub holder: Option<String>,
    /// `spec.leaseTransitions`; the term is this plus one.
    pub transitions: Option<i64>,
    /// When the holder last renewed, Unix milliseconds.
    pub renewed_unix_ms: Option<u64>,
}

/// What the playground reads and changes in Kubernetes.
///
/// Every method works in the namespace and for the release the playground was set up with.
#[tonic::async_trait]
pub trait KubeApi: Send + Sync {
    /// The pods of the rations release.
    async fn list_pods(&self) -> Result<Vec<PodInfo>, PortError>;
    /// The StatefulSets of the rations release (one per partition).
    async fn list_statefulsets(&self) -> Result<Vec<StatefulSetInfo>, PortError>;
    /// The leader leases of the rations release.
    async fn list_leases(&self) -> Result<Vec<LeaseInfo>, PortError>;
    /// Deletes a pod. `grace_seconds` of `None` keeps the pod's own grace period; `Some(0)`
    /// kills it without the grace wait (the kubelet still sends SIGTERM first, T058).
    async fn delete_pod(&self, name: &str, grace_seconds: Option<u32>) -> Result<(), PortError>;
    /// Sets the replica count of a Deployment (MinIO: 0 stops it, 1 starts it).
    async fn scale_deployment(&self, name: &str, replicas: i32) -> Result<(), PortError>;
    /// The desired and ready replica counts of a Deployment; `None` if it does not exist.
    async fn deployment_replicas(&self, name: &str) -> Result<Option<(i32, i32)>, PortError>;
}

/// Asks one pod for its own view of its partition.
#[tonic::async_trait]
pub trait StatusSource: Send + Sync {
    /// Pauses the specified replica until it loses eligibility, or isolates the prepared partition's master.
    async fn isolate(
        &self,
        _ip: &str,
        _node: &str,
        _term: u64,
        _master: bool,
    ) -> Result<(), PortError> {
        Err(PortError("isolation is unavailable on this pod".into()))
    }
    /// Calls `Admin.ClusterStatus` on the pod at `ip` and returns the status of the pod's
    /// own partition (not a fan-out over every partition).
    async fn status(&self, ip: &str) -> Result<pb::PartitionStatus, PortError>;
}

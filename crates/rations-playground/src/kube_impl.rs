//! [`KubeApi`] on a real cluster, through the `kube` crate.
//!
//! RBAC it needs in the namespace: `get`, `list` and `delete` on `pods`; `get` and `list` on
//! `statefulsets` and `leases`; `get` and `list` on `deployments`; `patch` on
//! `deployments/scale`.

use k8s_openapi::api::apps::v1::{Deployment, StatefulSet};
use k8s_openapi::api::coordination::v1::Lease;
use k8s_openapi::api::core::v1::Pod;
use kube::api::{Api, DeleteParams, ListParams, Patch, PatchParams};
use kube::Client;

use crate::ports::{KubeApi, LeaseInfo, PodInfo, PortError, StatefulSetInfo};

const PARTITION_LABEL: &str = "rations.io/partition";

/// The Kubernetes API of one namespace and one Helm release.
#[derive(Clone)]
pub struct KubeCluster {
    client: Client,
    namespace: String,
    selector: String,
}

impl std::fmt::Debug for KubeCluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KubeCluster")
            .field("namespace", &self.namespace)
            .finish_non_exhaustive()
    }
}

impl KubeCluster {
    /// Access to `namespace` for the pods selected by `selector`, whose Leases are named
    /// `<release>-p<n>-leader`.
    pub fn new(client: Client, namespace: &str, selector: &str) -> Self {
        Self {
            client,
            namespace: namespace.to_owned(),
            selector: selector.to_owned(),
        }
    }

    fn api<K>(&self) -> Api<K>
    where
        K: kube::Resource<Scope = kube::core::NamespaceResourceScope>,
        K::DynamicType: Default,
    {
        Api::namespaced(self.client.clone(), &self.namespace)
    }
}

fn err(e: kube::Error) -> PortError {
    PortError(e.to_string())
}

fn partition_label(labels: Option<&std::collections::BTreeMap<String, String>>) -> Option<u32> {
    labels?.get(PARTITION_LABEL)?.parse().ok()
}

fn unix_ms(t: &k8s_openapi::jiff::Timestamp) -> Option<u64> {
    u64::try_from(t.as_millisecond()).ok()
}

#[tonic::async_trait]
impl KubeApi for KubeCluster {
    async fn list_pods(&self) -> Result<Vec<PodInfo>, PortError> {
        let pods = self
            .api::<Pod>()
            .list(&ListParams::default().labels(&self.selector))
            .await
            .map_err(err)?;
        Ok(pods
            .items
            .into_iter()
            .filter_map(|pod| {
                let partition = partition_label(pod.metadata.labels.as_ref())?;
                let status = pod.status.unwrap_or_default();
                let ready = status
                    .conditions
                    .unwrap_or_default()
                    .iter()
                    .any(|c| c.type_ == "Ready" && c.status == "True");
                Some(PodInfo {
                    name: pod.metadata.name?,
                    partition,
                    ip: status.pod_ip.filter(|ip| !ip.is_empty()),
                    phase: status.phase.unwrap_or_default(),
                    ready,
                    created_unix_ms: pod.metadata.creation_timestamp.and_then(|t| unix_ms(&t.0)),
                    terminating: pod.metadata.deletion_timestamp.is_some(),
                })
            })
            .collect())
    }

    async fn list_statefulsets(&self) -> Result<Vec<StatefulSetInfo>, PortError> {
        let sets = self
            .api::<StatefulSet>()
            .list(&ListParams::default().labels(&self.selector))
            .await
            .map_err(err)?;
        Ok(sets
            .items
            .into_iter()
            .filter_map(|set| {
                let partition = partition_label(set.metadata.labels.as_ref())?;
                let spec = set.spec;
                let env: Vec<_> = spec
                    .template
                    .spec
                    .into_iter()
                    .flat_map(|s| s.containers)
                    .flat_map(|c| c.env.unwrap_or_default())
                    .collect();
                let number = |name: &str| -> Option<u64> {
                    let var = env.iter().find(|e| e.name == name)?;
                    var.value.as_ref()?.parse().ok()
                };
                Some(StatefulSetInfo {
                    partition,
                    name: set.metadata.name?,
                    replicas: u32::try_from(spec.replicas.unwrap_or(1)).unwrap_or(0),
                    shards: number("RATIONS_SHARDS"),
                    lease_duration_ms: number("RATIONS_LEASE_DURATION_MS"),
                    orphan_restore_ms: number("RATIONS_ORPHAN_RESTORE_MS"),
                })
            })
            .collect())
    }

    async fn list_leases(&self) -> Result<Vec<LeaseInfo>, PortError> {
        // The chart names a lease after its partition's StatefulSet, which can differ from the
        // release name (fullnameOverride).
        let names: std::collections::HashMap<String, u32> = self
            .list_statefulsets()
            .await?
            .into_iter()
            .map(|set| (format!("{}-leader", set.name), set.partition))
            .collect();
        let leases = self
            .api::<Lease>()
            .list(&ListParams::default())
            .await
            .map_err(err)?;
        Ok(leases
            .items
            .into_iter()
            .filter_map(|lease| {
                let partition = *names.get(lease.metadata.name.as_deref()?)?;
                let spec = lease.spec.unwrap_or_default();
                Some(LeaseInfo {
                    partition,
                    holder: spec.holder_identity.filter(|h| !h.is_empty()),
                    transitions: spec.lease_transitions.map(i64::from),
                    renewed_unix_ms: spec.renew_time.and_then(|t| unix_ms(&t.0)),
                })
            })
            .collect())
    }

    async fn delete_pod(&self, name: &str, grace_seconds: Option<u32>) -> Result<(), PortError> {
        let mut params = DeleteParams::default();
        if let Some(grace) = grace_seconds {
            params = params.grace_period(grace);
        }
        self.api::<Pod>().delete(name, &params).await.map_err(err)?;
        Ok(())
    }

    async fn scale_deployment(&self, name: &str, replicas: i32) -> Result<(), PortError> {
        let patch = serde_json::json!({ "spec": { "replicas": replicas } });
        self.api::<Deployment>()
            .patch_scale(name, &PatchParams::default(), &Patch::Merge(&patch))
            .await
            .map_err(err)?;
        Ok(())
    }

    async fn deployment_replicas(&self, name: &str) -> Result<Option<(i32, i32)>, PortError> {
        let found = self.api::<Deployment>().get_opt(name).await.map_err(err)?;
        Ok(found.map(|d| {
            let desired = d.spec.replicas.unwrap_or(1);
            let ready = d.status.and_then(|s| s.ready_replicas).unwrap_or(0);
            (desired, ready)
        }))
    }
}

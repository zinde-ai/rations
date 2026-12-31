//! Test support for the cluster routes: fake Kubernetes and pod access, and the playground's
//! routes in front of them.
#![allow(dead_code)] // each test file uses some of these

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use parking_lot::Mutex;
use rations_playground::{
    api, KubeApi, LeaseInfo, Playground, PodInfo, PortError, Settings, StatefulSetInfo,
    StatusSource,
};
use rations_server::pb;

#[derive(Default)]
pub struct KubeState {
    pub pods: Vec<PodInfo>,
    pub leases: Vec<LeaseInfo>,
    /// `(pod, grace)` per delete call.
    pub deleted: Vec<(String, Option<u32>)>,
    /// `(deployment, replicas)` per scale call.
    pub scaled: Vec<(String, i32)>,
    pub refuse_delete: BTreeSet<String>,
    pub no_minio: bool,
}

#[derive(Default)]
pub struct FakeKube(pub Mutex<KubeState>);

#[tonic::async_trait]
impl KubeApi for FakeKube {
    async fn list_pods(&self) -> Result<Vec<PodInfo>, PortError> {
        Ok(self.0.lock().pods.clone())
    }
    async fn list_statefulsets(&self) -> Result<Vec<StatefulSetInfo>, PortError> {
        Ok((0..2)
            .map(|p| StatefulSetInfo {
                partition: p,
                name: format!("rations-p{p}"),
                replicas: 3,
                shards: Some(8),
                lease_duration_ms: Some(10_000),
                orphan_restore_ms: Some(60_000),
            })
            .collect())
    }
    async fn list_leases(&self) -> Result<Vec<LeaseInfo>, PortError> {
        Ok(self.0.lock().leases.clone())
    }
    async fn delete_pod(&self, name: &str, grace: Option<u32>) -> Result<(), PortError> {
        let mut state = self.0.lock();
        if state.refuse_delete.contains(name) {
            return Err(PortError(format!("{name} is protected")));
        }
        state.deleted.push((name.to_owned(), grace));
        Ok(())
    }
    async fn scale_deployment(&self, name: &str, replicas: i32) -> Result<(), PortError> {
        self.0.lock().scaled.push((name.to_owned(), replicas));
        Ok(())
    }
    async fn deployment_replicas(&self, _name: &str) -> Result<Option<(i32, i32)>, PortError> {
        Ok((!self.0.lock().no_minio).then_some((1, 1)))
    }
}

/// What each pod IP answers.
#[derive(Default)]
pub struct FakeStatus(
    pub Mutex<HashMap<String, Result<pb::PartitionStatus, PortError>>>,
    pub Mutex<Vec<(String, u64, bool)>>,
);

#[tonic::async_trait]
impl StatusSource for FakeStatus {
    async fn isolate(
        &self,
        _ip: &str,
        node: &str,
        term: u64,
        master: bool,
    ) -> Result<(), PortError> {
        self.1.lock().push((node.into(), term, master));
        Ok(())
    }

    async fn status(&self, ip: &str) -> Result<pb::PartitionStatus, PortError> {
        self.0
            .lock()
            .get(ip)
            .cloned()
            .unwrap_or_else(|| Err(PortError("connection refused".into())))
    }
}

pub fn pod(partition: u32, i: u32) -> PodInfo {
    PodInfo {
        name: format!("rations-p{partition}-{i}"),
        partition,
        ip: Some(format!("10.0.{partition}.{i}")),
        phase: "Running".into(),
        ready: true,
        created_unix_ms: Some(0),
        terminating: false,
    }
}

pub fn master(partition: u32, i: u32, generation: u64) -> pb::PartitionStatus {
    let replicas = (0..3)
        .filter(|&j| j != i)
        .map(|j| pb::ReplicaStatus {
            node: format!("rations-p{partition}-{j}"),
            lsn: 40,
            lag_ms: 3,
            in_sync: true,
            ..Default::default()
        })
        .collect();
    pb::PartitionStatus {
        partition,
        generation,
        master: format!("rations-p{partition}-{i}"),
        replicas,
        master_lsn: 42,
        last_uploaded_lsn: 40,
        last_change_reason: "failover".into(),
        last_change_unix_ms: 1_700_000_000_000,
        ..Default::default()
    }
}

pub fn replica(partition: u32, i: u32, master_i: u32, generation: u64) -> pb::PartitionStatus {
    pb::PartitionStatus {
        partition,
        generation,
        master: format!("rations-p{partition}-{master_i}"),
        replicas: vec![pb::ReplicaStatus {
            node: format!("rations-p{partition}-{i}"),
            lsn: 40,
            lag_ms: 0,
            in_sync: true,
            ..Default::default()
        }],
        master_lsn: 40,
        ..Default::default()
    }
}

pub fn lease(partition: u32, holder: &str, transitions: i64) -> LeaseInfo {
    LeaseInfo {
        partition,
        holder: Some(holder.into()),
        transitions: Some(transitions),
        renewed_unix_ms: Some(1_000),
    }
}

pub struct Fixture {
    pub kube: Arc<FakeKube>,
    pub status: Arc<FakeStatus>,
    pub app: axum::Router,
}

/// A healthy cluster: 2 partitions of 3 pods; pod 0 of each partition is the master.
pub fn fixture() -> Fixture {
    let kube = Arc::new(FakeKube::default());
    let status = Arc::new(FakeStatus::default());
    {
        let mut k = kube.0.lock();
        let mut s = status.0.lock();
        for p in 0..2 {
            for i in 0..3 {
                k.pods.push(pod(p, i));
                let st = if i == 0 {
                    master(p, 0, 1)
                } else {
                    replica(p, i, 0, 1)
                };
                s.insert(format!("10.0.{p}.{i}"), Ok(st));
            }
            k.leases.push(lease(p, &format!("rations-p{p}-0"), 0));
        }
    }
    let settings = Settings::parse_from(["rations-playground", "--release=rations"]);
    let playground = Arc::new(Playground::new(
        settings,
        kube.clone(),
        status.clone(),
        Arc::new(|| 10_000),
        Duration::ZERO,
    ));
    Fixture {
        kube,
        status,
        app: api::router(playground),
    }
}

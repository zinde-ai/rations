//! Turns what Kubernetes and the pods report into the [`ClusterView`]: a pure function, so
//! the role of every kind of pod is tested without a cluster.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use rations_server::pb;

use crate::model::{ClusterView, MinioView, PartitionView, PodView, Role};
use crate::ports::{LeaseInfo, PodInfo, PortError, StatefulSetInfo};

/// Everything one look at the cluster collected.
#[derive(Debug, Default)]
pub struct Inputs {
    /// The rations pods.
    pub pods: Vec<PodInfo>,
    /// The partitions' StatefulSets.
    pub statefulsets: Vec<StatefulSetInfo>,
    /// The leader leases.
    pub leases: Vec<LeaseInfo>,
    /// What each pod answered to `ClusterStatus`, by pod name; a pod that was not asked
    /// (no IP) has no entry.
    pub statuses: HashMap<String, Result<pb::PartitionStatus, PortError>>,
    /// The MinIO Deployment, if it was read.
    pub minio: Option<MinioView>,
}

/// The role of a pod from its own status.
///
/// `status` is `None` for a pod that is missing or did not answer. A replica counts as in
/// sync only when it says so itself and, if the master lists it, the master agrees
/// (`master_in_sync`).
pub fn derive_role(
    pod: &str,
    status: Option<&pb::PartitionStatus>,
    master_in_sync: Option<bool>,
) -> Role {
    let Some(status) = status else {
        return Role::Down;
    };
    if status.restoring {
        return Role::Restoring;
    }
    if !status.master.is_empty() && status.master == pod {
        return Role::Master;
    }
    let own = status
        .replicas
        .iter()
        .find(|r| r.node == pod)
        .is_some_and(|r| r.in_sync);
    if own && master_in_sync.unwrap_or(true) {
        Role::ReplicaInSync
    } else {
        Role::ReplicaSyncing
    }
}

/// The trailing number of a pod name (`rations-p0-2` is 2).
fn ordinal(name: &str) -> u64 {
    name.rsplit('-')
        .next()
        .and_then(|s| s.parse().ok())
        .unwrap_or(u64::MAX)
}

/// Builds the view from one look at the cluster.
pub fn build_view(release: &str, namespace: &str, now_ms: u64, inputs: &Inputs) -> ClusterView {
    let mut partitions: BTreeSet<u32> = BTreeSet::new();
    partitions.extend(inputs.statefulsets.iter().map(|s| s.partition));
    partitions.extend(inputs.pods.iter().map(|p| p.partition));
    partitions.extend(inputs.leases.iter().map(|l| l.partition));
    let partitions = partitions
        .into_iter()
        .map(|p| partition_view(p, now_ms, inputs))
        .collect();
    ClusterView {
        at_unix_ms: now_ms,
        release: release.to_owned(),
        namespace: namespace.to_owned(),
        shards_per_collection: inputs.statefulsets.iter().find_map(|s| s.shards),
        partitions,
        minio: inputs.minio.clone(),
    }
}

/// When the first of `pods` (creation time and applied LSN of each) may restore a partition that no
/// pod may lead, Unix milliseconds. A pod sees the lease run out one lease duration after the last
/// renewal, or after its own start if that was later. From then on a pod without data waits
/// one more lease duration, and a pod with data `orphanRestoreMs`.
///
/// `None` if a setting is unknown, or nobody holds the lease, so that its end is not known.
fn restore_due_ms(
    set: &StatefulSetInfo,
    lease: &LeaseInfo,
    pods: impl Iterator<Item = (u64, u64)>,
) -> Option<u64> {
    let duration = set.lease_duration_ms?;
    let orphan = set.orphan_restore_ms?.max(duration);
    let renewed = lease.renewed_unix_ms?;
    lease.holder.as_ref().filter(|h| !h.is_empty())?;
    pods.map(|(created, applied)| {
        let wait = if applied == 0 { duration } else { orphan };
        created
            .max(renewed)
            .saturating_add(duration)
            .saturating_add(wait)
    })
    .min()
}

fn partition_view(partition: u32, now_ms: u64, inputs: &Inputs) -> PartitionView {
    // Pods by name: the ones Kubernetes has, plus the ones the StatefulSet should have.
    let mut pods: BTreeMap<String, Option<&PodInfo>> = BTreeMap::new();
    for set in inputs
        .statefulsets
        .iter()
        .filter(|s| s.partition == partition)
    {
        for i in 0..set.replicas {
            pods.insert(format!("{}-{i}", set.name), None);
        }
    }
    for pod in inputs.pods.iter().filter(|p| p.partition == partition) {
        pods.insert(pod.name.clone(), Some(pod));
    }
    let mut names: Vec<&String> = pods.keys().collect();
    names.sort_by_key(|n| (ordinal(n), (*n).clone()));

    let lease = inputs.leases.iter().find(|l| l.partition == partition);
    let lease_holder = lease
        .and_then(|l| l.holder.clone())
        .filter(|h| !h.is_empty());

    let answer = |name: &str| -> Option<&pb::PartitionStatus> {
        inputs.statuses.get(name).and_then(|r| r.as_ref().ok())
    };

    // The master: a pod that says it is the master (the lease holder if several do).
    let claims: Vec<&String> = names
        .iter()
        .copied()
        .filter(|n| answer(n).is_some_and(|s| !s.master.is_empty() && s.master == **n))
        .collect();
    let master_pod: Option<&String> = claims
        .iter()
        .copied()
        .find(|n| lease_holder.as_deref() == Some(n.as_str()))
        .or_else(|| claims.first().copied());
    let master_status = master_pod.and_then(|n| answer(n));

    let mut views = Vec::with_capacity(names.len());
    for name in &names {
        let info = pods[*name];
        let status = answer(name);
        let master_entry = master_status
            .and_then(|m| m.replicas.iter().find(|r| r.node == **name))
            .cloned();
        let mut role = derive_role(name, status, master_entry.as_ref().map(|r| r.in_sync));
        // A second pod that still claims the master role (a stale one, shutting down) is not
        // the partition's master.
        let stale = role == Role::Master && master_pod != Some(*name);
        if stale {
            role = Role::ReplicaSyncing;
        }
        let own_entry = status.and_then(|s| s.replicas.iter().find(|r| r.node == **name));
        let (applied_lsn, lag_entries, lag_ms) = match (role, status) {
            (Role::Down, _) | (_, None) => (None, None, None),
            (Role::Master | Role::Restoring, Some(s)) => (Some(s.master_lsn), None, None),
            (_, Some(s)) => {
                let applied = own_entry.map_or(s.master_lsn, |r| r.lsn);
                let lag_entries = master_status.map(|m| m.master_lsn.saturating_sub(applied));
                let lag_ms = master_entry.as_ref().or(own_entry).map(|r| r.lag_ms);
                (Some(applied), lag_entries, lag_ms)
            }
        };
        let error = match (info, inputs.statuses.get(*name)) {
            (None, _) => Some("pod missing".to_owned()),
            (Some(_), Some(Ok(_))) if stale => {
                Some("also claims to be the master (stale)".to_owned())
            }
            (Some(_), Some(Err(e))) => Some(e.0.clone()),
            (Some(p), None) => Some(match &p.ip {
                None => format!("pod has no IP yet (phase {})", p.phase),
                Some(_) => "pod was not asked".to_owned(),
            }),
            (Some(_), Some(Ok(_))) => None,
        };
        views.push(PodView {
            name: (*name).clone(),
            role,
            present: info.is_some(),
            phase: info.map(|p| p.phase.clone()).unwrap_or_default(),
            ready: info.is_some_and(|p| p.ready),
            terminating: info.is_some_and(|p| p.terminating),
            age_secs: info
                .and_then(|p| p.created_unix_ms)
                .map(|c| now_ms.saturating_sub(c) / 1000),
            generation: status.map(|s| s.generation),
            applied_lsn,
            lag_entries,
            lag_ms,
            error,
        });
    }

    // The partition's numbers come from the master, or else from the reachable pod that
    // knows the highest generation.
    let best = master_status.or_else(|| {
        names
            .iter()
            .filter_map(|n| answer(n))
            .max_by_key(|s| s.generation)
    });
    let term = lease.map(|l| match l.transitions {
        Some(t) => u64::try_from(t).unwrap_or(0) + 1,
        None if lease_holder.is_some() => 1,
        None => 0,
    });
    let waiting = names
        .iter()
        .filter_map(|n| answer(n))
        .any(|s| s.waiting_for_eligible_replica);
    let restore_in_ms = waiting
        .then(|| {
            let set = inputs
                .statefulsets
                .iter()
                .find(|s| s.partition == partition)?;
            let running = views
                .iter()
                .filter(|v| !v.terminating)
                .filter_map(|v| Some((pods[&v.name]?.created_unix_ms?, v.applied_lsn?)));
            restore_due_ms(set, lease?, running)
        })
        .flatten()
        .map(|due| due.saturating_sub(now_ms));
    PartitionView {
        partition,
        master: master_pod.cloned(),
        lease_holder,
        term,
        lease_renewed_ms_ago: lease
            .and_then(|l| l.renewed_unix_ms)
            .map(|at| now_ms.saturating_sub(at)),
        generation: best.map(|s| s.generation),
        last_change_reason: best
            .map(|s| s.last_change_reason.clone())
            .unwrap_or_default(),
        last_change_unix_ms: best.map_or(0, |s| s.last_change_unix_ms),
        last_change_lsn: best.map_or(0, |s| s.last_change_lsn),
        master_lsn: master_status.map(|s| s.master_lsn),
        uploaded_lsn: master_status.map(|s| s.last_uploaded_lsn),
        upload_errors: master_status.map_or(0, |s| s.upload_errors),
        last_upload_error: master_status
            .map(|s| s.last_upload_error.clone())
            .unwrap_or_default(),
        restore_note: best.map(|s| s.restore_note.clone()).unwrap_or_default(),
        waiting_for_eligible_replica: waiting,
        restore_in_ms,
        // The status says 0 for a number it does not know.
        memory_used_bytes: master_status
            .map(|s| s.memory_used_bytes)
            .filter(|&bytes| bytes > 0),
        memory_limit_bytes: master_status
            .map(|s| s.memory_limit_bytes)
            .filter(|&bytes| bytes > 0),
        writes_refused: master_status.is_some_and(|s| s.writes_refused),
        pods: views,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn replica(node: &str, lsn: u64, lag_ms: u64, in_sync: bool) -> pb::ReplicaStatus {
        pb::ReplicaStatus {
            node: node.into(),
            lsn,
            lag_ms,
            in_sync,
            ..Default::default()
        }
    }

    fn master_status(name: &str, replicas: Vec<pb::ReplicaStatus>) -> pb::PartitionStatus {
        pb::PartitionStatus {
            partition: 0,
            generation: 2,
            master: name.into(),
            replicas,
            master_lsn: 100,
            last_uploaded_lsn: 90,
            last_change_reason: "failover".into(),
            last_change_unix_ms: 5000,
            ..Default::default()
        }
    }

    fn replica_status(me: &str, master: &str, applied: u64, in_sync: bool) -> pb::PartitionStatus {
        pb::PartitionStatus {
            partition: 0,
            generation: 2,
            master: master.into(),
            replicas: vec![replica(me, applied, 0, in_sync)],
            master_lsn: applied,
            ..Default::default()
        }
    }

    #[test]
    fn a_pod_waiting_for_an_eligible_replica_marks_the_partition() {
        let mut inputs = Inputs::default();
        inputs.statefulsets.push(StatefulSetInfo {
            partition: 0,
            name: "r-p0".into(),
            replicas: 2,
            shards: None,
            lease_duration_ms: Some(10_000),
            orphan_restore_ms: Some(60_000),
        });
        let waiting = pb::PartitionStatus {
            waiting_for_eligible_replica: true,
            ..replica_status("r-p0-1", "", 10, false)
        };
        inputs.statuses.insert("r-p0-1".into(), Ok(waiting));
        let view = build_view("r", "ns", 1_000, &inputs);
        assert!(view.partitions[0].waiting_for_eligible_replica);
        inputs
            .statuses
            .insert("r-p0-1".into(), Ok(replica_status("r-p0-1", "", 10, false)));
        let view = build_view("r", "ns", 1_000, &inputs);
        assert!(!view.partitions[0].waiting_for_eligible_replica);
    }

    #[test]
    fn a_waiting_partition_counts_down_to_its_restore() {
        let waiting = |name: &str, applied| pb::PartitionStatus {
            waiting_for_eligible_replica: true,
            ..replica_status(name, "", applied, false)
        };
        let mut inputs = Inputs {
            pods: vec![pod("r-p0-0", Some("1")), pod("r-p0-1", Some("2"))],
            statefulsets: vec![StatefulSetInfo {
                partition: 0,
                name: "r-p0".into(),
                replicas: 2,
                shards: None,
                lease_duration_ms: Some(10_000),
                orphan_restore_ms: Some(60_000),
            }],
            leases: vec![LeaseInfo {
                partition: 0,
                holder: Some("r-p0-0".into()),
                transitions: Some(3),
                renewed_unix_ms: Some(100_000),
            }],
            ..Default::default()
        };
        for name in ["r-p0-0", "r-p0-1"] {
            inputs.statuses.insert(name.into(), Ok(waiting(name, 508)));
        }
        let left =
            |inputs: &Inputs, now| build_view("r", "ns", now, inputs).partitions[0].restore_in_ms;
        // The lease runs out 10 s after its last renewal, and the 60 s begin.
        assert_eq!(left(&inputs, 130_000), Some(40_000));
        assert_eq!(left(&inputs, 200_000), Some(0));

        // Pods that restarted look at the lease from their own start on.
        for pod in &mut inputs.pods {
            pod.created_unix_ms = Some(125_000);
        }
        assert_eq!(left(&inputs, 130_000), Some(65_000));
        // One without data waits only a second lease duration.
        inputs
            .statuses
            .insert("r-p0-1".into(), Ok(waiting("r-p0-1", 0)));
        assert_eq!(left(&inputs, 130_000), Some(15_000));

        // A setting that is not known, a lease nobody holds, and a partition that does not wait.
        inputs.statefulsets[0].orphan_restore_ms = None;
        assert_eq!(left(&inputs, 130_000), None);
        inputs.statefulsets[0].orphan_restore_ms = Some(60_000);
        inputs.leases[0].holder = None;
        assert_eq!(left(&inputs, 130_000), None);
        inputs.leases[0].holder = Some("r-p0-0".into());
        for name in ["r-p0-0", "r-p0-1"] {
            let idle = replica_status(name, "", 508, false);
            inputs.statuses.insert(name.into(), Ok(idle));
        }
        assert_eq!(left(&inputs, 130_000), None);
    }

    #[test]
    fn a_partition_shows_the_masters_memory_and_whether_it_refuses_new_data() {
        let mut inputs = Inputs {
            pods: vec![pod("r-p0-0", Some("1")), pod("r-p0-1", Some("2"))],
            ..Default::default()
        };
        let master = pb::PartitionStatus {
            memory_used_bytes: 300,
            memory_limit_bytes: 1_000,
            writes_refused: true,
            ..master_status("r-p0-0", vec![])
        };
        let replica = replica_status("r-p0-1", "r-p0-0", 100, true);
        inputs.statuses.insert("r-p0-0".into(), Ok(master));
        inputs.statuses.insert("r-p0-1".into(), Ok(replica));
        let numbers = |inputs: &Inputs| {
            let p = &build_view("r", "ns", 1, inputs).partitions[0];
            (p.memory_used_bytes, p.memory_limit_bytes, p.writes_refused)
        };
        assert_eq!(numbers(&inputs), (Some(300), Some(1_000), true));

        // A master that does not know its memory, and a partition without a master.
        let unknown = master_status("r-p0-0", vec![]);
        inputs.statuses.insert("r-p0-0".into(), Ok(unknown));
        assert_eq!(numbers(&inputs), (None, None, false));
        inputs.statuses.remove("r-p0-0");
        assert_eq!(numbers(&inputs), (None, None, false));
    }

    #[test]
    fn roles() {
        let m = master_status("p0-0", vec![replica("p0-1", 99, 40, true)]);
        assert_eq!(derive_role("p0-0", Some(&m), None), Role::Master);
        let r = replica_status("p0-1", "p0-0", 99, true);
        assert_eq!(
            derive_role("p0-1", Some(&r), Some(true)),
            Role::ReplicaInSync
        );
        assert_eq!(derive_role("p0-1", Some(&r), None), Role::ReplicaInSync);
        // The master does not count it in sync, though it thinks so itself.
        assert_eq!(
            derive_role("p0-1", Some(&r), Some(false)),
            Role::ReplicaSyncing
        );
        let syncing = replica_status("p0-2", "p0-0", 10, false);
        assert_eq!(
            derive_role("p0-2", Some(&syncing), None),
            Role::ReplicaSyncing
        );
        let restoring = pb::PartitionStatus {
            master: "p0-0".into(),
            restoring: true,
            ..Default::default()
        };
        assert_eq!(derive_role("p0-0", Some(&restoring), None), Role::Restoring);
        assert_eq!(derive_role("p0-1", None, None), Role::Down);
    }

    fn pod(name: &str, ip: Option<&str>) -> PodInfo {
        PodInfo {
            name: name.into(),
            partition: 0,
            ip: ip.map(str::to_owned),
            phase: "Running".into(),
            ready: true,
            created_unix_ms: Some(1_000),
            terminating: false,
        }
    }

    #[test]
    fn view_of_a_partition_with_every_kind_of_pod() {
        let mut inputs = Inputs {
            pods: vec![
                pod("r-p0-0", Some("10.0.0.1")),
                pod("r-p0-1", Some("10.0.0.2")),
                pod("r-p0-2", Some("10.0.0.3")),
                pod("r-p0-3", None),
            ],
            statefulsets: vec![StatefulSetInfo {
                partition: 0,
                name: "r-p0".into(),
                replicas: 5,
                shards: Some(8),
                lease_duration_ms: None,
                orphan_restore_ms: None,
            }],
            leases: vec![LeaseInfo {
                partition: 0,
                holder: Some("r-p0-0".into()),
                transitions: Some(1),
                renewed_unix_ms: Some(59_000),
            }],
            ..Default::default()
        };
        inputs.statuses.insert(
            "r-p0-0".into(),
            Ok(master_status(
                "r-p0-0",
                vec![
                    replica("r-p0-1", 98, 30, true),
                    replica("r-p0-2", 10, 5000, false),
                ],
            )),
        );
        inputs.statuses.insert(
            "r-p0-1".into(),
            Ok(replica_status("r-p0-1", "r-p0-0", 98, true)),
        );
        inputs.statuses.insert(
            "r-p0-2".into(),
            Ok(replica_status("r-p0-2", "r-p0-0", 10, false)),
        );
        let view = build_view("r", "ns", 61_000, &inputs);
        assert_eq!(view.shards_per_collection, Some(8));
        let p = &view.partitions[0];
        assert_eq!(p.master.as_deref(), Some("r-p0-0"));
        assert_eq!(p.term, Some(2));
        assert_eq!(p.generation, Some(2));
        assert_eq!(p.lease_renewed_ms_ago, Some(2_000));
        assert_eq!(p.master_lsn, Some(100));
        assert_eq!(p.uploaded_lsn, Some(90));
        let roles: Vec<(&str, Role)> = p.pods.iter().map(|v| (v.name.as_str(), v.role)).collect();
        assert_eq!(
            roles,
            vec![
                ("r-p0-0", Role::Master),
                ("r-p0-1", Role::ReplicaInSync),
                ("r-p0-2", Role::ReplicaSyncing),
                ("r-p0-3", Role::Down),
                ("r-p0-4", Role::Down),
            ]
        );
        let in_sync = &p.pods[1];
        assert_eq!(in_sync.applied_lsn, Some(98));
        assert_eq!(in_sync.lag_entries, Some(2));
        assert_eq!(in_sync.lag_ms, Some(30));
        assert_eq!(in_sync.age_secs, Some(60));
        assert_eq!(p.pods[2].lag_ms, Some(5000));
        assert!(p.pods[3].present && p.pods[3].error.as_deref().unwrap().contains("no IP"));
        assert!(!p.pods[4].present);
        assert_eq!(p.pods[4].error.as_deref(), Some("pod missing"));
    }

    #[test]
    fn unreachable_pod_is_down_with_the_error() {
        let mut inputs = Inputs {
            pods: vec![pod("r-p0-0", Some("10.0.0.1"))],
            ..Default::default()
        };
        inputs
            .statuses
            .insert("r-p0-0".into(), Err(PortError("timed out".into())));
        let view = build_view("r", "ns", 1, &inputs);
        let p = &view.partitions[0];
        assert_eq!(p.master, None);
        assert_eq!(p.generation, None);
        assert_eq!(p.pods[0].role, Role::Down);
        assert_eq!(p.pods[0].error.as_deref(), Some("timed out"));
    }

    #[test]
    fn a_stale_second_master_is_shown_as_syncing() {
        let mut inputs = Inputs {
            pods: vec![pod("r-p0-0", Some("1")), pod("r-p0-1", Some("2"))],
            leases: vec![LeaseInfo {
                partition: 0,
                holder: Some("r-p0-1".into()),
                transitions: Some(1),
                renewed_unix_ms: None,
            }],
            ..Default::default()
        };
        inputs
            .statuses
            .insert("r-p0-0".into(), Ok(master_status("r-p0-0", vec![])));
        inputs
            .statuses
            .insert("r-p0-1".into(), Ok(master_status("r-p0-1", vec![])));
        let p = &build_view("r", "ns", 1, &inputs).partitions[0];
        assert_eq!(p.pods[0].role, Role::ReplicaSyncing);
        assert!(p.pods[0].error.as_deref().unwrap().contains("stale"));
        assert_eq!(p.pods[1].role, Role::Master);
    }

    #[test]
    fn two_claimed_masters_prefer_the_lease_holder() {
        let mut inputs = Inputs {
            pods: vec![pod("r-p0-0", Some("1")), pod("r-p0-1", Some("2"))],
            leases: vec![LeaseInfo {
                partition: 0,
                holder: Some("r-p0-1".into()),
                transitions: None,
                renewed_unix_ms: None,
            }],
            ..Default::default()
        };
        inputs
            .statuses
            .insert("r-p0-0".into(), Ok(master_status("r-p0-0", vec![])));
        inputs
            .statuses
            .insert("r-p0-1".into(), Ok(master_status("r-p0-1", vec![])));
        let view = build_view("r", "ns", 1, &inputs);
        assert_eq!(view.partitions[0].master.as_deref(), Some("r-p0-1"));
        assert_eq!(view.partitions[0].term, Some(1));
    }
}

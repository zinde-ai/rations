//! Whether a `StatefulSet` of a partition may be changed now, or its keys would be lost.
//!
//! Without volumes the keys are only in the pods. For each template Kubernetes replaces the pods one at
//! a time, the highest number first: it stops the highest pod that is not of the newest template and goes
//! on once all above are ready. It does not look at the lower ones. So a change that comes while the pods
//! still restart for the one before stops the highest pod at once, even if that is the only one that has
//! the keys. [`Rollout::keeps_keys`] says whether another pod has them and stays.
//!
//! A pod is taken to have the keys if the master says so and Kubernetes counts as many pods as ready. The
//! master may count one that has just died, and Kubernetes one that has just fallen behind.

use std::collections::BTreeSet;

use k8s_openapi::api::apps::v1::StatefulSet;

use crate::pb;

/// How far Kubernetes is with the pods of a `StatefulSet`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Rollout {
    /// How many pods there are to be.
    wanted: u32,
    /// How many there are.
    pub(crate) pods: u32,
    pub(crate) ready: u32,
    /// Kubernetes has seen the newest change.
    observed: bool,
    /// All pods are of the newest template, and none is being stopped.
    finished: bool,
}

fn count(number: Option<i32>) -> u32 {
    number.map_or(0, |number| u32::try_from(number).unwrap_or(0))
}

impl Rollout {
    pub(crate) fn of(set: &StatefulSet) -> Self {
        let status = set.status.clone().unwrap_or_default();
        // Kubernetes makes one if nothing is said.
        let wanted = count(set.spec.replicas.or(Some(1)));
        let pods = count(Some(status.replicas));
        Self {
            wanted,
            pods,
            ready: count(status.ready_replicas),
            observed: status.observed_generation >= set.metadata.generation,
            finished: pods == wanted && count(status.updated_replicas) == wanted,
        }
    }

    /// The keys are nowhere else: a restart loses them whenever it comes.
    pub(crate) fn is_single(&self) -> bool {
        self.wanted <= 1
    }

    /// Whether a pod that has the keys stays while Kubernetes stops the first one for a change to
    /// `replicas` pods. `up` are the numbers of the pods that have them ([`up_to_date`]).
    pub(crate) fn keeps_keys(&self, replicas: u32, up: &BTreeSet<u32>) -> bool {
        if !self.observed || self.ready as usize != up.len() {
            return false;
        }
        let stay = self.wanted.min(replicas);
        // With `podManagementPolicy: Parallel` Kubernetes deletes the surplus pods and stops pod 0 for
        // the change before in the same pass.
        if stay <= 1 && !self.finished {
            return false;
        }
        // The change stops the highest pod that stays, and all above.
        let stopped = stay.saturating_sub(1).max(1);
        let others: Vec<u32> = up.range(..stopped).copied().collect();
        match others[..] {
            [] => false,
            _ if self.finished => true,
            // It may be stopping one of them for the change before, unless it waits for one above.
            [other] => (other + 1..self.wanted).any(|above| !up.contains(&above)),
            _ => true,
        }
    }
}

/// The numbers of the pods of the `StatefulSet` called `set` that have all keys of the partition: the
/// master and the replicas in sync. None if the master did not answer, or restores.
pub(crate) fn up_to_date(status: &pb::PartitionStatus, set: &str) -> BTreeSet<u32> {
    // Only the master knows its replicas, and only it says how much memory it uses. The view of a
    // replica names the last master, which may be gone.
    if status.memory_used_bytes == 0 || status.restoring {
        return BTreeSet::new();
    }
    let in_sync = status.replicas.iter().filter(|replica| replica.in_sync);
    let nodes = in_sync.map(|replica| &replica.node).chain([&status.master]);
    let number = |node: &String| node.strip_prefix(set)?.strip_prefix('-')?.parse().ok();
    nodes.filter_map(number).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `updated` of `wanted` pods are of the newest template, and `ready` are ready.
    fn rollout(wanted: u32, updated: u32, ready: u32) -> Rollout {
        Rollout {
            wanted,
            pods: wanted,
            ready,
            observed: true,
            finished: updated == wanted,
        }
    }

    #[test]
    fn a_change_waits_until_another_pod_has_the_keys_and_stays() {
        for (wanted, updated, up, keeps, why) in [
            (2, 2, &[0, 1][..], true, "all is at rest"),
            (2, 2, &[1], false, "pod 0 has not copied the keys"),
            (2, 2, &[0], true, "pod 1 restarts, pod 0 has the keys"),
            (2, 1, &[0], true, "pod 1 has a bad image, so pod 0 stays"),
            (2, 1, &[0, 1], false, "pod 0 is stopped at any moment"),
            (2, 1, &[1], false, "pod 0 is being stopped"),
            (3, 1, &[0, 1, 2], true, "pod 1 is stopped, pod 0 stays"),
            (3, 2, &[0, 2], true, "it waits for pod 1 before pod 0"),
            (3, 1, &[1, 2], false, "pod 0 is down, pod 1 is next"),
            (3, 2, &[0, 1, 2], true, "pod 0 is stopped, pod 1 stays"),
            (3, 3, &[2], false, "only the highest"),
            (3, 3, &[], false, "nobody"),
        ] {
            let up: BTreeSet<u32> = up.iter().copied().collect();
            let rollout = rollout(wanted, updated, up.len() as u32);
            assert_eq!(rollout.keeps_keys(wanted, &up), keeps, "{wanted}: {why}");
        }
    }

    #[test]
    fn what_kubernetes_and_the_master_say_must_fit() {
        let both = BTreeSet::from([0, 1]);
        // The master still counts pod 0, which was replaced; or Kubernetes one that has fallen behind.
        assert!(!rollout(2, 2, 1).keeps_keys(2, &both));
        assert!(!rollout(2, 1, 2).keeps_keys(2, &BTreeSet::from([0])));
        let unseen = Rollout {
            observed: false,
            ..rollout(2, 2, 2)
        };
        assert!(!unseen.keeps_keys(2, &both));
    }

    #[test]
    fn fewer_pods_stop_all_above() {
        let up = |pods: &[u32]| pods.iter().copied().collect();
        assert!(rollout(3, 3, 2).keeps_keys(2, &up(&[0, 2])));
        assert!(!rollout(3, 3, 2).keeps_keys(2, &up(&[1, 2])));
        assert!(!rollout(2, 2, 1).keeps_keys(1, &up(&[1])));
        assert!(rollout(2, 2, 2).keeps_keys(1, &up(&[0, 1])));
        // Pod 0 is still to restart for the change before, and nobody else stays.
        assert!(!rollout(2, 1, 1).keeps_keys(1, &up(&[0])));
        assert!(!rollout(3, 1, 2).keeps_keys(1, &up(&[0, 1])));
        assert!(!rollout(3, 1, 2).keeps_keys(1, &up(&[0, 2])));
    }

    #[test]
    fn only_the_master_says_who_is_up_to_date() {
        let replica = |node: &str, in_sync| pb::ReplicaStatus {
            node: node.to_owned(),
            in_sync,
            ..Default::default()
        };
        let mut status = pb::PartitionStatus {
            master: "r-p1-2".to_owned(),
            replicas: vec![
                replica("r-p1-0", true),
                replica("r-p1-1", false),
                replica("r-p11-3", true),
            ],
            memory_used_bytes: 1,
            ..Default::default()
        };
        assert_eq!(up_to_date(&status, "r-p1"), BTreeSet::from([0, 2]));
        status.restoring = true;
        assert_eq!(up_to_date(&status, "r-p1"), BTreeSet::new());
        status.restoring = false;
        status.memory_used_bytes = 0;
        assert_eq!(up_to_date(&status, "r-p1"), BTreeSet::new());
    }
}

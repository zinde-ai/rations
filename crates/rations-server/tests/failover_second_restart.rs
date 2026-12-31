//! A replica restarts from a snapshot that was written under writes, writes another one before it has
//! applied all that the first one reflects, and restarts from that. The case with a new master that
//! has written little is in `failover.rs`.

mod failover_pods;
mod second_restart;

use std::sync::atomic::Ordering;

use failover_pods::{records, scratch, start_pod, wait_in_sync, LEASE};
use rations_server::MemoryElector;
use second_restart::{a_new_master_holds_what_the_replica_holds, restarted_while_resuming};

/// By now the log of the new master is longer than what the snapshots reflect.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_also_does_when_the_new_master_has_written_more_than_the_snapshot_reflects() {
    a_new_master_holds_what_the_replica_holds("second-long", 20).await;
}

/// Under the same master nothing is lost by it, and no full sync is needed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn under_the_same_master_a_second_restart_while_resuming_resumes() {
    let lease = MemoryElector::new(LEASE);
    let dir = scratch("second-same");
    let (a, _c, _, reflects) = restarted_while_resuming(&lease, &dir, false).await;
    assert_eq!(a.last_lsn(), reflects);
    a.answer_limit.store(u64::MAX, Ordering::Release);
    a.z().insert("changed", &[("color", b"late")]).unwrap();
    a.z().insert("removed", &[("color", b"late")]).unwrap();

    lease.restore("b");
    let b = start_pod("b", &lease, Some(&dir)).await;
    wait_in_sync(&b, &a).await;
    assert_eq!(a.node.term(), 1, "the same master in the same term");
    assert_eq!(b.node.full_syncs(), 0, "it resumed");
    assert_eq!(records(&b), records(&a));
    std::fs::remove_dir_all(dir).unwrap();
}

//! When a replica resumes, without a full sync: after a restart from its snapshot under the same
//! master, also from one that was written under writes, and after a failover if its data is that of
//! the log up to where it is.

mod failover_pods;

use std::sync::atomic::Ordering;

use failover_pods::{
    block_until, cluster, records, scratch, snapshot_under_writes, start_pod, started_at,
    wait_in_sync, wait_until, Pod, LEASE,
};
use rations_server::MemoryElector;

/// Writes that the snapshot of `replica` reflects past its LSN.
fn write_between(master: &Pod, replica: &Pod) {
    for i in 0..4 {
        let key = format!("between{i}");
        master.z().insert(&key, &[("color", b"between")]).unwrap();
    }
    master
        .z()
        .insert("changed", &[("color", b"between")])
        .unwrap();
    assert!(master.z().delete("removed"));
    block_until("the replica to hold the writes", || {
        replica.node.applied_lsn() == master.last_lsn()
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_restarted_from_a_snapshot_written_under_writes_resumes_under_the_same_master() {
    let lease = MemoryElector::new(LEASE);
    let dir = scratch("same");
    let (a, b, _c) = cluster(&lease, &dir).await;
    let reaches = snapshot_under_writes(&b, &dir, || write_between(&a, &b));
    b.crash();
    // Written while the replica is away, also to records that the snapshot has changed.
    a.z().insert("changed", &[("color", b"late")]).unwrap();
    a.z().insert("removed", &[("color", b"late")]).unwrap();
    assert!(a.z().delete("between0"));

    let b = start_pod("b", &lease, Some(&dir)).await;
    assert_eq!(started_at(&b), reaches);
    wait_in_sync(&b, &a).await;
    assert_eq!(a.node.term(), 1, "the same master in the same term");
    assert_eq!(b.node.full_syncs(), 0, "it resumed");
    assert_eq!(records(&b), records(&a));
    std::fs::remove_dir_all(dir).unwrap();
}

/// The replica gets only one of the entries that its snapshot reflects, and restarts again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_resumes_again_when_it_restarts_before_it_has_caught_up() {
    let lease = MemoryElector::new(LEASE);
    let dir = scratch("again");
    let (a, b, _c) = cluster(&lease, &dir).await;
    let reaches = snapshot_under_writes(&b, &dir, || {
        a.z().insert("first", &[("color", b"between")]).unwrap();
        // Too large for one message with the entry before it, and for the connection below.
        let large = vec![b'x'; 2 << 20];
        a.z().insert("large", &[("color", &large)]).unwrap();
        write_between(&a, &b);
    });
    b.crash();
    a.answer_limit.store(1 << 20, Ordering::Release);
    let b = start_pod("b", &lease, Some(&dir)).await;
    wait_until("b to apply the first entry", || {
        b.node.applied_lsn() == reaches + 1
    })
    .await;
    assert_eq!(b.node.full_syncs(), 0);
    b.crash();

    a.answer_limit.store(u64::MAX, Ordering::Release);
    let b = start_pod("b", &lease, Some(&dir)).await;
    wait_in_sync(&b, &a).await;
    assert_eq!(b.node.full_syncs(), 0, "it resumed");
    assert_eq!(records(&b), records(&a));
    std::fs::remove_dir_all(dir).unwrap();
}

/// Once it has applied all that its snapshot reflects, the snapshot does not matter any more: it
/// resumes from a new master like any replica in sync.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_it_has_caught_up_it_resumes_from_a_new_master_too() {
    let lease = MemoryElector::new(LEASE);
    let dir = scratch("caught-up");
    let (a, b, c) = cluster(&lease, &dir).await;
    snapshot_under_writes(&b, &dir, || write_between(&a, &b));
    b.crash();
    // Nothing is written meanwhile: the last entry is the last one that the snapshot reflects.
    let b = start_pod("b", &lease, Some(&dir)).await;
    wait_in_sync(&b, &a).await;
    wait_in_sync(&c, &a).await;

    // Only c can take over.
    a.stop_renewing().await;
    lease.cut_off("b");
    a.crash();
    wait_until("c to become the master", || c.node.is_master()).await;
    lease.restore("b");
    c.z().insert("later", &[("color", b"new")]).unwrap();
    wait_in_sync(&b, &c).await;
    assert_eq!(b.node.full_syncs(), 0, "it resumed twice");
    assert_eq!(records(&b), records(&c));
    std::fs::remove_dir_all(dir).unwrap();
}

/// Nothing was written while the snapshot was: it reflects nothing past its LSN.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_restarted_from_a_quiet_snapshot_resumes_under_the_same_master() {
    let lease = MemoryElector::new(LEASE);
    let dir = scratch("quiet");
    let (a, b, _c) = cluster(&lease, &dir).await;
    let reaches = b.node.applied_lsn();
    b.node.database().snapshot().unwrap();
    b.crash();
    a.z().insert("changed", &[("color", b"late")]).unwrap();
    a.z().insert("late", &[("color", b"late")]).unwrap();
    assert!(a.z().delete("removed"));

    let b = start_pod("b", &lease, Some(&dir)).await;
    assert_eq!(started_at(&b), reaches);
    wait_in_sync(&b, &a).await;
    assert_eq!(a.node.term(), 1, "the same master in the same term");
    assert_eq!(b.node.full_syncs(), 0, "it resumed");
    assert_eq!(records(&b), records(&a));
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_in_sync_resumes_from_a_new_master() {
    let lease = MemoryElector::new(LEASE);
    let dir = scratch("in-sync");
    let (a, b, c) = cluster(&lease, &dir).await;
    let before = b.node.full_syncs();
    a.z().insert("last", &[("color", b"old")]).unwrap();
    wait_in_sync(&b, &a).await;
    wait_in_sync(&c, &a).await;

    // Only c can take over.
    a.stop_renewing().await;
    lease.cut_off("b");
    a.crash();
    wait_until("c to become the master", || c.node.is_master()).await;
    assert_eq!(c.node.term(), 2);
    lease.restore("b");
    c.z().insert("later", &[("color", b"new")]).unwrap();
    wait_in_sync(&b, &c).await;
    assert_eq!(
        b.node.full_syncs(),
        before,
        "the failover cost no full sync"
    );
    assert_eq!(records(&b), records(&c));
    let _ = std::fs::remove_dir_all(dir);
}

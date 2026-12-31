//! A replica restarts from a snapshot that was written under writes, and a new master leads in
//! another term. Its log lacks entries that the snapshot reflects, and has its own at their LSNs.

mod failover_pods;

use std::sync::atomic::Ordering;

use failover_pods::{
    block_until, cluster, records, scratch, snapshot_under_writes, start_pod, started_at,
    wait_in_sync, wait_until, Pod, LEASE,
};
use rations_server::MemoryElector;

/// The master dies in slow motion: its lease runs out, but nobody can take it before the test lets a
/// replica reach the lease again.
async fn stop_renewing(master: &Pod, lease: &MemoryElector) {
    master.stop_renewing().await;
    for replica in ["b", "c"] {
        lease.cut_off(replica);
    }
}

/// The dead master's last writes, which `replica` gets and the next master does not: new records,
/// a changed one, and one that is gone.
fn write_what_only_the_dead_master_has(master: &Pod, replica: &Pod) {
    for i in 0..4 {
        let key = format!("dead{i}");
        master.z().insert(&key, &[("color", b"dead")]).unwrap();
    }
    master.z().insert("changed", &[("color", b"dead")]).unwrap();
    assert!(master.z().delete("removed"));
    block_until("the replica to hold the last writes", || {
        replica.node.applied_lsn() == master.last_lsn()
    });
}

/// `count` new records of the new master, named after `name`.
fn write_own(master: &Pod, name: &str, count: usize) {
    for i in 0..count {
        let key = format!("{name}{i}");
        master.z().insert(&key, &[("color", b"new")]).unwrap();
    }
}

/// The replica holds what the new master holds, got there with one full sync, and goes on
/// following it.
async fn holds_what_the_master_holds(replica: &Pod, master: &Pod) {
    wait_in_sync(replica, master).await;
    assert_eq!(records(replica), records(master));
    assert!(replica.z().exists("own0"));
    assert!(replica.z().exists("removed"));
    assert!(!replica.z().exists("dead0"));
    assert_eq!(replica.node.full_syncs(), 1, "one full sync");

    write_own(master, "later", 3);
    wait_in_sync(replica, master).await;
    assert_eq!(records(replica), records(master));
    assert_eq!(replica.node.full_syncs(), 1, "no second full sync");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_restarted_under_writes_holds_what_the_new_master_holds() {
    let lease = MemoryElector::new(LEASE);
    let dir = scratch("past");
    let (a, b, c) = cluster(&lease, &dir).await;
    stop_renewing(&a, &lease).await;
    let reaches = snapshot_under_writes(&b, &dir, || {
        a.z().insert("both", &[("color", b"both")]).unwrap();
        block_until("c to hold it", || c.node.applied_lsn() == a.last_lsn());
        c.follower.abort();
        write_what_only_the_dead_master_has(&a, &b);
    });
    let reflects = b.node.applied_lsn();
    b.crash();
    a.crash();
    lease.restore("c");
    wait_until("c to become the master", || c.node.is_master()).await;
    assert_eq!(c.node.term(), 2);
    assert_eq!(c.last_lsn(), reaches + 1, "c lacks what only a had");
    write_own(&c, "own", 3);
    assert!(c.last_lsn() < reflects, "all of them are at reflected LSNs");

    lease.restore("b");
    let b = start_pod("b", &lease, Some(&dir)).await;
    assert_eq!(started_at(&b), reaches);
    holds_what_the_master_holds(&b, &c).await;
    std::fs::remove_dir_all(dir).unwrap();
}

/// The new master has nothing past the LSN that the snapshot reaches, and by now its log is longer
/// than what the snapshot reflects.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_also_does_when_the_new_masters_log_ended_where_the_snapshot_reaches() {
    let lease = MemoryElector::new(LEASE);
    let dir = scratch("at");
    let (a, b, c) = cluster(&lease, &dir).await;
    stop_renewing(&a, &lease).await;
    let reaches = snapshot_under_writes(&b, &dir, || {
        c.follower.abort();
        write_what_only_the_dead_master_has(&a, &b);
    });
    let reflects = b.node.applied_lsn();
    b.crash();
    a.crash();
    lease.restore("c");
    wait_until("c to become the master", || c.node.is_master()).await;
    assert_eq!(c.last_lsn(), reaches);
    c.z().insert("changed", &[("color", b"new")]).unwrap();
    write_own(&c, "own", 20);
    assert!(c.last_lsn() > reflects);

    lease.restore("b");
    let b = start_pod("b", &lease, Some(&dir)).await;
    assert_eq!(started_at(&b), reaches);
    holds_what_the_master_holds(&b, &c).await;
    std::fs::remove_dir_all(dir).unwrap();
}

/// The replica resumes under the old master first, but gets only one of the entries that its
/// snapshot reflects before that master dies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_also_does_when_it_had_resumed_only_in_part_under_the_old_master() {
    let lease = MemoryElector::new(LEASE);
    let dir = scratch("part");
    let (a, b, c) = cluster(&lease, &dir).await;
    stop_renewing(&a, &lease).await;
    let reaches = snapshot_under_writes(&b, &dir, || {
        a.z().insert("both", &[("color", b"both")]).unwrap();
        block_until("c to hold it", || c.node.applied_lsn() == a.last_lsn());
        c.follower.abort();
        // Too large for one message with the entry before it, and for the connection below.
        let large = vec![b'x'; 2 << 20];
        a.z().insert("large", &[("color", &large)]).unwrap();
        write_what_only_the_dead_master_has(&a, &b);
    });
    b.crash();

    a.answer_limit.store(1 << 20, Ordering::Release);
    lease.restore("b");
    let b = start_pod("b", &lease, Some(&dir)).await;
    assert_eq!(started_at(&b), reaches);
    wait_until("b to apply the first entry", || {
        b.node.applied_lsn() == reaches + 1
    })
    .await;
    assert_eq!(b.node.full_syncs(), 0, "it resumes under the old master");
    a.crash();
    lease.restore("c");
    wait_until("c to become the master", || c.node.is_master()).await;
    assert_eq!(b.node.applied_lsn(), reaches + 1);
    assert_eq!(c.last_lsn(), reaches + 1);
    write_own(&c, "own", 3);

    holds_what_the_master_holds(&b, &c).await;
    assert!(!b.z().exists("large"));
    std::fs::remove_dir_all(dir).unwrap();
}

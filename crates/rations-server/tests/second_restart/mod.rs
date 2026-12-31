//! A replica that restarts from a snapshot that was written under writes, writes another one before
//! it has applied all that the first one reflects, and crashes. Needs `failover_pods` beside it.

use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use rations_server::MemoryElector;

use super::failover_pods::{
    block_until, cluster, records, scratch, snapshot_under_writes, start_pod, started_at,
    wait_in_sync, wait_until, Pod, LEASE,
};

/// The master `a` and its replica `c`, which lacks its last writes. With `taken_over`, `a` no longer
/// renews its lease and no replica sees it, so that `c` can take over once `a` has crashed. `a` then
/// feeds replicas only until the lease runs out. The replica `b` has crashed: it had restarted from a snapshot that reflects those writes, had
/// applied only the first entry of them, and has left a second snapshot. Also returns the LSN up to
/// which `b` had applied, and the newest one that it holds changes of.
pub async fn restarted_while_resuming(
    lease: &Arc<MemoryElector>,
    dir: &Path,
    taken_over: bool,
) -> (Pod, Pod, u64, u64) {
    let (a, b, c) = cluster(lease, dir).await;
    if taken_over {
        a.stop_renewing().await;
        for replica in ["b", "c"] {
            lease.cut_off(replica);
        }
    }
    let reaches = snapshot_under_writes(&b, dir, || {
        a.z().insert("both", &[("color", b"both")]).unwrap();
        block_until("c to hold it", || c.node.applied_lsn() == a.last_lsn());
        c.follower.abort();
        // Too large for one message with the entry before it, and for the connection below.
        let large = vec![b'x'; 2 << 20];
        a.z().insert("large", &[("color", &large)]).unwrap();
        for i in 0..4 {
            let key = format!("dead{i}");
            a.z().insert(&key, &[("color", b"dead")]).unwrap();
        }
        a.z().insert("changed", &[("color", b"dead")]).unwrap();
        assert!(a.z().delete("removed"));
        block_until("b to hold the last writes", || {
            b.node.applied_lsn() == a.last_lsn()
        });
    });
    let reflects = b.node.applied_lsn();
    b.crash();

    a.answer_limit.store(1 << 20, Ordering::Release);
    lease.restore("b");
    let b = start_pod("b", lease, Some(dir)).await;
    assert_eq!(started_at(&b), reaches);
    wait_until("b to apply the first entry", || {
        b.node.applied_lsn() == reaches + 1
    })
    .await;
    assert_eq!(b.node.full_syncs(), 0, "it resumes under the old master");
    b.node.database().snapshot().unwrap();
    assert_eq!(b.node.applied_lsn(), reaches + 1, "it is still resuming");
    b.crash();
    (a, c, reaches + 1, reflects)
}

/// The old master dies, and `c` leads with `own` entries of its own at the LSNs after `applied`.
pub async fn a_new_master_holds_what_the_replica_holds(name: &str, own: usize) {
    let lease = MemoryElector::new(LEASE);
    let dir = scratch(name);
    let (a, c, applied, _) = restarted_while_resuming(&lease, &dir, true).await;
    a.crash();
    lease.restore("c");
    wait_until("c to become the master", || c.node.is_master()).await;
    assert_eq!(c.node.term(), 2);
    assert_eq!(c.last_lsn(), applied, "c lacks what only a had");
    for i in 0..own {
        let key = format!("own{i}");
        c.z().insert(&key, &[("color", b"new")]).unwrap();
    }

    lease.restore("b");
    let b = start_pod("b", &lease, Some(&dir)).await;
    assert!(started_at(&b) <= applied, "it started from the second one");
    wait_in_sync(&b, &c).await;
    assert_eq!(records(&b), records(&c));
    assert!(b.z().exists("own0") && b.z().exists("removed"));
    assert!(!b.z().exists("dead0") && !b.z().exists("large"));
    assert_eq!(b.node.full_syncs(), 1, "one full sync");

    c.z().insert("later", &[("color", b"new")]).unwrap();
    wait_in_sync(&b, &c).await;
    assert_eq!(records(&b), records(&c));
    assert_eq!(b.node.full_syncs(), 1, "no second full sync");
    std::fs::remove_dir_all(dir).unwrap();
}

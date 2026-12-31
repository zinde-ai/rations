//! A replica counts as in sync only with every entry that was acknowledged without it.

#[path = "support/lease.rs"]
mod lease;

use std::sync::Arc;
use std::time::{Duration, Instant};

use lease::{database, insert, serve_node, status_of, wait_until, Pod, Reporter, COLLECTION};
use rations::schema::Schema;
use rations_server::pb::Acks;
use rations_server::{AckConfig, MemoryElector, Node};

const LAG_MAX: Duration = Duration::from_millis(1500);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_was_silent_is_in_sync_only_with_every_acknowledged_entry() {
    let db = database();
    db.create_collection(COLLECTION, Schema::new()).unwrap();
    let node = Arc::new(Node::new(db, "m").with_ack_config(AckConfig {
        replica_lag_max: LAG_MAX,
        ..AckConfig::default()
    }));
    let addr = serve_node(&node).await;
    let latest = || node.database().latest_lsn();
    let alive = Reporter::connect("alive", addr, node.term()).await;
    alive.keep_up_with(&node);
    let silent = Reporter::connect("silent", addr, node.term()).await;
    assert!(silent.applied(latest()).await.in_sync);

    tokio::time::sleep(LAG_MAX + LAG_MAX / 5).await;
    assert!(!status_of(addr, "silent").await.in_sync);
    let written = Instant::now();
    for key in ["one", "two", "three"] {
        insert(addr, key, Acks::All).await.unwrap();
    }
    // It lacks three entries, then one, all of them younger than the limit.
    for missing in [3, 1] {
        let ack = silent.applied(latest() - missing).await;
        assert!(
            !ack.in_sync,
            "in sync without {missing} acknowledged entries"
        );
        assert!(!status_of(addr, "silent").await.in_sync);
    }
    assert!(written.elapsed() < LAG_MAX, "the machine is too slow");
    assert!(silent.applied(latest()).await.in_sync);
    assert!(status_of(addr, "silent").await.in_sync);

    // From here on it is as any other replica: it may be a little behind.
    insert(addr, "four", Acks::Leader).await.unwrap();
    assert!(silent.applied(latest() - 1).await.in_sync);
}

/// A new master does not know which of its entries were acknowledged in the term before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_of_a_new_master_is_in_sync_only_with_all_that_the_master_began_with() {
    let db = database();
    db.create_collection(COLLECTION, Schema::new()).unwrap();
    db.create_collection("other", Schema::new()).unwrap();
    let lease = Duration::from_secs(10);
    let elector = MemoryElector::new(lease);
    let pod = Pod::start("m", db, elector, lease, lease, lease / 5).await;
    wait_until("m to lead", || pod.node.is_master()).await;
    let began_with = pod.node.database().latest_lsn();
    assert!(began_with >= 2);

    let replica = Reporter::connect("r", pod.addr, pod.node.term()).await;
    let ack = replica.applied(began_with - 1).await;
    assert!(!ack.in_sync && ack.lease_renewal.is_empty(), "{ack:?}");
    assert!(!status_of(pod.addr, "r").await.in_sync);
    assert!(replica.applied(began_with).await.in_sync);
}

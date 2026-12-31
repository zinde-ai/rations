//! Reports are numbered per replica process: one that arrives after a newer one changes nothing.

#[path = "support/lease.rs"]
mod lease;

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use lease::{
    database, insert, serve_node, status_of, wait_until, Pod, Relay, Reporter, COLLECTION,
};
use rations::schema::Schema;
use rations_server::pb::{Acks, AppliedAck, AppliedReport};
use rations_server::{AckConfig, MemoryElector, Node};

/// A master with a collection that counts a replica out after `lag_max`.
async fn master(lag_max: Duration) -> (Arc<Node>, SocketAddr) {
    let db = database();
    db.create_collection(COLLECTION, Schema::new()).unwrap();
    let node = Arc::new(Node::new(db, "m").with_ack_config(AckConfig {
        replica_lag_max: lag_max,
        ..AckConfig::default()
    }));
    let addr = serve_node(&node).await;
    (node, addr)
}

/// Sends the report `number` of the process of `replica`.
async fn send(replica: &Reporter, number: u64, applied: u64) -> AppliedAck {
    let report = AppliedReport {
        number,
        applied_lsn: applied,
        // Differs from report to report.
        memory_used_bytes: 1000 + number,
        ..replica.report.clone()
    };
    replica.send(report).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_older_report_does_not_take_applied_back() {
    let (node, addr) = master(Duration::from_secs(60)).await;
    let replica = Reporter::connect("r", addr, node.term()).await;
    let before = node.database().latest_lsn();
    send(&replica, 1, before).await;
    let write = tokio::spawn(insert(addr, "k", Acks::All));
    wait_until("the write", || node.database().latest_lsn() > before).await;
    let latest = node.database().latest_lsn();
    assert!(send(&replica, 3, latest).await.in_sync);
    write.await.unwrap().unwrap();

    send(&replica, 2, before).await;
    let status = status_of(addr, "r").await;
    assert_eq!((status.lsn, status.in_sync), (latest, true));
    assert_eq!(status.memory_used_bytes, 1003);

    // A full sync empties the replica: a newer report takes it back, and it is not in sync,
    // although it reports and the entries that it lacks are young.
    assert!(!send(&replica, 4, 0).await.in_sync);
    let status = status_of(addr, "r").await;
    assert_eq!((status.lsn, status.in_sync), (0, false));
    // The late report from before the full sync does not hide that.
    send(&replica, 3, latest).await;
    let status = status_of(addr, "r").await;
    assert_eq!((status.lsn, status.in_sync), (0, false));
    assert!(send(&replica, 5, latest).await.in_sync);

    // Another process with the same name counts from the start.
    let mut restarted = replica.clone();
    restarted.report.instance = 2;
    assert!(send(&restarted, 1, latest).await.in_sync);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_reports_do_not_keep_a_silent_replica_in_sync() {
    let lag_max = Duration::from_millis(500);
    let (node, addr) = master(lag_max).await;
    let replica = Reporter::connect("r", addr, node.term()).await;
    let latest = node.database().latest_lsn();
    assert!(send(&replica, 100, latest).await.in_sync);
    let started = Instant::now();
    let mut number = 0;
    while started.elapsed() < lag_max * 2 {
        number += 1;
        send(&replica, number.min(99), latest).await;
        tokio::time::sleep(lag_max / 10).await;
    }
    assert!(!status_of(addr, "r").await.in_sync);
    assert!(send(&replica, 101, latest).await.in_sync);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reports_of_an_older_version_have_no_number_and_all_count() {
    let lag_max = Duration::from_secs(60);
    let (node, addr) = master(lag_max).await;
    insert(addr, "k", Acks::Leader).await.unwrap();
    let replica = Reporter::connect("r", addr, node.term()).await;
    let latest = node.database().latest_lsn();
    for applied in [latest - 1, latest, latest - 1, latest] {
        assert!(send(&replica, 0, applied).await.in_sync);
        assert_eq!(status_of(addr, "r").await.lsn, applied);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_answer_to_a_late_report_names_no_renewal() {
    let lease = Duration::from_secs(10);
    let elector = MemoryElector::new(lease);
    let pod = Pod::start("m", database(), elector, lease, lease * 2, lease / 5).await;
    wait_until("m to lead", || pod.node.is_master()).await;
    let latest = pod.node.database().latest_lsn();
    let replica = Reporter::connect("r", pod.addr, pod.node.term()).await;
    assert!(!send(&replica, 2, latest).await.lease_renewal.is_empty());
    let late = send(&replica, 1, latest).await;
    assert!(late.lease_renewal.is_empty(), "{late:?}");
    assert!(!send(&replica, 3, latest).await.lease_renewal.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_goes_on_counting_its_reports_after_a_reconnect() {
    let lease = Duration::from_secs(10);
    let elector = MemoryElector::new(lease);
    let mut a = Pod::idle("a", database(), elector.clone(), lease, lease).await;
    let (relay, addr) = Relay::start(a.addr).await;
    a.holder.addr = addr.to_string();
    a.elect(lease / 5);
    wait_until("a to lead", || a.node.is_master()).await;
    let mut b = Pod::start("b", database(), elector, lease, lease, lease / 5).await;
    wait_until("reports", || relay.count() >= 5).await;
    b.stop_following().await;
    // One that was under way arrives.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let before = relay.count();
    b.follow();
    wait_until("more reports", || relay.count() >= before + 5).await;

    let numbers: Vec<u64> = relay.passed().iter().map(|p| p.report.number).collect();
    let distinct: BTreeSet<u64> = numbers.iter().copied().collect();
    assert_eq!(distinct.len(), numbers.len(), "{numbers:?}");
    assert!(!distinct.contains(&0), "{numbers:?}");
    let (earlier, later) = numbers.split_at(before);
    assert!(later.iter().min() > earlier.iter().max(), "{numbers:?}");
}

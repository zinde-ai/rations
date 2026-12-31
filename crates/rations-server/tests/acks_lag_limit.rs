//! A lag limit below the lease duration counts as the lease duration.

#[path = "support/lease.rs"]
mod lease;

use std::sync::Arc;
use std::time::{Duration, Instant};

use lease::{database, serve_node, status_of, wait_until, Pod, Reporter};
use rations_server::{AckConfig, MemoryElector, Node};

/// A master with a lease of `lease`, and a replica that is in sync, reports once and falls silent.
/// Returns the master, when the replica reported, and whether the verdict names a renewal.
async fn silent_replica(lease: Duration, lag_max: Duration) -> (Pod, Instant, bool) {
    let elector = MemoryElector::new(lease);
    let pod = Pod::start("m", database(), elector, lease, lag_max, lease / 5).await;
    wait_until("m to lead", || pod.node.is_master()).await;
    let replica = Reporter::connect("r", pod.addr, pod.node.term()).await;
    let reported = Instant::now();
    let ack = replica.applied(pod.node.database().latest_lsn()).await;
    assert!(ack.in_sync);
    (pod, reported, !ack.lease_renewal.is_empty())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lag_limit_below_the_lease_counts_as_the_lease() {
    let lease = Duration::from_secs(3);
    let (pod, reported, named) = silent_replica(lease, Duration::from_millis(200)).await;
    assert!(named, "the verdict names no renewal");
    // Longer than the setting, shorter than the lease.
    tokio::time::sleep(lease / 3).await;
    let status = status_of(pod.addr, "r").await;
    assert!(reported.elapsed() < lease, "the machine is too slow");
    assert!(status.in_sync, "{status:?}");
    tokio::time::sleep(lease).await;
    assert!(!status_of(pod.addr, "r").await.in_sync);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lag_limit_above_the_lease_is_used_as_it_is() {
    let (lease, lag_max) = (Duration::from_secs(1), Duration::from_secs(4));
    let (pod, reported, named) = silent_replica(lease, lag_max).await;
    assert!(named, "the verdict names no renewal");
    tokio::time::sleep(lease * 2).await;
    let status = status_of(pod.addr, "r").await;
    assert!(reported.elapsed() < lag_max, "the machine is too slow");
    assert!(status.in_sync, "{status:?}");
    tokio::time::sleep(lease * 5 / 2).await;
    assert!(!status_of(pod.addr, "r").await.in_sync);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_without_a_lease_uses_the_limit_as_it_is() {
    let lag_max = Duration::from_millis(200);
    let node = Arc::new(Node::new(database(), "m").with_ack_config(AckConfig {
        replica_lag_max: lag_max,
        ..AckConfig::default()
    }));
    let addr = serve_node(&node).await;
    let replica = Reporter::connect("r", addr, node.term()).await;
    assert!(replica.applied(0).await.in_sync);
    tokio::time::sleep(lag_max * 2).await;
    assert!(!status_of(addr, "r").await.in_sync);
}

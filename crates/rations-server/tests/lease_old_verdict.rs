//! A verdict that names the last renewal of a dead master does not grow too old to take over.

#[path = "support/lease.rs"]
mod lease;

use std::time::{Duration, Instant};

use lease::{database, wait_until, Pod};
use rations_server::MemoryElector;

const LEASE: Duration = Duration::from_secs(1);
const RENEW: Duration = Duration::from_millis(200);

/// The replica does not reach the lease from before the last renewal until long after the lease has
/// run out, and its last verdict is older than the lag limit several times over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_verdict_that_names_the_last_renewal_lets_a_replica_take_over_however_old_it_is() {
    let elector = MemoryElector::new(LEASE);
    let pod = |name| Pod::start(name, database(), elector.clone(), LEASE, LEASE, RENEW);
    let mut a = pod("a").await;
    wait_until("a to lead", || a.node.is_master()).await;
    let mut b = pod("b").await;
    b.in_sync_with(&a).await;

    b.link.cut();
    // The master renews a few times more, and `b` reports under the last of them.
    tokio::time::sleep(RENEW * 3).await;
    a.stop_election();
    tokio::time::sleep(RENEW * 2).await;
    b.stop_following().await;
    let last_verdict = Instant::now();
    tokio::time::sleep(LEASE * 3).await;
    assert!(!b.node.is_master());

    b.link.mend();
    wait_until("b to lead", || b.node.is_master()).await;
    assert!(last_verdict.elapsed() > LEASE * 3);
    assert_eq!(b.node.term(), 2);
}

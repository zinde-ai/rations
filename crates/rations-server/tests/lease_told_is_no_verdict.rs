//! A replica that was told of a renewal, but whose report about it got no answer, may not take the
//! lease over: only the master's answer promises that it waits for the replica.

#[path = "support/lease.rs"]
mod lease;
#[path = "support/lease_stream.rs"]
mod lease_stream;

use std::sync::atomic::Ordering;
use std::time::Duration;

use lease::{database, wait_until, Pod};
use lease_stream::{renew, Between};
use rations_server::MemoryElector;

const LEASE: Duration = Duration::from_secs(2);
const LOOKS: Duration = Duration::from_millis(50);
const NEVER: Duration = Duration::from_secs(600);

/// Lets the master `a` renew for the last time and die, with or without an answer to the reports
/// after that, and says whether `b` leads in the end.
async fn takes_over(answered: bool) -> bool {
    let elector = MemoryElector::new(LEASE);
    let mut a = Pod::idle("a", database(), elector.clone(), LEASE, NEVER).await;
    let (between, addr) = Between::start(a.addr).await;
    a.holder.addr = addr.to_string();
    a.elect(LEASE / 10);
    wait_until("a to lead", || a.node.is_master()).await;
    let b = Pod::start("b", database(), elector, LEASE, NEVER, LOOKS).await;
    b.in_sync_with(&a).await;

    if !answered {
        between.refuses.store(true, Ordering::Release);
        // The one that may have been on its way before is answered then.
        let refused = between.refused.load(Ordering::Acquire);
        wait_until("a refused report", || {
            between.refused.load(Ordering::Acquire) > refused
        })
        .await;
    }
    let last = renew(&mut a, NEVER).await;
    wait_until("b to be told", || between.renewals.lock().contains(&last)).await;
    if answered {
        wait_until("the verdict", || {
            let reports = between.reports.lock();
            reports.iter().any(|(_, ack)| ack.lease_renewal == last)
        })
        .await;
    }
    a.stop_election();
    // `b` looks many times after the lease has run out.
    tokio::time::sleep(LEASE * 2).await;
    b.node.is_master()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_was_only_told_of_a_renewal_does_not_take_over() {
    assert!(!takes_over(false).await, "b took over without a verdict");
    // With the answer it does, so it was the answer that was missing.
    assert!(takes_over(true).await, "b did not take over");
}

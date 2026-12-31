//! A replica that sees a new renewal in the lease reports to the master at once.

#[path = "support/lease.rs"]
mod lease;

use std::time::Duration;

use lease::{database, wait_until, Pod, Relay};
use rations_server::MemoryElector;

const LEASE: Duration = Duration::from_secs(60);
/// The regular reports of a replica that applies nothing come this far apart.
const REGULAR: Duration = Duration::from_millis(100);
const ROUNDS: usize = 10;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_renewal_brings_a_report_at_once() {
    let elector = MemoryElector::new(LEASE);
    // `a` renews only when the test says so.
    let mut a = Pod::idle("a", database(), elector.clone(), LEASE, LEASE * 2).await;
    let (relay, addr) = Relay::start(a.addr).await;
    a.holder.addr = addr.to_string();
    a.elect(LEASE);
    wait_until("a to lead", || a.node.is_master()).await;
    let looks = Duration::from_millis(2);
    let b = Pod::start("b", database(), elector.clone(), LEASE, LEASE * 2, looks).await;
    wait_until("b to be in sync", || b.node.is_eligible()).await;

    let mut waits = Vec::new();
    for _ in 0..ROUNDS {
        // Right after a regular report, so the next of those is far off.
        let (before, _) = b.link.seen().unwrap();
        let count = relay.count();
        wait_until("a regular report", || relay.count() > count).await;
        a.elect(LEASE);
        wait_until("b to see the renewal", || {
            b.link.seen().unwrap().0 != before
        })
        .await;
        let (renewal, seen) = b.link.seen().unwrap();
        let next = || relay.passed().into_iter().find(|passed| passed.at >= seen);
        wait_until("a report", || next().is_some()).await;
        waits.push(next().unwrap().at - seen);
        wait_until("a verdict that names the renewal", || {
            let last = relay.passed().pop().unwrap();
            last.ack.in_sync && last.ack.lease_renewal == renewal
        })
        .await;
    }
    // A busy machine may hold up a few of them. Without a report of its own, a renewal has to wait
    // for the regular one each time.
    let at_once = waits.iter().filter(|wait| **wait < REGULAR / 2).count();
    assert!(at_once > ROUNDS / 2, "the reports came after {waits:?}");
}

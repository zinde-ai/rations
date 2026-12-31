//! A master that renews its lease asks its replicas for a report, so a replica that does not look
//! at the lease has a verdict for the new renewal at once.

#[path = "support/lease.rs"]
mod lease;

use std::time::{Duration, Instant};

use lease::{database, wait_until, Api, Pod, Relay};

const LEASE: Duration = Duration::from_secs(600);
/// The regular reports of a replica that applies nothing come this far apart.
const REGULAR: Duration = Duration::from_millis(100);
const ROUNDS: usize = 10;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_master_asks_for_a_report_when_it_renews() {
    let api = Api::default();
    // `a` renews only when the test says so.
    let mut a = Pod::idle("a", database(), api.elector(LEASE), LEASE, LEASE * 2).await;
    let (relay, addr) = Relay::start(a.addr).await;
    a.holder.addr = addr.to_string();
    a.elect(LEASE);
    wait_until("a to lead", || a.node.is_master()).await;
    // `b` looks at the lease once, and not again while the test runs.
    let b = Pod::start("b", database(), api.elector(LEASE), LEASE, LEASE * 2, LEASE).await;
    b.in_sync_with(&a).await;
    let looked = b.link.seen().unwrap();

    let mut waits = Vec::new();
    for _ in 0..ROUNDS {
        // Right after a regular report, so the next of those is far off.
        let count = relay.count();
        wait_until("a regular report", || relay.count() > count).await;
        let before = a.link.seen().unwrap().0;
        a.elect(LEASE);
        wait_until("a to renew", || a.link.seen().unwrap().0 != before).await;
        let (renewal, renewed) = a.link.seen().unwrap();
        wait_until("a verdict that names the renewal", || {
            relay.passed().iter().any(|passed| {
                let ack = &passed.ack;
                ack.in_sync && ack.lease_renewal == renewal && ack.term == a.node.term()
            })
        })
        .await;
        waits.push(Instant::now() - renewed);
    }
    assert_eq!(b.link.seen().unwrap(), looked, "b looked at the lease");
    // A busy machine may hold up a few of them. Without being asked, `b` reports only when the
    // regular report is due.
    let at_once = waits.iter().filter(|wait| **wait < REGULAR / 2).count();
    assert!(at_once > ROUNDS / 2, "the verdicts came after {waits:?}");
}

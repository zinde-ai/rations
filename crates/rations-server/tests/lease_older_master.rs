//! A replica whose master is of an older version, and names no renewal on the stream, reports as
//! often as ever.

#[path = "support/lease.rs"]
mod lease;
#[path = "support/lease_stream.rs"]
mod lease_stream;

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use lease::{database, wait_until, Pod};
use lease_stream::{renew, Between};
use rations_server::MemoryElector;

const LEASE: Duration = Duration::from_secs(600);
/// The regular reports of a replica that applies nothing come this far apart.
const REGULAR: Duration = Duration::from_millis(100);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_master_that_tells_no_renewal_still_gets_regular_reports() {
    let elector = MemoryElector::new(LEASE);
    let mut a = Pod::idle("a", database(), elector.clone(), LEASE, LEASE * 2).await;
    let (between, addr) = Between::start(a.addr).await;
    between.older_master.store(true, Ordering::Release);
    a.holder.addr = addr.to_string();
    a.elect(LEASE);
    wait_until("a to lead", || a.node.is_master()).await;
    // `b` looks at the lease once, so nothing but the time brings a report.
    let b = Pod::start("b", database(), elector, LEASE, LEASE * 2, LEASE).await;
    b.in_sync_with(&a).await;

    between.reports.lock().clear();
    let begin = Instant::now();
    let mut renewal = String::new();
    for _ in 0..4 {
        renewal = renew(&mut a, LEASE).await;
        tokio::time::sleep(REGULAR * 5).await;
        assert!(b.node.is_eligible(), "b is no longer in sync");
    }
    let regular = begin.elapsed().as_millis() / REGULAR.as_millis();
    let reports = between.reports.lock().clone();

    assert!(
        reports.len() as u128 >= regular / 2,
        "{} reports in the time of {regular}",
        reports.len()
    );
    assert!(reports.iter().all(|(_, ack)| ack.in_sync), "{reports:?}");
    let mut gaps: Vec<Duration> = reports.windows(2).map(|two| two[1].0 - two[0].0).collect();
    gaps.sort();
    let usual = gaps[gaps.len() / 2];
    assert!(usual < REGULAR * 3 / 2, "the reports came {gaps:?} apart");
    // The regular reports find out about the renewal too.
    assert_eq!(reports.last().unwrap().1.lease_renewal, renewal);
    // The master did tell them, so it was `Between` that made it an older one.
    let told = between.renewals.lock().clone();
    assert!(told.contains(&renewal), "{renewal} is not in {told:?}");
}

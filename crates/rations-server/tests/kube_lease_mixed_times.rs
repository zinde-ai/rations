//! Pods with the old times (a lease of 10 s, renewed every 2 s) and the new ones (2 s and 500 ms) share
//! a lease during an upgrade: it lasts as long as its holder wrote.

#[path = "support/lease.rs"]
mod lease;
#[path = "support/quiet_master.rs"]
mod quiet_master;

use std::time::{Duration, Instant};

use lease::{database, wait_until, Api, Pod};
use quiet_master::goes_quiet;
use rations_server::{Holder, Intent};

const OLD: (Duration, Duration) = (Duration::from_secs(10), Duration::from_secs(2));
const NEW: (Duration, Duration) = (Duration::from_secs(2), Duration::from_millis(500));

/// How long after its first look a candidate set to `candidate` gets a lease that a holder set to
/// `holder` renews no more.
async fn lasts(holder: Duration, candidate: Duration) -> Duration {
    let api = Api::default();
    let (a, b) = (Holder::new("a", "a:1"), Holder::new("b", "b:1"));
    let taken = api.elector(holder).try_lead(&a, Intent::Campaign).await;
    assert_eq!(taken.unwrap().term, 1);
    let elector = api.elector(candidate);
    let first = Instant::now();
    loop {
        let state = elector.try_lead(&b, Intent::Campaign).await.unwrap();
        if state.holder.as_ref() == Some(&b) {
            assert_eq!(state.term, 2);
            return first.elapsed();
        }
        assert!(!state.expired, "expired, but not taken");
        assert!(first.elapsed() < Duration::from_secs(20), "never taken");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn a_lease_lasts_as_long_as_its_holder_wrote() {
    let (old, new) = tokio::join!(lasts(OLD.0, NEW.0), lasts(NEW.0, OLD.0));
    for (took, wrote) in [(old, OLD.0), (new, NEW.0)] {
        assert!(took >= wrote, "a lease of {wrote:?} taken after {took:?}");
        let late = took - wrote;
        assert!(late < Duration::from_millis(500), "{wrote:?}: {took:?}");
    }
}

/// How long after it saw the last renewal a replica leads, with the whole election of both pods.
async fn replica_leads_after(
    (held, renews): (Duration, Duration),
    (own, looks): (Duration, Duration),
) -> Duration {
    let api = Api::default();
    let lag_max = Duration::from_secs(10);
    let first = api.elector(held);
    let mut a = Pod::start("a", database(), first, held, lag_max, renews).await;
    wait_until("a to lead", || a.node.is_master()).await;
    let b = Pod::start("b", database(), api.elector(own), own, lag_max, looks).await;
    b.in_sync_with(&a).await;
    let seen = goes_quiet(&mut a, &b, renews).await;
    wait_until("b to lead", || b.node.is_master()).await;
    seen.elapsed()
}

#[tokio::test]
async fn a_replica_with_other_times_waits_for_the_lease_it_sees() {
    let (old, new) = tokio::join!(replica_leads_after(OLD, NEW), replica_leads_after(NEW, OLD));
    // The time of the look was taken a moment after the look itself.
    let early = Duration::from_millis(20);
    for (took, wrote) in [(old, OLD.0), (new, NEW.0)] {
        assert!(took + early > wrote, "{wrote:?}: taken after {took:?}");
        let late = took.saturating_sub(wrote);
        assert!(late < Duration::from_millis(600), "{wrote:?}: {took:?}");
    }
}

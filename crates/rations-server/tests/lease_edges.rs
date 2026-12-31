//! Who takes a released lease when the master could not tell its replica of the last renewal, and
//! when the lease changes while a replica takes it.

#[path = "support/lease.rs"]
mod lease;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use lease::{database, wait_until, Pod};
use parking_lot::Mutex;
use rations_server::{
    shutdown_master, ElectionError, Holder, Intent, LeaderElector, LeaseState, MemoryElector,
    DRAIN_MAX,
};

const LEASE: Duration = Duration::from_secs(6);
const RENEW: Duration = Duration::from_millis(200);

async fn pod(name: &str, elector: Arc<dyn LeaderElector>) -> Pod {
    Pod::start(name, database(), elector, LEASE, LEASE, RENEW).await
}

/// The master and its replica, which is in sync.
async fn master_and_replica(
    of_a: Arc<dyn LeaderElector>,
    of_b: Arc<dyn LeaderElector>,
) -> (Pod, Pod) {
    let a = pod("a", of_a).await;
    wait_until("a to lead", || a.node.is_master()).await;
    let b = pod("b", of_b).await;
    b.in_sync_with(&a).await;
    (a, b)
}

/// The replica is silent, but counts as in sync: the master waits for it as long as it may, and gives
/// the lease back all the same. The replica does not take it, and is no successor any more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silent_replica_holds_a_shutdown_up_for_the_drain_time_only_and_does_not_lead() {
    let elector = MemoryElector::new(LEASE);
    let (mut a, mut b) = master_and_replica(elector.clone(), elector.clone()).await;
    b.stop_following().await;
    // The master renews without it.
    tokio::time::sleep(RENEW * 3).await;
    a.stop_election();
    let started = Instant::now();
    let link = a.link.clone();
    assert!(shutdown_master(&a.node, link.as_ref(), &a.holder, DRAIN_MAX).await);
    let took = started.elapsed();
    assert!(took >= DRAIN_MAX, "released after {took:?}");
    assert!(took < DRAIN_MAX + Duration::from_secs(1), "{took:?}");

    wait_until("b to lose its eligibility", || !b.node.is_eligible()).await;
    tokio::time::sleep(RENEW * 5).await;
    assert!(!b.node.is_master());
    assert_eq!(elector.terms(), [(1, "a".to_owned())]);
}

/// The way of a replica to the lease. When it is armed, the master renews once more and releases
/// the lease right before the next attempt of the replica gets there.
#[derive(Debug)]
struct ChangedBefore {
    elector: Arc<MemoryElector>,
    armed: AtomicBool,
    master: Mutex<Option<Holder>>,
}

#[tonic::async_trait]
impl LeaderElector for ChangedBefore {
    async fn try_lead(&self, me: &Holder, intent: Intent) -> Result<LeaseState, ElectionError> {
        if self.armed.swap(false, Ordering::AcqRel) {
            let master = self.master.lock().clone().unwrap();
            self.elector.try_lead(&master, Intent::Campaign).await?;
            self.elector.release(&master, 1).await?;
        }
        self.elector.try_lead(me, intent).await
    }

    async fn mark_restored(
        &self,
        me: &Holder,
        term: u64,
        lsn: u64,
    ) -> Result<LeaseState, ElectionError> {
        self.elector.mark_restored(me, term, lsn).await
    }

    async fn release(&self, me: &Holder, term: u64) -> Result<LeaseState, ElectionError> {
        self.elector.release(me, term).await
    }
}

/// The verdict named the renewal that the replica saw at its last look, and the lease is free when
/// it looks again: that there was one more renewal in between shows only in the lease itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renewal_and_a_release_between_two_looks_do_not_go_unnoticed() {
    let elector = MemoryElector::new(LEASE);
    let way = Arc::new(ChangedBefore {
        elector: elector.clone(),
        armed: AtomicBool::new(false),
        master: Mutex::new(None),
    });
    let (mut a, mut b) = master_and_replica(elector.clone(), way.clone()).await;
    a.stop_election();
    // `b` sees the last renewal and has a verdict that names it.
    tokio::time::sleep(RENEW * 3).await;
    b.stop_following().await;
    *way.master.lock() = Some(a.holder.clone());
    way.armed.store(true, Ordering::Release);

    wait_until("b to look", || !way.armed.load(Ordering::Acquire)).await;
    wait_until("b to lose its eligibility", || !b.node.is_eligible()).await;
    tokio::time::sleep(RENEW * 5).await;
    assert!(!b.node.is_master());
    assert_eq!(elector.terms(), [(1, "a".to_owned())]);
}

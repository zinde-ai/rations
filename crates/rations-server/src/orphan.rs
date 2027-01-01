//! A replica that has lost its master, and answers reads in its place.
//!
//! A replica that was in sync when its stream from the master ended is an [`Orphan`] until it is in
//! sync again or leads itself. It stays ready and serves `REPLICA_OK` reads. It also answers the
//! reads that are for the master, but only if the pod that asks has found no master among the pods of
//! the partition and says so ([`NO_MASTER`]), and only while no master feeds it.
//!
//! It is an orphan no more, and not ready, once it
//!
//! * has to replace its data, or cannot follow its master ([`Node::unfit`]);
//! * sees that the master goes on renewing its lease while none feeds it ([`Node::watch_orphan`]): it
//!   is cut off from a master that lives.
//!
//! An orphan is not in sync ([`Node::is_synced`]), and nothing here counts for who may take the lease
//! over. Without elections there are no orphans.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use tonic::metadata::MetadataMap;
use tonic::Status;

use crate::election::LeaseState;
use crate::Node;

/// The metadata key by which a pod says that no pod of the partition answered its read as the master,
/// so that a replica may. A pod of an older version ignores it and refuses.
pub(crate) const NO_MASTER: &str = "x-rations-no-master";

/// Whether the sender of a read found no master for it.
pub(crate) fn no_master(metadata: &MetadataMap) -> bool {
    metadata.contains_key(NO_MASTER)
}

/// What a replica knows since it lost its master.
#[derive(Debug)]
pub(crate) struct Orphan {
    /// Names the data: another time after entries of a master may have changed it.
    as_of: Instant,
    /// When it last lost a master, that of `term`, or learned of that term if that was later.
    since: Instant,
    term: u64,
    /// The first renewal that it saw in the lease later than a lease duration after `since`.
    late_renewal: Option<String>,
    /// Whether a master feeds it, which it has not caught up with yet.
    fed: bool,
}

/// The right to answer one read in place of the master; see [`Node::still_stands_in`].
#[derive(Debug)]
pub(crate) struct StandIn(Instant);

impl Node {
    /// The stream from the master has ended: a replica that was in sync is an orphan from now on. One
    /// that was an orphan and fed by that master is one anew.
    pub(crate) fn lose_master(&self) {
        // Before the lock, which is also taken with that of the cluster held.
        let (master, term) = {
            let cluster = self.cluster.read();
            (cluster.master, cluster.term)
        };
        let mut orphan = self.orphan.lock();
        let synced = self.synced.swap(false, Ordering::AcqRel);
        if master || self.lease_nanos.load(Ordering::Relaxed) == 0 {
            return;
        }
        let now = Instant::now();
        if synced || orphan.as_ref().is_some_and(|orphan| orphan.fed) {
            *orphan = Some(Orphan {
                as_of: now,
                since: now,
                term,
                late_renewal: None,
                fed: false,
            });
        }
    }

    /// A master feeds this replica: reads are for that one.
    pub(crate) fn find_master(&self) {
        if let Some(orphan) = self.orphan.lock().as_mut() {
            orphan.fed = true;
        }
    }

    /// The replica has caught up with its master.
    pub(crate) fn join_master(&self) {
        let mut orphan = self.orphan.lock();
        self.synced.store(true, Ordering::Release);
        *orphan = None;
    }

    /// The replica is not in sync, and its data is not to be served: it is replaced, or is not what
    /// the master has. Also when its role changes.
    pub(crate) fn unfit(&self) {
        let mut orphan = self.orphan.lock();
        self.synced.store(false, Ordering::Release);
        *orphan = None;
    }

    /// Looks whether the master that an orphan lost lives: `lease`, asked for at `asked`, shows a
    /// renewal that was made more than a lease duration after the loss. For a master of another term
    /// the time starts anew, so that the replica can come to follow it. While a master feeds the
    /// replica, it is not cut off, however long it takes to catch up.
    pub(crate) fn watch_orphan(&self, lease: &LeaseState, asked: Instant) {
        let limit = Duration::from_nanos(self.lease_nanos.load(Ordering::Relaxed));
        let mut slot = self.orphan.lock();
        let Some(orphan) = slot.as_mut().filter(|orphan| !orphan.fed) else {
            return;
        };
        if lease.term > orphan.term {
            orphan.term = lease.term;
            orphan.since = Instant::now();
            orphan.late_renewal = None;
        }
        let Some(renewal) = lease.renewal.as_ref().filter(|_| !lease.expired) else {
            return;
        };
        if lease.term < orphan.term || asked.saturating_duration_since(orphan.since) <= limit {
            return;
        }
        match &orphan.late_renewal {
            // It may be from before that time.
            None => orphan.late_renewal = Some(renewal.clone()),
            Some(late) if late != renewal => {
                *slot = None;
                eprintln!(
                    "rations-server: {} is cut off from a master that lives, and answers no reads",
                    self.name
                );
            }
            Some(_) => {}
        }
    }

    /// Whether a replica holds complete data that it may serve: it is in sync, or an orphan.
    pub(crate) fn is_current(&self) -> bool {
        // Under the lock, as one can turn into the other.
        let orphan = self.orphan.lock();
        self.is_synced() || orphan.is_some()
    }

    /// Names the data of an orphan, for what is kept of it.
    pub(crate) fn orphaned_at(&self) -> Option<Instant> {
        self.orphan.lock().as_ref().map(|orphan| orphan.as_of)
    }

    /// For a read from another pod, before it: the right to answer it in place of the master, if its
    /// sender found none. `None`: the read is for a master, which this node may be. Fails if this
    /// replica may not stand in.
    pub(crate) fn stand_in(&self, metadata: &MetadataMap) -> Result<Option<StandIn>, Status> {
        if !no_master(metadata) || self.is_master() {
            return Ok(None);
        }
        let orphan = self.orphan.lock();
        match orphan.as_ref().filter(|orphan| !orphan.fed) {
            Some(orphan) => Ok(Some(StandIn(orphan.as_of))),
            None => Err(Status::unavailable(
                "this replica has a master, or not all of the data; try again",
            )),
        }
    }

    /// After a read: fails if this node did not stand in for the master all the time, as its data may
    /// have been replaced. The caller then checks by the slot table whether the partition holds what
    /// was read, so this reads the store if slots may be changing owner: the master may have handed
    /// some over just before it was lost.
    pub(crate) async fn still_stands_in(&self, stand_in: Option<StandIn>) -> Result<(), Status> {
        let Some(StandIn(as_of)) = stand_in else {
            return Ok(());
        };
        if let Some(router) = &self.router {
            router.settle_moving().await?;
        }
        let orphan = self.orphan.lock();
        match orphan.as_ref().filter(|o| !o.fed && o.as_of == as_of) {
            Some(_) => Ok(()),
            None => Err(Status::unavailable(
                "a master was found during the read; try again",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use rations::db::{Config, Database};
    use tonic::metadata::MetadataValue;

    use super::*;

    const LEASE: Duration = Duration::from_millis(100);

    fn replica() -> Node {
        let node = Node::elected(Database::new(Config::default()), "r");
        let nanos = u64::try_from(LEASE.as_nanos()).unwrap();
        node.lease_nanos.store(nanos, Ordering::Relaxed);
        node
    }

    fn lease(term: u64, renewal: &str) -> LeaseState {
        LeaseState {
            holder: None,
            term,
            generation: 1,
            change_reason: String::new(),
            change_unix_ms: 0,
            change_lsn: 0,
            expired: false,
            expires_in: Some(LEASE),
            renewal: Some(renewal.to_owned()),
        }
    }

    fn asked_without_master() -> MetadataMap {
        let mut metadata = MetadataMap::new();
        metadata.insert(NO_MASTER, MetadataValue::from_static("1"));
        metadata
    }

    #[tokio::test]
    async fn a_read_counts_only_if_no_master_fed_the_replica_meanwhile() {
        let node = replica();
        let metadata = asked_without_master();
        // It never caught up.
        node.lose_master();
        assert!(!node.is_current() && node.stand_in(&metadata).is_err());
        // In sync: the master is the one to ask.
        node.join_master();
        assert!(node.is_current() && node.stand_in(&metadata).is_err());

        node.lose_master();
        assert!(node.is_current() && !node.is_synced());
        assert!(node.stand_in(&MetadataMap::new()).unwrap().is_none());
        let quiet = node.stand_in(&metadata).unwrap();
        assert!(node.still_stands_in(quiet).await.is_ok());
        let early = node.stand_in(&metadata).unwrap();
        // A master feeds it, and is lost before the replica has caught up.
        node.find_master();
        assert!(node.is_current() && node.stand_in(&metadata).is_err());
        node.lose_master();
        assert!(node.stand_in(&metadata).is_ok());
        assert!(node.still_stands_in(early).await.is_err());

        node.unfit();
        node.lose_master();
        assert!(!node.is_current() && node.stand_in(&metadata).is_err());
    }

    #[test]
    fn a_new_term_gives_an_orphan_another_lease_duration() {
        let node = replica();
        node.join_master();
        node.lose_master();
        std::thread::sleep(LEASE * 2);
        // The first renewal seen that late may be an old one, and a dead master makes no other.
        for _ in 0..3 {
            node.watch_orphan(&lease(0, "a"), Instant::now());
            assert!(node.is_current());
        }
        for renewal in ["b", "c", "d"] {
            node.watch_orphan(&lease(1, renewal), Instant::now());
            assert!(node.is_current(), "{renewal}");
        }
        std::thread::sleep(LEASE * 2);
        node.watch_orphan(&lease(1, "e"), Instant::now());
        assert!(node.is_current());
        node.watch_orphan(&lease(1, "f"), Instant::now());
        assert!(!node.is_current());
    }

    #[test]
    fn a_replica_that_a_master_feeds_is_not_cut_off() {
        let node = replica();
        let metadata = asked_without_master();
        node.join_master();
        node.lose_master();
        node.find_master();
        // It catches up for long, and the master goes on renewing.
        let found = Instant::now();
        for n in 1..10 {
            node.watch_orphan(&lease(0, &format!("fed {n}")), found + LEASE * n);
            assert!(node.is_current(), "not ready after {n} lease durations");
            assert!(!node.is_synced() && node.stand_in(&metadata).is_err());
        }

        // It loses that master too, which renews all the same: the time runs from this loss.
        std::thread::sleep(LEASE * 2);
        let lost = Instant::now();
        node.lose_master();
        for n in 0..5 {
            node.watch_orphan(&lease(0, &format!("early {n}")), lost + LEASE);
            assert!(node.is_current() && !node.is_synced());
        }
        let late = Instant::now() + LEASE * 2;
        // Maybe made in the first lease duration.
        node.watch_orphan(&lease(0, "late 1"), late);
        assert!(node.is_current());
        node.watch_orphan(&lease(0, "late 2"), late);
        assert!(!node.is_current() && node.stand_in(&metadata).is_err());
    }

    /// The master may have handed slots over just before it was lost.
    #[tokio::test]
    async fn while_slots_may_move_a_read_counts_only_with_the_table_of_the_store() {
        use crate::router::RouterConfig;
        use crate::slot_store::{MemorySlotStore, SlotStore};
        use crate::slots::SlotTable;
        use std::sync::Arc;

        let pods = vec![vec!["a:1".to_owned()], vec!["b:1".to_owned()]];
        let still = SlotTable::first(pods.clone()).unwrap();
        let one = SlotTable::first(pods[..1].to_vec()).unwrap();
        let waiting = one.with_pods(pods.clone()).unwrap();
        let moved = waiting.with_moved(&[0], 1).unwrap();
        // One that no router can use, as if the store could not be read.
        let bad = moved.with_pods(vec![pods[0].clone(), vec!["not an address".to_owned()]]);
        let bad = bad.unwrap();
        for (own, stored, counts) in [
            (&still, &bad, true),
            (&waiting, &bad, false),
            (&waiting, &moved, true),
        ] {
            let store = Arc::new(MemorySlotStore::default());
            store.replace(None, stored).await.unwrap();
            let router = crate::Router::new(RouterConfig::of_table(0, own)).unwrap();
            let router = Arc::new(router.with_store(store));
            let node = replica().with_router(Arc::clone(&router));
            node.join_master();
            node.lose_master();
            let stand_in = node.stand_in(&asked_without_master()).unwrap();
            assert_eq!(node.still_stands_in(stand_in).await.is_ok(), counts);
            if own == &waiting && counts {
                assert_eq!(*router.table(), moved);
            }
        }
    }

    /// Entries of a master that was found and lost again do not tell what is kept of the definitions.
    #[test]
    fn the_indexes_are_read_again_after_a_master_fed_the_replica() {
        use crate::commands::index;

        let node = replica();
        let indexes = || index::held(&node).unwrap().len();
        let define = |name: &str| {
            let words = format!("FT.CREATE {name} ON HASH PREFIX 1 {name}: SCHEMA f TAG");
            let words: Vec<_> = words.split(' ').map(|w| w.as_bytes().to_vec()).collect();
            let def = index::parse_create(&words).unwrap();
            let reserved = &crate::commands::keys::is_reserved;
            rations::registry::create(&node.db, &def, crate::reserved::HASHES, reserved).unwrap();
        };
        define("a");
        node.join_master();
        node.lose_master();
        assert_eq!(indexes(), 1);
        node.find_master();
        define("b");
        node.lose_master();
        assert_eq!(indexes(), 2);
    }

    /// As today: there is no failover that the reads have to bridge.
    #[test]
    fn a_replica_of_a_fixed_master_does_not_stand_in() {
        let node = Node::replica(Database::new(Config::default()), "r", "m:1");
        node.join_master();
        node.lose_master();
        assert!(!node.is_current());
    }
}

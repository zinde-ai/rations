//! What a pod may still answer itself while slots change owner.
//!
//! * **Writes** take a [`Pass`] before they are applied and keep it until they are. The pass is
//!   given only for keys that the partition holds, in one step with that check, so a [`Hold`] on
//!   some slots knows when the last write to them that was let in is done. A write that is held
//!   waits, at most for the longest pause, and is checked again.
//! * **Reads** are checked again after they ran ([`Router::settle`]). While the pod does not know
//!   whether its table has been replaced ([`Gate::in_doubt`]), that reads the store, except for keys
//!   that cannot have moved ([`Gate::in_doubt_about`]).
//! * **Reads over all keys** leave out what the partition no longer holds. In which table's sense
//!   is marked in the database ([`Node::reading`]).
//!
//! A pod is in doubt while its own change of the table is under way, and after it was promoted: the
//! master before it may have changed the table, or may have sent a change that has not arrived.
//! [`confirm`] ends the doubt.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::sync::Notify;
use tonic::Status;

use crate::router::Router;
use crate::slot_store::{Replaced, SlotStoreError};
use crate::slots::SlotSet;
use crate::Node;

/// The right to apply a write that was checked; ends when dropped.
#[derive(Debug, Default)]
pub(crate) struct Pass(#[allow(dead_code)] Option<Arc<()>>); // Only counted, never read.

/// What a write is about.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Touches<'a> {
    /// These keys.
    Keys(&'a [&'a str]),
    /// What every partition has (an index, a collection), by the slot table of this version if it
    /// is known.
    All(Option<u64>),
}

#[derive(Debug)]
enum Held {
    All,
    Slots(Arc<SlotSet>),
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum Doubt {
    #[default]
    None,
    /// The holder of the [`Hold`] waits for the store's answer.
    Asking,
    /// [`confirm`] has to ask.
    Open,
}

#[derive(Debug, Default)]
struct State {
    held: Option<Held>,
    doubt: Doubt,
    /// How often [`Gate::question`] was called.
    questions: u64,
    /// Cloned into every pass; replaced by a hold, which then counts the passes before it.
    inside: Arc<()>,
}

/// See the module docs.
#[derive(Debug, Default)]
pub(crate) struct Gate {
    state: Mutex<State>,
    /// Whether `state.doubt` is any, for the reads.
    doubt: AtomicBool,
    opened: Notify,
}

impl Gate {
    /// Whether the table of this pod may have been replaced without it knowing.
    pub(crate) fn in_doubt(&self) -> bool {
        self.doubt.load(Ordering::SeqCst)
    }

    /// Whether this pod may not know who holds one of `keys`; `None`: any key. A change of its own
    /// is only about the slots it hands over; after a promotion any may have moved.
    pub(crate) fn in_doubt_about(&self, keys: Option<&[&str]>) -> bool {
        if !self.in_doubt() {
            return false;
        }
        let state = self.state.lock();
        match (&state.held, keys) {
            _ if state.doubt == Doubt::None => false,
            (Some(Held::Slots(slots)), Some(keys)) => keys.iter().any(|key| slots.has_key(key)),
            _ => true,
        }
    }

    fn set_doubt(&self, state: &mut State, doubt: Doubt) {
        state.doubt = doubt;
        self.doubt.store(doubt != Doubt::None, Ordering::SeqCst);
    }

    /// Holds every write until [`confirm`] has read the table.
    pub(crate) fn question(&self) {
        let mut state = self.state.lock();
        state.held = Some(Held::All);
        state.questions += 1;
        self.set_doubt(&mut state, Doubt::Open);
    }

    /// The question that [`confirm`] has to answer, if there is one.
    pub(crate) fn asked(&self) -> Option<u64> {
        let state = self.state.lock();
        (state.doubt == Doubt::Open).then_some(state.questions)
    }

    fn answer(&self, question: u64) {
        let mut state = self.state.lock();
        if state.doubt == Doubt::Open && state.questions == question {
            state.held = None;
            self.set_doubt(&mut state, Doubt::None);
            self.opened.notify_waiters();
        }
    }

    /// Holds the writes to `slots`, and those to what every partition has, until the result is
    /// dropped. `None` if some are held already.
    pub(crate) fn hold(&self, slots: Arc<SlotSet>) -> Option<Hold<'_>> {
        let mut state = self.state.lock();
        if state.held.is_some() || state.doubt != Doubt::None {
            return None;
        }
        state.held = Some(Held::Slots(slots));
        Some(Hold {
            gate: self,
            before: std::mem::take(&mut state.inside),
        })
    }
}

/// Holds writes back; see [`Gate::hold`]. Dropped, it lets them go on, unless it is not known what
/// became of a change of the table: they then wait for [`confirm`].
#[derive(Debug)]
pub(crate) struct Hold<'a> {
    gate: &'a Gate,
    before: Arc<()>,
}

impl Hold<'_> {
    /// Whether every write that was let in before is applied.
    pub(crate) fn is_quiet(&self) -> bool {
        Arc::strong_count(&self.before) == 1
    }

    /// From here on the table may be replaced. `false` if this pod was promoted meanwhile.
    pub(crate) fn ask(&self) -> bool {
        let mut state = self.gate.state.lock();
        let ours = state.doubt == Doubt::None;
        if ours {
            self.gate.set_doubt(&mut state, Doubt::Asking);
        }
        ours
    }

    /// The store has answered, and the router has the table it holds.
    pub(crate) fn answered(&self) {
        let mut state = self.gate.state.lock();
        if state.doubt == Doubt::Asking {
            self.gate.set_doubt(&mut state, Doubt::None);
        }
    }
}

impl Drop for Hold<'_> {
    fn drop(&mut self) {
        let mut state = self.gate.state.lock();
        match state.doubt {
            Doubt::None => {
                state.held = None;
                self.gate.opened.notify_waiters();
            }
            // `hand_over::tend` looks for it.
            Doubt::Asking => self.gate.set_doubt(&mut state, Doubt::Open),
            Doubt::Open => {}
        }
    }
}

impl Router {
    /// A pass for a write, `None` while it is held; the refusal if this partition does not hold a
    /// key, or if the write is by another table.
    fn enter(&self, touches: Touches<'_>) -> Result<Option<Pass>, Status> {
        let state = self.gate.state.lock();
        let held = match (&state.held, touches) {
            (None, _) => false,
            (Some(Held::All), _) | (_, Touches::All(_)) => true,
            (Some(Held::Slots(slots)), Touches::Keys(keys)) => {
                keys.iter().any(|key| slots.has_key(key))
            }
        };
        if held {
            return Ok(None);
        }
        match touches {
            Touches::Keys(keys) => self.check_keys(keys.iter().copied())?,
            Touches::All(version) => self.check_version(version)?,
        }
        Ok(Some(Pass(Some(Arc::clone(&state.inside)))))
    }
}

impl Node {
    /// Lets a write in, for which [`check_writable`](Self::check_writable) has let this pod answer.
    /// While its keys are on their way to another partition it waits, at most for the longest pause.
    pub(crate) async fn admit(&self, touches: Touches<'_>) -> Result<Pass, Status> {
        let Some(router) = &self.router else {
            return Ok(Pass::default());
        };
        let deadline = tokio::time::Instant::now() + self.handover_pause;
        let mut waited = false;
        loop {
            // Registered before the look, so that no opening is missed.
            let opened = router.gate.opened.notified();
            tokio::pin!(opened);
            opened.as_mut().enable();
            if let Some(pass) = router.enter(touches)? {
                if waited {
                    // The lease may have run out meanwhile.
                    drop(self.check_writable()?);
                }
                return Ok(pass);
            }
            waited = true;
            if tokio::time::timeout_at(deadline, opened).await.is_err() {
                return Err(Status::unavailable(
                    "it is not known yet which partition holds the key; try again",
                ));
            }
        }
    }

    /// To be held during a read over all keys, checked before and after it by the version of the
    /// table: what [`view`](Self::view) shows meanwhile is right for that table.
    pub(crate) async fn reading(self: &Arc<Self>) -> Result<Arc<()>, Status> {
        let Some(router) = &self.router else {
            return Ok(Arc::default());
        };
        loop {
            if let Some(reading) = router.reading() {
                return Ok(reading);
            }
            let node = Arc::clone(self);
            crate::service::blocking(move || {
                node.mark();
                Ok(())
            })
            .await?;
        }
    }

    /// Marks the records of slots that this partition does not hold, if the table asks for it.
    pub(crate) fn mark(&self) {
        let Some(router) = &self.router else {
            return;
        };
        let _one = self.marking.lock();
        if let Some(foreign) = router.unmarked() {
            self.mark_foreign(router, foreign);
        }
    }

    fn mark_foreign(&self, router: &Router, foreign: Arc<SlotSet>) {
        router.set_marked(None);
        let rule = Arc::clone(&foreign);
        self.db
            .set_leaving(move |collection, key| rule.places(collection, key));
        router.set_marked(Some(foreign));
    }

    /// Marks what this partition will not hold by the next table, while reads still show it.
    /// Fails while there is something left of what it handed over before.
    pub(crate) fn mark_ahead(&self, foreign: Arc<SlotSet>) -> Result<(), String> {
        let router = self.router.as_ref().ok_or("this node has no slot table")?;
        let _one = self.marking.lock();
        if router.is_marked(&foreign) && !router.hides() {
            return Ok(());
        }
        if router.hides() {
            if router.unmarked().is_some() || self.db.leaving_key().is_some() {
                return Err("records of an earlier hand-over are still to be deleted".to_owned());
            }
            // Nothing is hidden now, so it makes no difference to a read that runs. But one that
            // hides what is marked must not see the marks to come.
            let reads = router.show_all();
            let start = Instant::now();
            while Arc::strong_count(&reads) > 1 {
                if start.elapsed() > Duration::from_secs(30) {
                    return Err("a read takes too long".to_owned());
                }
                std::thread::sleep(Duration::from_millis(2));
            }
        }
        self.mark_foreign(router, foreign);
        Ok(())
    }

    /// Whether this partition still has records of slots that it handed over.
    pub(crate) fn is_cleaning(&self) -> bool {
        let Some(router) = &self.router else {
            return false;
        };
        router.hides() && (router.unmarked().is_some() || self.db.leaving_key().is_some())
    }

    /// `collection` as a read over all keys sees it: without the records that this partition no
    /// longer holds, but with those it still does and is about to hand over.
    pub(crate) fn view(&self, collection: rations::collection::Collection) -> Seen {
        match &self.router {
            Some(router) if router.hides() => collection,
            _ => collection.with_leaving(),
        }
    }
}

type Seen = rations::collection::Collection;

/// Ends the doubt of `node` about its table: reads the store, and takes over the table it holds.
///
/// If a partition waits for slots, a master may have sent a table that gives it some and died, or
/// given up waiting for the answer. It must not arrive later, so `node` replaces the table by the
/// same one with a higher version first: of the two only one can win. It does so whether it counts
/// as the master yet or not: the doubt of a promotion begins before that. If the router cannot use
/// the table, the doubt stays.
pub(crate) async fn confirm(node: &Node) -> Result<(), SlotStoreError> {
    let Some(router) = &node.router else {
        return Ok(());
    };
    let Some(question) = router.gate.asked() else {
        return Ok(());
    };
    if let Some(store) = router.store() {
        if let Some(mut table) = store.read().await? {
            let bad = |e: crate::RouterError| SlotStoreError(e.0);
            // First, so that nothing is written again and again for a table that is of no use.
            router.set_table(table.clone()).map_err(bad)?;
            if table.has_waiting() {
                let next = table.with_pods(table.pods().to_vec()).map_err(bad)?;
                table = match store.replace(Some(table.version()), &next).await? {
                    Replaced::Written => next,
                    // Somebody else's change: the one before it is as dead.
                    Replaced::Lost(held) => held,
                };
            }
            router.set_table(table).map_err(bad)?;
        }
    }
    router.gate.answer(question);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::router::RouterConfig;
    use crate::slots::{slot_of, SlotTable};

    fn node(pause: u64) -> Node {
        let (db, router) = parts();
        Node::new(db, "a")
            .with_router(Arc::new(router))
            .with_handover_pause(Duration::from_millis(pause))
    }

    fn parts() -> (rations::db::Database, Router) {
        let pods = vec![vec!["a:1".to_owned()], vec!["b:1".to_owned()]];
        let first = SlotTable::first(pods[..1].to_vec()).unwrap();
        let config = RouterConfig::of_table(0, &first.with_pods(pods).unwrap());
        let db = rations::db::Database::new(rations::db::Config::default());
        (db, Router::new(config).unwrap())
    }

    fn lamp() -> Arc<SlotSet> {
        Arc::new(SlotSet::new(&[slot_of("lamp")]).unwrap())
    }

    #[tokio::test]
    async fn a_hold_waits_for_the_writes_before_it_and_holds_those_after_it() {
        let node = node(20);
        let gate = &node.router.as_ref().unwrap().gate;
        let before = node.admit(Touches::Keys(&["lamp"])).await.unwrap();
        let hold = gate.hold(lamp()).unwrap();
        assert!(!hold.is_quiet() && gate.hold(lamp()).is_none());
        // Other keys go on, and do not count.
        let _other = node.admit(Touches::Keys(&["desk"])).await.unwrap();
        for touches in [Touches::Keys(&["desk", "lamp"]), Touches::All(None)] {
            let late = node.admit(touches).await.unwrap_err();
            assert_eq!(late.code(), tonic::Code::Unavailable);
        }
        drop(before);
        assert!(hold.is_quiet());
        drop(hold);
        node.admit(Touches::Keys(&["lamp"])).await.unwrap();
    }

    #[tokio::test]
    async fn a_held_write_is_checked_by_the_table_that_ended_the_hold() {
        let node = node(10_000);
        let router = Arc::clone(node.router.as_ref().unwrap());
        let hold = router.gate.hold(lamp()).unwrap();
        let end = async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            assert!(hold.ask() && router.gate.in_doubt());
            let next = router.table().with_moved(&[slot_of("lamp")], 1).unwrap();
            router.set_table(next).unwrap();
            hold.answered();
            drop(hold);
        };
        let (write, ()) = tokio::join!(node.admit(Touches::Keys(&["lamp"])), end);
        assert_eq!(write.unwrap_err().code(), tonic::Code::FailedPrecondition);
        assert!(!router.gate.in_doubt());
    }

    #[tokio::test]
    async fn an_unknown_outcome_keeps_the_writes_held_until_it_is_confirmed() {
        let node = node(10);
        let gate = &node.router.as_ref().unwrap().gate;
        let hold = gate.hold(lamp()).unwrap();
        assert!(hold.ask());
        drop(hold);
        assert!(gate.in_doubt());
        assert!(node.admit(Touches::Keys(&["lamp"])).await.is_err());
        node.admit(Touches::Keys(&["desk"])).await.unwrap();
        // Nor does a read of another key need the table.
        assert!(gate.in_doubt_about(Some(&["desk", "lamp"])) && gate.in_doubt_about(None));
        assert!(!gate.in_doubt_about(Some(&["desk"])));
        // A promotion holds everything, and an answer to an older question does not count.
        let old = gate.asked().unwrap();
        gate.question();
        gate.answer(old);
        assert!(gate.in_doubt_about(Some(&["desk"])));
        assert!(node.admit(Touches::Keys(&["desk"])).await.is_err());
        confirm(&node).await.unwrap();
        node.admit(Touches::Keys(&["desk", "lamp"])).await.unwrap();
        assert!(!gate.in_doubt());
    }

    /// A promotion asks before the node counts as the master, and may be answered at once.
    #[tokio::test]
    async fn a_node_about_to_lead_makes_sure_that_no_older_change_can_arrive() {
        use crate::slot_store::{MemorySlotStore, SlotStore};
        let (db, router) = parts();
        let store = Arc::new(MemorySlotStore::default());
        let table = (*router.table()).clone();
        store.replace(None, &table).await.unwrap();
        let router = Arc::new(router.with_store(store.clone()));
        let node = Node::elected(db, "a").with_router(Arc::clone(&router));
        router.gate.question();
        confirm(&node).await.unwrap();
        assert!(!router.gate.in_doubt());
        assert!(router.table().version() > table.version());
        let late = table.with_moved(&[slot_of("lamp")], 1).unwrap();
        let late = store.replace(Some(table.version()), &late).await.unwrap();
        assert!(matches!(late, Replaced::Lost(_)), "{late:?}");
    }

    #[tokio::test]
    async fn a_table_that_cannot_be_used_leaves_the_doubt() {
        use crate::slot_store::{MemorySlotStore, SlotStore};
        let (db, router) = parts();
        let store = Arc::new(MemorySlotStore::default());
        let good = router.table().pods().to_vec();
        let mut pods = good.clone();
        pods[1] = vec!["not an address".to_owned()];
        let bad = router.table().with_pods(pods).unwrap();
        store.replace(None, &bad).await.unwrap();
        let router = Arc::new(router.with_store(store.clone()));
        let node = Node::new(db, "a").with_router(Arc::clone(&router));
        router.gate.question();
        assert!(confirm(&node).await.is_err());
        assert!(router.gate.in_doubt());
        assert_eq!(store.read().await.unwrap().as_ref(), Some(&bad));
        let next = bad.with_pods(good).unwrap();
        store.replace(Some(bad.version()), &next).await.unwrap();
        confirm(&node).await.unwrap();
        assert!(!router.gate.in_doubt());
    }
}

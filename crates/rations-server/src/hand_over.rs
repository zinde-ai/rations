//! Slots change owner: [`hand_over`], run by the pods of the partition that gives them away, and
//! what every pod does before and after ([`tend`]).
//!
//! The new partition copies the slots ([`copy_slots`](crate::copy_slots)). When the copy is nearly
//! complete, the master that has them:
//!
//! 1. marks the moving records, so that reads by the next table leave them out from its first
//!    moment on ([`Node::mark_ahead`]);
//! 2. holds the writes to them, and waits until those let in before are applied;
//! 3. has the copy end once it and its replicas in sync have the last of these, and with an S3 sink
//!    the store has them too;
//! 4. replaces the slot table, if it is still the one it knows.
//!
//! The table alone says who holds a slot. Up to step 4 nothing has changed, whoever dies; after it
//! the partition no longer holds the slots, and whoever leads it deletes the records ([`tend`]), with
//! an S3 sink not before the store has the new table ([`saved_table`](crate::saved_table)).
//! A master that is promoted reads the table first, and makes sure that no change of the one
//! before it can still arrive ([`confirm`]).

use std::sync::Arc;
use std::time::Duration;

use rations::db::Database;
use tokio::sync::watch;
use tokio::time::Instant;
use tonic::{Request, Status};

use crate::gate::confirm;
use crate::pb::copy_step_request::Step;
use crate::pb::replication_client::ReplicationClient;
use crate::pb::split_status::Step as SplitStep;
use crate::reserved::COPY_MARKS;
use crate::router::{Router, RouterError, Target};
use crate::service::blocking;
use crate::sink::stored_up_to;
use crate::slot_store::Replaced;
use crate::slots::{SlotSet, SlotTable};
use crate::{pb, Node};

/// How often a pod looks what there is to do, and asks how far a copy is.
const POLL: Duration = Duration::from_millis(50);
/// The most log entries that a copy may be behind when the writes are held.
const SMALL_LAG: u64 = 1000;
/// The same for what the S3 store has of the copy, which is uploaded about ten times a second.
const SMALL_STORE_LAG: u64 = 10_000;
/// How long the S3 store may lack more of a complete copy before that is an error, to be logged.
const STORE_PATIENCE: Duration = Duration::from_secs(10);
/// The first and the longest wait after a hand-over that did not work out.
const RETRY_START: Duration = Duration::from_millis(200);
const RETRY_MAX: Duration = Duration::from_secs(30);
/// The most records deleted in one step after a hand-over, and the wait before the next one.
const CLEAN_STEP: usize = 500;
const CLEAN_PAUSE: Duration = Duration::from_millis(1);
/// How long to wait before the slot table is asked for again.
const CONFIRM_RETRY: Duration = Duration::from_millis(200);
/// How long the answer about a copy may take while no write waits for it.
const ANSWER: Duration = Duration::from_secs(5);

/// Why slots stay where they are, with an S3 sink.
const NOT_IN_STORE: &str = "the copy is not in the S3 store yet";

/// Gives `slots` to the partition `to`, which holds none and copies them
/// ([`copy_slots`](crate::copy_slots)), at one moment and without losing a write.
///
/// Run it on every pod of the partition that has the slots: only the master acts, and a new master
/// goes on where the slot table is. It waits for the copy. Near the end, writes to these slots, and
/// changes of collections and indexes, wait for at most
/// [`Node::with_handover_pause`]; if the new partition does not have everything by then, they go on
/// here and the hand-over is tried again later. Reads are answered all the time.
///
/// Returns when the slot table gives all the slots to `to`; the pods then delete the records by
/// themselves, a few at a time. Runs until then or until the future is dropped. Fails if the
/// hand-over is impossible: the node has no router or its router no store
/// ([`Router::with_store`]), a slot is neither this partition's nor already `to`'s, or this
/// partition would keep none.
///
/// ```
/// use std::sync::Arc;
/// use rations::db::{Config, Database};
/// use rations_server::{hand_over, Node};
///
/// # tokio::runtime::Runtime::new()?.block_on(async {
/// let node = Node::new(Database::new(Config::default()), "a");
/// let error = hand_over(Arc::new(node), 1, vec![0, 2]).await.unwrap_err();
/// assert!(error.to_string().contains("no slot table"));
/// # });
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub async fn hand_over(node: Arc<Node>, to: u32, slots: Vec<u32>) -> Result<(), RouterError> {
    let router = match &node.router {
        Some(router) if router.store().is_some() => Arc::clone(router),
        _ => return Err(RouterError("this node keeps no slot table".into())),
    };
    let moving = Arc::new(SlotSet::new(&slots)?);
    let _status = ClearStatus(&node);
    let mut wait = RETRY_START;
    let mut said = String::new();
    loop {
        if router.table().has_moved_to(node.partition, to, &slots)? {
            return Ok(());
        }
        if !node.is_leading() || router.gate.in_doubt() {
            set_split(&node, None);
            wait = RETRY_START;
            tokio::time::sleep(POLL).await;
            continue;
        }
        let mut run = Run {
            node: &node,
            router: &router,
            to,
            slots: &slots,
            moving: &moving,
            term: node.term(),
            ended: None,
        };
        if let Err(why) = run.attempt().await {
            if why != said {
                eprintln!("rations-server: handing slots over to partition {to}: {why}");
                said = why;
            }
            let next_try = Instant::now() + wait;
            // If it is not done by then, the next try sees that the copy is still ended.
            let _ = tokio::time::timeout_at(next_try, run.resume_ended()).await;
            tokio::time::sleep_until(next_try).await;
            wait = (wait * 2).min(RETRY_MAX);
        }
    }
}

fn set_split(node: &Node, status: Option<pb::SplitStatus>) {
    *node.split.lock() = status;
}

/// Takes the status back when a hand-over ends, however it does.
struct ClearStatus<'a>(&'a Node);

impl Drop for ClearStatus<'_> {
    fn drop(&mut self) {
        set_split(self.0, None);
    }
}

/// One try to hand slots over, by the master of `term`.
struct Run<'a> {
    node: &'a Arc<Node>,
    router: &'a Arc<Router>,
    to: u32,
    slots: &'a [u32],
    moving: &'a Arc<SlotSet>,
    term: u64,
    /// The id of the END that this try may have sent, if the slots did not move.
    ended: Option<u64>,
}

impl Run<'_> {
    fn status(&self, step: SplitStep, copied_lsn: u64) {
        let status = pb::SplitStatus {
            step: step.into(),
            to: self.to,
            copied_lsn,
        };
        set_split(self.node, Some(status));
    }

    /// Asks the master of the new partition.
    async fn ask(
        &self,
        step: Step,
        change: impl FnOnce(&mut pb::CopyStepRequest),
        limit: Duration,
    ) -> Result<pb::CopyStepReply, String> {
        let mut message = pb::CopyStepRequest {
            step: step.into(),
            slots: self.slots.to_vec(),
            term: self.term,
            epoch: self.node.epoch(),
            ..Default::default()
        };
        change(&mut message);
        let route = self.router.route();
        let call = self
            .router
            .call(&route, self.to, Target::Master, true, |channel| {
                let mut request = Request::new(message.clone());
                route.mark(&mut request);
                async move { ReplicationClient::new(channel).copy_step(request).await }
            });
        match tokio::time::timeout(limit, call).await {
            Ok(Ok(reply)) => Ok(reply.into_inner()),
            Ok(Err(status)) => Err(status.message().to_owned()),
            Err(_) => Err("the new partition does not answer in time".to_owned()),
        }
    }

    fn check_leads(&self) -> Result<(), String> {
        if self.node.is_leading() && self.node.term() == self.term {
            Ok(())
        } else {
            Err("this pod no longer leads its partition".to_owned())
        }
    }

    /// Fails unless this pod leads and surely holds the slots.
    fn check_holds(&self) -> Result<(), String> {
        self.check_leads()?;
        // In this order: a doubt ends only after the router has the table.
        if self.router.gate.in_doubt() {
            return Err("the slot table is to be read first".to_owned());
        }
        let table = self.router.table();
        match table.has_moved_to(self.node.partition, self.to, self.slots) {
            Ok(false) => Ok(()),
            Ok(true) => Err("the slots have moved already".to_owned()),
            Err(e) => Err(e.0),
        }
    }

    /// Waits until the copy is nearly complete.
    async fn copy_is_close(&self) -> Result<(), String> {
        let mut only_store_lacks = None;
        loop {
            self.check_holds()?;
            let reply = self.ask(Step::Ask, |_| {}, ANSWER).await?;
            if reply.ended != 0 {
                // By a try that failed, of this pod or of the master before it, whose change of
                // the table can no longer come.
                let _ = self.resume(reply.ended).await;
            }
            self.status(SplitStep::Copying, reply.copied_lsn);
            let behind = self.node.db.latest_lsn().saturating_sub(reply.copied_lsn);
            if is_loaded(&reply) && reply.ended == 0 && behind <= SMALL_LAG {
                if reply.in_store || !self.node.sink.is_on() {
                    return Ok(());
                }
                if only_store_lacks.get_or_insert_with(Instant::now).elapsed() > STORE_PATIENCE {
                    return Err(NOT_IN_STORE.to_owned());
                }
            } else {
                only_store_lacks = None;
            }
            tokio::time::sleep(POLL).await;
        }
    }

    /// Has the copy go on after the END `id`, if this pod still has the slots.
    async fn resume(&self, id: u64) -> Result<(), String> {
        self.check_holds()?;
        self.ask(Step::Resume, |r| r.id = id, ANSWER).await?;
        Ok(())
    }

    /// Has the copy go on after a try that failed, as soon as this pod knows that it still has the
    /// slots ([`tend`] finds out). Returns once the copy goes on or this pod does not lead.
    async fn resume_ended(&self) {
        let Some(id) = self.ended else {
            return;
        };
        while self.check_leads().is_ok() && self.resume(id).await.is_err() {
            tokio::time::sleep(POLL).await;
        }
    }

    async fn attempt(&mut self) -> Result<(), String> {
        self.copy_is_close().await?;
        // This pod may not have heard of the latest changes, which would make the try futile.
        let store = self.router.store().ok_or("no slot table")?;
        match tokio::time::timeout(ANSWER, store.read()).await {
            Ok(Ok(Some(held))) => self.router.set_table(held).map_err(|e| e.to_string())?,
            Ok(Ok(None)) => return Err("there is no slot table".to_owned()),
            Ok(Err(e)) => return Err(e.to_string()),
            Err(_) => return Err("the slot table cannot be read in time".to_owned()),
        };
        let table = self.router.table();
        let next = table
            .with_moved(self.slots, self.to)
            .map_err(|e| e.to_string())?;
        let (node, foreign) = (Arc::clone(self.node), next.foreign_to(self.node.partition));
        blocking(move || Ok(node.mark_ahead(Arc::new(foreign))))
            .await
            .map_err(|e| e.to_string())??;
        // Marking takes a while.
        self.copy_is_close().await?;

        let id = crate::random_id();
        let switched = self.switch(id, &table, &next).await;
        if switched.is_ok() {
            // The new partition would find out by itself, but later.
            let version = next.version();
            let _ = self
                .ask(Step::Moved, |r| r.table_version = version, ANSWER)
                .await;
        } else {
            self.ended = Some(id);
        }
        switched
    }

    /// Holds the writes to the moving slots and replaces `table` by `next`. An error if it did not,
    /// or if that is not known; then the router is in doubt.
    async fn switch(&self, id: u64, table: &SlotTable, next: &SlotTable) -> Result<(), String> {
        let pause = self.node.handover_pause;
        // A clean shutdown waits for this before it gives the lease away.
        let _writing = self
            .node
            .check_writable()
            .map_err(|e| e.message().to_owned())?;
        let started = Instant::now();
        let deadline = started + pause;
        let hold = self
            .router
            .gate
            .hold(Arc::clone(self.moving))
            .ok_or("writes are held already")?;
        // The rest is for the table.
        let copied_by = started + pause * 3 / 4;
        while !hold.is_quiet() {
            if Instant::now() >= copied_by {
                return Err("the writes before the hand-over take too long".to_owned());
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let lsn = self.node.db.latest_lsn();
        self.node.after_write();
        self.status(SplitStep::Switching, lsn);
        let left = copied_by.saturating_duration_since(Instant::now());
        let end = |r: &mut pb::CopyStepRequest| {
            r.lsn = lsn;
            r.id = id;
            r.wait_ms = u64::try_from(left.as_millis()).unwrap_or(u64::MAX);
        };
        let ended = self.ask(Step::End, end, left).await?;
        // Another pod may have answered than the one that was asked how far the copy is.
        if !is_loaded(&ended) {
            return Err("the new partition does not say that its copy is loaded".to_owned());
        }
        if self.node.sink.is_on() && !ended.in_store {
            return Err(NOT_IN_STORE.to_owned());
        }
        self.check_leads()?;
        if self.router.table().version() != table.version() {
            return Err("the slot table was changed meanwhile".to_owned());
        }
        let store = self.router.store().ok_or("no slot table")?;
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() || !hold.ask() {
            return Err("there is no time left to replace the slot table".to_owned());
        }
        // From here on the outcome is unknown until the store answers: any return before
        // `answered` leaves the router in doubt, and `tend` finds out.
        let replaced = tokio::time::timeout(left, store.replace(Some(table.version()), next)).await;
        let held = match replaced {
            Ok(Ok(Replaced::Written)) => next.clone(),
            Ok(Ok(Replaced::Lost(held))) => held,
            Ok(Err(e)) => return Err(e.to_string()),
            Err(_) => return Err("the slot table was not replaced in time".to_owned()),
        };
        // A write that was retried may have found its own table.
        let moved = held.has_moved_to(self.node.partition, self.to, self.slots);
        let moved = moved.unwrap_or(false);
        self.router.set_table(held).map_err(|e| e.to_string())?;
        hold.answered();
        if moved {
            Ok(())
        } else {
            Err("another pod changed the slot table first".to_owned())
        }
    }
}

/// Whether the copy that `reply` tells about has loaded its full sync. A pod of a version that does
/// not say so may only be believed when it has some of the log.
fn is_loaded(reply: &pb::CopyStepReply) -> bool {
    reply.loaded || reply.copied_lsn > 0
}

/// What every pod with a slot table does by itself, until `stop` turns `true`: finds out about its
/// table after a promotion or a change of unknown outcome ([`confirm`]), marks the records of slots
/// that its partition no longer holds, and, as the master, deletes them and drops the mark of a copy
/// once the partition holds slots.
pub(crate) async fn tend(node: Arc<Node>, mut stop: watch::Receiver<bool>) {
    let Some(router) = node.router.clone() else {
        return;
    };
    let work = async {
        // The term and the version of the table for which there was nothing left to do.
        let mut done = None;
        // The last failure, logged once.
        let mut said = String::new();
        loop {
            // Registered before the look.
            let changed = router.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let mut wait = POLL;
            if router.gate.asked().is_some() {
                match confirm(&node).await {
                    Ok(()) => said.clear(),
                    Err(e) => {
                        if said != e.0 {
                            eprintln!("rations-server: {e}; trying again");
                            said = e.0;
                        }
                        wait = CONFIRM_RETRY;
                    }
                }
            } else {
                let now = (node.term(), router.table().version());
                let worker = Arc::clone(&node);
                if done != Some(now) {
                    match blocking(move || Ok(tidy(&worker))).await {
                        Ok(Tidy::More) => wait = CLEAN_PAUSE,
                        Ok(Tidy::Done) => done = Some(now),
                        Ok(Tidy::NotNow) | Err(_) => {}
                    }
                }
            }
            tokio::select! {
                () = tokio::time::sleep(wait) => {}
                () = changed => {}
            }
        }
    };
    tokio::select! {
        () = work => {}
        _ = stop.wait_for(|stopped| *stopped) => {}
    }
}

enum Tidy {
    /// There is more to delete.
    More,
    /// Nothing is left, in this term and by this table.
    Done,
    /// A replica, or a master that takes no writes now.
    NotNow,
}

/// One step of the work after a hand-over.
fn tidy(node: &Node) -> Tidy {
    tidy_by(node, |db| {
        db.remove_leaving(CLEAN_STEP);
    })
}

/// [`tidy`], with `remove` to delete some of the leaving records.
fn tidy_by(node: &Node, remove: impl FnOnce(&Database)) -> Tidy {
    node.mark();
    let Some(router) = &node.router else {
        return Tidy::Done;
    };
    if !node.is_leading() || router.gate.in_doubt() {
        return Tidy::NotNow;
    }
    if !router.hides() {
        return drop_copy_marks(node, router);
    }
    // Until the end of the deletion: the next hand-over must not mark what this partition still
    // holds while records go because they are marked.
    let _one = node.marking.lock();
    if router.unmarked().is_some() {
        return Tidy::More;
    }
    let Ok(_writing) = node.check_writable() else {
        return Tidy::NotNow;
    };
    let Some((collection, key)) = node.db.leaving_key() else {
        set_split(node, None);
        return drop_copy_marks(node, router);
    };
    let status = pb::SplitStatus {
        step: SplitStep::Cleaning.into(),
        to: router.table().owner(&collection, &key).unwrap_or_default(),
        copied_lsn: 0,
    };
    set_split(node, Some(status));
    if !node.table_is_saved() {
        // A restore would look for the records here.
        return Tidy::NotNow;
    }
    router.with_marks_of_table(|| remove(&node.db));
    node.after_write();
    Tidy::More
}

/// Drops the marks that the data of `node` is a copy, if its partition holds slots.
fn drop_copy_marks(node: &Node, router: &Router) -> Tidy {
    if !router.table().is_holder(node.partition) {
        return Tidy::Done;
    }
    // Nothing is loaded into a node that leads: under the guard this is about the data it leads with.
    let Some(_role) = node.role_guard() else {
        return Tidy::NotNow;
    };
    let names = node.db.list_collections();
    let marks: Vec<_> = names.iter().filter(|n| n.starts_with(COPY_MARKS)).collect();
    if !marks.is_empty() && !node.table_is_saved() {
        // By the table in the store this partition holds no slot, and its data needs the mark.
        return Tidy::NotNow;
    }
    let Ok(_writing) = node.check_writable() else {
        return Tidy::NotNow;
    };
    for mark in marks {
        // It can only fail because the collection is gone.
        let _ = node.db.drop_collection(mark);
    }
    node.keep_due_of_copy();
    node.after_write();
    Tidy::Done
}

/// The new partition's side of a hand-over: answers what the source's master asks about the copy
/// this node makes.
pub(crate) async fn copy_step(
    node: &Arc<Node>,
    request: pb::CopyStepRequest,
) -> Result<pb::CopyStepReply, Status> {
    if !node.is_leading() {
        return Err(Status::failed_precondition(
            "this node does not lead the partition that copies",
        ));
    }
    let slots = SlotSet::new(&request.slots).map_err(|e| Status::invalid_argument(e.0))?;
    let from = (request.term, request.epoch);
    match request.step() {
        Step::Ask => {}
        Step::Resume => node.copy.lock().resume(request.id, request.term),
        Step::Moved => {
            if let Some(router) = &node.router {
                router.refresh(request.table_version).await;
            }
        }
        Step::End => {
            let deadline = Instant::now() + Duration::from_millis(request.wait_ms);
            let ended = end_copy(node, slots.clone(), from, &request, deadline).await;
            if let Err(why) = ended {
                // The slots stay where they are: the source sees this error, or none in time.
                node.copy.lock().resume(request.id, request.term);
                return Err(why);
            }
        }
    }
    let copy = node.copy.lock();
    let copied = node.loaded_copy().filter(|_| copy.is(&slots, from));
    let written = node.db.latest_lsn();
    if copied.is_some() {
        node.sink.want(written);
    }
    // An END has waited for all.
    let stored = node.sink.stored(node.term());
    let nearly = stored > 0 && written.saturating_sub(stored) <= SMALL_STORE_LAG;
    Ok(pb::CopyStepReply {
        copied_lsn: copied.unwrap_or(0),
        ended: copy.ended,
        in_store: node.sink.is_on() && nearly,
        loaded: copied.is_some(),
    })
}

/// Ends the copy once it has everything up to the wanted LSN, and waits for the replicas in sync and
/// for the S3 store, if there is one.
async fn end_copy(
    node: &Arc<Node>,
    slots: SlotSet,
    from: (u64, u64),
    request: &pb::CopyStepRequest,
    deadline: Instant,
) -> Result<(), Status> {
    if node.router.as_ref().is_none_or(|r| r.store().is_none()) {
        return Err(Status::aborted("this node keeps no slot table"));
    }
    let has_all = |copy: &CopyState| {
        let copied = node.loaded_copy();
        copy.is(&slots, from) && copied.is_some_and(|copied| copied >= request.lsn)
    };
    while !has_all(&node.copy.lock()) {
        if Instant::now() >= deadline {
            return Err(Status::aborted("the copy does not get that far in time"));
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let term = node.term();
    let (worker, slots, id, lsn) = (Arc::clone(node), slots.clone(), request.id, request.lsn);
    let target = blocking(move || {
        // Between two batches of the copy.
        let _guard = worker
            .role_guard()
            .ok_or_else(|| Status::aborted("this node loads a full sync"))?;
        crate::slot_copy::may_copy(&worker, term).map_err(Status::aborted)?;
        let mut copy = worker.copy.lock();
        if !copy.is(&slots, from) || worker.loaded_copy().is_none_or(|copied| copied < lsn) {
            return Err(Status::aborted("the copy started again"));
        }
        copy.ended = id;
        copy.ended_in = from.0;
        Ok(worker.db.latest_lsn())
    })
    .await?;
    node.sink.want(target);
    // As many replicas as a write to all needs, but no more than there are.
    let pods = node.router.as_ref().map_or(1, |r| r.pods(node.partition));
    let needed = node.acks.min_insync_replicas.min(pods.saturating_sub(1));
    node.wait_for_replicas(target, needed, deadline.into_std())
        .await?;
    if node.sink.is_on() && !stored_up_to(node, target, deadline.into_std()).await {
        return Err(Status::aborted(NOT_IN_STORE));
    }
    if node.is_leading() && node.term() == term {
        Ok(())
    } else {
        Err(Status::aborted("this node no longer leads"))
    }
}

/// The copy of slots that a node makes.
#[derive(Debug, Default)]
pub(crate) struct CopyState {
    slots: Option<SlotSet>,
    /// The term and the epoch of the master it comes from.
    from: (u64, u64),
    /// The id of the [`Step::End`] after which nothing more of it is applied; 0: none.
    pub(crate) ended: u64,
    /// The term of the master that sent it.
    pub(crate) ended_in: u64,
}

impl CopyState {
    /// A copy of `slots` from the master with this term and epoch begins.
    pub(crate) fn begin(&mut self, slots: SlotSet, from: (u64, u64)) {
        self.slots = Some(slots);
        self.from = from;
    }

    fn is(&self, slots: &SlotSet, from: (u64, u64)) -> bool {
        self.slots.as_ref() == Some(slots) && self.from == from
    }

    /// The master of `term` has the slots still, so the END `id` counts no more. One of an older
    /// term than the END cannot know that.
    fn resume(&mut self, id: u64, term: u64) {
        if self.ended == id && term >= self.ended_in {
            self.ended = 0;
        }
    }
}

/// Before a new copy drops what the one before it left: if that was ended for a hand-over, the
/// slots may be this partition's by now, or the change of the table on its way. Returns once that
/// is settled; the caller looks at the table again.
pub(crate) async fn settle_ended_copy(node: &Node) {
    let ended = node.copy.lock().ended;
    let Some(router) = node.router.as_ref().filter(|_| ended != 0) else {
        return;
    };
    router.gate.question();
    while router.gate.in_doubt() {
        if let Err(e) = confirm(node).await {
            eprintln!("rations-server: {e}; trying again");
            tokio::time::sleep(CONFIRM_RETRY).await;
        }
    }
    if !router.table().is_holder(node.partition) {
        let mut copy = node.copy.lock();
        if copy.ended == ended {
            copy.ended = 0;
        }
    }
}

/// Counts as in doubt from its promotion on; [`tend`] reads the table.
pub(crate) fn question_table(node: &Node) {
    if let Some(router) = node.router.as_ref().filter(|r| r.store().is_some()) {
        router.gate.question();
        router.changed.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::Response;

    #[test]
    fn a_hand_over_that_cannot_be_is_refused() {
        let pods = |n: u32| (0..n).map(|p| vec![format!("p{p}:1")]).collect::<Vec<_>>();
        let table = SlotTable::first(pods(2)).unwrap().with_pods(pods(3));
        let table = table.unwrap();
        let check = |to, slots: &[u32]| table.has_moved_to(0, to, slots);
        assert_eq!(check(2, &[0, 2]), Ok(false));
        assert_eq!(check(1, &[1, 3]), Ok(true));
        for (to, slots) in [(0, &[0][..]), (1, &[0]), (3, &[0]), (2, &[0, 1])] {
            assert!(check(to, slots).is_err(), "{to} {slots:?}");
        }
        let all: Vec<u32> = (0..crate::SLOTS).step_by(2).collect();
        assert!(check(2, &all).is_err() && check(2, &all[1..]).is_ok());
        let next = table.with_moved(&[0, 2], 2).unwrap();
        assert_eq!(next.has_moved_to(0, 2, &[0, 2]), Ok(true));
        assert!(next.has_moved_to(0, 2, &[0, 4]).is_err());
    }

    /// The next hand-over marks records that this partition still holds, as soon as nothing is left
    /// of the one before: the step that deletes the last of that must be over by then.
    #[tokio::test]
    async fn nothing_is_marked_during_a_step_that_deletes() {
        use crate::router::RouterConfig;
        use rations::db::Config;

        let pods: Vec<_> = (0..2).map(|p| vec![format!("p{p}:1")]).collect();
        let one = SlotTable::first(pods[..1].to_vec()).unwrap();
        let waiting = one.with_pods(pods).unwrap();
        let db = Database::new(Config::default());
        let items = db.create_collection("items", rations::schema::Schema::new());
        let field = [("f", b"1".as_slice())];
        items.unwrap().insert("lamp", &field).unwrap();
        let router = Router::new(RouterConfig::of_table(0, &waiting)).unwrap();
        let node = Node::new(db, "a").with_router(Arc::new(router));
        let router = node.router.as_ref().unwrap();
        let moved = waiting.with_moved(&[crate::slot_of("lamp")], 1).unwrap();
        router.set_table(moved).unwrap();
        let mut steps = 0;
        let more = tidy_by(&node, |db| {
            assert!(node.marking.try_lock().is_none());
            steps += db.remove_leaving(1);
        });
        assert!(matches!(more, Tidy::More) && steps == 1);
        assert!(node.marking.try_lock().is_some());
        assert!(matches!(tidy(&node), Tidy::Done));
    }

    /// A pod of a version without `loaded` says 0 both before and after it loads an empty source.
    #[test]
    fn a_copy_at_0_is_loaded_only_if_the_pod_says_so() {
        let reply = |copied_lsn, loaded| pb::CopyStepReply {
            copied_lsn,
            loaded,
            ..Default::default()
        };
        assert!(!is_loaded(&reply(0, false)));
        assert!(is_loaded(&reply(0, true)));
        assert!(is_loaded(&reply(3, false)));
    }

    /// A new partition whose master changes to a pod of an older version between ASK and END.
    #[derive(Clone, Default)]
    struct Downgraded {
        /// The steps after ASK, and their ids.
        steps: Arc<parking_lot::Mutex<Vec<(Step, u64)>>>,
    }

    type NoStream = tokio_stream::Empty<Result<pb::ReplicationMessage, Status>>;

    #[tonic::async_trait]
    impl pb::replication_server::Replication for Downgraded {
        type StreamStream = NoStream;
        type CopySlotsStream = NoStream;

        async fn copy_step(
            &self,
            request: Request<pb::CopyStepRequest>,
        ) -> Result<Response<pb::CopyStepReply>, Status> {
            let request = request.into_inner();
            if request.step() != Step::Ask {
                self.steps.lock().push((request.step(), request.id));
            }
            let ended = if request.step() == Step::End {
                request.id
            } else {
                0
            };
            Ok(Response::new(pb::CopyStepReply {
                loaded: request.step() == Step::Ask,
                ended,
                ..Default::default()
            }))
        }

        async fn stream(
            &self,
            _: Request<pb::ReplicationRequest>,
        ) -> Result<Response<NoStream>, Status> {
            Err(Status::unimplemented("not asked for"))
        }

        async fn copy_slots(
            &self,
            _: Request<pb::CopySlotsRequest>,
        ) -> Result<Response<NoStream>, Status> {
            Err(Status::unimplemented("not asked for"))
        }

        async fn report_applied(
            &self,
            _: Request<pb::AppliedReport>,
        ) -> Result<Response<pb::AppliedAck>, Status> {
            Err(Status::unimplemented("not asked for"))
        }

        async fn split_check(
            &self,
            _: Request<pb::SplitCheckRequest>,
        ) -> Result<Response<pb::SplitCheckReply>, Status> {
            Err(Status::unimplemented("not asked for"))
        }
    }

    #[tokio::test]
    async fn an_end_that_does_not_say_the_copy_is_loaded_moves_nothing() {
        use crate::router::RouterConfig;
        use crate::slot_store::{MemorySlotStore, SlotStore};
        use rations::db::Config;

        let pod = Downgraded::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let service = pb::replication_server::ReplicationServer::new(pod.clone());
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let server = tonic::transport::Server::builder().add_service(service);
        let serving = tokio::spawn(server.serve_with_incoming(incoming));

        let pods = vec![vec!["p0:1".to_owned()], vec![addr]];
        let one = SlotTable::first(pods[..1].to_vec()).unwrap();
        let waiting = one.with_pods(pods).unwrap();
        let store = Arc::new(MemorySlotStore::default());
        store.replace(None, &waiting).await.unwrap();
        let router = Router::new(RouterConfig::of_table(0, &waiting)).unwrap();
        let router = Arc::new(router.with_store(store.clone()));
        let db = Database::new(Config::default());
        let node = Arc::new(Node::new(db, "a").with_router(Arc::clone(&router)));
        assert_eq!(node.db.latest_lsn(), 0);

        let slots = [0, 2];
        let mut run = Run {
            node: &node,
            router: &router,
            to: 1,
            slots: &slots,
            moving: &Arc::new(SlotSet::new(&slots).unwrap()),
            term: node.term(),
            ended: None,
        };
        let why = run.attempt().await.unwrap_err();
        assert!(why.contains("copy is loaded"), "{why}");
        assert_eq!(store.read().await.unwrap().as_ref(), Some(&waiting));
        assert_eq!(*router.table(), waiting);
        assert!(!router.gate.in_doubt());

        run.resume_ended().await;
        let id = run.ended.unwrap();
        assert_eq!(*pod.steps.lock(), [(Step::End, id), (Step::Resume, id)]);
        serving.abort();
    }

    #[test]
    fn a_late_resume_leaves_another_end_alone() {
        let mut copy = CopyState {
            ended: 7,
            ended_in: 3,
            ..CopyState::default()
        };
        copy.resume(6, 3);
        assert_eq!(copy.ended, 7);
        // The master of the term before, which may have asked for the id.
        copy.resume(7, 2);
        assert_eq!(copy.ended, 7);
        copy.resume(7, 3);
        assert_eq!(copy.ended, 0);
    }

    /// However little there is to upload, the source must not hold its writes for a store that has
    /// nothing of this term yet.
    #[tokio::test]
    async fn a_copy_is_not_in_the_store_before_the_first_upload_of_the_term() {
        use rations::db::Config;

        let db = Database::new(Config {
            log_enabled: true,
            ..Config::default()
        });
        let schema = rations::schema::Schema::new();
        db.create_collection("items", schema).unwrap();
        let node = Arc::new(Node::new(db, "a"));
        let store = Arc::new(object_store::memory::InMemory::new());
        // The node has a sink from here on, which uploads nothing until it is polled.
        let sink = crate::run_sink(Arc::clone(&node), store, crate::SinkConfig::default());
        let request = pb::CopyStepRequest {
            step: Step::Ask.into(),
            slots: vec![0],
            ..Default::default()
        };
        let reply = copy_step(&node, request.clone()).await.unwrap();
        assert!(node.sink.is_on() && !reply.in_store);

        let sink = tokio::spawn(sink);
        let deadline = Instant::now() + Duration::from_secs(30);
        assert!(stored_up_to(&node, node.db.latest_lsn(), deadline.into_std()).await);
        assert!(copy_step(&node, request).await.unwrap().in_store);
        sink.abort();
    }
}

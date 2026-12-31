//! A partition that holds no slot copies some from the partition that has them, and follows
//! them: [`copy_slots`], run by the pods of the new partition.
//!
//! The copy is no replica of its source. What arrives is written like any other write of a
//! master: it gets entries and LSNs of the new partition's own log, which its replicas follow.
//! Nothing tells what a copy that broke off still lacks, so each try begins by dropping
//! everything but the mark that the data is a copy ([`copy_mark`]): without it, a pod refuses
//! keys of slots that its partition does not hold.
//!
//! The copy may lag, and an expiry may be extended meanwhile. So every pod of the partition keeps the
//! records that are due as long as there is the mark ([`Node::keep_due_of_copy`]); reads never see them.

use std::io;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::MutexGuard;
use rations::db::SnapshotPart;
use rations::log::LogEntry;
use rations::schema::Schema;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::commands::index::forget_indexes;
use crate::hand_over::settle_ended_copy;
use crate::pb::{self, replication_message::Message};
use crate::replication::{connect, master_uri, BACKOFF_MAX, BACKOFF_START};
use crate::reserved::copy_mark;
use crate::slots::SlotSet;
use crate::{Node, WriteGuard};

/// How often a pod looks whether it is the master that has to copy.
const POLL: Duration = Duration::from_millis(50);
/// How often a copy that was ended looks whether it goes on.
const ENDED_POLL: Duration = Duration::from_millis(5);

/// Copies the records of `slots` from the partition `source` and keeps the copy up to date to
/// the last write, for a partition that holds no slot yet. Every collection, index definition and
/// alias comes with them; the strings of a suggestion dictionary belong to the slot of its name.
///
/// Run it on every pod of the new partition: only the master copies, and writes what it gets
/// through its own log, so its replicas follow it as usual. **It drops whatever the partition
/// holds first**, and again whenever the copy breaks off: when either master dies or changes, or
/// the connection is lost, the copy starts again from an empty database.
/// [`Node::copied_lsn`] tells how far it is.
///
/// The source counts the copy as no replica: no write waits for it.
///
/// The partition that has the slots gives them away with [`hand_over`](crate::hand_over), which ends
/// the copy at the right moment. It also ends by itself once the slot table gives this partition a
/// slot, or on a node without a router ([`Node::with_router`]), and leaves the data as it is; else it
/// runs until the future is dropped.
///
/// ```
/// use std::sync::Arc;
/// use rations::db::{Config, Database};
/// use rations_server::{copy_slots, Node, Router, RouterConfig};
///
/// # tokio::runtime::Runtime::new()?.block_on(async {
/// let peers = vec![vec!["a:1".to_owned()], vec!["b:1".to_owned()]];
/// let router = Router::new(RouterConfig::new(1, peers))?;
/// let node = Node::new(Database::new(Config::default()), "b").with_router(Arc::new(router));
/// // Partition 1 holds slots already, so nothing is copied and nothing is dropped.
/// copy_slots(Arc::new(node), 0, vec![0, 2]).await;
/// # Ok::<(), rations_server::RouterError>(())
/// # })?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub async fn copy_slots(node: Arc<Node>, source: u32, slots: Vec<u32>) {
    let mut backoff = BACKOFF_START;
    loop {
        let Some(router) = &node.router else {
            return;
        };
        let table = router.table();
        if table.is_holder(node.partition) {
            return;
        }
        if !node.is_leading() || router.gate.in_doubt() {
            backoff = BACKOFF_START;
            tokio::time::sleep(POLL).await;
            continue;
        }
        if node.copy.lock().ended != 0 {
            settle_ended_copy(&node).await;
            continue;
        }
        let term = node.term();
        let pods = usize::try_from(source)
            .ok()
            .and_then(|source| table.pods().get(source));
        let mut why = "it has no pods".to_owned();
        // Only the master of the source takes the call.
        for pod in pods.into_iter().flatten() {
            let broke_off;
            (broke_off, why) = match session(&node, pod, term, &slots).await {
                Ok(why) => (true, why),
                Err(why) => (false, why),
            };
            if broke_off {
                break;
            }
        }
        eprintln!("rations-server: copying slots from partition {source} stopped: {why}");
        // Each try costs the source a full sync: only one that was loaded starts the waits over.
        if node.copied_next.swap(0, Ordering::AcqRel) > 0 {
            backoff = BACKOFF_START;
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(BACKOFF_MAX);
    }
}

/// Copies from one pod until that breaks off, and says why it did; an error if the pod does not
/// take the call.
async fn session(node: &Arc<Node>, pod: &str, term: u64, slots: &[u32]) -> Result<String, String> {
    let mut client = connect(&master_uri(pod)).await.map_err(|e| e.to_string())?;
    let request = pb::CopySlotsRequest {
        slots: slots.to_vec(),
        entries_between_shards: true,
    };
    let stream = client.copy_slots(request).await;
    let mut stream = stream.map_err(|e| e.to_string())?.into_inner();
    let (messages, arriving) = mpsc::channel(1);
    let worker = Arc::clone(node);
    let set = SlotSet::new(slots).map_err(|e| e.to_string())?;
    let mut begun = false;
    let load = tokio::task::spawn_blocking(move || write_copy(&worker, term, arriving));
    let why = loop {
        let message = tokio::select! {
            message = stream.message() => message,
            // The source may have nothing more to send that would show it.
            () = messages.closed() => return Ok(ended(load).await),
            () = tokio::time::sleep(POLL) => match may_copy(node, term) {
                Ok(()) => continue,
                Err(why) => break why.to_owned(),
            },
        };
        // What the source sends once the slots have moved, such as its deletes of them, is not for
        // this copy: the table is looked at before anything of the message is applied.
        if let (Ok(Some(message)), Some(router)) = (&message, &node.router) {
            if let Err(why) = router.follow(message.table_version).await {
                break why;
            }
            if let Err(why) = may_copy(node, term) {
                break why.to_owned();
            }
        }
        let message = match message {
            Ok(Some(pb::ReplicationMessage {
                message: Some(message),
                term,
                epoch,
                // Followed above.
                table_version: _,
                // A copy keeps what is due whatever the time.
                clock_ms: _,
                // A copy is told none.
                lease_renewal: _,
            })) => {
                if !std::mem::replace(&mut begun, true) {
                    // Nothing counts as loaded yet: no LSN is taken for one of this history.
                    node.copy.lock().begin(set.clone(), (term, epoch));
                }
                message
            }
            Ok(Some(_)) => continue,
            Ok(None) => break "the source ended the stream".to_owned(),
            Err(status) => break status.to_string(),
        };
        if messages.send(message).await.is_err() {
            return Ok(ended(load).await);
        }
    };
    // Nothing of this try is written after the next one has begun.
    drop(messages);
    let _ = load.await;
    Ok(why)
}

/// Why `load` ended before the stream, which it does only with an error.
async fn ended(load: JoinHandle<Result<(), String>>) -> String {
    match load.await {
        Ok(Err(why)) => why,
        Ok(Ok(())) => "the copy ended too early".to_owned(),
        Err(e) => e.to_string(),
    }
}

/// Replaces what `node` holds with the copy that arrives in `messages`, until they end.
fn write_copy(node: &Node, term: u64, messages: mpsc::Receiver<Message>) -> Result<(), String> {
    let mut copy = Copy {
        turn: Turn {
            node,
            term,
            held: None,
        },
        messages,
        first: None,
        end: None,
    };
    let db = &node.db;
    // Nothing is dropped before the source has begun, and this node knows a slot table as new as
    // the source's.
    copy.first = Some(copy.messages.blocking_recv().ok_or("nothing arrived")?);
    copy.take_turn()?;
    if node.copy.lock().ended != 0 {
        return Err("the copy before it was ended for a hand-over".to_owned());
    }
    node.copied_next.store(0, Ordering::Release);
    // Logged, unlike what a replica drops for a full sync: this node's replicas do the same.
    // The mark is there before the first record and as long as there is one.
    let mark = copy_mark(node.partition);
    for name in db.list_collections() {
        if name != mark {
            db.drop_collection(&name).map_err(|e| e.to_string())?;
        }
    }
    if db.collection(&mark).is_err() {
        db.create_collection(&mark, Schema::new())
            .map_err(|e| e.to_string())?;
    }
    node.keep_due_of_copy();
    // How far the entries between the shards go is not told: the copy lacks the shards to come.
    let mut restored = db
        .restore_copy_with_entries(&mut copy)
        .map_err(|e| e.to_string())?;
    let tail_end = copy.end.ok_or("a snapshot without an end")?;
    let mut loaded = false;
    loop {
        copy.turn.rest();
        let batch = match copy.messages.blocking_recv() {
            Some(Message::Entries(batch)) => batch,
            Some(_) => return Err("a snapshot in the middle of the entries".to_owned()),
            None => return Ok(()),
        };
        copy.take_turn()?;
        // Ended for a hand-over: it goes on only if that did not work out.
        while node.copy.lock().ended != 0 {
            copy.turn.rest();
            std::thread::sleep(ENDED_POLL);
            copy.take_turn()?;
        }
        for bytes in &batch.entries {
            let entry = LogEntry::decode(bytes).map_err(|e| e.to_string())?;
            // The snapshot holds some of the entries before its end already.
            let applied = if entry.lsn < tail_end {
                db.apply_restored(&mut restored, &entry)
            } else {
                db.apply(&entry)
            };
            applied.map_err(|e| e.to_string())?;
        }
        loaded |= batch.next_lsn >= tail_end;
        if loaded {
            node.copied_next.store(batch.next_lsn, Ordering::Release);
        }
    }
}

/// A copy that arrives. As an iterator it gives the snapshot and the entries between its shards.
struct Copy<'a> {
    turn: Turn<'a>,
    messages: mpsc::Receiver<Message>,
    /// The first message, received before the load begins.
    first: Option<Message>,
    /// The LSN after the entries that complete the snapshot, once all of it has arrived.
    end: Option<u64>,
}

impl Copy<'_> {
    /// Waits for the right to write; fails once this copy has none any more.
    fn take_turn(&mut self) -> Result<(), String> {
        self.turn.take()?;
        // The future that passes the messages on is gone, and another copy may have begun.
        if self.messages.is_closed() {
            return Err("the copy was stopped".to_owned());
        }
        Ok(())
    }
}

impl Iterator for Copy<'_> {
    type Item = io::Result<SnapshotPart>;

    /// The part before is loaded when this is called, so the turn ends until the next has arrived.
    fn next(&mut self) -> Option<Self::Item> {
        if self.end.is_some() {
            return None;
        }
        self.turn.rest();
        let message = self.first.take();
        let message = message.or_else(|| self.messages.blocking_recv());
        if let Err(why) = self.take_turn() {
            return Some(Err(io::Error::other(why)));
        }
        match message {
            Some(Message::SnapshotChunk(chunk)) => Some(Ok(SnapshotPart::Bytes(chunk.data))),
            Some(Message::Entries(batch)) => {
                let entries = batch.entries.iter().map(|bytes| LogEntry::decode(bytes));
                let entries = entries.collect::<Result<_, _>>().map_err(io::Error::other);
                Some(entries.map(SnapshotPart::Entries))
            }
            Some(Message::SnapshotEnd(end)) => {
                self.end = Some(end.next_lsn);
                None
            }
            None => Some(Err(io::Error::from(io::ErrorKind::ConnectionAborted))),
        }
    }
}

/// Why the master of `term` copies no more, if so. Once its partition holds a slot it has data of
/// its own, which no copy may touch.
pub(crate) fn may_copy(node: &Node, term: u64) -> Result<(), &'static str> {
    if !node.is_leading() || node.term() != term {
        return Err("this node no longer leads in the term it copied in");
    }
    match &node.router {
        Some(router) if router.gate.in_doubt() => Err("the slot table is to be read first"),
        Some(router) if !router.table().is_holder(node.partition) => Ok(()),
        _ => Err("this partition holds slots"),
    }
}

/// The right to write to `node` as the master of `term`. It is held only while there is something
/// to write, so that a change of role or a shutdown does not wait for the source.
struct Turn<'a> {
    node: &'a Node,
    term: u64,
    held: Option<(MutexGuard<'a, ()>, WriteGuard<'a>)>,
}

impl Turn<'_> {
    fn take(&mut self) -> Result<(), String> {
        self.rest();
        let node = self.node;
        let guard = node.role_guard().ok_or("this node loads a full sync")?;
        let writing = node.check_writable().map_err(|e| e.message().to_owned())?;
        may_copy(node, self.term)?;
        self.held = Some((guard, writing));
        Ok(())
    }

    fn rest(&mut self) {
        let Some(held) = self.held.take() else {
            return;
        };
        let node = self.node;
        forget_indexes(node);
        node.log_notify.notify_waiters();
        if !node.is_master() {
            // It stepped down meanwhile, and what it noted then as the end of its data was
            // before the last of these writes.
            node.applied_lsn
                .store(node.db.latest_lsn(), Ordering::Release);
        }
        drop(held);
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        self.rest();
    }
}

#[cfg(test)]
mod tests {
    use std::time::UNIX_EPOCH;

    use rations::db::{Config, Database};
    use rations::expiry::ManualClock;
    use rations::log::LogOp;

    use super::*;
    use crate::pb::copy_step_request::Step;
    use crate::{Router, RouterConfig, SlotTable};

    /// The master of a partition that holds no slot, beside one that has them all.
    fn new_partition(db: Database) -> Node {
        let first = SlotTable::first(vec![vec!["a:1".to_owned()]]).unwrap();
        let pods = vec![vec!["a:1".to_owned()], vec!["b:1".to_owned()]];
        let config = RouterConfig::of_table(1, &first.with_pods(pods).unwrap());
        Node::new(db, "new").with_router(Arc::new(Router::new(config).unwrap()))
    }

    fn put(lsn: u64, key: &str) -> LogEntry {
        LogEntry {
            lsn,
            op: LogOp::SetFields {
                collection: "items".into(),
                key: key.into(),
                fields: vec![("a".into(), b"1".to_vec())],
            },
        }
    }

    /// The master before may still ask for a copy to go on that its successor has ended.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_resume_of_an_older_term_leaves_the_copy_ended() {
        let config = Config {
            log_enabled: true,
            ..Config::default()
        };
        let source = Database::new(config.clone());
        source.create_collection("items", Schema::new()).unwrap();
        let mut snapshot = Vec::new();
        source.snapshot_to(&mut snapshot).unwrap();
        let next_lsn = source.latest_lsn() + 1;
        let node = Arc::new(new_partition(Database::new(config)));
        let slots = SlotSet::new(&[0]).unwrap();
        node.copy.lock().begin(slots, (5, 1));

        let (messages, arriving) = mpsc::channel(4);
        let worker = Arc::clone(&node);
        let copy = tokio::task::spawn_blocking(move || {
            let term = worker.term();
            write_copy(&worker, term, arriving)
        });
        let chunk = pb::SnapshotChunk {
            data: snapshot,
            ..Default::default()
        };
        messages.send(Message::SnapshotChunk(chunk)).await.unwrap();
        let end = pb::SnapshotEnd {
            tail_entries: 0,
            next_lsn,
        };
        messages.send(Message::SnapshotEnd(end)).await.unwrap();
        let entries = |entries: Vec<LogEntry>| {
            Message::Entries(pb::Entries {
                next_lsn: next_lsn + entries.len() as u64,
                entries: entries.iter().map(LogEntry::encode).collect(),
            })
        };
        messages.send(entries(vec![])).await.unwrap();
        while node.copied_lsn() == 0 && !copy.is_finished() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        {
            let mut copy = node.copy.lock();
            (copy.ended, copy.ended_in) = (7, 5);
        }
        let resume = async |term| {
            let request = pb::CopyStepRequest {
                step: Step::Resume.into(),
                slots: vec![0],
                term,
                epoch: 1,
                id: 7,
                ..Default::default()
            };
            crate::hand_over::copy_step(&node, request).await.unwrap()
        };
        assert_eq!(resume(4).await.ended, 7);
        messages
            .send(entries(vec![put(next_lsn, "late")]))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let items = node.db.collection("items").unwrap();
        assert!(!items.exists("late"));
        // The master that ended it may.
        assert_eq!(resume(5).await.ended, 0);
        while !items.exists("late") {
            assert!(!copy.is_finished());
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(messages);
        copy.await.unwrap().unwrap();
    }

    /// Its LSN is 0 before and after the load: only a loaded copy may be ended for a hand-over.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_copy_of_an_empty_source_is_complete_only_once_loaded() {
        let config = Config {
            log_enabled: true,
            ..Config::default()
        };
        let source = Database::new(config.clone());
        let mut snapshot = Vec::new();
        source.snapshot_to(&mut snapshot).unwrap();
        assert_eq!(source.latest_lsn(), 0);
        let first = SlotTable::first(vec![vec!["a:1".to_owned()]]).unwrap();
        let pods = vec![vec!["a:1".to_owned()], vec!["b:1".to_owned()]];
        let table = RouterConfig::of_table(1, &first.with_pods(pods).unwrap());
        let router = Router::new(table).unwrap();
        let router = router.with_store(Arc::new(crate::MemorySlotStore::default()));
        let node = Node::new(Database::new(config), "new").with_router(Arc::new(router));
        let node = Arc::new(node);
        node.copy.lock().begin(SlotSet::new(&[0]).unwrap(), (5, 1));
        let ask = async |step: Step, wait_ms| {
            let request = pb::CopyStepRequest {
                step: step.into(),
                slots: vec![0],
                term: 5,
                epoch: 1,
                id: 7,
                wait_ms,
                ..Default::default()
            };
            crate::hand_over::copy_step(&node, request).await
        };

        let (messages, arriving) = mpsc::channel(1);
        let worker = Arc::clone(&node);
        let copy = tokio::task::spawn_blocking(move || {
            let term = worker.term();
            write_copy(&worker, term, arriving)
        });
        let chunk = pb::SnapshotChunk {
            data: snapshot,
            ..Default::default()
        };
        let end = pb::SnapshotEnd {
            tail_entries: 0,
            next_lsn: 1,
        };
        for message in [Message::SnapshotChunk(chunk), Message::SnapshotEnd(end)] {
            let reply = ask(Step::Ask, 0).await.unwrap();
            assert_eq!((reply.copied_lsn, reply.loaded), (0, false));
            let refused = ask(Step::End, 50).await.unwrap_err();
            assert_eq!(refused.code(), tonic::Code::Aborted);
            messages.send(message).await.unwrap();
        }
        let caught_up = pb::Entries {
            entries: vec![],
            next_lsn: 1,
        };
        messages.send(Message::Entries(caught_up)).await.unwrap();
        let ended = ask(Step::End, 30_000).await.unwrap();
        assert_eq!((ended.copied_lsn, ended.loaded, ended.ended), (0, true, 7));
        drop(messages);
        copy.await.unwrap().unwrap();
    }

    /// The source sends again what its snapshot holds: that must not bring back a record that
    /// expired on the way.
    // The router needs a runtime.
    #[tokio::test]
    async fn an_entry_that_the_snapshot_holds_is_not_applied_again() {
        let start = UNIX_EPOCH + Duration::from_secs(1_000_000);
        let database = |now| {
            Database::new(Config {
                log_enabled: true,
                clock: Arc::new(ManualClock::new(now)),
                ..Config::default()
            })
        };
        let source = database(start);
        let items = source.create_collection("items", Schema::new()).unwrap();
        let before = source.latest_lsn();
        items.insert("k", &[("a", b"1".as_slice())]).unwrap();
        items.set_fields("k", &[("b", b"2".as_slice())]).unwrap();
        items.expire("k", Duration::from_secs(10));
        let mut snapshot = Vec::new();
        source.snapshot_to(&mut snapshot).unwrap();
        let again = put(before + 1, "k");
        let next_lsn = source.latest_lsn() + 1;

        let node = new_partition(database(start + Duration::from_secs(11)));
        let (messages, arriving) = mpsc::channel(4);
        for message in [
            Message::SnapshotChunk(pb::SnapshotChunk {
                data: snapshot,
                ..Default::default()
            }),
            Message::SnapshotEnd(pb::SnapshotEnd {
                tail_entries: 1,
                next_lsn,
            }),
            Message::Entries(pb::Entries {
                entries: vec![again.encode()],
                next_lsn,
            }),
        ] {
            messages.try_send(message).unwrap();
        }
        std::thread::scope(|scope| {
            let copy = scope.spawn(|| write_copy(&node, node.term(), arriving));
            while node.copied_lsn() == 0 && !copy.is_finished() {
                std::thread::sleep(Duration::from_millis(1));
            }
            drop(messages);
            copy.join().unwrap().unwrap();
        });
        assert_eq!(node.copied_lsn(), next_lsn - 1);
        assert!(!node.db.collection("items").unwrap().exists("k"));
    }

    /// The source alters an index while its snapshot is written, and the snapshot ends in the middle of
    /// that. A pod that starts from a snapshot the copy wrote, also one written while it loaded, and
    /// the copy itself get the index as it is.
    #[tokio::test]
    async fn a_copy_that_loads_during_an_alter_gives_the_whole_index_on() {
        use rations::db::SnapshotPart;
        use rations::engine::{IndexDefinition, IndexField, Rations};
        let logged = || {
            Database::new(Config {
                log_enabled: true,
                ..Config::default()
            })
        };
        let altered = Rations::over(logged());
        let index = IndexDefinition::new("i").field(IndexField::tag("a"));
        altered.create_index(&index).unwrap();
        for n in 0..20 {
            altered.hash_set(&format!("k{n}"), &[("a", b"1")]).unwrap();
        }
        let before = altered.db().latest_lsn();
        altered.alter_index("i", &[IndexField::tag("b")]).unwrap();
        let log = altered.db().log_from(1).unwrap();
        for step in [1, 2, 3, 9] {
            let source = logged();
            let mut rest = log.iter();
            let first = usize::try_from(before).unwrap();
            for entry in rest.by_ref().take(first) {
                source.apply(entry).unwrap();
            }
            let mut next = source.snapshot_lsn() + 1;
            let (mut bytes, mut messages) = (Vec::new(), Vec::new());
            let entries = |entries: &[LogEntry], next_lsn| {
                Message::Entries(pb::Entries {
                    next_lsn,
                    entries: entries.iter().map(LogEntry::encode).collect(),
                })
            };
            let chunk = |part| match part {
                SnapshotPart::Bytes(data) => Message::SnapshotChunk(pb::SnapshotChunk {
                    data,
                    ..Default::default()
                }),
                SnapshotPart::Entries(some) => entries(&some, 0),
            };
            let mut more = 0;
            source
                .snapshot_between_shards(&mut bytes, |bytes, lsn| {
                    let mut some = source.log_from(next).unwrap();
                    some.retain(|entry| entry.lsn <= lsn);
                    next = next.max(lsn + 1);
                    messages.push(chunk(SnapshotPart::Bytes(std::mem::take(*bytes))));
                    messages.push(chunk(SnapshotPart::Entries(some)));
                    // The alter begins once the first shards are written, and does not end.
                    more += 1;
                    let take = if more <= 2 { step } else { 0 };
                    for entry in rest.by_ref().take(take) {
                        source.apply(entry).map_err(io::Error::other)?;
                    }
                    Ok(())
                })
                .unwrap();
            messages.push(chunk(SnapshotPart::Bytes(bytes)));
            // What arrives while the node loads; the entries after the load are sent below.
            let tail = source.log_from(next).unwrap();
            let next_lsn = source.latest_lsn() + 1;
            assert!(source.snapshot_lsn() < source.latest_lsn(), "not altering");
            messages.push(Message::SnapshotEnd(pb::SnapshotEnd {
                tail_entries: tail.len() as u64,
                next_lsn,
            }));
            messages.push(entries(&tail, next_lsn));

            let node = new_partition(logged());
            let (sender, arriving) = mpsc::channel(1);
            let snapshot_now = || {
                let from = node.db.snapshot_lsn() + 1;
                let mut snapshot = Vec::new();
                node.db.snapshot_to(&mut snapshot).unwrap();
                (from, snapshot)
            };
            let mut taken = Vec::new();
            std::thread::scope(|scope| {
                let copy = scope.spawn(|| write_copy(&node, node.term(), arriving));
                for mut message in messages {
                    while let Err(mpsc::error::TrySendError::Full(back)) = sender.try_send(message)
                    {
                        message = back;
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    std::thread::sleep(Duration::from_millis(2));
                    taken.push(snapshot_now());
                }
                while node.copied_lsn() == 0 && !copy.is_finished() {
                    std::thread::sleep(Duration::from_millis(1));
                }
                taken.push(snapshot_now());
                let rest: Vec<_> = rest.cloned().collect();
                let end = log.len() as u64 + 1;
                sender.try_send(entries(&rest, end)).unwrap();
                while node.copied_lsn() < end - 1 && !copy.is_finished() {
                    std::thread::sleep(Duration::from_millis(1));
                }
                drop(sender);
                copy.join().unwrap().unwrap();
            });
            let whole = |db: &Database, at: &str| {
                let index = db.collection("i").unwrap();
                let held = (index.len(), index.schema().len());
                assert_eq!(held, (20, 2), "by {step}, {at}");
            };
            whole(&node.db, "the copy");
            assert_eq!(node.db.snapshot_lsn(), node.db.latest_lsn());
            for (n, (from, snapshot)) in taken.iter().enumerate() {
                let follower = logged();
                let own = node.db.log_from(*from).unwrap();
                follower.restore_bytes(snapshot, &own).unwrap();
                rations::registry::undo_unfinished_alters(&follower);
                whole(&follower, &format!("snapshot {n} of {}", taken.len()));
            }
        }
    }
}

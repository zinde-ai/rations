//! Replication: the master side serves the `Replication` service,
//! the replica side ([`follow_master`]) connects to its master, applies what it streams
//! and reconnects when the connection breaks.
//!
//! Exactly-once: a replica remembers the LSN it has applied up to and, after any
//! interruption, asks for the entries after it. It skips entries at or below that LSN
//! and treats a gap as damage (it then asks for a full sync), so nothing is lost or
//! applied twice.
//!
//! A full sync is a snapshot that neither side ever holds as a whole: the master sends each
//! shard as it reads it, and the replica loads each shard when it has arrived. The entries that are
//! logged meanwhile go between the shards, so the log has to hold only what is written while one
//! shard is sent.

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::io::{self, Write};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rations::db::{Database, SnapshotPart};
use rations::log::LogEntry;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tonic::{Request, Response, Status};

use crate::convert::status_from;
use crate::pb;
use crate::router::{Router, RouterError, MAX_INTERNAL_MESSAGE_BYTES, PING_AFTER, PING_TIMEOUT};
use crate::slots::SlotSet;
use crate::snapshots::SnapshotNote;
use crate::{MemoryUsage, Node, Target};

/// Largest entry batch in one message, in bytes.
const CHUNK_BYTES: usize = 1 << 20;
/// Largest snapshot piece in one message, in bytes: several wait in the channels of a stream.
const SNAPSHOT_CHUNK_BYTES: usize = 256 << 10;
/// Most entries in one `Entries` message.
const BATCH_ENTRIES: usize = 1000;
/// How long the master waits before it looks for new entries again.
const POLL: Duration = Duration::from_millis(20);
/// The replica's first and longest wait before it reconnects.
pub(crate) const BACKOFF_START: Duration = Duration::from_millis(100);
pub(crate) const BACKOFF_MAX: Duration = Duration::from_secs(5);
/// How often a stream tells the master's clock.
const CLOCK_EVERY: Duration = Duration::from_millis(100);
/// How long the replica waits for a connection to be made.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// A replica reports how far it has applied at least this often, so the master can tell
/// a silent replica from a caught-up one.
const HEARTBEAT: Duration = Duration::from_millis(100);
/// How long a report may take before the replica sends the next one.
const REPORT_TIMEOUT: Duration = Duration::from_secs(2);

/// The `Replication` service of one node. Only a master serves it.
#[derive(Clone, Debug)]
pub struct ReplicationService {
    node: Arc<Node>,
    /// Turns `true` when the server shuts down, so endless streams end.
    stop: watch::Receiver<bool>,
}

impl ReplicationService {
    pub(crate) fn new(node: Arc<Node>, stop: watch::Receiver<bool>) -> Self {
        Self { node, stop }
    }

    /// Fails unless this node may feed the pods that follow it.
    fn check_feeds(&self) -> Result<(), Status> {
        if self.node.is_replica() {
            return Err(Status::failed_precondition(
                "this node is a replica; follow the master instead",
            ));
        }
        if self.node.is_restoring() {
            return Err(Status::unavailable(
                "this master is restoring the partition from S3; it feeds no replicas yet",
            ));
        }
        if !self.node.is_leading() {
            return Err(Status::unavailable(
                "this master cannot renew its lease; it feeds no replicas",
            ));
        }
        let db = &self.node.db;
        if db.latest_lsn() == 0 && db.log_range(1, 0).is_none() {
            return Err(Status::failed_precondition(
                "this node's write log is off, so it cannot feed replicas",
            ));
        }
        Ok(())
    }

    /// Starts to [`feed`] a pod from the entry `from` on; `slots` for a copy of only those,
    /// `between_shards` for a pod that takes entries there.
    fn start_feed(
        &self,
        from: u64,
        full: bool,
        term: u64,
        slots: Option<SlotSet>,
        between_shards: bool,
    ) -> Fed {
        let (channel, rx) = mpsc::channel(4);
        let tx = Tx {
            channel,
            term,
            epoch: self.node.epoch.load(Ordering::Acquire),
            slots: slots.map(Arc::new),
            between_shards,
            router: self.node.router.clone(),
            clock_ms: NO_CLOCK_YET,
        };
        let node = Arc::clone(&self.node);
        let mut stop = self.stop.clone();
        tokio::spawn(async move {
            // The stream is endless: end it on shutdown, or the server never stops.
            tokio::select! {
                () = feed(node, from, full, tx) => {}
                _ = stop.wait_for(|stopped| *stopped) => {}
            }
        });
        Response::new(ReceiverStream::new(rx))
    }
}

/// The answer to a call that is fed from the log.
type Fed = Response<ReceiverStream<Result<pb::ReplicationMessage, Status>>>;

#[tonic::async_trait]
impl pb::replication_server::Replication for ReplicationService {
    type StreamStream = ReceiverStream<Result<pb::ReplicationMessage, Status>>;

    async fn stream(
        &self,
        request: Request<pb::ReplicationRequest>,
    ) -> Result<Response<Self::StreamStream>, Status> {
        self.check_feeds()?;
        let req = request.into_inner();
        let term = self.node.term();
        // A replica that follows another term has a stale lease: it must look again.
        if req.term != term {
            return Err(Status::failed_precondition(format!(
                "term mismatch: the replica follows term {}, this master leads term {term}",
                req.term
            )));
        }
        let epoch = self.node.epoch.load(Ordering::Acquire);
        let from = req.from_lsn.max(1);
        // Data from another term may hold entries this master never had: replace it
        //, unless it is a prefix of what this master took over from that
        // term: then the replica resumes (T043).
        let (base_term, base_lsn) = *self.node.shared_prefix.lock();
        let shares = req.data_term != 0
            && req.data_term == base_term
            && req.from_lsn.saturating_sub(1) <= base_lsn;
        // The same LSNs mean the same entries only within one history (T039): a master that
        // restarted with another history has another epoch. A replica that holds nothing
        // (epoch 0, from the first entry) has no history to mix up.
        let same_history = req.epoch == epoch || (req.epoch == 0 && req.from_lsn <= 1);
        let full = if req.full_sync {
            // Nor if the replica asks for one only because its snapshot reflects entries past what it
            // has applied, and this master took over all of those too.
            let reflects = req.snapshot_reflects_lsn;
            req.epoch != epoch || !shares || reflects == 0 || reflects > base_lsn
        } else {
            !same_history || (req.data_term != term && !shares)
        };
        Ok(self.start_feed(from, full, term, None, req.entries_between_shards))
    }

    type CopySlotsStream = Self::StreamStream;

    async fn copy_slots(
        &self,
        request: Request<pb::CopySlotsRequest>,
    ) -> Result<Response<Self::CopySlotsStream>, Status> {
        self.check_feeds()?;
        let req = request.into_inner();
        let slots =
            SlotSet::new(&req.slots).map_err(|e| Status::invalid_argument(e.to_string()))?;
        let term = self.node.term();
        Ok(self.start_feed(1, true, term, Some(slots), req.entries_between_shards))
    }

    async fn copy_step(
        &self,
        request: Request<pb::CopyStepRequest>,
    ) -> Result<Response<pb::CopyStepReply>, Status> {
        crate::hand_over::copy_step(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn split_check(
        &self,
        request: Request<pb::SplitCheckRequest>,
    ) -> Result<Response<pb::SplitCheckReply>, Status> {
        crate::split::split_check(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn report_applied(
        &self,
        request: Request<pb::AppliedReport>,
    ) -> Result<Response<pb::AppliedAck>, Status> {
        if self.node.is_replica() {
            return Err(Status::failed_precondition(
                "this node is a replica; report to the master",
            ));
        }
        let report = request.into_inner();
        if report.node.is_empty() {
            return Err(Status::invalid_argument("the replica's node name is empty"));
        }
        let term = self.node.term();
        if report.term != term {
            return Err(Status::failed_precondition(format!(
                "term mismatch: the replica follows term {}, this master leads term {term}",
                report.term
            )));
        }
        let memory = MemoryUsage {
            live_bytes: report.memory_used_bytes,
            process_bytes: report.memory_process_bytes,
            limit_bytes: report.memory_limit_bytes,
        };
        let snapshot = SnapshotNote {
            unix_ms: report.last_snapshot_unix_ms,
            error: report.last_snapshot_error,
        };
        // A report that arrives after a newer one changes nothing, and its answer names no renewal.
        let newest = self.node.tracker.record(
            &report.node,
            report.instance,
            report.number,
            report.applied_lsn,
            memory,
            snapshot,
        );
        // The verdict the replica keeps: if the master dies, only a replica that was in
        // sync may take over.
        let window = self.node.write_window(term);
        let (in_sync, stays) = self.node.tracker.verdict(
            &report.node,
            report.instance,
            self.node.db.latest_lsn(),
            self.node.lag_max(),
            window.as_ref().map(|(until, _)| *until),
        );
        let named = window
            .filter(|_| stays && newest)
            .map(|(_, renewal)| renewal);
        if newest {
            self.node
                .tracker
                .name_renewal(&report.node, report.instance, named.as_deref());
        }
        let lease_renewal = named.unwrap_or_default();
        Ok(Response::new(pb::AppliedAck {
            in_sync,
            term,
            lease_renewal,
        }))
    }
}

/// What the master sends next.
enum Plan {
    /// Nothing new.
    Idle,
    /// Entries from the wanted LSN on.
    Entries(Vec<LogEntry>),
    /// A snapshot and the entries it needs: see [`send_snapshot`].
    Full,
}

/// Decides what to send to a replica that wants entries from `next` on.
fn plan(db: &Database, next: u64, force_full: bool) -> Result<Plan, Status> {
    if !force_full {
        let latest = db.latest_lsn();
        if next == latest.saturating_add(1) {
            return Ok(Plan::Idle);
        }
        if next <= latest {
            match db.log_range(next, CHUNK_BYTES) {
                Some(entries) if !entries.is_empty() => return Ok(Plan::Entries(entries)),
                Some(_) => return Ok(Plan::Idle),
                // No longer buffered: fall through to a full sync.
                None => {}
            }
        }
        // `next` is past the newest entry (this master is behind the replica) or the
        // entries are gone: a full sync replaces the replica's state.
    }
    Ok(Plan::Full)
}

/// Reads one slice of an announced snapshot tail. A rollover ends the stream so the
/// replica discards its incomplete snapshot and retries. Later writes follow separately.
fn snapshot_tail(db: &Database, next: u64, end: u64) -> Result<Plan, Status> {
    log_slice(db, next, end)
        .map(Plan::Entries)
        .ok_or_else(rolled_over)
}

/// The entries from `next` on, before `end`, as many as fit in one message; `None` if the log no
/// longer has them.
fn log_slice(db: &Database, next: u64, end: u64) -> Option<Vec<LogEntry>> {
    let mut entries = db
        .log_range(next, CHUNK_BYTES)
        .filter(|entries| !entries.is_empty())?;
    entries.truncate(entries.partition_point(|entry| entry.lsn < end));
    Some(entries)
}

fn rolled_over() -> Status {
    Status::unavailable("the log rolled over while the snapshot was sent; retry")
}

/// Hands what is written to it to a channel, in pieces of [`SNAPSHOT_CHUNK_BYTES`]; waits while
/// the channel is full, so it is for a blocking thread. Fails once nobody receives any more.
struct ChunkWriter {
    parts: mpsc::Sender<SnapshotPart>,
    chunk: Vec<u8>,
}

impl ChunkWriter {
    fn send(&self, part: SnapshotPart) -> io::Result<()> {
        self.parts
            .blocking_send(part)
            .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))
    }
}

impl Write for ChunkWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.chunk.capacity() == 0 {
            self.chunk.reserve_exact(SNAPSHOT_CHUNK_BYTES);
        }
        let n = buf.len().min(SNAPSHOT_CHUNK_BYTES - self.chunk.len());
        self.chunk.extend_from_slice(&buf[..n]);
        if self.chunk.len() == SNAPSHOT_CHUNK_BYTES {
            self.flush()?;
        }
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.chunk.is_empty() {
            return Ok(());
        }
        let chunk = std::mem::take(&mut self.chunk);
        self.send(SnapshotPart::Bytes(chunk))
    }
}

/// The log entries that finish a snapshot: from `from` up to, not including, `next_lsn`.
#[derive(Debug, PartialEq)]
struct Tail {
    from: u64,
    next_lsn: u64,
}

/// Writes a snapshot with the entries from `next` on between its shards, each before the first
/// shard that holds it; with `slots` a snapshot of only those, but all entries. Returns the first
/// entry that is still to be sent.
fn write_with_entries(
    db: &Database,
    out: ChunkWriter,
    mut next: u64,
    slots: Option<&SlotSet>,
) -> Result<u64, Status> {
    let mut lost = false;
    let before_shard = |out: &mut ChunkWriter, lsn: u64| {
        while next <= lsn {
            let Some(entries) = log_slice(db, next, lsn.saturating_add(1)) else {
                lost = true;
                return Err(io::Error::other("the log rolled over"));
            };
            next = entries
                .last()
                .map_or(next, |last| last.lsn)
                .saturating_add(1);
            // The shard before is complete with this: the replica loads it before the entries.
            out.flush()?;
            out.send(SnapshotPart::Entries(entries))?;
        }
        Ok(())
    };
    let written = match slots {
        Some(slots) => {
            let keep = |collection: &str, key: &str| slots.holds(collection, key);
            db.snapshot_where_between_shards(out, keep, before_shard)
        }
        None => db.snapshot_between_shards(out, before_shard),
    };
    match written {
        Ok(()) => Ok(next),
        Err(_) if lost => Err(rolled_over()),
        Err(e) => Err(status_from(&e)),
    }
}

/// Sends a snapshot while it is written, and says which entries finish it; `None` once the
/// replica has gone away. To a pod that takes them, the entries logged meanwhile are sent
/// between the shards, so the log must keep only those since the last shard; for any other it must
/// keep all from the start of the snapshot on. If it rolls over, or this node leads no longer, the
/// stream has to end with the error returned.
async fn send_snapshot(node: &Arc<Node>, tx: &Tx) -> Result<Option<Tail>, Status> {
    let from = node.db.snapshot_lsn().saturating_add(1);
    let copy = node.has_copy_mark();
    let still_logged = |from| node.db.log_range(from, 0).map(drop).ok_or_else(rolled_over);
    // While an index is being altered the snapshot is from before that. The replica drops its data
    // with the first piece, so none is sent that cannot be completed.
    still_logged(from)?;
    let (parts, mut written) = mpsc::channel(1);
    let worker = Arc::clone(node);
    let slots = tx.slots.clone();
    let between_shards = tx.between_shards;
    // Ends with an error when `written` is dropped, which every return here does.
    let writer = tokio::task::spawn_blocking(move || {
        let out = ChunkWriter {
            parts,
            chunk: Vec::new(),
        };
        let db = &worker.db;
        match slots {
            slots if between_shards => return write_with_entries(db, out, from, slots.as_deref()),
            Some(slots) => db.snapshot_where(out, |collection, key| slots.holds(collection, key)),
            None => db.snapshot_to(out),
        }
        .map(|()| from)
        .map_err(|e| status_from(&e))
    });
    while let Some(part) = written.recv().await {
        still_leads(node, tx)?;
        if !between_shards {
            still_logged(from)?;
        }
        let sent = match part {
            SnapshotPart::Bytes(data) => {
                let chunk = pb::SnapshotChunk { data, copy };
                send(tx, pb::replication_message::Message::SnapshotChunk(chunk)).await
            }
            SnapshotPart::Entries(entries) => send_entries(tx, &entries).await,
        };
        if !sent {
            return Ok(None);
        }
    }
    let from = writer
        .await
        .map_err(|e| Status::internal(format!("server task failed: {e}")))??;
    let next_lsn = node.db.latest_lsn().saturating_add(1);
    still_leads(node, tx)?;
    still_logged(from)?;
    let end = pb::replication_message::Message::SnapshotEnd(pb::SnapshotEnd {
        tail_entries: next_lsn.saturating_sub(from),
        next_lsn,
    });
    Ok(send(tx, end).await.then_some(Tail { from, next_lsn }))
}

/// A master that lost its lease, or its place, must not feed replicas any more: what it has may
/// diverge from the new master's.
fn still_leads(node: &Node, tx: &Tx) -> Result<(), Status> {
    if node.is_leading() && node.term() == tx.term {
        return Ok(());
    }
    Err(Status::unavailable(
        "this node is no longer the master of the term it was asked for",
    ))
}

/// The sending end of one replica's stream; every message it sends carries the master's
/// term.
struct Tx {
    channel: mpsc::Sender<Result<pb::ReplicationMessage, Status>>,
    term: u64,
    epoch: u64,
    /// For a copy of slots: only what belongs to them is sent.
    slots: Option<Arc<SlotSet>>,
    /// The pod takes entries between the shards of a snapshot.
    between_shards: bool,
    router: Option<Arc<Router>>,
    /// The master's clock as every message tells it: what was logged before it has been sent.
    clock_ms: u64,
}

/// What a stream tells for a clock before the first reading: no record is due at it. 0 would be
/// taken for a master of an older version, which tells none.
const NO_CLOCK_YET: u64 = 1;

impl Tx {
    /// The version of the slot table this master uses now; 0 without one.
    fn table_version(&self) -> u64 {
        self.router.as_ref().map_or(0, |r| r.table().version())
    }

    fn is_closed(&self) -> bool {
        self.channel.is_closed()
    }

    /// Ends the stream with an error.
    async fn fail(&self, status: Status) {
        let _ = self.channel.send(Err(status)).await;
    }
}

/// Sends one message, with the version of the slot table: what a master deletes because its
/// partition no longer holds it, a replica applies only when it knows that too. `false` once the
/// replica has gone away.
async fn send(tx: &Tx, message: pb::replication_message::Message) -> bool {
    send_content(tx, Some(message)).await
}

/// Sends one message; one without content tells only the clock.
async fn send_content(tx: &Tx, message: Option<pb::replication_message::Message>) -> bool {
    tx.channel
        .send(Ok(pb::ReplicationMessage {
            message,
            term: tx.term,
            epoch: tx.epoch,
            table_version: tx.table_version(),
            clock_ms: tx.clock_ms,
            lease_renewal: String::new(),
        }))
        .await
        .is_ok()
}

/// Names a renewal of the master's lease, in a message without content; `false` once the replica
/// has gone away.
async fn send_renewal(tx: &Tx, renewal: String) -> bool {
    tx.channel
        .send(Ok(pb::ReplicationMessage {
            message: None,
            term: tx.term,
            epoch: tx.epoch,
            table_version: tx.table_version(),
            clock_ms: tx.clock_ms,
            lease_renewal: renewal,
        }))
        .await
        .is_ok()
}

/// Sends a batch of encoded entries; in a copy of slots with `next_lsn`, up to which the batch
/// covers the log. `false` once the pod has gone away.
async fn send_batch(tx: &Tx, entries: Vec<Vec<u8>>, next_lsn: u64) -> bool {
    let next_lsn = if tx.slots.is_some() { next_lsn } else { 0 };
    let entries = pb::Entries { entries, next_lsn };
    send(tx, pb::replication_message::Message::Entries(entries)).await
}

/// Sends `entries` in batches, in a copy of slots only what belongs to them; `false` once the
/// pod has gone away.
async fn send_entries(tx: &Tx, entries: &[LogEntry]) -> bool {
    let mut batch: Vec<Vec<u8>> = Vec::new();
    let mut bytes = 0usize;
    for entry in entries {
        if !tx.slots.as_ref().is_none_or(|s| s.holds_change(&entry.op)) {
            continue;
        }
        let encoded = entry.encode();
        // Flush first if this entry would push the message past the bound, so a message
        // only exceeds it when one entry alone does.
        if !batch.is_empty() && bytes.saturating_add(encoded.len()) > CHUNK_BYTES {
            if !send_batch(tx, std::mem::take(&mut batch), entry.lsn).await {
                return false;
            }
            bytes = 0;
        }
        bytes = bytes.saturating_add(encoded.len());
        batch.push(encoded);
        if batch.len() >= BATCH_ENTRIES {
            let next_lsn = entry.lsn.saturating_add(1);
            if !send_batch(tx, std::mem::take(&mut batch), next_lsn).await {
                return false;
            }
            bytes = 0;
        }
    }
    // A copy is told how far it is, also when nothing was for it. To a replica an empty batch
    // says that it has caught up.
    let next_lsn = entries.last().map_or(0, |last| last.lsn.saturating_add(1));
    (batch.is_empty() && tx.slots.is_none()) || send_batch(tx, batch, next_lsn).await
}

/// Tells the replica it has everything the master has now, which is all before `next_lsn`.
async fn send_caught_up(tx: &Tx, next_lsn: u64) -> bool {
    send_batch(tx, Vec::new(), next_lsn).await
}

/// The readings of the master's clock for one stream.
#[derive(Default)]
struct ClockReadings {
    /// Waits for running writes, so it is no part of the stream's own work.
    reading: Option<JoinHandle<(u64, u64)>>,
    /// A time, and the LSN up to which everything before that time is logged.
    read: Option<(u64, u64)>,
    last: Option<Instant>,
}

impl ClockReadings {
    /// The time that a pod may be told that has been sent everything before `next`, if there is a
    /// new one. Reads the clock again when it is time to.
    async fn told_at(&mut self, node: &Arc<Node>, next: u64) -> Option<u64> {
        if let Some(reading) = self.reading.take_if(|reading| reading.is_finished()) {
            self.read = reading.await.ok();
        }
        if let Some((_, time)) = self.read.take_if(|(lsn, _)| *lsn < next) {
            return Some(time.max(NO_CLOCK_YET));
        }
        let waits = self.read.is_some() || self.reading.is_some();
        if !waits && self.last.is_none_or(|at| at.elapsed() >= CLOCK_EVERY) {
            self.last = Some(Instant::now());
            let worker = Arc::clone(node);
            self.reading = Some(tokio::task::spawn_blocking(move || worker.db.log_time()));
        }
        None
    }
}

/// Feeds one replica, or a copy of slots, until it disconnects or an error ends the stream.
async fn feed(node: Arc<Node>, mut next: u64, mut force_full: bool, mut tx: Tx) {
    let mut clock = ClockReadings::default();
    let mut caught_up_sent = false;
    let mut table_sent = tx.table_version();
    let mut tail_end = 0;
    // The last renewal of the lease that was told.
    let mut renewal_told = None;
    loop {
        if tx.is_closed() {
            return;
        }
        if let Err(status) = still_leads(&node, &tx) {
            tx.fail(status).await;
            return;
        }
        // Not to a pod that is still to get a full sync, nor to a copy, which keeps what is due.
        if !force_full && tx.slots.is_none() {
            if let Some(time) = clock.told_at(&node, next).await {
                tx.clock_ms = time;
                if !send_content(&tx, None).await {
                    return;
                }
            }
        }
        // Register for the next write or renewal before looking for one, so that one that lands
        // while this loop looks or plans is not slept through.
        let written = node.log_notify.notified();
        tokio::pin!(written);
        written.as_mut().enable();
        // Not to a pod that is still to get a full sync, which gets no verdict, nor to a copy,
        // which sends no reports.
        if !force_full && tx.slots.is_none() {
            let renewal = node.write_window(tx.term).map(|(_, renewal)| renewal);
            if let Some(renewal) = renewal.filter(|r| renewal_told.as_ref() != Some(r)) {
                renewal_told = Some(renewal.clone());
                if !send_renewal(&tx, renewal).await {
                    return;
                }
            }
        }
        let worker = Arc::clone(&node);
        let wanted = next;
        let force = force_full;
        let planned = tokio::task::spawn_blocking(move || {
            if wanted < tail_end {
                snapshot_tail(&worker.db, wanted, tail_end)
            } else {
                plan(&worker.db, wanted, force)
            }
        })
        .await;
        let planned = match planned {
            Ok(Ok(planned)) => planned,
            Ok(Err(status)) => {
                tx.fail(status).await;
                return;
            }
            Err(e) => {
                tx.fail(Status::internal(format!("server task failed: {e}")))
                    .await;
                return;
            }
        };
        match planned {
            Plan::Idle => {
                // Again with a newer slot table, so that a replica soon has it too.
                let table = tx.table_version();
                if !caught_up_sent || table > table_sent {
                    caught_up_sent = true;
                    table_sent = table;
                    if !send_caught_up(&tx, next).await {
                        return;
                    }
                }
                tokio::select! {
                    () = tokio::time::sleep(POLL) => {}
                    () = written => {}
                }
            }
            Plan::Entries(entries) => {
                if !send_entries(&tx, &entries).await {
                    return;
                }
                if let Some(last) = entries.last() {
                    next = last.lsn.saturating_add(1);
                }
                // Under steady writes the master may never idle: say "caught up" as soon
                // as the replica has been sent everything up to the newest entry.
                if !caught_up_sent && next > node.db.latest_lsn() {
                    caught_up_sent = true;
                    if !send_caught_up(&tx, next).await {
                        return;
                    }
                }
            }
            Plan::Full => match send_snapshot(&node, &tx).await {
                Ok(Some(tail)) => {
                    next = tail.from;
                    tail_end = tail.next_lsn;
                    force_full = false;
                }
                Ok(None) => return,
                Err(status) => {
                    tx.fail(status).await;
                    return;
                }
            },
        }
    }
}

// ------------------------------------------------------------------ replica side

/// Why a replication session ended.
struct Failure {
    /// `true` if applying what the master sent failed or did not fit: the replica's
    /// state is doubtful, so the next session asks for a full sync.
    needs_full_sync: bool,
    /// `true` if the master holds what this replica cannot: keys of other partitions, or an index
    /// whose analyzer this build lacks. It will at the next try too.
    lasting: bool,
    message: String,
}

impl Failure {
    fn connection(message: impl std::fmt::Display) -> Self {
        Self {
            needs_full_sync: false,
            lasting: false,
            message: message.to_string(),
        }
    }

    fn damaged(message: impl std::fmt::Display) -> Self {
        Self {
            needs_full_sync: true,
            lasting: false,
            message: message.to_string(),
        }
    }

    fn moved_keys(why: RouterError) -> Self {
        Self {
            lasting: true,
            ..Self::damaged(why)
        }
    }

    /// The master's data could not be applied.
    fn refused(why: rations::Error) -> Self {
        match why {
            // What was applied before it is right, so the next session goes on there.
            rations::Error::MissingAnalyzer { .. } => Self {
                lasting: true,
                ..Self::connection(why)
            },
            why => Self::damaged(why),
        }
    }
}

/// The master's URI: `host:port` gets `http://` in front.
pub(crate) fn master_uri(master: &str) -> String {
    if master.contains("://") {
        master.to_owned()
    } else {
        format!("http://{master}")
    }
}

/// Follows the master of a replica [`Node`]: connects, applies the stream and keeps the
/// node's [`applied_lsn`](Node::applied_lsn) current. When the connection breaks it
/// reconnects after a wait and asks for the entries after
/// what it has applied; if those are no longer buffered, or the replica's state is in
/// doubt, the master sends a full sync (a snapshot) that replaces everything: the replica drops
/// its data when the first piece arrives, and is empty again if the rest does not follow. The master
/// it follows is the node's current one: with elections it changes when the
/// lease changes hands, and the replica moves to the new master at once (it resumes if its
/// data is a prefix of what the new master took over, else it gets a full sync, T043). While its
/// data reflects entries past what it has applied
/// ([`snapshot_reflects_past`](rations::db::Database::snapshot_reflects_past)), it asks a master of
/// another term for a full sync itself and tells it how far that is: a master that took all of those
/// entries over lets it resume all the same. On a
/// node that is the master, or has no master yet, it waits. Runs until the future is dropped or its task is aborted.
///
/// The waits double from 100 ms to 5 s, each a random time between half and the whole of that, so
/// that replicas do not come back together. They start over when the lease moves, and once a full
/// sync was completed, entries were applied or the master said that the replica is caught up; not
/// when a full sync only began, nor after a refusal of data for keys of other partitions or an index
/// whose analyzer this build lacks.
pub async fn follow_master(node: Arc<Node>) {
    let mut target_rx = node.follow.subscribe();
    let mut backoff = BACKOFF_START;
    let mut force_full = false;
    loop {
        let target = target_rx.borrow_and_update().clone();
        let Some(target) = target else {
            if target_rx.changed().await.is_err() {
                return;
            }
            continue;
        };
        if node.paused(target.term, crate::isolation::Pause::Replication) {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        }
        let uri = master_uri(&target.addr);
        let mut progressed = false;
        let outcome = tokio::select! {
            result = session(&node, &uri, &target, force_full, &mut progressed) => Some(result),
            _ = target_rx.changed() => None,
        };
        // Not in sync until it has caught up again on a new connection. What the session was applying
        // is done first: from then on the data stands still.
        let worker = Arc::clone(&node);
        let doubtful = matches!(&outcome, Some(Err(f)) if f.needs_full_sync || f.lasting);
        let lost = tokio::task::spawn_blocking(move || {
            let _guard = worker.apply_guard.lock();
            if doubtful || worker.ahead_of_log.load(Ordering::Acquire) {
                worker.unfit();
            } else {
                worker.lose_master();
            }
        });
        if lost.await.is_err() {
            node.unfit();
        }
        let Some(result) = outcome else {
            // The lease moved: go to the new master without waiting.
            backoff = BACKOFF_START;
            continue;
        };
        let failure = match result {
            Ok(()) => Failure::connection("the master ended the stream"),
            Err(failure) => failure,
        };
        eprintln!(
            "rations-server: replication from {} stopped: {}",
            target.addr, failure.message
        );
        *node.replication_note.lock() = failure.message;
        force_full = failure.needs_full_sync;
        // Each try after a refusal costs the master a full sync, so those waits keep growing.
        if progressed && !failure.lasting {
            backoff = BACKOFF_START;
        }
        tokio::select! {
            () = tokio::time::sleep(jittered(backoff)) => {}
            _ = target_rx.changed() => {
                backoff = BACKOFF_START;
                continue;
            }
        }
        backoff = (backoff * 2).min(BACKOFF_MAX);
    }
}

/// A random time between half of `backoff` and all of it.
fn jittered(backoff: Duration) -> Duration {
    let half = backoff / 2;
    // Each `RandomState` has other keys, so an empty hash is a random number.
    let random = RandomState::new().build_hasher().finish() >> 32;
    half + half.mul_f64(random as f64 / f64::from(u32::MAX))
}

/// A full sync that is arriving: a blocking thread loads what [`session`] passes on. Dropping it
/// ends the load, and what was loaded is dropped too.
struct FullSync {
    pieces: mpsc::Sender<Piece>,
    load: JoinHandle<Result<(), Failure>>,
    /// The entries still to come after the snapshot; `None` before its end.
    remaining: Option<u64>,
}

/// What a master sends for a full sync: the snapshot, maybe with entries between its shards, its
/// end, and the entries after it.
enum Piece {
    Chunk(Vec<u8>),
    /// The snapshot is complete; `tail_entries` entries follow.
    End {
        tail_entries: u64,
        next_lsn: u64,
        epoch: u64,
    },
    Entries(Vec<LogEntry>),
}

impl FullSync {
    /// Starts to load a full sync from the master of `term`; see [`load_full_sync`].
    fn start(node: &Arc<Node>, term: u64, copy: bool, tells_clock: bool) -> Self {
        let (pieces, arriving) = mpsc::channel(1);
        let worker = Arc::clone(node);
        Self {
            pieces,
            load: tokio::task::spawn_blocking(move || {
                load_full_sync(&worker, arriving, term, copy, tells_clock)
            }),
            remaining: None,
        }
    }

    /// Passes a piece on, waiting until there is room for it; the reason if the load has failed.
    async fn push(&mut self, piece: Piece) -> Result<(), Failure> {
        if self.pieces.send(piece).await.is_ok() {
            return Ok(());
        }
        self.finish().await?;
        Err(Failure::damaged("the full sync ended too early"))
    }

    /// Waits until everything passed on is loaded.
    async fn finish(&mut self) -> Result<(), Failure> {
        (&mut self.load).await.map_err(Failure::damaged)?
    }
}

/// The snapshot of a full sync and the entries between its shards, as they arrive.
struct Arriving<'a> {
    pieces: &'a mut mpsc::Receiver<Piece>,
    /// `tail_entries`, `next_lsn` and `epoch` of the [`Piece::End`].
    end: Option<(u64, u64, u64)>,
}

impl Iterator for Arriving<'_> {
    type Item = io::Result<SnapshotPart>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.end.is_some() {
            return None;
        }
        match self.pieces.blocking_recv() {
            Some(Piece::Chunk(data)) => Some(Ok(SnapshotPart::Bytes(data))),
            Some(Piece::Entries(entries)) => Some(Ok(SnapshotPart::Entries(entries))),
            Some(Piece::End {
                tail_entries,
                next_lsn,
                epoch,
            }) => {
                self.end = Some((tail_entries, next_lsn, epoch));
                None
            }
            None => Some(Err(io::Error::from(io::ErrorKind::ConnectionAborted))),
        }
    }
}

/// Connects to the `Replication` service at `uri`.
pub(crate) async fn connect(
    uri: &str,
) -> Result<pb::replication_client::ReplicationClient<Channel>, tonic::transport::Error> {
    let channel = tonic::transport::Endpoint::from_shared(uri.to_owned())?
        .connect_timeout(CONNECT_TIMEOUT)
        .http2_keep_alive_interval(PING_AFTER)
        .keep_alive_timeout(PING_TIMEOUT)
        .connect()
        .await?;
    Ok(pb::replication_client::ReplicationClient::new(channel)
        // One log entry can be much larger than a client request: each write of a hash that no
        // index holds logs all of the hash.
        .max_decoding_message_size(MAX_INTERNAL_MESSAGE_BYTES))
}

/// One connection to the master, until it fails. Sets `progressed` once the replica got further: a
/// full sync is complete, entries are applied, or it is caught up.
async fn session(
    node: &Arc<Node>,
    uri: &str,
    target: &Target,
    force_full: bool,
    progressed: &mut bool,
) -> Result<(), Failure> {
    let mut client = connect(uri).await.map_err(Failure::connection)?;
    // A full sync of the session before this one may still be dropping what it loaded: ask only
    // when it is known what this node holds.
    let worker = Arc::clone(node);
    tokio::task::spawn_blocking(move || drop(worker.apply_guard.lock()))
        .await
        .map_err(Failure::connection)?;
    // Another master may have a clock that is behind that of the one before.
    follow_clock(node, 0);
    // Reports to the master for as long as this session lasts.
    let _reporter = Reporter(tokio::spawn(report_loop(
        client.clone(),
        Arc::clone(node),
        target.term,
    )));
    let applied = node.applied_lsn();
    let data_term = node.data_term.load(Ordering::Acquire);
    // A snapshot written under writes reflects entries past the LSN it reaches. A master of another
    // term may have other entries at those LSNs, which would be skipped as reflected. Only the master
    // can tell, so it is told how far they go, unless this node needs a full sync anyway.
    let reflects = node.db.snapshot_reflects();
    let reflects = reflects.filter(|&lsn| data_term != target.term && lsn > applied);
    let doubtful = force_full || node.ahead_of_log.load(Ordering::Acquire);
    let mut stream = client
        .stream(pb::ReplicationRequest {
            from_lsn: applied.saturating_add(1),
            full_sync: doubtful || reflects.is_some(),
            term: target.term,
            data_term,
            epoch: node.epoch.load(Ordering::Acquire),
            entries_between_shards: true,
            snapshot_reflects_lsn: reflects.filter(|_| !doubtful).unwrap_or(0),
        })
        .await
        .map_err(Failure::connection)?
        .into_inner();

    let mut full_sync: Option<FullSync> = None;
    loop {
        let message = stream
            .message()
            .await
            .map_err(Failure::connection)?
            .ok_or_else(|| Failure::connection("the master ended the stream"))?;
        // A stream of another term than the one asked for is not to be applied.
        if message.term != target.term {
            return Err(Failure::connection(format!(
                "the master sent term {}, expected {}",
                message.term, target.term
            )));
        }
        if let Some(router) = &node.router {
            let followed = router.follow(message.table_version).await;
            followed.map_err(|why| {
                // Nor can it tell which keys its partition holds.
                node.unfit();
                Failure::connection(why)
            })?;
        }
        if !node.is_synced() {
            node.find_master();
        }
        let epoch = message.epoch;
        // A master of an older version logs a merge into a new record like one into a record that is
        // there: what is due must be gone before that.
        let own_clock = message.clock_ms == 0;
        if own_clock && full_sync.is_none() {
            follow_clock(node, u64::MAX);
        }
        match message.message {
            None => node.hear_renewal(target.term, &message.lease_renewal),
            Some(pb::replication_message::Message::SnapshotChunk(chunk)) => {
                let sync = full_sync.get_or_insert_with(|| {
                    FullSync::start(node, target.term, chunk.copy, !own_clock)
                });
                if sync.remaining.is_some() {
                    return Err(Failure::damaged("a snapshot in the middle of its entries"));
                }
                sync.push(Piece::Chunk(chunk.data)).await?;
            }
            Some(pb::replication_message::Message::SnapshotEnd(end)) => {
                let sync = full_sync
                    .as_mut()
                    .filter(|sync| sync.remaining.is_none())
                    .ok_or_else(|| Failure::damaged("snapshot end without a snapshot"))?;
                sync.push(Piece::End {
                    tail_entries: end.tail_entries,
                    next_lsn: end.next_lsn,
                    epoch,
                })
                .await?;
                sync.remaining = Some(end.tail_entries);
                if end.tail_entries == 0 {
                    finish_full_sync(node, full_sync.take()).await?;
                    *progressed = true;
                }
            }
            Some(pb::replication_message::Message::Entries(batch)) => {
                let entries = decode_entries(&batch.entries)?;
                if let Some(sync) = &mut full_sync {
                    let count = entries.len() as u64;
                    sync.push(Piece::Entries(entries)).await?;
                    // `None` before the end of the snapshot: these come between its shards.
                    sync.remaining = sync.remaining.map(|left| left.saturating_sub(count));
                    if sync.remaining == Some(0) {
                        finish_full_sync(node, full_sync.take()).await?;
                        *progressed = true;
                    }
                } else {
                    // Entries without a snapshot: the master accepted this replica's data as
                    // a prefix of its own history (T043), so it is of this term now.
                    adopt_history(node, target.term, epoch);
                    if batch.entries.is_empty() {
                        forget_ended_alters(node);
                        node.join_master();
                    } else {
                        apply_entries(node, entries, !own_clock).await?;
                    }
                    *progressed = true;
                }
            }
        }
        // Now everything is applied that was logged before that time.
        if !own_clock && full_sync.is_none() {
            follow_clock(node, message.clock_ms);
        }
    }
}

/// Has this replica remove what is due by its master's clock ([`Node::remove_due_until`]), unless
/// the node became the master meanwhile.
fn follow_clock(node: &Node, time: u64) {
    let _guard = node.apply_guard.lock();
    if !node.is_master() {
        node.remove_due_until(time);
    }
}

/// Records that this replica's data is of `term` and of the history `epoch`, unless the node
/// became the master meanwhile (its promotion set both under the same guard).
fn adopt_history(node: &Node, term: u64, epoch: u64) {
    let _guard = node.apply_guard.lock();
    if !node.is_master() {
        if node.data_term.swap(term, Ordering::AcqRel) != term {
            node.resumed_at.store(node.applied_lsn(), Ordering::Release);
        }
        node.epoch.store(epoch, Ordering::Release);
    }
}

/// For a replica that has caught up. An index that a master before was altering when this one took
/// over, and still is, will not be finished: this master is of an older version, which goes on with the
/// part it has. So does this replica, or it would later put back an index without the writes since.
fn forget_ended_alters(node: &Node) {
    let _guard = node.apply_guard.lock();
    if !node.is_master() {
        let resumed_at = node.resumed_at.load(Ordering::Acquire);
        node.db.forget_unfinished_alters(resumed_at);
    }
}

fn decode_entries(encoded: &[Vec<u8>]) -> Result<Vec<LogEntry>, Failure> {
    encoded
        .iter()
        .map(|bytes| LogEntry::decode(bytes).map_err(Failure::damaged))
        .collect()
}

/// Waits until a full sync that has arrived is loaded; from then on the replica is in sync.
async fn finish_full_sync(node: &Node, sync: Option<FullSync>) -> Result<(), Failure> {
    if let Some(mut sync) = sync {
        sync.finish().await?;
    }
    node.applied_notify.notify_one();
    node.full_syncs.fetch_add(1, Ordering::Relaxed);
    // The master sends the "caught up" marker only when it first idles, which may be
    // before or after this snapshot; after a full sync the replica is current anyway.
    node.join_master();
    Ok(())
}

/// A database that is being replaced. Until [`done`](Self::done) the node serves nothing, belongs
/// to no history and may not lead; dropped before that, it leaves an empty database.
struct Replacing<'a> {
    node: &'a Node,
    done: bool,
}

impl<'a> Replacing<'a> {
    /// Drops what `node` holds. The caller holds the [`apply_guard`](Node::apply_guard).
    fn start(node: &'a Node) -> Self {
        // From here on a snapshot (the timer does not wait for the guard) says that it is
        // incomplete, and a restart from it starts empty.
        node.loading.store(true, Ordering::Release);
        // The snapshot this node started from no longer describes what it holds.
        node.db.stop_resuming();
        node.forget_history();
        let replacing = Self { node, done: false };
        replacing.clear();
        replacing
    }

    fn clear(&self) {
        let node = self.node;
        node.unfit();
        node.eligible.store(false, Ordering::Release);
        node.drop_data();
        node.ahead_of_log.store(false, Ordering::Release);
    }

    /// The database is complete, with everything before `next_lsn` of the history `epoch`.
    fn done(mut self, next_lsn: u64, term: u64, epoch: u64) {
        let node = self.node;
        // Still under the guard, so a promotion sees a database and numbering that agree:
        // the log continues the master's numbering (T043) and the data is of its term.
        node.db.reset_log(next_lsn.saturating_sub(1));
        node.applied_lsn
            .store(next_lsn.saturating_sub(1), Ordering::Release);
        node.data_term.store(term, Ordering::Release);
        node.epoch.store(epoch, Ordering::Release);
        node.resumed_at.store(0, Ordering::Release);
        self.done = true;
    }
}

impl Drop for Replacing<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.clear();
        }
        self.node.loading.store(false, Ordering::Release);
    }
}

/// Replaces the replica's state with the full sync that arrives in `pieces`, one shard at a time.
/// It drops its data first, so the load starts from an empty database, and leaves an empty one if
/// it fails. Holds the guard from the first piece to the last: nothing else touches the database,
/// and a promotion is refused meanwhile (see [`Node::role_guard`]).
///
/// `copy`: the master says that its data is a copy of slots. `tells_clock`: it sends its clock, so its
/// version logs a merge into a new record as a new record.
fn load_full_sync(
    node: &Node,
    mut pieces: mpsc::Receiver<Piece>,
    term: u64,
    copy: bool,
    tells_clock: bool,
) -> Result<(), Failure> {
    let _guard = node.apply_guard.lock();
    if node.is_master() {
        return Err(Failure::damaged("this node became the master"));
    }
    if pieces.is_closed() {
        // The session ended while this waited; the next one may resume from the data.
        return Err(Failure::connection("the session has ended"));
    }
    let replacing = Replacing::start(node);
    let db = &node.db;
    // An entry after the snapshot may extend their expiry. A master of an older version tells no clock
    // and only names the mark of a copy, which may arrive after records that are due, also when the
    // table says already that the slots have moved; by the table alone, a copy may begin meanwhile.
    let holds_slots = |router: &Arc<Router>| router.table().is_holder(node.partition);
    db.keep_due(copy || tells_clock || !node.router.as_ref().is_none_or(holds_slots));
    let _refusing = tells_clock.then(|| db.refuse_missing());
    let mut snapshot = Arriving {
        pieces: &mut pieces,
        end: None,
    };
    let mut restored = db
        .restore_with_entries(&mut snapshot)
        .map_err(Failure::refused)?;
    let (mut remaining, next_lsn, epoch) = snapshot
        .end
        .ok_or_else(|| Failure::damaged("a snapshot without an end"))?;
    while remaining > 0 {
        let Some(Piece::Entries(entries)) = pieces.blocking_recv() else {
            return Err(Failure::damaged(
                "the entries after the snapshot are cut off",
            ));
        };
        remaining = remaining.saturating_sub(entries.len() as u64);
        for entry in entries {
            db.apply_restored(&mut restored, &entry)
                .map_err(Failure::refused)?;
        }
    }
    // A master of an older version may hold keys of other partitions: keep none of it.
    node.check_keys(db).map_err(Failure::moved_keys)?;
    node.keep_due_of_copy();
    // The new database may lack an index that the one before had.
    crate::commands::index::forget_dropped(node);
    replacing.done(next_lsn, term, epoch);
    Ok(())
}

/// Applies entries in LSN order, skipping ones already applied; a gap is damage. So is a change of a
/// record that this replica lacks, from a master that `tells_clock` (an older version logs a merge into
/// a new record like that): the replica has removed the record by the clock of the master before,
/// and this one, whose clock is behind that, still had it.
async fn apply_entries(
    node: &Arc<Node>,
    entries: Vec<LogEntry>,
    tells_clock: bool,
) -> Result<(), Failure> {
    let worker = Arc::clone(node);
    tokio::task::spawn_blocking(move || -> Result<(), Failure> {
        let _guard = worker.apply_guard.lock();
        if worker.is_master() {
            return Err(Failure::damaged("this node became the master"));
        }
        let _refusing = tells_clock.then(|| worker.db.refuse_missing());
        // Looked at once: it changes far more rarely than entries come.
        let table = worker.router.as_ref().map(|router| router.table());
        let mut dropped = false;
        // Where the first entry is that the check below refuses: no run goes past it.
        let checked = table.as_ref().map_or(entries.len(), |table| {
            entries
                .iter()
                .take_while(|e| {
                    let allowed = table.check_change(&worker.db, &e.op, worker.partition);
                    allowed.is_ok()
                })
                .count()
        });
        let mut at = 0;
        while let Some(entry) = entries.get(at) {
            let applied = worker.applied_lsn.load(Ordering::Acquire);
            if entry.lsn <= applied {
                at += 1;
                continue;
            }
            if entry.lsn != applied.saturating_add(1) {
                return Err(Failure::damaged(format!(
                    "expected entry {} but the master sent {}",
                    applied.saturating_add(1),
                    entry.lsn
                )));
            }
            if let Some(table) = &table {
                if let Err(e) = table.check_change(&worker.db, &entry.op, worker.partition) {
                    // It will never hold what this master holds, so it is no successor, and a
                    // snapshot written now must not claim the master's history.
                    worker.unfit();
                    worker.eligible.store(false, Ordering::Release);
                    worker.forget_history();
                    return Err(Failure::moved_keys(e));
                }
            }
            // Changes of single records go side by side. A master that tells no clock is followed
            // entry by entry: it logs a merge into a new record as a merge.
            if tells_clock && at < checked {
                let (count, result) = worker.db.apply_run(&entries[at..checked]);
                if count > 0 {
                    let last = applied.saturating_add(count as u64);
                    worker.applied_lsn.store(last, Ordering::Release);
                }
                result.map_err(|e| {
                    // Other shards may hold entries after the one that failed.
                    worker.ahead_of_log.store(true, Ordering::Release);
                    // So a snapshot of this data claims no history, and no replica resumes
                    // from a log that lacks a part of it.
                    worker.forget_history();
                    refused_entry(&worker, e)
                })?;
                if count > 0 {
                    at += count;
                    continue;
                }
            }
            // Number this replica's log like the master's, so it can feed replicas itself
            // if it is promoted (T043).
            worker.db.align_log(applied);
            // After a restart from a local snapshot, what the snapshot holds is skipped (T067).
            worker
                .db
                .apply_resuming(entry)
                .map_err(|e| refused_entry(&worker, e))?;
            if entry.op.target().is_none() {
                worker.keep_due_of_copy();
            }
            dropped |= matches!(entry.op, rations::log::LogOp::DropCollection { .. });
            worker.applied_lsn.store(entry.lsn, Ordering::Release);
            at += 1;
        }
        if dropped {
            crate::commands::index::forget_dropped(&worker);
        }
        Ok(())
    })
    .await
    .map_err(Failure::damaged)??;
    node.applied_notify.notify_one();
    Ok(())
}

/// Why a replica stops at an entry that it could not apply.
fn refused_entry(node: &Node, why: rations::Error) -> Failure {
    let failure = Failure::refused(why);
    if failure.lasting {
        // It stays behind for good, so it is no successor.
        node.unfit();
        node.eligible.store(false, Ordering::Release);
    }
    failure
}

/// Tells the master how far this replica has applied: after every change and at least
/// every [`HEARTBEAT`]. Failures are ignored; the stream notices a broken connection.
async fn report_loop(
    mut client: pb::replication_client::ReplicationClient<Channel>,
    node: Arc<Node>,
    term: u64,
) {
    loop {
        // Register first, so progress made while the report is on its way is not missed.
        let progressed = node.applied_notify.notified();
        tokio::pin!(progressed);
        progressed.as_mut().enable();
        let memory = node.memory();
        let snapshot = SnapshotNote::of(&node.db);
        let report = pb::AppliedReport {
            node: node.name.clone(),
            applied_lsn: node.applied_lsn(),
            instance: node.instance,
            term,
            memory_used_bytes: memory.live_bytes,
            memory_process_bytes: memory.process_bytes,
            memory_limit_bytes: memory.limit_bytes,
            last_snapshot_unix_ms: snapshot.unix_ms,
            last_snapshot_error: snapshot.error,
            number: node.reports.fetch_add(1, Ordering::Relaxed) + 1,
        };
        if let Ok(Ok(ack)) =
            tokio::time::timeout(REPORT_TIMEOUT, client.report_applied(report)).await
        {
            // The master's verdict is what counts if it dies: only a replica that was in
            // sync at its last contact may take over. Not while the database
            // is being replaced.
            if node.synced.load(Ordering::Acquire) {
                let ack = ack.into_inner();
                *node.verdict.lock() = Some(crate::SyncVerdict {
                    at: Instant::now(),
                    term: ack.term,
                    renewal: ack.lease_renewal,
                });
                node.eligible.store(ack.in_sync, Ordering::Release);
            }
        }
        tokio::select! {
            () = &mut progressed => {}
            () = tokio::time::sleep(HEARTBEAT) => {}
        }
    }
}

/// Stops the report loop when the session that started it ends.
struct Reporter(JoinHandle<()>);

impl Drop for Reporter {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(test)]
mod tests {
    use rations::db::Config;
    use rations::schema::Schema;

    use super::*;

    fn master_db(log_buffer_bytes: usize) -> Database {
        Database::new(Config {
            log_enabled: true,
            log_buffer_bytes,
            ..Config::default()
        })
    }

    #[test]
    fn plan_idles_streams_and_falls_back_to_a_full_sync() {
        let db = master_db(1 << 20);
        let items = db
            .create_collection("items", Schema::new().numeric("n"))
            .unwrap();
        items.insert("a", &[("n", b"1")]).unwrap();
        items.insert("b", &[("n", b"2")]).unwrap();
        assert_eq!(db.latest_lsn(), 3);

        // Nothing newer than the newest entry: idle.
        assert!(matches!(plan(&db, 4, false), Ok(Plan::Idle)));
        // Buffered entries are streamed from the wanted LSN on.
        match plan(&db, 2, false) {
            Ok(Plan::Entries(entries)) => {
                assert_eq!(entries.iter().map(|e| e.lsn).collect::<Vec<_>>(), [2, 3]);
            }
            _ => panic!("expected entries"),
        }
        // A replica ahead of this master, or one that asks for it, gets a full sync.
        for (next, force) in [(50, false), (4, true)] {
            assert!(matches!(plan(&db, next, force), Ok(Plan::Full)));
        }
    }

    #[tokio::test]
    async fn a_clock_is_told_only_after_the_entries_logged_before_it() {
        let node = Arc::new(Node::new(master_db(1 << 20), "master"));
        let mut clock = ClockReadings {
            read: Some((5, 42)),
            ..ClockReadings::default()
        };
        // `next` is the first entry that is still to be sent.
        for next in [1, 4, 5] {
            assert_eq!(clock.told_at(&node, next).await, None, "next {next}");
        }
        assert_eq!(clock.told_at(&node, 6).await, Some(42));
        assert_eq!(clock.told_at(&node, 6).await, None, "told twice");
    }

    #[test]
    fn snapshot_tail_stops_at_announced_end_and_reports_eviction() {
        let db = master_db(256);
        let items = db
            .create_collection("items", Schema::new().numeric("n"))
            .unwrap();
        items.insert("a", &[("n", b"1")]).unwrap();
        items.insert("b", &[("n", b"2")]).unwrap();
        let Plan::Entries(entries) = snapshot_tail(&db, 1, 3).unwrap() else {
            panic!("expected snapshot tail");
        };
        assert_eq!(entries.iter().map(|e| e.lsn).collect::<Vec<_>>(), [1, 2]);
        for i in 0..50 {
            items.insert(&format!("k{i}"), &[("n", b"1")]).unwrap();
        }
        assert!(
            matches!(snapshot_tail(&db, 2, 3), Err(status) if status.code() == tonic::Code::Unavailable)
        );
    }

    #[test]
    fn plan_does_a_full_sync_when_the_entries_rolled_over() {
        let db = master_db(200);
        let items = db
            .create_collection("items", Schema::new().numeric("n"))
            .unwrap();
        for i in 0..50 {
            items.insert(&format!("k{i}"), &[("n", b"1")]).unwrap();
        }
        assert!(db.log_from(1).is_none());
        assert!(matches!(plan(&db, 1, false), Ok(Plan::Full)));
    }

    /// Runs [`send_snapshot`] on a master of 200 records of 10 kB each, with `write` called on
    /// its collection after the first piece has arrived; gives what a replica gets.
    async fn snapshot_while(
        log_buffer_bytes: usize,
        write: impl FnOnce(&rations::collection::Collection),
    ) -> (Result<Option<Tail>, Status>, Vec<usize>) {
        let node = Arc::new(Node::new(master_db(log_buffer_bytes), "master"));
        let items = node.db.create_collection("items", Schema::new()).unwrap();
        for i in 0..200 {
            let value = format!("{i:010000}");
            items
                .insert(&format!("k{i}"), &[("v", value.as_bytes())])
                .unwrap();
        }
        let (channel, mut rx) = mpsc::channel(1);
        let tx = Tx {
            channel,
            term: 0,
            epoch: 1,
            slots: None,
            between_shards: false,
            router: None,
            clock_ms: NO_CLOCK_YET,
        };
        let sender = Arc::clone(&node);
        let sent = tokio::spawn(async move { send_snapshot(&sender, &tx).await });
        let mut write = Some(write);
        let mut sizes = Vec::new();
        while let Some(message) = rx.recv().await {
            if let Some(pb::replication_message::Message::SnapshotChunk(chunk)) =
                message.unwrap().message
            {
                sizes.push(chunk.data.len());
            }
            if let Some(write) = write.take() {
                write(&items);
            }
        }
        (sent.await.unwrap(), sizes)
    }

    #[tokio::test]
    async fn a_snapshot_is_sent_in_pieces_with_the_entries_logged_meanwhile() {
        let (tail, sizes) = snapshot_while(1 << 20, |items| {
            items.insert("late", &[("v", b"1".as_slice())]).unwrap();
        })
        .await;
        // The collection and 200 records came before.
        assert_eq!(
            tail.unwrap(),
            Some(Tail {
                from: 202,
                next_lsn: 203
            })
        );
        assert!(sizes.iter().sum::<usize>() > 2_000_000);
        let (last, full) = sizes.split_last().unwrap();
        assert!(full.iter().all(|&size| size == SNAPSHOT_CHUNK_BYTES));
        assert!((1..=SNAPSHOT_CHUNK_BYTES).contains(last));
    }

    #[tokio::test]
    async fn a_log_that_rolls_over_ends_the_snapshot() {
        let (tail, sizes) = snapshot_while(1000, |items| {
            for i in 0..100 {
                items
                    .insert(&format!("late{i}"), &[("v", b"1".as_slice())])
                    .unwrap();
            }
        })
        .await;
        assert_eq!(tail.unwrap_err().code(), tonic::Code::Unavailable);
        assert!(sizes.iter().sum::<usize>() < 2_000_000, "sent to the end");
    }

    /// While a full sync loads, no way of taking the lead is open, and none waits for the sync;
    /// one that fails leaves a node that holds nothing.
    #[test]
    fn a_node_that_loads_a_full_sync_does_not_lead() {
        use crate::election::Holder;
        let db = master_db(1 << 20);
        let mut node = Node::elected(db, "replica");
        node.recovered = true;
        let fill = || {
            node.db.create_collection("items", Schema::new()).unwrap();
            node.data_term.store(3, Ordering::Release);
            node.eligible.store(true, Ordering::Release);
        };
        fill();
        let promote = |eligible, replace| {
            let until = Instant::now() + Duration::from_secs(10);
            node.promote(
                &Holder::new("me", "me:1"),
                4,
                until,
                None,
                eligible,
                replace,
            )
        };
        let guard = node.apply_guard.lock();
        let replacing = Replacing::start(&node);
        assert!(node.db.list_collections().is_empty());
        // Half loaded.
        node.db.create_collection("items", Schema::new()).unwrap();
        assert!(!node.is_eligible() && !node.may_recover_locally());
        for (eligible, replace) in [(true, false), (false, true), (false, false)] {
            assert!(!promote(eligible, replace), "{eligible} {replace}");
        }
        drop(replacing);
        drop(guard);
        assert!(node.db.list_collections().is_empty());
        assert_eq!((node.db.latest_lsn(), node.applied_lsn()), (0, 0));
        assert!(!node.may_recover_locally() && !promote(true, false));

        let guard = node.apply_guard.lock();
        let replacing = Replacing::start(&node);
        fill();
        replacing.done(8, 3, 5);
        drop(guard);
        assert_eq!((node.db.latest_lsn(), node.applied_lsn()), (7, 7));
        assert!(promote(true, false));
    }

    /// A database that has applied the first entries of an alter, up to the drop; its log is that of
    /// the master, and the LSN before the drop is returned too.
    fn in_an_alter(log_buffer_bytes: usize) -> (Database, u64) {
        use rations::engine::{IndexDefinition, IndexField, Rations};
        let source = Rations::over(master_db(1 << 20));
        let index = IndexDefinition::new("i").field(IndexField::tag("a"));
        source.create_index(&index).unwrap();
        for i in 0..50 {
            source.hash_set(&format!("k{i}"), &[("a", b"1")]).unwrap();
        }
        let drop = source.db().latest_lsn() + 2;
        source.alter_index("i", &[IndexField::tag("b")]).unwrap();
        let db = master_db(log_buffer_bytes);
        for entry in source.db().log_from(1).unwrap().iter().take(drop as usize) {
            db.apply(entry).unwrap();
        }
        assert_eq!((db.latest_lsn(), db.snapshot_lsn()), (drop, drop - 1));
        (db, drop - 1)
    }

    /// A master of an older version takes over in the middle of an alter and goes on with the part it
    /// has. Its replica must not put the old index back later, without the writes since.
    #[test]
    fn an_alter_that_an_older_master_left_is_forgotten_once_caught_up() {
        let (db, _) = in_an_alter(1 << 20);
        let node = Node::elected(db, "replica");
        node.data_term.store(3, Ordering::Release);
        node.applied_lsn
            .store(node.db.latest_lsn(), Ordering::Release);
        // Under the master that alters it stays, however often the replica is told that it is current.
        adopt_history(&node, 3, 5);
        forget_ended_alters(&node);
        assert!(node.db.snapshot_lsn() < node.db.latest_lsn());
        // It goes on with the log of the next master: the end of the alter may be in there.
        adopt_history(&node, 4, 5);
        assert!(node.db.snapshot_lsn() < node.db.latest_lsn());
        forget_ended_alters(&node);
        assert_eq!(node.db.snapshot_lsn(), node.db.latest_lsn());
        assert!(!rations::registry::undo_unfinished_alters(&node.db));
    }

    /// The log no longer has the drop: a snapshot could not be completed, so nothing is sent and the
    /// replica keeps what it has.
    #[tokio::test]
    async fn no_full_sync_begins_in_an_alter_that_the_log_has_lost() {
        for (log_buffer_bytes, sent) in [(1 << 20, true), (1, false)] {
            let (db, _) = in_an_alter(log_buffer_bytes);
            let node = Arc::new(Node::new(db, "master"));
            let (channel, mut rx) = mpsc::channel(100);
            let tx = Tx {
                channel,
                term: 0,
                epoch: 1,
                slots: None,
                between_shards: true,
                router: None,
                clock_ms: NO_CLOCK_YET,
            };
            assert_eq!(send_snapshot(&node, &tx).await.is_ok(), sent);
            drop(tx);
            assert_eq!(rx.recv().await.is_some(), sent);
        }
    }

    #[test]
    fn the_wait_is_random_within_its_bounds() {
        for backoff in [BACKOFF_START, BACKOFF_MAX] {
            let waits: Vec<_> = (0..1000).map(|_| jittered(backoff)).collect();
            assert!(waits.iter().all(|w| (backoff / 2..=backoff).contains(w)));
            // They spread over the whole range.
            assert!(waits.iter().any(|&w| w < backoff.mul_f64(0.6)));
            assert!(waits.iter().any(|&w| w > backoff.mul_f64(0.9)));
        }
    }

    #[test]
    fn master_uri_adds_a_scheme_only_when_missing() {
        assert_eq!(master_uri("m:1"), "http://m:1");
        assert_eq!(master_uri("http://m:1"), "http://m:1");
    }
}

//! Shard locks and write sessions: who gets a shard first when reads and writes wait for it
//!.
//!
//! Each shard sits behind a task-fair `parking_lot` read/write lock and a **gate** in front of
//! it, where reads (gets, queries and counts) and writes take their turns in the order they
//! come:
//!
//! - A write takes a ticket at the shard's gate and holds it while it waits for and holds the
//!   lock. A read that comes while writes hold tickets waits at the gate until every write
//!   that had a ticket when it came has finished. So the writes that queue up while the reads
//!   in progress finish all go through together, before the reads that came after them, and
//!   a read never waits for a write that came after it.
//! - A [`write_session`] holds one ticket on every shard it touches, from its first touch to
//!   its end. At its first touch of a shard it waits until the reads that came before it have
//!   finished, also those still waiting at the gate for earlier writes: no read takes the
//!   shard between two of the session's reads and writes, so the session waits for the reads
//!   in progress once per shard, however many reads and writes it makes. (One exception: a
//!   read that came after the session but joined a snapshot, below, counts as one of those
//!   reads, so the session can stop waiting while an earlier read still runs; that read then
//!   holds up the session's next write of the shard, never its result.)
//! - While a snapshot holds the shard's read lock, reads skip the gate and join the snapshot's
//!   read (`read_recursive`), even if a write waits for the snapshot: otherwise every search,
//!   which reads all shards, would stall until the snapshot is done with this shard (T062).
//!   For the same reason, a write session that has to wait for a snapshot first gives back
//!   its tickets on the other shards, so their reads go on meanwhile; it takes a ticket on
//!   such a shard again at its next touch of it.
//! - A step of a shard's copy (`copy_read`) counts as such a snapshot. The last step turns into
//!   a write that no other write comes before.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::{
    Condvar, Mutex, RwLock, RwLockReadGuard, RwLockUpgradableReadGuard, RwLockWriteGuard,
};

use crate::shard::Shard;

/// The gates a write session holds a ticket on, each with that ticket.
type SessionGates = Vec<(Arc<Gate>, u32)>;

thread_local! {
    /// The gates the current thread's write session holds a ticket on, or `None` outside a
    /// session.
    static SESSION: RefCell<Option<SessionGates>> = const { RefCell::new(None) };
}

/// Runs `f` as one **write session** on the current thread and returns its result.
///
/// Every shard the session touches (to read or to write) counts it as one write from the
/// first touch until `f` returns. At the first touch the session waits until the reads of
/// that shard that came before it have finished; reads that come later wait until the session
/// ends, and the session's own reads and writes wait for neither. So a run of writes, each of
/// which reads the record first (as the server's commands do), waits for the queries
/// in progress on a shard once instead of once per read and once per write.
/// Each call inside `f` keeps its own atomicity: writes that other threads make outside a
/// session can still run between two of them, and so can reads of a shard while the session
/// waits for a snapshot of another shard (see the [module documentation](self)).
///
/// Write sessions run one at a time: a session that starts while another runs waits for it
/// to end. A session nested in another is part of it. Keep a session short: reads of the
/// shards it touched wait for all of it. `f` must not wait for another thread that reads a
/// collection the session touched or that starts a write session; a query run inside the
/// session reads its shards on this thread instead of in parallel for that reason.
///
/// ```
/// use rations::db::{Config, Database};
/// use rations::lock::write_session;
/// use rations::schema::Schema;
///
/// let db = Database::new(Config::default());
/// let items = db.create_collection("items", Schema::new().numeric("stock"))?;
/// items.insert("a", &[("stock", b"1")])?;
/// let stock = |items: &rations::collection::Collection| -> i64 {
///     items
///         .get("a")
///         .and_then(|fields| fields.into_iter().find(|(name, _)| &**name == "stock"))
///         .and_then(|(_, value)| String::from_utf8(value).ok()?.parse().ok())
///         .unwrap_or(0)
/// };
/// write_session(|| -> rations::Result<()> {
///     // Read, then write: queries that come meanwhile wait for the whole session.
///     let next = stock(&items) + 1;
///     items.set_fields("a", &[("stock", next.to_string().as_bytes())])
/// })?;
/// assert_eq!(stock(&items), 2);
/// # Ok::<(), rations::Error>(())
/// ```
pub fn write_session<T>(f: impl FnOnce() -> T) -> T {
    if in_session() {
        return f();
    }
    // One session at a time: a session waits for the reads that came before it, and those
    // may wait for another session that waits for reads waiting for this one.
    let _one = SESSIONS.lock();
    SESSION.with(|session| *session.borrow_mut() = Some(Vec::new()));
    // Ends the session even if `f` panics, so no read waits for it forever; before `_one`
    // lets the next session start.
    let _end = EndSession;
    f()
}

/// Held by the write session that runs: sessions run one at a time.
static SESSIONS: Mutex<()> = Mutex::new(());

/// Whether the current thread runs a write session.
pub(crate) fn in_session() -> bool {
    SESSION.with(|session| session.borrow().is_some())
}

/// Ends the current thread's write session when dropped: each gate it holds a ticket on sees
/// that write end.
struct EndSession;

impl Drop for EndSession {
    fn drop(&mut self) {
        let gates = SESSION.with(|session| session.borrow_mut().take());
        for (gate, ticket) in gates.into_iter().flatten() {
            gate.end_write(ticket);
        }
    }
}

/// Takes a ticket on `gate` for the current thread's session (once) and returns `true`, or
/// returns `false` outside a session. The first time, it waits until the reads that came
/// before it have finished.
fn join_session(gate: &Arc<Gate>) -> bool {
    let joined = SESSION.with(|session| {
        let mut session = session.borrow_mut();
        let gates = session.as_mut()?;
        if gates.iter().any(|(g, _)| Arc::ptr_eq(g, gate)) {
            return Some(None);
        }
        let (reads_before, ticket) = gate.start_write();
        gates.push((Arc::clone(gate), ticket));
        Some(Some(reads_before))
    });
    match joined {
        None => false,
        Some(first) => {
            // Outside the `SESSION` borrow: waiting must not hold it.
            if let Some(reads_before) = first {
                let drained = || reached(&gate.reads_done, reads_before);
                gate.wait_until(|| drained() || gate.snapshot_holds());
                if !drained() {
                    // A snapshot holds the shard, and the reads in progress may wait for it.
                    leave_other_gates(gate);
                    gate.wait_until(drained);
                }
            }
            true
        }
    }
}

/// Gives back the current thread's session tickets on every gate but `keep`, before the
/// session waits for a snapshot on `keep`'s shard: the reads of the other shards go on
/// meanwhile instead of waiting for the snapshot too (T062). The session takes a ticket on
/// such a shard again at its next touch, and waits once more for the reads in progress there.
fn leave_other_gates(keep: &Arc<Gate>) {
    let left = SESSION.with(|session| {
        let mut session = session.borrow_mut();
        let Some(gates) = session.as_mut() else {
            return Vec::new();
        };
        let (stay, left): (Vec<_>, Vec<_>) = gates
            .drain(..)
            .partition(|(gate, _)| Arc::ptr_eq(gate, keep));
        *gates = stay;
        left
    });
    for (gate, ticket) in left {
        gate.end_write(ticket);
    }
}

/// Whether `done` (a wrapping count) has reached `target`.
fn reached(done: &AtomicU32, target: u32) -> bool {
    // Wrapping: the counts in flight are far fewer than 2^31.
    (done.load(Ordering::SeqCst).wrapping_sub(target) as i32) >= 0
}

/// Low half of [`Gate::arrivals`]: the writes that started.
const WRITES: u64 = u32::MAX as u64;

/// One read in the high half of [`Gate::arrivals`].
const ONE_READ: u64 = 1 << 32;

/// How long a write session waits for a shard's write lock before it looks again whether a
/// snapshot holds the shard (one may take it just before the session starts to wait).
const SNAPSHOT_CHECK: Duration = Duration::from_millis(5);

/// The gate in front of a shard's lock (see the module documentation).
#[derive(Debug, Default)]
struct Gate {
    /// The reads (high half) and the writes (low half) that came, each a wrapping count. One
    /// word, so that of a read and a write that come at once exactly one sees the other. A
    /// write's ticket is the count of writes before it.
    arrivals: AtomicU64,
    /// Every write (and write session) whose ticket is below this one has ended: a wrapping
    /// count that moves only past writes that ended in ticket order.
    writes_through: AtomicU32,
    /// Which writes from `writes_through` on have ended already, in ticket order.
    ended: Mutex<VecDeque<bool>>,
    /// Counted reads that ended (gets, queries and counts outside a write session).
    reads_done: AtomicU32,
    /// Snapshot reads holding the shard's read lock now.
    snapshot_reads: AtomicUsize,
    /// Threads waiting on `wake`: reads at the gate and write sessions waiting for reads.
    waiting: AtomicUsize,
    mutex: Mutex<()>,
    wake: Condvar,
}

impl Gate {
    /// Counts a write that starts; returns how many reads had come before it, and its ticket.
    fn start_write(&self) -> (u32, u32) {
        let mut now = self.arrivals.load(Ordering::SeqCst);
        loop {
            let next = (now & !WRITES) | u64::from((now as u32).wrapping_add(1));
            match self
                .arrivals
                .compare_exchange_weak(now, next, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return ((now >> 32) as u32, now as u32),
                Err(seen) => now = seen,
            }
        }
    }

    /// Ends the write with `ticket`. The reads waiting for it go on once the writes before it
    /// have ended too.
    fn end_write(&self, ticket: u32) {
        let moved = {
            let mut ended = self.ended.lock();
            let through = self.writes_through.load(Ordering::SeqCst);
            let at = ticket.wrapping_sub(through) as usize;
            if ended.len() <= at {
                ended.resize(at + 1, false);
            }
            if let Some(slot) = ended.get_mut(at) {
                *slot = true;
            }
            let mut moved = 0u32;
            while ended.front() == Some(&true) {
                ended.pop_front();
                moved += 1;
            }
            if moved > 0 {
                // Only here, under `ended`: no other thread moves it meanwhile.
                self.writes_through
                    .store(through.wrapping_add(moved), Ordering::SeqCst);
            }
            moved > 0
        };
        if moved {
            self.wake_waiting();
        }
    }

    /// Counts a read that comes; returns how many writes had started before it.
    fn arrive_read(&self) -> u32 {
        // The high half wraps off the top of the word, never into the low half.
        (self.arrivals.fetch_add(ONE_READ, Ordering::SeqCst) & WRITES) as u32
    }

    fn end_read(&self) {
        self.reads_done.fetch_add(1, Ordering::SeqCst);
        self.wake_waiting();
    }

    fn wake_waiting(&self) {
        // A waiter counts itself in `waiting` before it checks its condition under `mutex`,
        // so either it sees this change or it is waiting when this takes `mutex` (all
        // `SeqCst`).
        if self.waiting.load(Ordering::SeqCst) > 0 {
            let _held = self.mutex.lock();
            self.wake.notify_all();
        }
    }

    fn snapshot_holds(&self) -> bool {
        self.snapshot_reads.load(Ordering::SeqCst) > 0
    }

    /// Waits until `ready` is true; it must turn true only with a change that wakes waiters
    /// (`end_write`, `end_read`, a snapshot that starts).
    fn wait_until(&self, ready: impl Fn() -> bool) {
        if ready() {
            return;
        }
        self.waiting.fetch_add(1, Ordering::SeqCst);
        let mut held = self.mutex.lock();
        while !ready() {
            self.wake.wait(&mut held);
        }
        drop(held);
        self.waiting.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A shard behind its lock and its gate.
#[derive(Debug)]
pub(crate) struct ShardLock {
    lock: RwLock<Shard>,
    gate: Arc<Gate>,
}

impl ShardLock {
    pub(crate) fn new(shard: Shard) -> Self {
        Self {
            lock: RwLock::new(shard),
            gate: Arc::new(Gate::default()),
        }
    }

    /// Write-locks the shard, with a ticket on the gate while it waits and holds the lock
    /// (inside a write session, the session's ticket instead).
    pub(crate) fn write(&self) -> ShardWrite<'_> {
        if join_session(&self.gate) {
            return ShardWrite {
                guard: self.session_write(),
                _counted: None,
            };
        }
        let (_, ticket) = self.gate.start_write();
        let counted = Counted {
            gate: &self.gate,
            ticket,
        };
        ShardWrite {
            guard: self.lock.write(),
            _counted: Some(counted),
        }
    }

    /// [`write`](Self::write) for who holds other shards, outside a write session: `None` if a
    /// snapshot holds the shard or takes it while this waits, as their reads would wait with it.
    pub(crate) fn write_unless_snapshot(&self) -> Option<ShardWrite<'_>> {
        let (_, ticket) = self.gate.start_write();
        let counted = Counted {
            gate: &self.gate,
            ticket,
        };
        while !self.gate.snapshot_holds() {
            if let Some(guard) = self.lock.try_write_for(SNAPSHOT_CHECK) {
                return Some(ShardWrite {
                    guard,
                    _counted: Some(counted),
                });
            }
        }
        None
    }

    /// Write-locks the shard for the current thread's write session. If a snapshot holds the
    /// shard, the session first gives back its tickets on the other shards (see
    /// [`leave_other_gates`]).
    fn session_write(&self) -> RwLockWriteGuard<'_, Shard> {
        loop {
            if self.gate.snapshot_holds() {
                leave_other_gates(&self.gate);
                return self.lock.write();
            }
            if let Some(guard) = self.lock.try_write_for(SNAPSHOT_CHECK) {
                return guard;
            }
        }
    }

    pub(crate) fn read_until(
        &self,
        deadline: crate::deadline::Deadline,
    ) -> crate::Result<RwLockReadGuard<'_, Shard>> {
        deadline.read(&self.lock)
    }

    /// Read-locks the shard fairly, without the gate: for the reads on write paths (bulk
    /// loads, the expiry thread), which never overtake a waiting write.
    pub(crate) fn read(&self) -> RwLockReadGuard<'_, Shard> {
        self.lock.read()
    }

    /// Read-locks the shard for a get, a query or a count: after the writes that started
    /// before it, unless a snapshot holds the shard (see the module documentation). Inside a
    /// write session the session takes its ticket on the shard and reads at once.
    ///
    /// A read that checks just as a snapshot takes the shard can still wait behind a write
    /// that waits for the snapshot, once.
    pub(crate) fn query_read(&self) -> QueryRead<'_> {
        if join_session(&self.gate) || self.gate.snapshot_holds() {
            // Never behind a waiting write, which may wait for a snapshot: a session would
            // hold back the reads of the other shards it touched meanwhile. Its own reads are
            // few next to the writes it holds back.
            return QueryRead {
                guard: self.lock.read_recursive(),
                _counted: None,
            };
        }
        let writes_before = self.gate.arrive_read();
        // Counted from here: a write session that comes now waits for this read.
        let counted = CountedRead(&self.gate);
        self.gate.wait_until(|| {
            reached(&self.gate.writes_through, writes_before) || self.gate.snapshot_holds()
        });
        let guard = if self.gate.snapshot_holds() {
            self.lock.read_recursive()
        } else {
            self.lock.read()
        };
        QueryRead {
            guard,
            _counted: Some(counted),
        }
    }

    /// Takes the same read ticket as an unlimited query and releases it on timeout.
    pub(crate) fn query_read_until(
        &self,
        deadline: crate::deadline::Deadline,
    ) -> crate::Result<QueryRead<'_>> {
        if !deadline.limited() {
            return Ok(self.query_read());
        }
        deadline.check()?;
        if join_session(&self.gate) || self.gate.snapshot_holds() {
            return Ok(QueryRead {
                guard: deadline.lock_read(&self.lock, true)?,
                _counted: None,
            });
        }
        let writes_before = self.gate.arrive_read();
        let counted = CountedRead(&self.gate);
        let ready =
            || reached(&self.gate.writes_through, writes_before) || self.gate.snapshot_holds();
        if !ready() {
            self.gate.waiting.fetch_add(1, Ordering::SeqCst);
            let waited: crate::Result<()> = (|| {
                let mut held = deadline.lock(&self.gate.mutex)?;
                while !ready() {
                    let Some(left) = deadline.remaining()? else {
                        break;
                    };
                    self.gate.wake.wait_for(&mut held, left);
                }
                Ok(())
            })();
            self.gate.waiting.fetch_sub(1, Ordering::SeqCst);
            waited?;
        }
        Ok(QueryRead {
            guard: deadline.lock_read(&self.lock, self.gate.snapshot_holds())?,
            _counted: Some(counted),
        })
    }

    /// Read-locks the shard for a snapshot. The read is fair, so it never overtakes
    /// a waiting write; it counts itself only once it holds the lock, so reads join it only
    /// then (and reads waiting at the gate are woken to join it).
    pub(crate) fn snapshot_read(&self) -> SnapshotRead<'_> {
        let guard = self.lock.read();
        self.gate.snapshot_reads.fetch_add(1, Ordering::SeqCst);
        self.gate.wake_waiting();
        SnapshotRead {
            _count: SnapshotCount(&self.gate),
            guard,
        }
    }

    /// Read-locks the shard for a step of its copy: reads go on as beside a snapshot, writes wait.
    /// The current thread must have [write-locked](Self::write) the shard before in the write
    /// session that it runs, if any.
    pub(crate) fn copy_read(&self) -> CopyRead<'_> {
        let guard = self.lock.upgradable_read();
        self.gate.snapshot_reads.fetch_add(1, Ordering::SeqCst);
        self.gate.wake_waiting();
        CopyRead {
            count: SnapshotCount(&self.gate),
            guard,
        }
    }

    /// The lock itself (tests only).
    #[cfg(test)]
    pub(crate) fn raw(&self) -> &RwLock<Shard> {
        &self.lock
    }

    /// Snapshot reads holding the shard now (tests only).
    #[cfg(test)]
    pub(crate) fn snapshot_reads(&self) -> usize {
        self.gate.snapshot_reads.load(Ordering::SeqCst)
    }

    /// Counted reads and writes that came to the shard so far (tests only).
    #[cfg(test)]
    pub(crate) fn arrivals(&self) -> (u32, u32) {
        let arrivals = self.gate.arrivals.load(Ordering::SeqCst);
        ((arrivals >> 32) as u32, arrivals as u32)
    }

    /// The writes that ended in ticket order so far (tests only).
    #[cfg(test)]
    pub(crate) fn writes_through(&self) -> u32 {
        self.gate.writes_through.load(Ordering::SeqCst)
    }
}

/// A read lock on a shard for a get, a query or a count, counted on its gate until dropped
/// (outside a write session).
pub(crate) struct QueryRead<'a> {
    // Fields drop in order: the lock is let go before the count ends, so a write session
    // that waits for this read finds the lock free.
    guard: RwLockReadGuard<'a, Shard>,
    _counted: Option<CountedRead<'a>>,
}

impl Deref for QueryRead<'_> {
    type Target = Shard;

    fn deref(&self) -> &Shard {
        &self.guard
    }
}

/// One read counted on a gate; dropping it ends the read there.
struct CountedRead<'a>(&'a Gate);

impl Drop for CountedRead<'_> {
    fn drop(&mut self) {
        self.0.end_read();
    }
}

/// A write lock on a shard, with its ticket on the gate until dropped.
pub(crate) struct ShardWrite<'a> {
    // Fields drop in order: the lock is let go before the ticket, so the reads that the end
    // of the write wakes do not wait for it.
    guard: RwLockWriteGuard<'a, Shard>,
    /// `None` inside a write session, which holds its own ticket.
    _counted: Option<Counted<'a>>,
}

impl Deref for ShardWrite<'_> {
    type Target = Shard;

    fn deref(&self) -> &Shard {
        &self.guard
    }
}

impl DerefMut for ShardWrite<'_> {
    fn deref_mut(&mut self) -> &mut Shard {
        &mut self.guard
    }
}

/// One write's ticket on a gate; dropping it ends the write there.
struct Counted<'a> {
    gate: &'a Gate,
    ticket: u32,
}

impl Drop for Counted<'_> {
    fn drop(&mut self) {
        self.gate.end_write(self.ticket);
    }
}

/// A snapshot's read lock on a shard, counted on its gate while held.
pub(crate) struct SnapshotRead<'a> {
    // Fields drop in order: the count ends before the lock is let go, so it never covers a
    // lock already let go.
    _count: SnapshotCount<'a>,
    guard: RwLockReadGuard<'a, Shard>,
}

impl Deref for SnapshotRead<'_> {
    type Target = Shard;

    fn deref(&self) -> &Shard {
        &self.guard
    }
}

/// The read lock of a shard's copy, counted on its gate as a snapshot while held.
pub(crate) struct CopyRead<'a> {
    // Fields drop in order, as in `SnapshotRead`.
    count: SnapshotCount<'a>,
    guard: RwLockUpgradableReadGuard<'a, Shard>,
}

impl<'a> CopyRead<'a> {
    /// Lets the lock go to the thread that has waited for it the longest: the next step, which
    /// follows at once, does not overtake the writes that wait.
    pub(crate) fn release(self) {
        let CopyRead { count, guard } = self;
        drop(count);
        RwLockUpgradableReadGuard::unlock_fair(guard);
    }

    /// Turns the lock into a write lock once the reads in progress have finished, before any other
    /// write. Reads that come meanwhile wait at the gate, as for every write.
    pub(crate) fn into_write(self) -> ShardWrite<'a> {
        let CopyRead { count, guard } = self;
        // A write session has its ticket already.
        let counted = (!in_session()).then(|| Counted {
            gate: count.0,
            ticket: count.0.start_write().1,
        });
        drop(count);
        ShardWrite {
            guard: RwLockUpgradableReadGuard::upgrade(guard),
            _counted: counted,
        }
    }
}

impl Deref for CopyRead<'_> {
    type Target = Shard;

    fn deref(&self) -> &Shard {
        &self.guard
    }
}

/// One snapshot read counted on a gate.
struct SnapshotCount<'a>(&'a Gate);

impl Drop for SnapshotCount<'_> {
    fn drop(&mut self) {
        self.0.snapshot_reads.fetch_sub(1, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{FieldNames, Schema};
    use std::sync::mpsc;
    use std::time::Instant;

    /// While a shard is copied reads go on, also when a write waits; the copy takes the shard's
    /// place before that write.
    #[test]
    fn a_copy_holds_up_writes_but_not_reads_and_ends_before_them() {
        let names = Arc::new(FieldNames::new());
        let schema = Schema::new().resolve(&names).expect("schema");
        let lock = ShardLock::new(Shard::new(schema, names));
        let (sent, order) = mpsc::channel();
        std::thread::scope(|scope| {
            let copy = lock.copy_read();
            let writer = sent.clone();
            let lock = &lock;
            scope.spawn(move || {
                let _shard = lock.write();
                writer.send("write").expect("send");
            });
            let end = Instant::now() + Duration::from_secs(10);
            while lock.arrivals().1 == 0 {
                assert!(Instant::now() < end, "the write did not come");
                std::thread::yield_now();
            }
            std::thread::sleep(Duration::from_millis(20));
            let reader = sent.clone();
            scope.spawn(move || {
                drop(lock.query_read());
                reader.send("read").expect("send");
            });
            let first = order.recv_timeout(Duration::from_secs(10));
            assert_eq!(first, Ok("read"));
            let write = copy.into_write();
            assert_eq!(lock.snapshot_reads(), 0);
            sent.send("copy").expect("send");
            drop(write);
        });
        assert_eq!(order.recv(), Ok("copy"));
        assert_eq!(order.recv(), Ok("write"));
        assert_eq!(lock.writes_through(), 2);
        lock.copy_read().release();
        assert_eq!(lock.snapshot_reads(), 0);
        drop(lock.write());
    }
}

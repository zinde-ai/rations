//! Write acknowledgements: the `acks` levels, the master's view of
//! which replicas are in sync, and the wait an `ALL` write does.
//!
//! Replicas report the LSN they have applied (`Replication.ReportApplied`); the
//! master compares it with how far its own log had come over time. A replica is **in
//! sync** while it has applied everything up to at most `replica_lag_max` behind the
//! master, has reported within that time too (so a replica that went silent drops
//! out even while the master is idle), and has every entry that was acknowledged with
//! `ALL`. An `ALL` write also waits for a replica that lacks only the last of these, so
//! that it catches up. Once the master's write window has ended, no
//! replica drops out for an `ALL` write any more: a silent one may lead by then.
//!
//! A master with a lease counts a `replica_lag_max` below the lease duration as that
//! duration, so that it can name a renewal to a replica for the whole lease.

use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::sync::Notify;
use tonic::metadata::MetadataMap;
use tonic::Status;

use crate::pb;
use crate::snapshots::SnapshotNote;
use crate::{MemoryUsage, Node};

/// How many replicas must confirm a write before the call returns.
#[derive(Clone, Copy, Debug, Eq, PartialEq, clap::ValueEnum)]
pub enum AckLevel {
    /// Return once the master has received the request, before it is applied. Errors
    /// are not reported.
    None,
    /// Return once the master has applied the write. Errors are reported.
    Leader,
    /// Return once the master and every in-sync replica have applied the write.
    All,
}

/// The write acknowledgement settings of a node.
#[derive(Clone, Debug)]
pub struct AckConfig {
    /// The acks of a request that does not name any (default [`AckLevel::Leader`]).
    pub default_acks: AckLevel,
    /// The fewest in-sync replicas (not counting the master) an `ALL` write needs
    /// (default 1). With fewer, the write fails without being applied.
    pub min_insync_replicas: usize,
    /// How far behind the master a replica may be and still count as in sync
    /// (default 10 s). Replicas report at least every 100 ms, so keep this well above that.
    /// A master with a lease counts a value below the lease duration as that duration.
    pub replica_lag_max: Duration,
    /// The longest an `ALL` write waits for its acks (default 30 s). A shorter deadline
    /// sent by the client (the `grpc-timeout` header) wins.
    pub ack_timeout: Duration,
}

impl Default for AckConfig {
    fn default() -> Self {
        Self {
            default_acks: AckLevel::Leader,
            min_insync_replicas: 1,
            replica_lag_max: Duration::from_secs(10),
            ack_timeout: Duration::from_secs(30),
        }
    }
}

impl AckConfig {
    /// The level a request's `acks` field asks for; the server default if unspecified.
    pub(crate) fn resolve(&self, acks: i32) -> Result<AckLevel, Status> {
        match pb::Acks::try_from(acks) {
            Ok(pb::Acks::Unspecified) => Ok(self.default_acks),
            Ok(pb::Acks::None) => Ok(AckLevel::None),
            Ok(pb::Acks::Leader) => Ok(AckLevel::Leader),
            Ok(pb::Acks::All) => Ok(AckLevel::All),
            Err(_) => Err(Status::invalid_argument(format!(
                "unknown acks value {acks}"
            ))),
        }
    }

    /// The deadline the client sent (the `grpc-timeout` header), if any, counted from
    /// now. It is met slightly early (a tenth, at most [`CLIENT_DEADLINE_MARGIN`]):
    /// tonic cancels a call itself when the `grpc-timeout` runs out, with `CANCELLED`,
    /// and this status has to arrive first for the caller to get `DEADLINE_EXCEEDED`.
    pub(crate) fn client_deadline(&self, metadata: &MetadataMap) -> Option<Instant> {
        let client = client_timeout(metadata)?.min(MAX_TIMEOUT);
        let margin = (client / 10).min(CLIENT_DEADLINE_MARGIN);
        Some(Instant::now() + client.saturating_sub(margin))
    }

    /// When a write that starts now must have its acks by: the server's `ack_timeout`
    /// from now, or the client's deadline if that comes first.
    pub(crate) fn deadline(&self, client_deadline: Option<Instant>) -> Instant {
        let own = Instant::now() + self.ack_timeout.min(MAX_TIMEOUT);
        client_deadline.map_or(own, |client| client.min(own))
    }
}

/// Timeouts are capped here (ten years), so adding one to an `Instant` cannot overflow.
const MAX_TIMEOUT: Duration = Duration::from_secs(10 * 365 * 24 * 3600);

/// The most a client's deadline is shortened by, see [`AckConfig::deadline`].
const CLIENT_DEADLINE_MARGIN: Duration = Duration::from_millis(20);

/// Reads the `grpc-timeout` header (digits and one unit letter: `H M S m u n`).
fn client_timeout(metadata: &MetadataMap) -> Option<Duration> {
    let value = metadata.get("grpc-timeout")?.to_str().ok()?;
    let unit = value.chars().last()?;
    let digits = value.get(..value.len() - unit.len_utf8())?;
    let n: u64 = digits.parse().ok()?;
    Some(match unit {
        'H' => Duration::from_secs(n.saturating_mul(3600)),
        'M' => Duration::from_secs(n.saturating_mul(60)),
        'S' => Duration::from_secs(n),
        'm' => Duration::from_millis(n),
        'u' => Duration::from_micros(n),
        'n' => Duration::from_nanos(n),
        _ => return None,
    })
}

/// How often the master re-checks the in-sync set while an `ALL` write waits (replicas
/// can drop out as time passes without any message arriving).
const WAIT_TICK: Duration = Duration::from_millis(10);
/// A replica that has not reported for this long is forgotten (no longer listed in
/// `ClusterStatus`). Until then it shows as out of sync.
const FORGET_AFTER: Duration = Duration::from_secs(3600);
/// Master LSN samples closer together than this share one sample.
const SAMPLE_RESOLUTION: Duration = Duration::from_millis(1);

/// What the master knows about the replicas that report to it.
#[derive(Debug)]
pub(crate) struct Tracker {
    inner: Mutex<Inner>,
    /// Woken whenever a replica reports.
    reported: Notify,
}

#[derive(Debug)]
struct Inner {
    /// By node name and the replica process's random id.
    replicas: BTreeMap<(String, u64), Entry>,
    /// `(time, lsn)`: the master's newest LSN was at least `lsn` at `time`. Both only
    /// grow. Lets the master tell for how long a replica has been missing entries.
    history: VecDeque<(Instant, u64)>,
    /// The newest LSN that an `ALL` write was acknowledged for. On a new master everything it
    /// holds: it does not know which of that was acknowledged.
    acked: u64,
}

#[derive(Debug)]
struct Entry {
    applied: u64,
    memory: MemoryUsage,
    snapshot: SnapshotNote,
    reported_at: Instant,
    /// The number of the report ([`pb::AppliedReport::number`]).
    number: u64,
    /// The renewal that the answer to the report named; `None` if it named none.
    named: Option<String>,
}

/// One replica as the master sees it now.
#[derive(Clone, Debug)]
pub(crate) struct ReplicaView {
    pub(crate) node: String,
    pub(crate) applied: u64,
    pub(crate) lag: Duration,
    pub(crate) in_sync: bool,
    pub(crate) memory: MemoryUsage,
    pub(crate) snapshot: SnapshotNote,
}

/// How a write's wait stands.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SyncState {
    /// Replicas in sync now.
    pub(crate) in_sync: usize,
    /// Replicas that the write waits for: those in sync, and those that are catching up with what
    /// was acknowledged without them.
    pub(crate) awaited: usize,
    /// Of the awaited ones, how many have not applied the write yet.
    pub(crate) behind: usize,
}

impl Inner {
    fn observe(&mut self, latest: u64, now: Instant, retention: Duration) {
        match self.history.back_mut() {
            Some(last) if latest <= last.1 => {}
            Some(last) if now.saturating_duration_since(last.0) < SAMPLE_RESOLUTION => {
                last.1 = latest;
            }
            _ => self.history.push_back((now, latest)),
        }
        // Samples older than the retention only matter through the newest of them.
        while self.history.len() > 1 && now.saturating_duration_since(self.history[1].0) > retention
        {
            self.history.pop_front();
        }
    }

    /// Since when the master has had entries beyond `applied`; `None` if it has none, or has not
    /// noted them yet.
    fn missing_since(&self, applied: u64, latest: u64) -> Option<Instant> {
        if applied >= latest {
            return None;
        }
        let first_missing = self.history.partition_point(|&(_, lsn)| lsn <= applied);
        self.history.get(first_missing).map(|&(at, _)| at)
    }

    /// For how long the master has had entries beyond `applied`.
    fn lag(&self, applied: u64, latest: u64, now: Instant) -> Duration {
        self.missing_since(applied, latest)
            .map_or(Duration::ZERO, |at| now.saturating_duration_since(at))
    }

    /// Whether the replica stays in sync until `until` even if it never reports again. The caller
    /// has checked that it is in sync.
    ///
    /// A replica drops out `lag_max` after its last report, or after its first missing entry if
    /// that comes first. Only what it misses now needs a look: an entry that is written, or
    /// noted, after this has a time in `history` that is later than the report, or up to
    /// [`SAMPLE_RESOLUTION`] earlier if it shares a sample. The report is held against
    /// `until` plus that, so such an entry cannot drop the replica before `until` either.
    fn stays_in_sync(&self, entry: &Entry, latest: u64, lag_max: Duration, until: Instant) -> bool {
        let reaches =
            |from: Instant| (until + SAMPLE_RESOLUTION).saturating_duration_since(from) <= lag_max;
        entry.applied >= self.acked
            && reaches(entry.reported_at)
            && self
                .missing_since(entry.applied, latest)
                .is_none_or(reaches)
    }

    /// How many replicas are in sync at `now`, and how many of those have not reached `target`.
    fn state(&self, target: u64, latest: u64, now: Instant, lag_max: Duration) -> SyncState {
        let mut state = SyncState {
            in_sync: 0,
            awaited: 0,
            behind: 0,
        };
        for entry in self.replicas.values() {
            if self.keeps_up(entry, latest, now, lag_max) {
                state.awaited += 1;
                state.in_sync += usize::from(entry.applied >= self.acked);
                state.behind += usize::from(entry.applied < target);
            }
        }
        state
    }

    /// In sync: it keeps up and has every entry that was acknowledged. One that was silent, or has
    /// just joined, may keep up and still lack some of them.
    fn in_sync(&self, entry: &Entry, latest: u64, now: Instant, lag_max: Duration) -> bool {
        entry.applied >= self.acked && self.keeps_up(entry, latest, now, lag_max)
    }

    /// Whether the replica is less than `lag_max` behind and has reported within that time.
    fn keeps_up(&self, entry: &Entry, latest: u64, now: Instant, lag_max: Duration) -> bool {
        self.lag(entry.applied, latest, now) <= lag_max
            && now.saturating_duration_since(entry.reported_at) <= lag_max
    }
}

impl Tracker {
    pub(crate) fn new(latest: u64) -> Self {
        let mut history = VecDeque::new();
        history.push_back((Instant::now(), latest));
        Self {
            inner: Mutex::new(Inner {
                replicas: BTreeMap::new(),
                history,
                acked: 0,
            }),
            reported: Notify::new(),
        }
    }

    /// Forgets every replica and the lag history: this node has just become the master of
    /// a new term, and its replicas report to it afresh.
    pub(crate) fn reset(&self, latest: u64) {
        let mut inner = self.inner.lock();
        inner.replicas.clear();
        inner.history.clear();
        inner.history.push_back((Instant::now(), latest));
        inner.acked = latest;
    }

    /// Whether the replica `node` (process `instance`) is in sync now, and whether it stays so
    /// until the end of the write window, `until`, also if it never reports again: then no
    /// `ALL` write is acknowledged without it before that.
    pub(crate) fn verdict(
        &self,
        node: &str,
        instance: u64,
        latest: u64,
        lag_max: Duration,
        until: Option<Instant>,
    ) -> (bool, bool) {
        let now = Instant::now();
        let inner = self.inner.lock();
        let Some(entry) = inner.replicas.get(&(node.to_owned(), instance)) else {
            return (false, false);
        };
        let in_sync = inner.in_sync(entry, latest, now, lag_max);
        let stays = in_sync
            && until.is_some_and(|until| inner.stays_in_sync(entry, latest, lag_max, until));
        (in_sync, stays)
    }

    /// Notes what the answer to the last report of the replica named.
    pub(crate) fn name_renewal(&self, node: &str, instance: u64, renewal: Option<&str>) {
        let mut inner = self.inner.lock();
        if let Some(entry) = inner.replicas.get_mut(&(node.to_owned(), instance)) {
            entry.named = renewal.map(str::to_owned);
        }
    }

    /// Whether every replica that is in sync was told that it stays so for the window of `renewal`.
    pub(crate) fn all_named(&self, latest: u64, lag_max: Duration, renewal: &str) -> bool {
        let now = Instant::now();
        let inner = self.inner.lock();
        inner.replicas.values().all(|entry| {
            !inner.in_sync(entry, latest, now, lag_max) || entry.named.as_deref() == Some(renewal)
        })
    }

    /// Whether an `ALL` write up to `target` may be acknowledged: at least `needed` replicas
    /// are in sync, and all of those, and those catching up, have it. If not, how it stands. Who is in sync is judged now,
    /// but not later than `until`, the end of the write window: no replica drops out by time
    /// that passes after it.
    pub(crate) fn acknowledge(
        &self,
        target: u64,
        needed: usize,
        latest: u64,
        lag_max: Duration,
        until: Option<Instant>,
    ) -> Result<(), SyncState> {
        let now = Instant::now();
        let now = until.map_or(now, |until| until.min(now));
        let mut inner = self.inner.lock();
        let state = inner.state(target, latest, now, lag_max);
        if state.behind > 0 || state.in_sync < needed {
            return Err(state);
        }
        inner.acked = inner.acked.max(target);
        Ok(())
    }

    /// Notes the master's newest LSN.
    pub(crate) fn observe(&self, latest: u64, lag_max: Duration) {
        let retention = lag_max
            .saturating_mul(2)
            .saturating_add(Duration::from_secs(1));
        self.inner.lock().observe(latest, Instant::now(), retention);
    }

    /// [`record`](Self::record) for a replica without local snapshots.
    #[cfg(test)]
    pub(crate) fn report(&self, node: &str, instance: u64, applied: u64, memory: MemoryUsage) {
        self.record(node, instance, 0, applied, memory, SnapshotNote::default());
    }

    /// Records that `node` has applied everything up to `applied`, uses `memory` and wrote its last
    /// local snapshot as `snapshot` says. `false`, and nothing changes, if a report with a later
    /// `number` has arrived already; 0 is a replica that does not number its reports.
    pub(crate) fn record(
        &self,
        node: &str,
        instance: u64,
        number: u64,
        applied: u64,
        memory: MemoryUsage,
        snapshot: SnapshotNote,
    ) -> bool {
        let now = Instant::now();
        let entry = Entry {
            applied,
            memory,
            snapshot,
            reported_at: now,
            number,
            named: None,
        };
        let mut inner = self.inner.lock();
        let key = (node.to_owned(), instance);
        if number != 0 && inner.replicas.get(&key).is_some_and(|e| e.number >= number) {
            return false;
        }
        inner.replicas.insert(key, entry);
        // A replica gone for good (replaced, renamed) must not be listed forever.
        inner
            .replicas
            .retain(|_, e| now.saturating_duration_since(e.reported_at) <= FORGET_AFTER);
        drop(inner);
        self.reported.notify_waiters();
        true
    }

    /// Every replica that ever reported, with its lag and whether it is in sync.
    pub(crate) fn view(&self, latest: u64, lag_max: Duration) -> Vec<ReplicaView> {
        let now = Instant::now();
        let inner = self.inner.lock();
        inner
            .replicas
            .iter()
            .map(|((node, _), entry)| ReplicaView {
                node: node.clone(),
                applied: entry.applied,
                lag: inner.lag(entry.applied, latest, now),
                in_sync: inner.in_sync(entry, latest, now, lag_max),
                memory: entry.memory,
                snapshot: entry.snapshot.clone(),
            })
            .collect()
    }

    /// How many replicas are in sync, and how many of those have not reached `target`.
    pub(crate) fn state(&self, target: u64, latest: u64, lag_max: Duration) -> SyncState {
        let now = Instant::now();
        self.inner.lock().state(target, latest, now, lag_max)
    }
}

impl Node {
    /// Tells replicas' feeders and the lag clock that the log may have grown. Called
    /// after every write.
    pub(crate) fn after_write(&self) {
        self.tracker.observe(self.db.latest_lsn(), self.lag_max());
        self.log_notify.notify_waiters();
    }

    /// Fails an `ALL` write with `NOT_ENOUGH_REPLICAS` before it is applied if fewer
    /// than `min_insync_replicas` replicas are in sync.
    pub(crate) fn check_min_insync(&self) -> Result<(), Status> {
        let latest = self.db.latest_lsn();
        self.tracker.observe(latest, self.lag_max());
        let state = self.tracker.state(latest, latest, self.lag_max());
        if state.in_sync < self.acks.min_insync_replicas {
            return Err(Status::unavailable(format!(
                "NOT_ENOUGH_REPLICAS: {} replica(s) in sync, {} required; the write was not applied",
                state.in_sync, self.acks.min_insync_replicas
            )));
        }
        Ok(())
    }

    /// Waits until the log entry `target` (and everything before it) is applied on every
    /// in-sync replica, and at least `min_insync_replicas` are in sync. Replicas that
    /// fall out of sync meanwhile are no longer waited for. Fails with
    /// `DEADLINE_EXCEEDED` at `deadline`; the write is applied on the master by then.
    ///
    /// Once the master's write window has ended, no replica falls out of sync by silence any more:
    /// one that is silent may be the next master, which holds only what it had. A write that all
    /// replicas in sync have is still acknowledged then (the last writes before a clean
    /// shutdown). A node that no longer leads in the term it began in fails with
    /// `DEADLINE_EXCEEDED` at once.
    pub(crate) async fn wait_for_acks(&self, target: u64, deadline: Instant) -> Result<(), Status> {
        self.wait_for_replicas(target, self.acks.min_insync_replicas, deadline)
            .await
    }

    /// As [`wait_for_acks`](Self::wait_for_acks), with at least `needed` replicas in sync.
    pub(crate) async fn wait_for_replicas(
        &self,
        target: u64,
        needed: usize,
        deadline: Instant,
    ) -> Result<(), Status> {
        let lag_max = self.lag_max();
        let term = self.term();
        let mut state;
        loop {
            // Register for the next report before looking, so none is missed.
            let reported = self.tracker.reported.notified();
            tokio::pin!(reported);
            reported.as_mut().enable();
            let latest = self.db.latest_lsn();
            self.tracker.observe(latest, lag_max);
            {
                // Held while the replicas are judged, so the window neither moves nor ends
                // meanwhile. It is read each time: every renewal moves its end.
                let cluster = self.cluster.read();
                if !cluster.master || cluster.term != term {
                    return Err(Status::deadline_exceeded(
                        "DEADLINE_EXCEEDED: this node stopped being the master before every in-sync replica had applied the write; it may still have been applied",
                    ));
                }
                let until = cluster.valid_until;
                match self
                    .tracker
                    .acknowledge(target, needed, latest, lag_max, until)
                {
                    Ok(()) => return Ok(()),
                    Err(now) => state = now,
                }
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            let _ = tokio::time::timeout(left.min(WAIT_TICK), reported).await;
        }
        Err(Status::deadline_exceeded(format!(
            "DEADLINE_EXCEEDED: {} of {} in-sync replica(s) had not applied the write ({} required in sync); it may still have been applied",
            state.behind, state.awaited, needed
        )))
    }

    /// The replicas for `ClusterStatus`.
    pub(crate) fn replica_status(&self) -> Vec<pb::ReplicaStatus> {
        self.tracker
            .view(self.db.latest_lsn(), self.lag_max())
            .into_iter()
            .map(|replica| pb::ReplicaStatus {
                node: replica.node,
                lsn: replica.applied,
                lag_ms: u64::try_from(replica.lag.as_millis()).unwrap_or(u64::MAX),
                in_sync: replica.in_sync,
                memory_used_bytes: replica.memory.live_bytes,
                memory_process_bytes: replica.memory.process_bytes,
                memory_limit_bytes: replica.memory.limit_bytes,
                last_snapshot_unix_ms: replica.snapshot.unix_ms,
                last_snapshot_error: replica.snapshot.error,
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(base: Instant, ms: u64) -> Instant {
        base + Duration::from_millis(ms)
    }

    fn empty_inner() -> Inner {
        Inner {
            replicas: BTreeMap::new(),
            history: VecDeque::new(),
            acked: 0,
        }
    }

    #[test]
    fn resolve_uses_the_default_for_unspecified() {
        let config = AckConfig {
            default_acks: AckLevel::All,
            ..AckConfig::default()
        };
        assert_eq!(config.resolve(0).unwrap(), AckLevel::All);
        assert_eq!(
            config.resolve(pb::Acks::None as i32).unwrap(),
            AckLevel::None
        );
        assert_eq!(
            config.resolve(pb::Acks::Leader as i32).unwrap(),
            AckLevel::Leader
        );
        assert_eq!(config.resolve(3).unwrap(), AckLevel::All);
        assert_eq!(
            config.resolve(99).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(AckConfig::default().default_acks, AckLevel::Leader);
    }

    #[test]
    fn client_timeout_parses_units() {
        let parse = |value: &str| {
            let mut metadata = MetadataMap::new();
            metadata.insert("grpc-timeout", value.parse().unwrap());
            client_timeout(&metadata)
        };
        assert_eq!(parse("5S"), Some(Duration::from_secs(5)));
        assert_eq!(parse("250m"), Some(Duration::from_millis(250)));
        assert_eq!(parse("2M"), Some(Duration::from_secs(120)));
        assert_eq!(parse("7u"), Some(Duration::from_micros(7)));
        assert_eq!(parse("1x"), None);
        assert_eq!(parse("S"), None);
        assert_eq!(client_timeout(&MetadataMap::new()), None);
    }

    #[test]
    fn deadline_is_the_shorter_of_server_and_client() {
        let config = AckConfig {
            ack_timeout: Duration::from_secs(30),
            ..AckConfig::default()
        };
        let mut metadata = MetadataMap::new();
        assert_eq!(config.client_deadline(&metadata), None);
        let none = config.deadline(None);
        metadata.insert("grpc-timeout", "100m".parse().unwrap());
        let short = config.deadline(config.client_deadline(&metadata));
        assert!(short < none);
        metadata.insert("grpc-timeout", "99H".parse().unwrap());
        let long = config.deadline(config.client_deadline(&metadata));
        assert!(long <= Instant::now() + Duration::from_secs(30));
        // An absurd server timeout does not overflow `Instant`.
        let forever = AckConfig {
            ack_timeout: Duration::MAX,
            ..AckConfig::default()
        };
        assert!(forever.deadline(None) > Instant::now() + Duration::from_secs(3600));
    }

    #[test]
    fn lag_is_the_time_since_the_first_missing_entry() {
        let base = Instant::now();
        let mut inner = empty_inner();
        let retention = Duration::from_secs(60);
        inner.observe(0, base, retention);
        inner.observe(5, at(base, 100), retention);
        inner.observe(9, at(base, 300), retention);
        let now = at(base, 1000);
        // Has everything.
        assert_eq!(inner.lag(9, 9, now), Duration::ZERO);
        // Missing entries 6..=9, which came in by 300 ms.
        assert_eq!(inner.lag(5, 9, now), Duration::from_millis(700));
        // Missing 1..=9: the first came in by 100 ms.
        assert_eq!(inner.lag(0, 9, now), Duration::from_millis(900));
        // Ahead of the master (a master that restarted behind): no lag.
        assert_eq!(inner.lag(20, 9, now), Duration::ZERO);
    }

    #[test]
    fn close_samples_share_one_and_old_ones_are_dropped() {
        let base = Instant::now();
        let mut inner = empty_inner();
        let retention = Duration::from_secs(1);
        inner.observe(1, base, retention);
        inner.observe(2, base, retention);
        inner.observe(3, at(base, 10), retention);
        assert_eq!(inner.history.len(), 2);
        inner.observe(4, at(base, 5000), retention);
        // The old samples are gone but the newest of them stays as a lower bound.
        assert_eq!(inner.history.len(), 2);
        assert_eq!(inner.history[0].1, 3);
    }

    #[test]
    fn a_replica_is_in_sync_only_while_close_and_reporting() {
        let tracker = Tracker::new(0);
        let lag_max = Duration::from_millis(80);
        assert_eq!(tracker.state(0, 0, lag_max).in_sync, 0);
        tracker.report("r1", 7, 0, MemoryUsage::default());
        tracker.observe(3, lag_max);
        let state = tracker.state(3, 3, lag_max);
        assert_eq!((state.in_sync, state.behind), (1, 1));
        tracker.report("r1", 7, 3, MemoryUsage::default());
        let state = tracker.state(3, 3, lag_max);
        assert_eq!((state.in_sync, state.behind), (1, 0));
        // Silence for longer than the lag limit: out of sync, though nothing is missing.
        std::thread::sleep(Duration::from_millis(120));
        let view = tracker.view(3, lag_max);
        assert_eq!(view.len(), 1);
        assert!(!view[0].in_sync);
        assert_eq!(view[0].applied, 3);
        assert_eq!(view[0].lag, Duration::ZERO);
    }

    #[test]
    fn only_a_replica_that_stays_in_sync_for_the_window_gets_its_renewal() {
        let base = Instant::now();
        let lag_max = Duration::from_millis(1000);
        let mut inner = empty_inner();
        inner.observe(5, base, lag_max);
        inner.observe(9, at(base, 300), lag_max);
        let entry = |applied, ms| Entry {
            applied,
            memory: MemoryUsage::default(),
            reported_at: at(base, ms),
            snapshot: SnapshotNote::default(),
            number: 0,
            named: None,
        };
        let stays = |inner: &Inner, entry: &Entry, until| {
            let latest = inner.history.back().unwrap().1;
            inner.stays_in_sync(entry, latest, lag_max, at(base, until))
        };
        // It has everything: until a lag limit after its report, less the sample resolution.
        assert!(stays(&inner, &entry(9, 400), 1399));
        assert!(!stays(&inner, &entry(9, 400), 1400));
        // It lacks entries from 300 ms on: until a lag limit after those.
        assert!(stays(&inner, &entry(5, 400), 1299));
        assert!(!stays(&inner, &entry(5, 400), 1300));
        // An entry written right after the report may be dated just before it.
        let full = entry(9, 400);
        inner.history.push_back((at(base, 399), 10));
        assert!(inner.in_sync(&full, 10, at(base, 1399), lag_max));
        // An entry that it lacks was acknowledged without it.
        inner.acked = 9;
        assert!(stays(&inner, &entry(9, 400), 1000));
        assert!(!stays(&inner, &entry(8, 400), 1000));
    }

    const LAG: Duration = Duration::from_millis(200);

    #[test]
    fn a_replica_that_lacks_an_entry_acknowledged_without_it_gets_no_renewal() {
        let tracker = Tracker::new(0);
        let lag_max = LAG * 2;
        let report = |node, applied| tracker.report(node, 1, applied, MemoryUsage::default());
        let verdict = || tracker.verdict("silent", 1, 5, lag_max, Some(Instant::now()));
        report("silent", 0);
        std::thread::sleep(lag_max + LAG / 4);
        tracker.observe(5, lag_max);
        report("alive", 5);
        assert!(tracker.acknowledge(5, 1, 5, lag_max, None).is_ok());
        // An older write that is acknowledged later does not take the line back.
        assert!(tracker.acknowledge(3, 1, 5, lag_max, None).is_ok());
        // It lacks the entry for a short time only, and is not in sync all the same.
        report("silent", 4);
        assert_eq!(verdict(), (false, false));
        report("silent", 5);
        assert_eq!(verdict(), (true, true));
    }

    fn leader() -> crate::Holder {
        crate::Holder::new("m", "m:1")
    }

    /// The master of term 1 until `until`, with one entry in its log, which the replica
    /// `alive` has and the replica `silent` has not.
    fn master(until: Instant, replica_lag_max: Duration) -> std::sync::Arc<Node> {
        use rations::db::{Config, Database};
        let db = Database::new(Config {
            log_enabled: true,
            ..Config::default()
        });
        let node = Node::elected(db, "m").with_ack_config(AckConfig {
            replica_lag_max,
            ..AckConfig::default()
        });
        assert!(node.promote(&leader(), 1, until, Some("r1".into()), false, false));
        node.tracker.report("silent", 1, 0, MemoryUsage::default());
        node.db
            .create_collection("a", rations::schema::Schema::new())
            .unwrap();
        node.after_write();
        node.tracker
            .report("alive", 2, node.db.latest_lsn(), MemoryUsage::default());
        std::sync::Arc::new(node)
    }

    #[tokio::test]
    async fn after_the_write_window_no_write_is_acknowledged_without_a_silent_replica() {
        let node = master(Instant::now() + LAG / 4, LAG);
        let target = node.db.latest_lsn();
        let deadline = Instant::now() + LAG * 3;
        let error = node.wait_for_replicas(target, 1, deadline).await;
        let error = error.unwrap_err();
        assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
        assert!(error.message().contains("1 of 2 in-sync"), "{error}");
        assert!(Instant::now() >= deadline);
        // The silent one reports after all.
        node.tracker
            .report("silent", 1, target, MemoryUsage::default());
        let soon = Instant::now() + LAG;
        node.wait_for_replicas(target, 1, soon).await.unwrap();
    }

    #[tokio::test]
    async fn a_renewal_during_the_wait_lets_a_silent_replica_drop_out() {
        let node = master(Instant::now() + LAG / 4, LAG);
        let target = node.db.latest_lsn();
        let waiting = std::sync::Arc::clone(&node);
        let write = tokio::spawn(async move {
            let deadline = Instant::now() + Duration::from_secs(20);
            waiting.wait_for_replicas(target, 1, deadline).await
        });
        tokio::time::sleep(LAG / 8).await;
        assert!(node.extend_lease(1, Instant::now() + LAG * 100, Some("r2".into())));
        // `alive` goes on reporting.
        while !write.is_finished() {
            node.tracker
                .report("alive", 2, target, MemoryUsage::default());
            tokio::time::sleep(LAG / 20).await;
        }
        write.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_write_fails_when_the_node_steps_down_while_it_waits() {
        let node = master(Instant::now() + LAG * 100, LAG);
        let target = node.db.latest_lsn();
        let waiting = std::sync::Arc::clone(&node);
        let started = Instant::now();
        let write = tokio::spawn(async move {
            let deadline = Instant::now() + Duration::from_secs(20);
            waiting.wait_for_replicas(target, 3, deadline).await
        });
        tokio::time::sleep(LAG / 4).await;
        assert!(!write.is_finished());
        node.follow_leader(None, 2);
        let error = write.await.unwrap().unwrap_err();
        assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
        assert!(
            error.message().contains("may still have been applied"),
            "{error}"
        );
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    #[tokio::test]
    async fn a_clean_shutdown_still_acknowledges_the_last_writes() {
        use crate::{Intent, LeaderElector};
        let lease = crate::MemoryElector::new(Duration::from_secs(10));
        let me = leader();
        lease.try_lead(&me, Intent::Initial).await.unwrap();
        let node = master(
            Instant::now() + Duration::from_secs(10),
            Duration::from_secs(10),
        );
        let target = node.db.latest_lsn();
        let waiting = std::sync::Arc::clone(&node);
        let write = tokio::spawn(async move {
            let deadline = Instant::now() + Duration::from_secs(20);
            waiting.wait_for_replicas(target, 1, deadline).await
        });
        // The report on the last write arrives when the lease has been released already.
        assert!(crate::shutdown_master(&node, lease.as_ref(), &me, Duration::ZERO).await);
        assert!(!node.is_leading());
        tokio::time::sleep(LAG / 8).await;
        assert!(!write.is_finished());
        node.tracker
            .report("silent", 1, target, MemoryUsage::default());
        write.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn the_verdict_names_the_renewal_only_for_a_replica_the_master_waits_for() {
        use crate::pb::replication_server::Replication;
        let lag_max = LAG * 10;
        let node = master(Instant::now() + lag_max / 2, lag_max);
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let service =
            crate::replication::ReplicationService::new(std::sync::Arc::clone(&node), stopped);
        let report = |applied_lsn| {
            let request = pb::AppliedReport {
                node: "r".into(),
                applied_lsn,
                instance: 3,
                term: 1,
                ..Default::default()
            };
            let service = &service;
            async move {
                let reply = service.report_applied(tonic::Request::new(request)).await;
                let ack = reply.unwrap().into_inner();
                (ack.in_sync, ack.lease_renewal)
            }
        };
        let latest = node.db.latest_lsn();
        assert_eq!(report(latest).await, (true, "r1".to_owned()));
        // A window that lasts longer than the lag limit.
        node.extend_lease(1, Instant::now() + lag_max * 2, Some("r2".into()));
        assert_eq!(report(latest).await, (true, String::new()));
        // In sync, but it lacks an entry that would drop it before the window ends.
        tokio::time::sleep(LAG / 2).await;
        node.extend_lease(1, Instant::now() + lag_max - LAG / 4, Some("r3".into()));
        assert_eq!(report(0).await, (true, String::new()));
        assert_eq!(report(latest).await, (true, "r3".to_owned()));
    }
}

//! Leader election and failover.
//!
//! Each partition has one **lease**. Its holder is the partition's master; the others are
//! replicas. A [`LeaderElector`] reads, renews and acquires the lease: [`MemoryElector`]
//! keeps it in memory (tests and single-process setups), [`KubeElector`](crate::KubeElector)
//! keeps it in a Kubernetes `Lease` object. [`run_election`] drives one [`Node`] with an
//! elector.
//!
//! * **Terms (fencing).** Every acquisition by a new holder starts a higher term. Replication
//!   messages carry the term, and a pod refuses a stream or a report of another term.
//! * **A master that cannot renew stops writing.** A master accepts writes only until
//!   `lease_duration` after the start of its last successful renewal, which is never later
//!   than the lease's expiry as the other pods see it. One attempt to renew is given up early
//!   enough for another one in that time, and counts for nothing from then on, even if it is
//!   stored later.
//! * **A replica looks when the lease runs out**, by its own clock, and not only at its next
//!   regular look: the elector tells how much time is left ([`LeaseState::expires_in`]).
//! * **Who may campaign.** Only a pod that was in sync at its last contact with the master
//!   (the master's verdict arrives with every progress report), or any pod while the
//!   lease has never been held. A lease that was held, expired or released, is taken over only
//!   with a verdict that names its last renewal ([`Intent::Succeed`]), however old that is: only
//!   for that renewal did the master promise to wait for the replica. A replica reports as soon
//!   as it sees a new renewal. So no `ALL`-acknowledged write is lost by a failover. While the
//!   lease is live, a replica stays ready for `replica_lag_max` after a verdict, or for as long
//!   as the lease shows the renewal that the verdict names.
//! * **Generation.** Every acquisition after the first increases the partition's generation
//!   and records the time and the reason (`failover`) in the lease, so every pod
//!   reports the same values.
//! * **Resync.** A replica whose data comes from another term gets a full sync from the new
//!   master, which discards entries the old master wrote but the new one never had, unless
//!   its data ends at or before what the new master had applied when it took over (T043): it
//!   then resumes from the new master's log.
//! * **Restore.** A pod that holds no data may take an expired lease, once it has seen it
//!   expired for a whole lease duration (so every pod that was in sync had its turn first):
//!   it then restores the partition from S3 ([`run_restore`](crate::run_restore)) and
//!   records the new generation, with reason `restore` and the last LSN recovered, through
//!   [`LeaderElector::mark_restored`].

use std::collections::BTreeSet;
use std::fmt;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;

use crate::Node;

/// The reason recorded when a partition's master changed.
pub const REASON_FAILOVER: &str = "failover";

/// The reason recorded when a partition was restored from S3.
pub const REASON_RESTORE: &str = "restore";

/// The identity of a candidate or of the holder of a lease.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Holder {
    /// The pod's name, as it calls itself in `ClusterStatus`. Must not be empty.
    pub name: String,
    /// The address (`host:port`) other pods reach this pod's gRPC server on.
    pub addr: String,
    /// A random id of this process. A pod that restarts has another one, so it never
    /// mistakes the lease of its earlier life (and its lost data) for its own.
    pub instance: u64,
}

impl Holder {
    /// A holder with a fresh random instance id.
    pub fn new(name: impl Into<String>, addr: impl Into<String>) -> Self {
        use std::collections::hash_map::RandomState;
        use std::hash::{BuildHasher, Hasher};
        Self {
            name: name.into(),
            addr: addr.into(),
            instance: RandomState::new().build_hasher().finish(),
        }
    }
}

/// What a candidate wants from the lease in one attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Intent {
    /// Only read the lease.
    Observe,
    /// Take the lease only if it has never been held (a cold start). For a pod that is not
    /// allowed to campaign for an existing lease.
    Initial,
    /// Renew the lease if this candidate holds it; take it if it is free or expired.
    Campaign,
    /// For a pod with no data: renew the lease if this candidate holds it; take it if it is
    /// free or expired, **without** changing the generation. The new holder restores the
    /// partition from S3 and then records the new generation with
    /// [`LeaderElector::mark_restored`].
    Restore,
    /// For a replica: renew the lease if this candidate holds it; take it if it has never been
    /// held, or if it is free or expired and the master's last verdict on this replica names its
    /// last renewal. Anything else would lose writes that the master acknowledged without it.
    Succeed {
        /// The term of the master that gave the verdict.
        term: u64,
        /// The hash of the renewal that the verdict names.
        renewal: u64,
        /// Whether that is also the last renewal that this replica saw itself in the lease. It
        /// counts only for a released lease that does not say which its last renewal was: an
        /// older version released it.
        saw_last: bool,
    },
}

/// The hash of a renewal's name, for [`Intent::Succeed`].
fn renewal_hash(renewal: &str) -> u64 {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    renewal.hash(&mut hasher);
    hasher.finish()
}

/// The lease as an elector saw it after an attempt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LeaseState {
    /// The holder, or `None` if the lease has none.
    pub holder: Option<Holder>,
    /// The term of the holder: 0 if the lease has never been held, then 1, 2, ...
    pub term: u64,
    /// The generation of the partition, 1 at the start.
    pub generation: u64,
    /// Why the generation last changed (`failover`); empty if it never did.
    pub change_reason: String,
    /// When it last changed, milliseconds since the Unix epoch; 0 if never.
    pub change_unix_ms: u64,
    /// For a change with reason `restore`: the last LSN of the old history that was
    /// recovered (0 if nothing was). 0 for any other change.
    pub change_lsn: u64,
    /// `true` if the holder's lease has run out (or there is no holder).
    pub expired: bool,
    /// How long the lease still lasts by the clock of the pod that looked, if its holder does not
    /// renew it again; `None` if it has run out (or there is no holder).
    pub expires_in: Option<Duration>,
    /// Names the holder's last renewal: another value after each renewal in a term, and the same
    /// for every pod that reads the lease before the next one. Only compared for equality.
    /// `None` if there is none.
    pub renewal: Option<String>,
}

/// An election call failed (the API is unreachable, a conflict that could not be resolved,
/// a malformed lease). The caller keeps its role; a master's own clock fences it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ElectionError(pub String);

impl fmt::Display for ElectionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "election failed: {}", self.0)
    }
}

impl std::error::Error for ElectionError {}

/// Reads, renews and acquires the lease of one partition.
///
/// An implementation must make acquisition atomic: of any number of candidates that see the
/// same expired lease, exactly one gets it, and each acquisition has a term one higher than
/// the last. [`decide`](crate::election) is the shared rule; implementations only add storage.
#[tonic::async_trait]
pub trait LeaderElector: Send + Sync + fmt::Debug {
    /// One attempt: do what `intent` says and return the lease as it stands afterwards.
    /// `me` is the holder if the attempt got the lease; otherwise the state shows who is.
    async fn try_lead(&self, me: &Holder, intent: Intent) -> Result<LeaseState, ElectionError>;

    /// Records that `me`, the holder of `term`, has restored the partition from S3 up to
    /// `lsn`: the generation goes up by one, with reason `restore`, the current time and
    /// `lsn`. Fails if `me` does not hold the lease in `term` (any more). Not
    /// idempotent: call it once per restore.
    async fn mark_restored(
        &self,
        me: &Holder,
        term: u64,
        lsn: u64,
    ) -> Result<LeaseState, ElectionError>;

    /// Hands the lease over on a clean shutdown (T044): if `me` holds it in `term`, the lease
    /// gets no holder, with its term and generation kept, so that the next candidate takes
    /// it at its next attempt (as the next term) instead of waiting for the lease to run
    /// out. Fails if `me` does not hold the lease in `term` (any more). Call it only after
    /// the node has stopped taking writes and its election loop has stopped.
    async fn release(&self, me: &Holder, term: u64) -> Result<LeaseState, ElectionError>;
}

/// Timing of the election.
#[derive(Clone, Copy, Debug)]
pub struct ElectionConfig {
    /// How long a lease lasts after its last renewal.
    pub lease_duration: Duration,
    /// How often a pod renews, or looks for, the lease. Keep it well below the duration: up to half
    /// of it, one call that hangs does not cost a master its lease. A replica also looks when the
    /// lease runs out.
    pub renew_interval: Duration,
    /// How long a partition may stay without a master that any pod may take (its master died
    /// while no replica was in sync) before a pod that holds data restores the partition from
    /// S3, discarding its local data. Never shorter than `lease_duration`.
    pub orphan_restore_after: Duration,
}

impl Default for ElectionConfig {
    fn default() -> Self {
        Self {
            lease_duration: Duration::from_secs(2),
            renew_interval: Duration::from_millis(500),
            orphan_restore_after: Duration::from_secs(60),
        }
    }
}

/// Milliseconds since the Unix epoch.
pub(crate) fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// The wall-clock time of `at` in milliseconds since the Unix epoch.
fn unix_ms_at(at: Instant) -> u64 {
    let ms = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
    unix_ms().saturating_add(ms(at.saturating_duration_since(Instant::now())))
}

// ------------------------------------------------------------------ the shared rule

/// A lease as stored, with its age measured by the reader.
#[derive(Clone, Debug)]
pub(crate) struct Record {
    pub(crate) holder: Option<Holder>,
    pub(crate) term: u64,
    pub(crate) generation: u64,
    pub(crate) change_reason: String,
    pub(crate) change_unix_ms: u64,
    pub(crate) change_lsn: u64,
    /// Time since the holder last renewed; `None` if it never did.
    pub(crate) since_renew: Option<Duration>,
    /// See [`LeaseState::renewal`]. An elector sets it when it has stored the record.
    pub(crate) renewal: Option<String>,
    /// For a released lease: the last renewal before the release, if the holder left its name.
    pub(crate) released_renewal: Option<String>,
    pub(crate) lease_duration: Duration,
}

impl Record {
    /// A lease nobody has ever held.
    pub(crate) fn unheld(lease_duration: Duration) -> Self {
        Self {
            holder: None,
            term: 0,
            generation: 1,
            change_reason: String::new(),
            change_unix_ms: 0,
            change_lsn: 0,
            since_renew: None,
            renewal: None,
            released_renewal: None,
            lease_duration,
        }
    }

    pub(crate) fn expired(&self) -> bool {
        self.expires_in().is_none()
    }

    /// How long the lease still lasts; `None` if it has run out.
    fn expires_in(&self) -> Option<Duration> {
        self.holder.as_ref()?;
        self.lease_duration.checked_sub(self.since_renew?)
    }

    pub(crate) fn state(&self) -> LeaseState {
        LeaseState {
            holder: self.holder.clone(),
            term: self.term,
            generation: self.generation,
            change_reason: self.change_reason.clone(),
            change_unix_ms: self.change_unix_ms,
            change_lsn: self.change_lsn,
            expired: self.expired(),
            expires_in: self.expires_in(),
            renewal: self.renewal.clone(),
        }
    }

    /// The record after `me` acquired it at `now_unix_ms`.
    pub(crate) fn acquired(&self, me: &Holder, now_unix_ms: u64) -> Self {
        let first = self.term == 0;
        Self {
            holder: Some(me.clone()),
            term: self.term + 1,
            generation: if first { 1 } else { self.generation + 1 },
            change_reason: if first {
                String::new()
            } else {
                REASON_FAILOVER.to_owned()
            },
            change_unix_ms: if first { 0 } else { now_unix_ms },
            change_lsn: 0,
            since_renew: Some(Duration::ZERO),
            renewal: None,
            released_renewal: None,
            lease_duration: self.lease_duration,
        }
    }

    /// The record after `me` took it over to restore the partition: a new term, but the
    /// generation waits for [`restored`](Self::restored).
    pub(crate) fn acquired_for_restore(&self, me: &Holder) -> Self {
        Self {
            holder: Some(me.clone()),
            term: self.term + 1,
            since_renew: Some(Duration::ZERO),
            renewal: None,
            ..self.clone()
        }
    }

    /// The record after the holder restored the partition up to `lsn` at `now_unix_ms`.
    pub(crate) fn restored(&self, lsn: u64, now_unix_ms: u64) -> Self {
        Self {
            generation: self.generation + 1,
            change_reason: REASON_RESTORE.to_owned(),
            change_unix_ms: now_unix_ms,
            change_lsn: lsn,
            since_renew: Some(Duration::ZERO),
            renewal: None,
            ..self.clone()
        }
    }

    /// The record after its holder gave it up: no holder, term and generation kept.
    pub(crate) fn released(&self) -> Self {
        Self {
            holder: None,
            since_renew: None,
            renewal: None,
            released_renewal: self.renewal.clone(),
            ..self.clone()
        }
    }

    /// `true` if `me` holds this lease in `term`.
    pub(crate) fn held_by(&self, me: &Holder, term: u64) -> bool {
        self.term == term
            && self
                .holder
                .as_ref()
                .is_some_and(|h| h.name == me.name && h.instance == me.instance)
    }
}

/// What an attempt does to the lease.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Decision {
    /// Leave it as it is.
    Keep,
    /// The candidate holds it: renew.
    Renew,
    /// The lease is free or expired and the candidate may take it: new term.
    Acquire,
    /// As `Acquire`, for a pod that restores the partition: the generation is left alone.
    AcquireForRestore,
}

/// The one rule every elector applies.
pub(crate) fn decide(record: &Record, me: &Holder, intent: Intent) -> Decision {
    if intent == Intent::Observe {
        return Decision::Keep;
    }
    let mine = record
        .holder
        .as_ref()
        .is_some_and(|h| h.name == me.name && h.instance == me.instance);
    if mine {
        return Decision::Renew;
    }
    if !record.expired() {
        return Decision::Keep;
    }
    match intent {
        Intent::Campaign => Decision::Acquire,
        Intent::Succeed {
            term,
            renewal,
            saw_last,
        } => {
            let last = match record.holder {
                Some(_) => &record.renewal,
                None => &record.released_renewal,
            };
            // A free lease without a name was released by an older version.
            let named = last
                .as_ref()
                .map_or(record.holder.is_none() && saw_last, |last| {
                    renewal_hash(last) == renewal
                });
            if record.term == 0 || (record.term == term && named) {
                Decision::Acquire
            } else {
                Decision::Keep
            }
        }
        Intent::Restore => Decision::AcquireForRestore,
        _ if record.term == 0 => Decision::Acquire,
        _ => Decision::Keep,
    }
}

// ------------------------------------------------------------------ in memory

/// A lease kept in memory, shared by every node of a test through an `Arc`. Also records
/// who held which term, and can cut a node off from the lease to simulate a partition.
#[derive(Debug)]
pub struct MemoryElector {
    lease_duration: Duration,
    inner: Mutex<MemoryInner>,
}

#[derive(Debug)]
struct MemoryInner {
    record: Record,
    renewed: Option<Instant>,
    /// How many renewals there were; the number of the last one names it.
    renewals: u64,
    cut_off: BTreeSet<String>,
    terms: Vec<(u64, String)>,
}

impl MemoryInner {
    /// The holder of `record` renews it now.
    fn renew(&mut self, record: &mut Record) {
        self.renewals += 1;
        self.renewed = Some(Instant::now());
        record.renewal = Some(self.renewals.to_string());
    }
}

impl MemoryElector {
    /// A lease nobody holds yet that lasts `lease_duration` after each renewal.
    pub fn new(lease_duration: Duration) -> Arc<Self> {
        Arc::new(Self {
            lease_duration,
            inner: Mutex::new(MemoryInner {
                record: Record::unheld(lease_duration),
                renewed: None,
                renewals: 0,
                cut_off: BTreeSet::new(),
                terms: Vec::new(),
            }),
        })
    }

    /// Makes every call by the node named `name` fail, like a pod that cannot reach the
    /// Kubernetes API, until [`restore`](Self::restore).
    pub fn cut_off(&self, name: &str) {
        self.inner.lock().cut_off.insert(name.to_owned());
    }

    /// Lets the node named `name` reach the lease again.
    pub fn restore(&self, name: &str) {
        self.inner.lock().cut_off.remove(name);
    }

    /// Every acquisition so far as `(term, holder name)`, in order.
    pub fn terms(&self) -> Vec<(u64, String)> {
        self.inner.lock().terms.clone()
    }
}

#[tonic::async_trait]
impl LeaderElector for MemoryElector {
    async fn try_lead(&self, me: &Holder, intent: Intent) -> Result<LeaseState, ElectionError> {
        let mut inner = self.inner.lock();
        if inner.cut_off.contains(&me.name) {
            return Err(ElectionError(format!("{} cannot reach the lease", me.name)));
        }
        let mut record = inner.record.clone();
        record.since_renew = inner.renewed.map(|at| at.elapsed());
        let decision = decide(&record, me, intent);
        match decision {
            Decision::Keep => {}
            Decision::Renew => inner.renew(&mut record),
            Decision::Acquire | Decision::AcquireForRestore => {
                record = if decision == Decision::Acquire {
                    record.acquired(me, unix_ms())
                } else {
                    record.acquired_for_restore(me)
                };
                inner.terms.push((record.term, me.name.clone()));
                inner.renew(&mut record);
            }
        }
        record.lease_duration = self.lease_duration;
        inner.record = record;
        let mut view = inner.record.clone();
        view.since_renew = inner.renewed.map(|at| at.elapsed());
        Ok(view.state())
    }

    async fn mark_restored(
        &self,
        me: &Holder,
        term: u64,
        lsn: u64,
    ) -> Result<LeaseState, ElectionError> {
        let mut inner = self.inner.lock();
        if inner.cut_off.contains(&me.name) {
            return Err(ElectionError(format!("{} cannot reach the lease", me.name)));
        }
        if !inner.record.held_by(me, term) {
            return Err(ElectionError(format!(
                "{} does not hold the lease in term {term}",
                me.name
            )));
        }
        let mut record = inner.record.restored(lsn, unix_ms());
        inner.renew(&mut record);
        inner.record = record;
        let mut view = inner.record.clone();
        view.since_renew = inner.renewed.map(|at| at.elapsed());
        Ok(view.state())
    }

    async fn release(&self, me: &Holder, term: u64) -> Result<LeaseState, ElectionError> {
        let mut inner = self.inner.lock();
        if inner.cut_off.contains(&me.name) {
            return Err(ElectionError(format!("{} cannot reach the lease", me.name)));
        }
        if !inner.record.held_by(me, term) {
            return Err(ElectionError(format!(
                "{} does not hold the lease in term {term}",
                me.name
            )));
        }
        inner.record = inner.record.released();
        inner.renewed = None;
        Ok(inner.record.state())
    }
}

// ------------------------------------------------------------------ the runner

/// Who a node believes leads its partition.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Leader {
    pub(crate) name: String,
    pub(crate) addr: String,
}

/// Drives `node` with `elector` for as long as the future runs: every `renew_interval` (and, as
/// a replica, also when the lease runs out) it renews the lease (as master) or tries to take
/// it (as an eligible replica), becomes master or replica as the lease says, and tells the
/// replica side where the master is.
/// The node should be made with [`Node::elected`]; run [`follow_master`](crate::follow_master)
/// next to it. Failed attempts are logged and retried; a master that cannot renew is
/// fenced by its own clock.
pub async fn run_election(
    node: Arc<Node>,
    elector: Arc<dyn LeaderElector>,
    me: Holder,
    config: ElectionConfig,
) {
    let mut state = TickState::default();
    let lease = u64::try_from(config.lease_duration.as_nanos()).unwrap_or(u64::MAX);
    node.lease_nanos.store(lease, Ordering::Relaxed);
    loop {
        let started = Instant::now();
        state.answered = None;
        tick(&node, elector.as_ref(), &me, &config, &mut state).await;
        // The time of an attempt without an answer, or of a promotion, does not come on top.
        let regular = state.answered.unwrap_or(started) + config.renew_interval;
        let next = match state.runs_out {
            // Also if that has passed by now: then it looks at once. A look that began after that time
            // is not repeated early, so one that fails is not followed by another at once.
            Some(at) if at > started && !node.is_master() => at.min(regular),
            _ => regular,
        };
        tokio::time::sleep_until(next.into()).await;
    }
}

/// How long one attempt may take. A master that gives up a call that hangs still has as much time
/// for another one before its write window closes: the window runs from the start of the last
/// renewal, and a renew interval of it has passed. If the interval is above half of the lease, there
/// is no room for two, and one gets a quarter of the lease.
fn attempt_time(config: &ElectionConfig) -> Duration {
    mark_time(config).max(config.lease_duration / 4)
}

/// What the election loop remembers between attempts.
#[derive(Default)]
struct TickState {
    /// The term whose lease this node won but could not use: it observes until it is
    /// eligible again.
    refused: Option<u64>,
    /// Since when this node has seen the lease of a held partition expired, without a
    /// pod taking it.
    expired_since: Option<Instant>,
    /// When the elector answered the last attempt; `None` if that failed or was given up.
    answered: Option<Instant>,
    /// When the lease runs out for this node, as far as it knows. Kept when an attempt fails.
    runs_out: Option<Instant>,
}

async fn tick(
    node: &Arc<Node>,
    elector: &dyn LeaderElector,
    me: &Holder,
    config: &ElectionConfig,
    state: &mut TickState,
) {
    let refused = &mut state.refused;
    // Counted from before the call: the stored renewal time is never earlier than this.
    let started = Instant::now();
    // A node that was refused its own lease tries again once it is eligible.
    if refused.is_some() && node.is_eligible() {
        *refused = None;
    }
    // A pod with nothing to lose that has watched the lease stay expired for a whole lease
    // duration (long enough for every pod that was in sync to have taken it) may restore the
    // partition from S3.
    let may_restore = node.may_restore()
        && state
            .expired_since
            .is_some_and(|since| since.elapsed() >= config.lease_duration);
    // A pod that holds data but is not in sync cannot take over; if that keeps the
    // partition without a master for `orphan_restore_after`, it restores the partition from
    // S3 and discards its data (T050).
    let may_restore = may_restore
        || (node.may_restore_orphaned()
            && state.expired_since.is_some_and(|since| {
                since.elapsed() >= config.orphan_restore_after.max(config.lease_duration)
            }));
    // The same for a pod that restarted from a local snapshot, without S3 (T067): when every
    // pod of the partition was lost, the first of them to take the lease leads with its
    // snapshot's data and the others follow it, resuming or syncing.
    let may_restore = may_restore
        || (node.may_recover_locally()
            && state.expired_since.is_some_and(|since| {
                since.elapsed() >= config.orphan_restore_after.max(config.lease_duration)
            }));
    let isolated = node.paused(node.term(), crate::isolation::Pause::Election);
    // The verdict that a replica campaigns with.
    let verdict = node.named_verdict();
    let intent = if isolated || refused.is_some() {
        Intent::Observe
    } else if node.is_master() {
        // It renews its own lease, and takes no other that was ever held.
        Intent::Initial
    } else if node.is_eligible() {
        node.succeed(verdict.as_ref())
    } else if may_restore {
        Intent::Restore
    } else {
        Intent::Initial
    };
    let attempt = tokio::time::timeout(attempt_time(config), elector.try_lead(me, intent)).await;
    let lease = match attempt {
        Ok(Ok(lease)) => lease,
        Ok(Err(e)) => {
            eprintln!("rations-server: {e}");
            return;
        }
        Err(_) => {
            eprintln!("rations-server: election timed out");
            return;
        }
    };
    let answered = Instant::now();
    state.answered = Some(answered);
    // The lease lasts up to and including that time.
    state.runs_out = lease
        .expires_in
        .map(|left| answered + left + Duration::from_millis(1));
    // Before any role change, so the first response of a new master carries the new
    // generation.
    node.observe_lease(&lease);
    if !node.is_master() && lease.term > 0 && lease.expired {
        state.expired_since.get_or_insert(started);
    } else {
        state.expired_since = None;
    }
    let mine = lease
        .holder
        .as_ref()
        .is_some_and(|h| h.name == me.name && h.instance == me.instance);
    if isolated && mine {
        // Observing our own lease must never extend our local write window.
        return;
    }
    if mine {
        let valid_until = started + config.lease_duration;
        if node.is_master() {
            node.extend_lease(lease.term, valid_until, lease.renewal);
        } else if *refused != Some(lease.term) {
            let worker = Arc::clone(node);
            let holder = me.clone();
            let term = lease.term;
            let renewal = lease.renewal;
            let require_eligible = matches!(intent, Intent::Succeed { .. });
            let replace_data = intent == Intent::Restore;
            // What the snapshot and the log after it reached, before this node writes anything.
            let recovered_lsn = node.database().latest_lsn();
            let promoted = tokio::task::spawn_blocking(move || {
                worker.promote(
                    &holder,
                    term,
                    valid_until,
                    renewal,
                    require_eligible,
                    replace_data,
                )
            })
            .await
            .unwrap_or(false);
            if promoted {
                eprintln!(
                    "rations-server: {} is master of term {}",
                    node.name(),
                    lease.term
                );
                if replace_data && node.recovered && !node.restore_enabled {
                    // The partition came back from a local snapshot: its generation goes up,
                    // with the last LSN recovered, like after a restore.
                    mark_local_recovery(
                        node,
                        elector,
                        me,
                        lease.term,
                        recovered_lsn,
                        started + mark_time(config),
                    )
                    .await;
                }
            } else {
                // The lease is ours but the node cannot lead (its data was being replaced).
                // Let it run out so an eligible pod takes over.
                *refused = Some(lease.term);
            }
        }
    } else {
        *refused = None;
        // A master that goes on renewing while its verdicts stop coming means this replica is
        // cut off from it and probably behind: it must not take over later.
        if !lease.expired {
            node.drop_stale_eligibility(&lease);
        } else if matches!(intent, Intent::Succeed { .. })
            && lease.term > 0
            && node.named_verdict() == verdict
        {
            // The lease is free and this replica may not have it: it lacks a verdict for the last
            // renewal, and no more will come. So it may restore like any pod that is not eligible.
            node.eligible.store(false, Ordering::Release);
        }
        node.watch_orphan(&lease, started);
        if let (Some(_), Some(renewal)) = (&lease.holder, &lease.renewal) {
            node.see_renewal(lease.term, renewal);
        }
        let leader = lease.holder.as_ref().map(|h| Leader {
            name: h.name.clone(),
            addr: h.addr.clone(),
        });
        node.follow_leader(leader, lease.term);
    }
}

/// How long after the lease was asked for [`mark_local_recovery`] may go on. The loop may ask for
/// the lease again as late as a renew interval after that: the mark gets half of what is left of
/// the lease, the other half is for the answer to that call.
fn mark_time(config: &ElectionConfig) -> Duration {
    config.lease_duration.saturating_sub(config.renew_interval) / 2
}

/// Raises the generation after a partition came back from a local snapshot (T067). It tries
/// a few times, until `deadline` in all: the election loop renews no lease meanwhile, and the
/// lease runs from when it was asked for, not from the promotion ([`mark_time`]). Without the
/// mark the node stays master, in the old generation.
async fn mark_local_recovery(
    node: &Arc<Node>,
    elector: &dyn LeaderElector,
    me: &Holder,
    term: u64,
    lsn: u64,
    deadline: Instant,
) {
    let tries = try_mark_local_recovery(node, elector, me, term, lsn);
    if tokio::time::timeout_at(deadline.into(), tries)
        .await
        .is_err()
    {
        eprintln!(
            "rations-server: recovery from a local snapshot: marking it in the lease timed out; \
             {} stays master",
            node.name()
        );
    }
}

/// The attempts of [`mark_local_recovery`].
async fn try_mark_local_recovery(
    node: &Node,
    elector: &dyn LeaderElector,
    me: &Holder,
    term: u64,
    lsn: u64,
) {
    let mut wait = Duration::from_millis(100);
    for attempt in 1..=4 {
        match elector.mark_restored(me, term, lsn).await {
            Ok(lease) => {
                node.observe_lease(&lease);
                return;
            }
            Err(e) => {
                eprintln!("rations-server: recovery from a local snapshot: {e}");
                if attempt < 4 {
                    tokio::time::sleep(wait).await;
                    wait *= 2;
                }
            }
        }
    }
}

/// The longest [`shutdown_master`] or [`stop_writes`] waits for the writes in progress and for the
/// replicas to receive the last entries.
pub const DRAIN_MAX: Duration = Duration::from_secs(2);

/// The longest [`shutdown_master`] waits for the lease to be released.
pub const RELEASE_MAX: Duration = Duration::from_secs(5);

/// The longest [`shutdown_master`] waits for a promotion that is still running.
pub const ROLE_MAX: Duration = Duration::from_secs(2);

/// Hands the partition over on a clean shutdown (T044), for a node that [`run_election`]
/// drove: stop the election loop first (abort its task), then call this.
///
/// A master stops taking writes (they fail with `UNAVAILABLE`), keeps feeding its replicas
/// until every replica that is in sync has the newest entry (at most `drain`), releases the
/// lease through `elector` and stops writing for good. A replica that was in sync then takes
/// over at its next attempt, at most one renew interval later, with
/// every acknowledged write. Returns `true` if the lease was released. A node that is not
/// the master of a term takes no writes from now on either, waits for those in progress and
/// returns `false`; a failed or slow (5 s) release is logged and the
/// lease runs out as usual. Writes that were admitted before the drain finish first (they
/// count against `drain`).
///
/// It takes at most [`ROLE_MAX`] + `drain` + [`RELEASE_MAX`]. If a promotion is still running after
/// the first of these, it is not waited for: the node does not lead yet, and the lease that the
/// promotion belongs to runs out by itself.
pub async fn shutdown_master(
    node: &Arc<Node>,
    elector: &dyn LeaderElector,
    me: &Holder,
    drain: Duration,
) -> bool {
    // A promotion that was running when the election loop was stopped finishes first.
    let worker = Arc::clone(node);
    let promoted = tokio::task::spawn_blocking(move || drop(worker.role_guard()));
    if tokio::time::timeout(ROLE_MAX, promoted).await.is_err() {
        eprintln!("rations-server: a change of role or data still runs; stopping without it");
    }
    let Some(term) = stop_writes(node, drain).await else {
        return false;
    };
    // From the release on another pod may lead, and extend what falls due while the answer is
    // on its way.
    node.remove_due_until(unix_ms());
    // The API may be slow or gone: do not hang the shutdown on it.
    let released = match tokio::time::timeout(RELEASE_MAX, elector.release(me, term)).await {
        Ok(Ok(_)) => true,
        Ok(Err(e)) => {
            eprintln!("rations-server: releasing the lease failed: {e}");
            false
        }
        Err(_) => {
            eprintln!("rations-server: releasing the lease timed out");
            false
        }
    };
    node.fence();
    released
}

/// Stops the writes of `node`, whatever its role, for good: a new one fails with `UNAVAILABLE`, also
/// if the node is promoted later. Waits at most `drain` until those let in before have finished
/// and, if the node leads its partition, every replica that is in sync has the newest entry.
/// Returns the term of a node that leads (0 without elections).
///
/// A node with elections is stopped by [`shutdown_master`], which calls this.
///
/// ```
/// use std::sync::Arc;
/// use rations::db::{Config, Database};
/// use rations_server::{stop_writes, Node, DRAIN_MAX};
///
/// # tokio::runtime::Runtime::new()?.block_on(async {
/// let node = Arc::new(Node::new(Database::new(Config::default()), "a"));
/// assert_eq!(stop_writes(&node, DRAIN_MAX).await, Some(0));
/// node.close();
/// # });
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub async fn stop_writes(node: &Arc<Node>, drain: Duration) -> Option<u64> {
    let term = node.begin_drain();
    let deadline = Instant::now() + drain;
    loop {
        // Writes admitted before the drain have finished (and so are in the log), and every
        // in-sync replica has the newest entry.
        let latest = node.db.latest_lsn();
        let state = node.tracker.state(latest, latest, node.lag_max());
        // And every replica in sync was told that the master waits for it until the end of the
        // window of its last renewal: only those may take the released lease.
        let told = term
            .and_then(|term| node.write_window(term))
            .is_none_or(|(_, renewal)| node.tracker.all_named(latest, node.lag_max(), &renewal));
        // In this order: a pipelined write lets go of its admission only once its run is
        // queued for a write round (T110).
        let idle = node.writing.load(Ordering::Acquire) == 0 && node.write_rounds.idle();
        if (idle && (term.is_none() || (state.behind == 0 && told))) || Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    term
}

impl Node {
    /// Starts a clean shutdown: from now on the node takes no writes, but a master stays one and
    /// keeps feeding replicas. Returns its term, or `None` if it is not leading.
    pub(crate) fn begin_drain(&self) -> Option<u64> {
        let leads = self.is_leading();
        let mut cluster = self.cluster.write();
        cluster.draining = true;
        leads.then_some(cluster.term)
    }

    /// A master stops leading at once: its write window ends now.
    fn fence(&self) {
        self.cluster.write().valid_until = Some(Instant::now());
    }

    /// Takes the generation, and why and when it changed, from the lease (every pod
    /// reports the same values). A generation never goes back.
    pub(crate) fn observe_lease(&self, lease: &LeaseState) {
        let mut cluster = self.cluster.write();
        cluster.lease_expired = lease.term > 0 && lease.expired;
        if lease.term == 0 {
            return;
        }
        if lease.generation >= cluster.generation {
            cluster.generation = lease.generation;
            cluster.change_reason.clone_from(&lease.change_reason);
            cluster.change_unix_ms = lease.change_unix_ms;
            cluster.change_lsn = lease.change_lsn;
        }
    }

    /// The term and the renewal that the master's last verdict on this replica names.
    fn named_verdict(&self) -> Option<(u64, String)> {
        let verdict = self.verdict.lock();
        verdict.as_ref().map(|v| (v.term, v.renewal.clone()))
    }

    /// What a replica with `verdict` wants from the lease.
    fn succeed(&self, verdict: Option<&(u64, String)>) -> Intent {
        // Without a verdict, or with one that names no renewal, nothing matches.
        let (term, renewal) = verdict.map_or((0, ""), |(term, renewal)| (*term, renewal));
        let seen = self.seen_renewal.lock();
        Intent::Succeed {
            term,
            renewal: renewal_hash(renewal),
            saw_last: seen
                .as_ref()
                .is_some_and(|(t, r)| (*t, r.as_str()) == (term, renewal)),
        }
    }

    /// A replica saw `renewal` of `term` in the lease. A new one is reported to the master at once,
    /// for a verdict that names it.
    fn see_renewal(&self, term: u64, renewal: &str) {
        let mut seen = self.seen_renewal.lock();
        if seen
            .as_ref()
            .is_none_or(|(t, r)| (*t, r.as_str()) != (term, renewal))
        {
            *seen = Some((term, renewal.to_owned()));
            self.applied_notify.notify_one();
        }
    }

    /// The master of `term` named `renewal` on the replication stream (empty: none). It is
    /// reported at once unless the last verdict names it already. It is no verdict, and not a
    /// renewal that was seen in the lease: only the master's answer promises anything.
    pub(crate) fn hear_renewal(&self, term: u64, renewal: &str) {
        let named = |v: &crate::SyncVerdict| v.term == term && v.renewal == renewal;
        if !renewal.is_empty() && !self.verdict.lock().as_ref().is_some_and(named) {
            self.applied_notify.notify_one();
        }
    }

    /// Withdraws a replica's eligibility if the master's last verdict is older than
    /// `replica_lag_max`: the master stops waiting for a replica that silent, so it may be
    /// missing acknowledged writes. Not while `lease` still shows the renewal that the verdict
    /// names: until the write window of that renewal ends the master waits for this replica
    /// ([`Tracker::verdict`](crate::acks::Tracker::verdict)), and after it the master
    /// acknowledges nothing without it ([`Node::wait_for_replicas`]). Called only while the
    /// lease has not run out for this node: this keeps a replica from looking ready, while
    /// taking the lease over asks for more ([`Intent::Succeed`]).
    pub(crate) fn drop_stale_eligibility(&self, lease: &LeaseState) {
        if self.is_master() {
            return;
        }
        let stale = self.verdict.lock().as_ref().is_none_or(|verdict| {
            // A term has one holder and one process, so these two name the renewal.
            let same = !verdict.renewal.is_empty()
                && verdict.term == lease.term
                && lease.renewal.as_ref() == Some(&verdict.renewal);
            !same && verdict.at.elapsed() > self.acks.replica_lag_max
        });
        if stale {
            self.eligible.store(false, Ordering::Release);
        }
    }

    /// `true` if this node holds nothing that a restore could overwrite: it has never
    /// followed or led a master, and its database is empty.
    pub(crate) fn holds_no_data(&self) -> bool {
        self.data_term.load(Ordering::Acquire) == 0
            && self.db.latest_lsn() == 0
            && self.db.list_collections().is_empty()
    }

    /// `true` while a full sync replaces this node's data: it must not lead with a part of it.
    fn is_loading(&self) -> bool {
        self.loading.load(Ordering::Acquire)
    }

    /// `true` if this node may take an expired lease to restore the partition from S3: it
    /// is configured to restore and holds no data.
    pub(crate) fn may_restore(&self) -> bool {
        self.restore_enabled && !self.is_master() && !self.is_loading() && self.holds_no_data()
    }

    /// `true` if this node holds data that is not known to be in sync and may therefore not
    /// take the lease as a successor, yet is configured to restore from S3 (T050): the caller
    /// lets it do so once the partition has had no master for long enough.
    pub(crate) fn may_restore_orphaned(&self) -> bool {
        self.restore_enabled
            && !self.is_master()
            && !self.is_loading()
            && !self.is_eligible()
            && !self.holds_no_data()
    }

    /// `true` if this node started from a local snapshot (T067) and is not in sync: with no
    /// S3 to restore from, it may take the partition over when no master has appeared for
    /// long enough, with the data of its snapshot and a new generation. Not with an empty
    /// database of no history, which a replica that refused its master's data leaves: the
    /// pods that hold the data would then replace it with nothing.
    pub(crate) fn may_recover_locally(&self) -> bool {
        self.recovered
            && !self.restore_enabled
            && !self.is_master()
            && !self.is_loading()
            && !self.is_eligible()
            && (self.data_term.load(Ordering::Acquire) != 0
                || !self.db.list_collections().is_empty())
    }

    /// The end of the write window of the master of `term`, and the renewal it comes from.
    /// `None` if this node does not lead in `term`, has no lease, or restores the partition (it
    /// forgets its replicas when that is done).
    pub(crate) fn write_window(&self, term: u64) -> Option<(Instant, String)> {
        let cluster = self.cluster.read();
        if !cluster.master || cluster.term != term || cluster.restoring {
            return None;
        }
        cluster.valid_until.zip(cluster.renewal.clone())
    }

    /// A master renewed its lease (`renewal`): it may write until `valid_until`. `false` if this
    /// node is not the master of `term`.
    pub(crate) fn extend_lease(
        &self,
        term: u64,
        valid_until: Instant,
        renewal: Option<String>,
    ) -> bool {
        {
            let mut cluster = self.cluster.write();
            if !cluster.master || cluster.term != term {
                return false;
            }
            cluster.valid_until = Some(valid_until);
            cluster.renewal = renewal;
        }
        // The streams to the replicas name it.
        self.log_notify.notify_waiters();
        self.remove_due_until(unix_ms_at(valid_until));
        true
    }

    /// Makes this node the master of `term`, writing until `valid_until` (of `renewal`). With
    /// `require_eligible` it refuses (`false`) unless the node was in sync at its last
    /// contact. With `replace_data` (the lease was won to restore the partition) a node that
    /// holds data nobody may continue from has that data replaced by the restore (T050).
    /// Refuses while a full sync is being loaded.
    pub(crate) fn promote(
        &self,
        me: &Holder,
        term: u64,
        valid_until: Instant,
        renewal: Option<String>,
        require_eligible: bool,
        replace_data: bool,
    ) -> bool {
        let Some(_guard) = self.role_guard() else {
            return false;
        };
        if require_eligible && !self.is_eligible() {
            return false;
        }
        // Asked again under the guard: a full sync refused meanwhile has emptied the database.
        if replace_data && !self.restore_enabled && !self.may_recover_locally() {
            return false;
        }
        // A node with no data that has somewhere to restore from does so before it serves
        // anything; see `run_restore`. So does a node that holds data nobody
        // may continue from, and that won the lease only to restore (T050): its data is
        // replaced by the restore.
        let orphaned = replace_data && !require_eligible && self.may_restore_orphaned();
        let restoring = self.restore_enabled && (orphaned || self.holds_no_data());
        self.replace_on_restore.store(orphaned, Ordering::Release);
        if orphaned {
            eprintln!(
                "rations-server: {} holds data nobody may continue from (LSN {}); it restores the partition from S3 in term {term} and replaces that data",
                self.name,
                self.db.latest_lsn()
            );
        }
        let was_master = self.cluster.read().master;
        // The master before may have died while it altered an index: no more of that will come. The
        // replicas of that master have a part of the alter, so they must not resume.
        let undone = rations::registry::undo_unfinished_alters(&self.db);
        if undone {
            eprintln!(
                "rations-server: {} undoes an index alter that the master before did not finish",
                self.name
            );
        }
        let applied = self.applied_lsn.load(Ordering::Acquire);
        // A snapshot written under writes reflects entries past the LSN it reaches. Without all of
        // them the data is no prefix of a log, and replicas must not resume from it.
        let partial = self.db.snapshot_reflects_past(applied);
        if partial {
            eprintln!(
                "rations-server: {} leads from a snapshot written under writes: its replicas do a full sync",
                self.name
            );
        }
        // Its own writes follow: the snapshot it started from no longer describes its data.
        self.db.stop_resuming();
        // Before the node is the master, so no write or replication stream sees it half done.
        // A replica that was in sync continues the numbering of the master it followed, so
        // replicas of that master resume from this log instead of a full sync (T043).
        let old_term = self.data_term.load(Ordering::Acquire);
        // A node that holds no history of a master starts a new one; a replica continues the
        // history it followed, so its replicas can resume (T039).
        let inherits = !orphaned
            && !undone
            && !partial
            && !was_master
            && old_term != 0
            && self.epoch.load(Ordering::Acquire) != 0;
        if !inherits {
            self.epoch.store(crate::random_id(), Ordering::Release);
        }
        *self.shared_prefix.lock() = if !inherits {
            (0, 0)
        } else {
            self.db.align_log(applied);
            (old_term, applied)
        };
        // The database now defines this term; replicas of other terms resync from it.
        self.data_term.store(term, Ordering::Release);
        // From now on by its own clock, while it holds the lease.
        self.remove_due_until(unix_ms_at(valid_until));
        // Whatever the master before did to the slot table is found out before the first write.
        crate::hand_over::question_table(self);
        {
            let mut cluster = self.cluster.write();
            // Before a replica can report in this term: it would be forgotten with its verdict
            // still in its hands.
            self.tracker.reset(self.db.latest_lsn());
            cluster.master = true;
            cluster.restoring = restoring;
            cluster.valid_until = Some(valid_until);
            cluster.renewal = renewal;
            cluster.term = term;
            cluster.leader = Some(Leader {
                name: me.name.clone(),
                addr: me.addr.clone(),
            });
        }
        // A new master's replicas get all it holds, or it has just replaced its data.
        self.ahead_of_log.store(false, Ordering::Release);
        self.eligible.store(true, Ordering::Release);
        self.unfit();
        self.applied_lsn.store(0, Ordering::Release);
        self.follow.send_replace(None);
        self.log_notify.notify_waiters();
        true
    }

    /// Someone else leads (or nobody does): a master steps down, and a replica learns where
    /// to follow. `term` is the lease's; an older one is ignored.
    pub(crate) fn follow_leader(&self, leader: Option<Leader>, term: u64) {
        let mut stepped_down = false;
        let target = {
            let mut cluster = self.cluster.write();
            if term < cluster.term {
                return;
            }
            if cluster.master {
                eprintln!(
                    "rations-server: {} steps down: the lease is held by {} in term {term}",
                    self.name,
                    leader.as_ref().map_or("nobody", |l| l.name.as_str())
                );
                stepped_down = true;
                cluster.master = false;
                cluster.restoring = false;
                cluster.valid_until = None;
                cluster.renewal = None;
                // Its log is the numbering of its own term: that is how far its data goes.
                self.applied_lsn
                    .store(self.db.latest_lsn(), Ordering::Release);
                self.unfit();
                // Its data may hold entries the new master never had: not eligible until it
                // has resynced.
                self.eligible.store(false, Ordering::Release);
            }
            cluster.term = term;
            if leader.is_some() {
                cluster.leader = leader;
            }
            cluster
                .leader
                .as_ref()
                .filter(|l| !l.addr.is_empty())
                .map(|l| crate::Target {
                    addr: l.addr.clone(),
                    term,
                })
        };
        if stepped_down {
            // Until the new master tells its clock.
            self.remove_due_until(0);
        }
        self.follow.send_if_modified(|current| {
            if *current == target {
                false
            } else {
                *current = target;
                true
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;

    fn holder(name: &str) -> Holder {
        Holder::new(name, format!("{name}:1"))
    }

    #[test]
    fn marking_a_recovery_leaves_time_to_renew_the_lease() {
        let time = |lease, renew| {
            mark_time(&ElectionConfig {
                lease_duration: Duration::from_millis(lease),
                renew_interval: Duration::from_millis(renew),
                ..ElectionConfig::default()
            })
        };
        assert_eq!(time(10_000, 2000), Duration::from_secs(4));
        assert_eq!(time(10_000, 5000), Duration::from_millis(2500));
        for renew in 1..10_000 {
            let mark = time(10_000, renew);
            assert!(mark > Duration::ZERO, "no time with {renew} ms");
            assert!(mark <= Duration::from_secs(5), "{mark:?} with {renew} ms");
        }
    }

    #[test]
    fn an_attempt_leaves_time_for_another_one() {
        let time = |lease, renew| {
            attempt_time(&ElectionConfig {
                lease_duration: Duration::from_millis(lease),
                renew_interval: Duration::from_millis(renew),
                ..ElectionConfig::default()
            })
        };
        assert_eq!(time(2000, 500), Duration::from_millis(750));
        for renew in 1..=1000 {
            let both = Duration::from_millis(renew) + time(2000, renew) * 2;
            assert!(both <= Duration::from_secs(2), "{both:?} with {renew} ms");
        }
        // No room for two, but a healthy API still has time to answer.
        assert_eq!(time(2000, 1999), Duration::from_millis(500));
    }

    /// Another pod holds the lease, which runs out while the node still deals with its first look. Every
    /// later look fails at once.
    #[derive(Debug)]
    struct RunsOutMeanwhile {
        node: Arc<Node>,
        looks: AtomicUsize,
    }

    #[tonic::async_trait]
    impl LeaderElector for RunsOutMeanwhile {
        async fn try_lead(&self, _: &Holder, _: Intent) -> Result<LeaseState, ElectionError> {
            if self.looks.fetch_add(1, Ordering::SeqCst) > 0 {
                return Err(ElectionError("the API is away".to_owned()));
            }
            let (held, is_held) = std::sync::mpsc::channel();
            let node = Arc::clone(&self.node);
            std::thread::spawn(move || {
                // The node needs this to note what it saw.
                let _cluster = node.cluster.read();
                held.send(()).unwrap();
                std::thread::sleep(Duration::from_millis(50));
            });
            is_held.recv().unwrap();
            let lease = Record {
                holder: Some(holder("m")),
                term: 1,
                since_renew: Some(Duration::from_secs(10)),
                renewal: Some("r1".to_owned()),
                ..Record::unheld(Duration::from_secs(10))
            };
            Ok(lease.state())
        }

        async fn mark_restored(
            &self,
            _: &Holder,
            _: u64,
            _: u64,
        ) -> Result<LeaseState, ElectionError> {
            Err(ElectionError("not used".to_owned()))
        }

        async fn release(&self, _: &Holder, _: u64) -> Result<LeaseState, ElectionError> {
            Err(ElectionError("not used".to_owned()))
        }
    }

    /// The next regular look is an hour away.
    #[tokio::test]
    async fn a_replica_looks_at_once_if_the_lease_ran_out_meanwhile() {
        use rations::db::{Config, Database};
        let node = Arc::new(Node::elected(Database::new(Config::default()), "r"));
        let elector = Arc::new(RunsOutMeanwhile {
            node: Arc::clone(&node),
            looks: AtomicUsize::default(),
        });
        let config = ElectionConfig {
            lease_duration: Duration::from_secs(7200),
            renew_interval: Duration::from_secs(3600),
            ..ElectionConfig::default()
        };
        let election = run_election(node, Arc::clone(&elector) as _, holder("r"), config);
        let election = tokio::spawn(election);
        let start = Instant::now();
        while elector.looks.load(Ordering::SeqCst) < 2 {
            assert!(start.elapsed() < Duration::from_secs(20), "it waits");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // That look failed, and is not repeated before the regular time.
        tokio::time::sleep(Duration::from_millis(200)).await;
        election.abort();
        assert_eq!(elector.looks.load(Ordering::SeqCst), 2, "a busy loop");
    }

    /// As when a promotion hangs: the stop must get to the final snapshot all the same.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_shutdown_does_not_wait_for_a_promotion_that_hangs() {
        use rations::db::{Config, Database};
        let node = Arc::new(Node::elected(Database::new(Config::default()), "a"));
        let (let_go, held) = std::sync::mpsc::channel::<()>();
        let (tell, taken) = tokio::sync::oneshot::channel();
        let promoting = Arc::clone(&node);
        let promotion = std::thread::spawn(move || {
            let _guard = promoting.role_guard().unwrap();
            tell.send(()).unwrap();
            let _ = held.recv();
        });
        taken.await.unwrap();
        let elector = MemoryElector::new(Duration::from_secs(10));
        let me = holder("a");
        let stopped = shutdown_master(&node, elector.as_ref(), &me, DRAIN_MAX);
        let released = tokio::time::timeout(ROLE_MAX * 5, stopped).await;
        // Before any assertion, or a failed one would leave the wait behind.
        drop(let_go);
        promotion.join().unwrap();
        assert!(!released.expect("the shutdown hangs"));
    }

    /// With and without elections, and for good.
    #[tokio::test]
    async fn stopping_the_writes_waits_for_those_in_progress_and_refuses_the_next() {
        use rations::db::{Config, Database};
        let db = || Database::new(Config::default());
        let elected = Arc::new(Node::elected(db(), "a"));
        let me = holder("a");
        let elector = MemoryElector::new(Duration::from_secs(10));
        assert!(!shutdown_master(&elected, elector.as_ref(), &me, DRAIN_MAX).await);
        // A promotion that was too slow for the shutdown.
        elected.cluster.write().master = true;
        assert!(elected.check_writable().is_err());

        let fixed = Arc::new(Node::new(db(), "a"));
        let writing = fixed.check_writable().unwrap();
        let mut stopped = std::pin::pin!(stop_writes(&fixed, Duration::from_secs(20)));
        let early = tokio::time::timeout(Duration::from_millis(50), &mut stopped).await;
        assert!(early.is_err(), "a write still runs");
        let refused = fixed.check_writable().err().expect("a new write is let in");
        assert_eq!(refused.code(), tonic::Code::Unavailable);
        drop(writing);
        assert_eq!(stopped.await, Some(0));
        // Nor does a write that hangs hold the stop.
        fixed.writing.fetch_add(1, Ordering::AcqRel);
        stop_writes(&fixed, Duration::ZERO).await;
    }

    /// A replica that got its verdict `renewal` in term 1 longer ago than `replica_lag_max` looks
    /// at a live lease of `term` that shows the renewal `r2`: is it still eligible?
    fn eligible_after(renewal: &str, term: u64) -> bool {
        use rations::db::{Config, Database};
        let node = Node::elected(Database::new(Config::default()), "r").with_ack_config(
            crate::AckConfig {
                replica_lag_max: Duration::from_millis(50),
                ..crate::AckConfig::default()
            },
        );
        let lease = Record {
            holder: Some(holder("m")),
            term,
            since_renew: Some(Duration::ZERO),
            renewal: Some("r2".to_owned()),
            ..Record::unheld(Duration::from_secs(10))
        }
        .state();
        node.eligible.store(true, Ordering::Release);
        *node.verdict.lock() = Some(crate::SyncVerdict {
            at: Instant::now(),
            term: 1,
            renewal: renewal.to_owned(),
        });
        // A fresh verdict keeps it eligible, whatever it names.
        node.drop_stale_eligibility(&lease);
        assert!(node.is_eligible(), "{renewal:?}");
        std::thread::sleep(Duration::from_millis(80));
        node.drop_stale_eligibility(&lease);
        node.is_eligible()
    }

    #[test]
    fn a_replica_loses_eligibility_when_the_master_stops_giving_verdicts() {
        // The master has renewed since, or somebody else leads.
        assert!(!eligible_after("r1", 1));
        assert!(!eligible_after("r2", 2));
    }

    #[test]
    fn a_verdict_without_a_renewal_counts_for_the_lag_limit_only() {
        // From a master of an older version, or one that would not wait for this replica.
        assert!(!eligible_after("", 1));
    }

    #[test]
    fn a_verdict_for_the_renewal_in_the_lease_does_not_age() {
        assert!(eligible_after("r2", 1));
    }

    /// So that it may restore like any pod that is not in sync.
    #[tokio::test]
    async fn a_replica_refused_a_free_lease_is_not_eligible_any_more() {
        use rations::db::{Config, Database};
        let config = ElectionConfig::default();
        let lease = MemoryElector::new(config.lease_duration);
        let master = holder("m");
        lease.try_lead(&master, Intent::Initial).await.unwrap();
        lease.release(&master, 1).await.unwrap();
        let node = Arc::new(Node::elected(Database::new(Config::default()), "r"));
        node.eligible.store(true, Ordering::Release);
        *node.verdict.lock() = Some(crate::SyncVerdict {
            at: Instant::now(),
            term: 1,
            renewal: "an earlier one".to_owned(),
        });
        let mut state = TickState::default();
        tick(&node, lease.as_ref(), &holder("r"), &config, &mut state).await;
        assert!(!node.is_eligible() && !node.is_master());
    }

    #[test]
    fn a_restoring_master_has_no_write_window() {
        use rations::db::{Config, Database};
        let node = Node::elected(Database::new(Config::default()), "m").with_restore();
        let until = Instant::now() + Duration::from_secs(10);
        assert!(node.promote(&holder("m"), 1, until, Some("r1".into()), false, true));
        assert!(node.is_restoring());
        assert_eq!(node.write_window(1), None);
        assert!(node.finish_restore(1, String::new()));
        assert_eq!(node.write_window(1), Some((until, "r1".to_owned())));
        assert_eq!(node.write_window(2), None);
    }

    #[tokio::test]
    async fn each_renewal_in_memory_has_its_own_name() {
        let lease = MemoryElector::new(Duration::from_secs(10));
        let (a, b) = (holder("a"), holder("b"));
        let first = lease.try_lead(&a, Intent::Initial).await.unwrap().renewal;
        assert!(first.is_some());
        let seen = lease.try_lead(&b, Intent::Campaign).await.unwrap().renewal;
        assert_eq!(seen, first);
        let second = lease.try_lead(&a, Intent::Campaign).await.unwrap().renewal;
        assert!(second.is_some() && second != first);
        assert_eq!(lease.release(&a, 1).await.unwrap().renewal, None);
    }

    #[tokio::test]
    async fn status_reports_waiting_after_the_holder_expires() {
        use crate::pb::{admin_server::Admin, ClusterStatusRequest};
        use crate::service::AdminService;
        use rations::{db::Database, schema::Schema};
        let config = ElectionConfig::default();
        let lease = MemoryElector::new(config.lease_duration);
        let old = holder("old");
        lease.try_lead(&old, Intent::Initial).await.unwrap();
        let db = Database::new(Default::default());
        db.create_collection("items", Schema::new()).unwrap();
        let node = Arc::new(Node::elected(db, "behind"));
        let me = holder("behind");
        let mut state = TickState::default();
        let admin = AdminService::new(node.clone());
        let status = || async {
            admin
                .cluster_status(tonic::Request::new(ClusterStatusRequest::default()))
                .await
                .unwrap()
                .into_inner()
                .partitions
                .remove(0)
        };

        tick(&node, lease.as_ref(), &me, &config, &mut state).await;
        assert!(!status().await.waiting_for_eligible_replica);
        lease.inner.lock().renewed = Some(Instant::now() - config.lease_duration);
        tick(&node, lease.as_ref(), &me, &config, &mut state).await;
        let waiting = status().await;
        assert!(waiting.waiting_for_eligible_replica);
        assert!(waiting.master.is_empty());
        assert_eq!(waiting.generation, 1);

        lease
            .try_lead(&holder("eligible"), Intent::Campaign)
            .await
            .unwrap();
        tick(&node, lease.as_ref(), &me, &config, &mut state).await;
        let recovered = status().await;
        assert!(!recovered.waiting_for_eligible_replica);
        assert_eq!(recovered.master, "eligible");
        assert_eq!(recovered.generation, 2);
    }

    #[tokio::test]
    async fn first_acquisition_is_term_one_without_a_failover() {
        let lease = MemoryElector::new(Duration::from_secs(10));
        let a = holder("a");
        let state = lease.try_lead(&a, Intent::Initial).await.unwrap();
        assert_eq!(state.holder.as_ref(), Some(&a));
        assert_eq!((state.term, state.generation), (1, 1));
        assert_eq!(state.change_reason, "");
        assert_eq!(state.change_unix_ms, 0);
        assert!(!state.expired);
    }

    #[tokio::test]
    async fn a_live_lease_cannot_be_taken_and_a_renewal_keeps_the_term() {
        let lease = MemoryElector::new(Duration::from_secs(10));
        let (a, b) = (holder("a"), holder("b"));
        lease.try_lead(&a, Intent::Campaign).await.unwrap();
        let seen = lease.try_lead(&b, Intent::Campaign).await.unwrap();
        assert_eq!(seen.holder.as_ref(), Some(&a));
        let renewed = lease.try_lead(&a, Intent::Campaign).await.unwrap();
        assert_eq!(renewed.term, 1);
        assert_eq!(lease.terms(), vec![(1, "a".to_owned())]);
    }

    #[tokio::test]
    async fn an_expired_lease_goes_to_a_campaigner_with_a_new_term_and_generation() {
        let lease = MemoryElector::new(Duration::from_millis(30));
        let (a, b, c) = (holder("a"), holder("b"), holder("c"));
        lease.try_lead(&a, Intent::Initial).await.unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;
        // Not allowed to campaign: only reads (and only an unheld lease may be taken).
        let seen = lease.try_lead(&c, Intent::Initial).await.unwrap();
        assert_eq!(seen.holder.as_ref(), Some(&a));
        assert!(seen.expired);
        let before = unix_ms();
        let state = lease.try_lead(&b, Intent::Campaign).await.unwrap();
        assert_eq!(state.holder.as_ref(), Some(&b));
        assert_eq!((state.term, state.generation), (2, 2));
        assert_eq!(state.change_reason, REASON_FAILOVER);
        assert!(state.change_unix_ms >= before);
        // The old holder is not the holder any more, even with its name.
        let old = lease.try_lead(&a, Intent::Campaign).await.unwrap();
        assert_eq!(old.holder.as_ref(), Some(&b));
        assert_eq!(
            lease.terms(),
            vec![(1, "a".to_owned()), (2, "b".to_owned())]
        );
    }

    #[tokio::test]
    async fn a_restoring_pod_takes_an_expired_lease_and_marks_the_restore() {
        let lease = MemoryElector::new(Duration::from_millis(30));
        let (a, b, c) = (holder("a"), holder("b"), holder("c"));
        lease.try_lead(&a, Intent::Initial).await.unwrap();
        // A live lease cannot be taken, restore or not.
        let seen = lease.try_lead(&c, Intent::Restore).await.unwrap();
        assert_eq!(seen.holder.as_ref(), Some(&a));
        tokio::time::sleep(Duration::from_millis(60)).await;
        // An expired one can, with a new term but the same generation: nothing is known to
        // be lost until the restore says how much.
        let state = lease.try_lead(&c, Intent::Restore).await.unwrap();
        assert_eq!(state.holder.as_ref(), Some(&c));
        assert_eq!((state.term, state.generation), (2, 1));
        assert_eq!((state.change_reason.as_str(), state.change_lsn), ("", 0));
        // Only the holder of that term can mark the restore.
        assert!(lease.mark_restored(&b, 2, 9).await.is_err());
        assert!(lease.mark_restored(&c, 1, 9).await.is_err());
        let before = unix_ms();
        let state = lease.mark_restored(&c, 2, 77).await.unwrap();
        assert_eq!((state.term, state.generation), (2, 2));
        assert_eq!(state.change_reason, REASON_RESTORE);
        assert_eq!(state.change_lsn, 77);
        assert!(state.change_unix_ms >= before);
        // A later failover forgets the LSN.
        tokio::time::sleep(Duration::from_millis(60)).await;
        let state = lease.try_lead(&b, Intent::Campaign).await.unwrap();
        assert_eq!((state.term, state.generation), (3, 3));
        assert_eq!(
            (state.change_reason.as_str(), state.change_lsn),
            (REASON_FAILOVER, 0)
        );
    }

    #[tokio::test]
    async fn a_restarted_pod_does_not_inherit_its_earlier_lease() {
        let lease = MemoryElector::new(Duration::from_secs(10));
        let before = holder("a");
        lease.try_lead(&before, Intent::Campaign).await.unwrap();
        // Same name, new process (new instance id): not the holder.
        let after = holder("a");
        let state = lease.try_lead(&after, Intent::Campaign).await.unwrap();
        assert_eq!(state.holder.as_ref(), Some(&before));
        assert_ne!(before.instance, after.instance);
    }

    #[tokio::test]
    async fn observing_changes_nothing_and_cut_off_nodes_fail() {
        let lease = MemoryElector::new(Duration::from_secs(10));
        let a = holder("a");
        let state = lease.try_lead(&a, Intent::Observe).await.unwrap();
        assert_eq!(state.term, 0);
        assert!(state.holder.is_none());
        assert!(state.expired);
        lease.cut_off("a");
        assert!(lease.try_lead(&a, Intent::Campaign).await.is_err());
        lease.restore("a");
        assert!(lease.try_lead(&a, Intent::Campaign).await.is_ok());
    }

    /// However many candidates race, each term has exactly one holder and terms only grow.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn racing_candidates_never_share_a_term() {
        let lease = MemoryElector::new(Duration::from_millis(5));
        // Candidates poll at different speeds, so the slower ones let their lease run out.
        let mut tasks = Vec::new();
        for i in 0..4 {
            let lease = Arc::clone(&lease);
            tasks.push(tokio::spawn(async move {
                let me = holder(&format!("n{i}"));
                for _ in 0..100 {
                    let _ = lease.try_lead(&me, Intent::Campaign).await;
                    tokio::time::sleep(Duration::from_millis(2 + 4 * i)).await;
                }
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        let terms = lease.terms();
        assert!(terms.len() > 1, "the lease should have changed hands");
        for (i, (term, _)) in terms.iter().enumerate() {
            assert_eq!(*term, i as u64 + 1, "terms are consecutive and unique");
        }
    }
}

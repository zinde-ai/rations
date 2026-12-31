//! The Kubernetes implementation of [`LeaderElector`]: the lease is a
//! `coordination.k8s.io/v1` `Lease` object, named
//! `<release>-p<n>-leader` by the Helm chart.
//!
//! Mapping: `holderIdentity` is the pod name, `leaseTransitions` is the term minus one,
//! `renewTime` and `leaseDurationSeconds` say when the lease runs out. What Kubernetes has
//! no field for goes into annotations (`rations.io/...`): the holder's address and process
//! id, the generation, and the time and reason of its last change. Every change is a
//! `create` or a `replace` that carries the `resourceVersion` it read, so of two candidates
//! that race, one gets a `409 Conflict` and sees the winner on its next read.
//!
//! **Clocks of different nodes are never compared.** An elector remembers the last renewal it
//! saw (holder, process id, term and `renewTime`) and when, by its own monotonic clock, it first
//! saw it. The lease has run out once the same renewal has stood for a whole lease.
//! `renewTime` is only compared for equality; its value is for `kubectl`. Other edits of the
//! object are no renewal. The first look at a lease counts as one: a pod that starts waits
//! a whole lease before it takes over from a holder, also from one that died long ago. A lease
//! without a holder is free at once.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use k8s_openapi::api::coordination::v1::{Lease, LeaseSpec};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::MicroTime;
use k8s_openapi::jiff::Timestamp;
use kube::api::{Api, PostParams};
use kube::Client;
use parking_lot::Mutex;

use crate::election::{
    decide, unix_ms, Decision, ElectionError, Holder, Intent, LeaderElector, LeaseState, Record,
};

const ANN_ADDR: &str = "rations.io/holder-address";
const ANN_INSTANCE: &str = "rations.io/holder-instance";
const ANN_GENERATION: &str = "rations.io/generation";
const ANN_REASON: &str = "rations.io/change-reason";
const ANN_CHANGED: &str = "rations.io/change-unix-ms";
const ANN_CHANGE_LSN: &str = "rations.io/change-lsn";
/// The last renewal before a release, as `term:name`: the release overwrites `renewTime`. An older
/// version keeps the annotation when it releases, so the term says whether it is about this release.
const ANN_RELEASED: &str = "rations.io/released-renewal";

/// A renewal as it is stored: as long as nothing of this changes, the holder has not renewed.
#[derive(Debug, Eq, PartialEq)]
struct Renewal {
    /// The name and the process id of the holder.
    holder: Option<(String, u64)>,
    term: u64,
    renew_time: Option<MicroTime>,
}

/// A lease kept in a Kubernetes `Lease` object. Clones share what they have seen of it, so
/// use one elector and its clones for the whole life of a pod.
#[derive(Clone)]
pub struct KubeElector {
    api: Api<Lease>,
    name: String,
    lease_duration: Duration,
    /// The renewal seen last, and when it was first seen.
    seen: Arc<Mutex<Option<(Renewal, Instant)>>>,
}

impl fmt::Debug for KubeElector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KubeElector")
            .field("name", &self.name)
            .field("lease_duration", &self.lease_duration)
            .finish_non_exhaustive()
    }
}

impl KubeElector {
    /// An elector for the `Lease` called `name` in `namespace`. The object is created by
    /// the first candidate. `lease_duration` is written into it (rounded up to whole
    /// seconds, the unit Kubernetes has).
    pub fn new(
        client: Client,
        namespace: &str,
        name: impl Into<String>,
        lease_duration: Duration,
    ) -> Self {
        Self {
            api: Api::namespaced(client, namespace),
            name: name.into(),
            lease_duration,
            seen: Arc::default(),
        }
    }

    fn duration_seconds(&self) -> i32 {
        let whole = self.lease_duration.as_secs();
        let rounded = whole + u64::from(self.lease_duration.subsec_nanos() > 0);
        i32::try_from(rounded).unwrap_or(i32::MAX).max(1)
    }

    /// Reads the lease; `None` if the object does not exist yet.
    async fn read(&self) -> Result<Option<(Lease, Record)>, ElectionError> {
        let lease = self.api.get_opt(&self.name).await.map_err(error)?;
        Ok(lease.map(|lease| {
            let mut record = record_of(&lease, self.lease_duration);
            record.since_renew = Some(self.since_renew(&lease, &record));
            (lease, record)
        }))
    }

    /// How long the renewal in `lease`, which was just read into `record`, has been known here.
    /// The time runs from after the read, so it never begins before the renewal: the holder,
    /// which counts from before it renews, has stopped writing when the lease runs out here.
    fn since_renew(&self, lease: &Lease, record: &Record) -> Duration {
        let renewal = Renewal {
            holder: record.holder.as_ref().map(|h| (h.name.clone(), h.instance)),
            term: record.term,
            renew_time: lease.spec.as_ref().and_then(|s| s.renew_time.clone()),
        };
        let mut seen = self.seen.lock();
        match &*seen {
            Some((last, since)) if *last == renewal => since.elapsed(),
            _ => {
                *seen = Some((renewal, Instant::now()));
                Duration::ZERO
            }
        }
    }

    /// The lease as it stands now, after a failed write (someone else got in first).
    async fn reread(&self) -> Result<LeaseState, ElectionError> {
        match self.read().await? {
            Some((_, record)) => Ok(record.state()),
            None => Ok(Record::unheld(self.lease_duration).state()),
        }
    }

    /// The object that stores `record`, based on `base` (which carries the
    /// `resourceVersion`, so a write on top of a changed lease is refused). `acquired` is
    /// `true` when the holder just changed.
    fn object(&self, base: Option<&Lease>, record: &Record, acquired: bool) -> Lease {
        let now = MicroTime(Timestamp::now());
        let mut lease = base.cloned().unwrap_or_default();
        lease.metadata.name = Some(self.name.clone());
        lease.metadata.annotations = Some(annotations(record, base));
        let previous = lease.spec.take().unwrap_or_default();
        lease.spec = Some(LeaseSpec {
            // A released lease has an empty holder.
            holder_identity: Some(
                record
                    .holder
                    .as_ref()
                    .map_or(String::new(), |h| h.name.clone()),
            ),
            lease_duration_seconds: Some(self.duration_seconds()),
            lease_transitions: Some(
                i32::try_from(record.term.saturating_sub(1)).unwrap_or(i32::MAX),
            ),
            renew_time: Some(now.clone()),
            acquire_time: if acquired {
                Some(now)
            } else {
                previous.acquire_time
            },
            ..previous
        });
        lease
    }
}

/// Names the renewal in `lease`, as the API server has stored it ([`LeaseState::renewal`]).
fn renewal_of(lease: &Lease) -> Option<String> {
    let time = lease.spec.as_ref()?.renew_time.as_ref()?;
    Some(time.0.as_microsecond().to_string())
}

fn error(e: kube::Error) -> ElectionError {
    ElectionError(e.to_string())
}

fn is_conflict(e: &kube::Error) -> bool {
    matches!(e, kube::Error::Api(status) if status.code == 409)
}

fn annotation(lease: &Lease, key: &str) -> Option<String> {
    lease.metadata.annotations.as_ref()?.get(key).cloned()
}

fn annotations(record: &Record, base: Option<&Lease>) -> BTreeMap<String, String> {
    let mut map = base
        .and_then(|l| l.metadata.annotations.clone())
        .unwrap_or_default();
    if let Some(holder) = &record.holder {
        map.insert(ANN_ADDR.to_owned(), holder.addr.clone());
        map.insert(ANN_INSTANCE.to_owned(), format!("{:x}", holder.instance));
    }
    map.insert(ANN_GENERATION.to_owned(), record.generation.to_string());
    map.insert(ANN_REASON.to_owned(), record.change_reason.clone());
    map.insert(ANN_CHANGED.to_owned(), record.change_unix_ms.to_string());
    map.insert(ANN_CHANGE_LSN.to_owned(), record.change_lsn.to_string());
    if let (None, Some(renewal)) = (&record.holder, &record.released_renewal) {
        map.insert(
            ANN_RELEASED.to_owned(),
            format!("{}:{renewal}", record.term),
        );
    }
    map
}

/// Reads a stored lease into the shared [`Record`], without the age of the last renewal: the
/// object does not tell it ([`KubeElector::since_renew`]).
fn record_of(lease: &Lease, fallback_duration: Duration) -> Record {
    let spec = lease.spec.clone().unwrap_or_default();
    let holder = spec
        .holder_identity
        .filter(|name| !name.is_empty())
        .map(|name| Holder {
            name,
            addr: annotation(lease, ANN_ADDR).unwrap_or_default(),
            instance: annotation(lease, ANN_INSTANCE)
                .and_then(|s| u64::from_str_radix(&s, 16).ok())
                .unwrap_or(0),
        });
    let lease_duration = spec
        .lease_duration_seconds
        .and_then(|s| u64::try_from(s).ok())
        .map_or(fallback_duration, Duration::from_secs);
    let held = holder.is_some();
    // A lease object nobody has held (for example one the Helm chart created empty)
    // has no transitions and no holder: term 0, so the first pod may take it.
    let term = match spec.lease_transitions {
        Some(t) => u64::try_from(t).unwrap_or(0) + 1,
        None if held => 1,
        None => 0,
    };
    let released_renewal = annotation(lease, ANN_RELEASED)
        .filter(|_| !held)
        .and_then(|value| {
            let (of, renewal) = value.split_once(':')?;
            (of.parse() == Ok(term)).then(|| renewal.to_owned())
        });
    Record {
        holder,
        term,
        generation: annotation(lease, ANN_GENERATION)
            .and_then(|s| s.parse().ok())
            .unwrap_or(1),
        change_reason: annotation(lease, ANN_REASON).unwrap_or_default(),
        change_unix_ms: annotation(lease, ANN_CHANGED)
            .and_then(|s| s.parse().ok())
            .unwrap_or(0),
        change_lsn: annotation(lease, ANN_CHANGE_LSN)
            .and_then(|s| s.parse().ok())
            .unwrap_or(0),
        since_renew: None,
        // In a released lease `renewTime` is the time of the release.
        renewal: renewal_of(lease).filter(|_| held),
        released_renewal,
        lease_duration,
    }
}

#[tonic::async_trait]
impl LeaderElector for KubeElector {
    async fn try_lead(&self, me: &Holder, intent: Intent) -> Result<LeaseState, ElectionError> {
        let found = self.read().await?;
        let record = match &found {
            Some((_, record)) => record.clone(),
            None => Record::unheld(self.lease_duration),
        };
        let base = found.as_ref().map(|(lease, _)| lease);
        let (mut next, acquired) = match decide(&record, me, intent) {
            Decision::Keep => return Ok(record.state()),
            Decision::Renew => (
                Record {
                    since_renew: Some(Duration::ZERO),
                    ..record.clone()
                },
                false,
            ),
            Decision::Acquire => (record.acquired(me, unix_ms()), true),
            Decision::AcquireForRestore => (record.acquired_for_restore(me), true),
        };
        let lease = self.object(base, &next, acquired);
        let written = match base {
            None => self.api.create(&PostParams::default(), &lease).await,
            Some(_) => {
                self.api
                    .replace(&self.name, &PostParams::default(), &lease)
                    .await
            }
        };
        match written {
            Ok(stored) => {
                next.renewal = renewal_of(&stored);
                Ok(next.state())
            }
            // Someone else created or changed it between our read and our write: they won.
            Err(e) if is_conflict(&e) => {
                // Someone else changed the object first. If it still says we hold it, our
                // renewal was not written: report a failure, so the master does not extend
                // its write window on a renewal that never happened.
                let state = self.reread().await?;
                // A lease that is still free for a replica was not taken by anybody: try again,
                // rather than tell the replica that it may not have it.
                if matches!(intent, Intent::Succeed { .. }) && state.expired {
                    return Err(ElectionError("the lease changed meanwhile".to_owned()));
                }
                if state
                    .holder
                    .as_ref()
                    .is_some_and(|h| h.name == me.name && h.instance == me.instance)
                {
                    return Err(ElectionError(
                        "the lease changed during the renewal".to_owned(),
                    ));
                }
                Ok(state)
            }
            Err(e) => Err(error(e)),
        }
    }

    async fn mark_restored(
        &self,
        me: &Holder,
        term: u64,
        lsn: u64,
    ) -> Result<LeaseState, ElectionError> {
        let Some((base, record)) = self.read().await? else {
            return Err(ElectionError("the lease does not exist".to_owned()));
        };
        if !record.held_by(me, term) {
            return Err(ElectionError(format!(
                "{} does not hold the lease in term {term}",
                me.name
            )));
        }
        let mut next = record.restored(lsn, unix_ms());
        let lease = self.object(Some(&base), &next, false);
        // A write on top of a changed lease is refused (`resourceVersion`): then the caller
        // looks again and finds out whether it still leads.
        let stored = self
            .api
            .replace(&self.name, &PostParams::default(), &lease)
            .await
            .map_err(error)?;
        next.renewal = renewal_of(&stored);
        Ok(next.state())
    }

    async fn release(&self, me: &Holder, term: u64) -> Result<LeaseState, ElectionError> {
        let Some((base, record)) = self.read().await? else {
            return Err(ElectionError("the lease does not exist".to_owned()));
        };
        if !record.held_by(me, term) {
            return Err(ElectionError(format!(
                "{} does not hold the lease in term {term}",
                me.name
            )));
        }
        let next = record.released();
        let lease = self.object(Some(&base), &next, false);
        // A write on top of a changed lease is refused: then somebody else took it already.
        self.api
            .replace(&self.name, &PostParams::default(), &lease)
            .await
            .map_err(error)?;
        Ok(next.state())
    }
}

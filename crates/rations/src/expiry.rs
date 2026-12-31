//! Per-record expiry (time to live) and removal of due records.
//!
//! Times are absolute wall-clock instants, kept internally as whole milliseconds
//! since the Unix epoch, so they can be saved in snapshots. A record
//! with expiry time `t` is expired once the clock reads `t` or later.

use std::fmt::Debug;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// A source of the current wall-clock time, used to decide which records have expired.
///
/// The database uses [`SystemClock`] by default; tests can install a [`ManualClock`]
/// to control time.
pub trait Clock: Send + Sync + Debug {
    /// The current time.
    fn now(&self) -> SystemTime;
}

/// The operating system's wall clock.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> SystemTime {
        SystemTime::now()
    }
}

/// A clock that only moves when told to. Useful in tests.
///
/// ```
/// use std::time::{Duration, UNIX_EPOCH};
/// use rations::expiry::{Clock, ManualClock};
///
/// let clock = ManualClock::new(UNIX_EPOCH);
/// clock.advance(Duration::from_secs(5));
/// assert_eq!(clock.now(), UNIX_EPOCH + Duration::from_secs(5));
/// ```
#[derive(Debug, Default)]
pub struct ManualClock {
    millis: AtomicU64,
}

impl ManualClock {
    /// A clock stopped at `start`, truncated to whole milliseconds. Times before the
    /// Unix epoch read as the epoch, times after the year 9999 as its end.
    pub fn new(start: SystemTime) -> Self {
        Self {
            millis: AtomicU64::new(to_millis(start)),
        }
    }

    /// Moves the clock forward by `by` (whole milliseconds, capped at the end of the
    /// year 9999).
    pub fn advance(&self, by: Duration) {
        let by = duration_millis(by);
        let mut now = self.millis.load(Ordering::SeqCst);
        while let Err(actual) = self.millis.compare_exchange_weak(
            now,
            now.saturating_add(by).min(MAX_MILLIS),
            Ordering::SeqCst,
            Ordering::SeqCst,
        ) {
            now = actual;
        }
    }

    /// Sets the clock to `time`.
    pub fn set(&self, time: SystemTime) {
        self.millis.store(to_millis(time), Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now(&self) -> SystemTime {
        UNIX_EPOCH + Duration::from_millis(self.millis.load(Ordering::SeqCst))
    }
}

/// The latest time handled, in milliseconds since the Unix epoch: the end of the
/// year 9999, which every platform's [`SystemTime`] can represent. Later times are
/// lowered to it.
pub(crate) const MAX_MILLIS: u64 = 253_402_300_799_999;

/// Milliseconds since the Unix epoch, capped at [`MAX_MILLIS`]; times before the
/// epoch read as `0`.
pub(crate) fn to_millis(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .map_or(0, duration_millis)
        .min(MAX_MILLIS)
}

/// Whole milliseconds of `duration`, saturating at `u64::MAX`.
pub(crate) fn duration_millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Which due records a database keeps, and what it does with a logged change of a record that is
/// gone. Shared by the database and its collections.
#[derive(Debug)]
pub(crate) struct DueRule {
    /// See [`Database::keep_due_after`](crate::db::Database::keep_due_after).
    until: AtomicU64,
    /// The [`Switch`]es of [`Database::hold_due`](crate::db::Database::hold_due) that live.
    holds: AtomicUsize,
    /// Those of [`Database::refuse_missing`](crate::db::Database::refuse_missing).
    refusals: AtomicUsize,
}

impl DueRule {
    pub(crate) fn new(until: u64) -> Self {
        Self {
            until: AtomicU64::new(until),
            holds: AtomicUsize::new(0),
            refusals: AtomicUsize::new(0),
        }
    }

    pub(crate) fn set_until(&self, time: u64) {
        self.until.store(time, Ordering::Release);
    }

    /// At `now`, the records that are due at this time may be removed; those due later are kept.
    pub(crate) fn removal_time(&self, now: u64) -> u64 {
        if self.holds.load(Ordering::Acquire) > 0 {
            return 0;
        }
        now.min(self.until.load(Ordering::Acquire))
    }

    pub(crate) fn refuses_missing(&self) -> bool {
        self.refusals.load(Ordering::Acquire) > 0
    }

    pub(crate) fn holds(&self) -> &AtomicUsize {
        &self.holds
    }

    pub(crate) fn refusals(&self) -> &AtomicUsize {
        &self.refusals
    }
}

/// Keeps something switched on in a [`Database`](crate::db::Database) until it is dropped: see
/// [`Database::hold_due`](crate::db::Database::hold_due) and
/// [`Database::refuse_missing`](crate::db::Database::refuse_missing). It stays on until the last
/// one of its kind is gone.
#[derive(Debug)]
#[must_use = "it is switched off again when this value is dropped"]
pub struct Switch {
    rule: Arc<DueRule>,
    count: fn(&DueRule) -> &AtomicUsize,
}

impl Switch {
    pub(crate) fn on(rule: &Arc<DueRule>, count: fn(&DueRule) -> &AtomicUsize) -> Self {
        count(rule).fetch_add(1, Ordering::AcqRel);
        Self {
            rule: Arc::clone(rule),
            count,
        }
    }
}

impl Drop for Switch {
    fn drop(&mut self) {
        (self.count)(&self.rule).fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manual_clock_moves_only_when_told() {
        let clock = ManualClock::new(UNIX_EPOCH + Duration::from_millis(1500));
        assert_eq!(to_millis(clock.now()), 1500);
        clock.advance(Duration::from_micros(2_999));
        assert_eq!(to_millis(clock.now()), 1502);
        clock.set(UNIX_EPOCH);
        assert_eq!(to_millis(clock.now()), 0);
        clock.advance(Duration::MAX);
        assert_eq!(to_millis(clock.now()), MAX_MILLIS);
        assert!(to_millis(SystemClock.now()) > 0);
    }
}

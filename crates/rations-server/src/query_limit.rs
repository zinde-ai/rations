//! The time limit of a search, an aggregation or the opening of a cursor: its `timeout_ms` or the
//! deadline of the client's call, whichever passes first.
//!
//! The pod that a client asks fixes the limit once, when it gets the call ([`QueryLimit::of_call`]),
//! and runs the call under it ([`QueryLimit::hold`]). Every step finds it with
//! [`QueryLimit::current`]: the library ends its work at it, work that still waits for a blocking
//! thread never begins (`service::blocking`), and a call to another pod takes along the time that is
//! left ([`QueryLimit::mark`]), which that pod holds its part to ([`QueryLimit::of_part`]). Clocks of
//! pods differ, so no moment is sent. The limit among the words of a query does not count: a pod of
//! an earlier version sends it, and does not expect the error.
//!
//! What runs without a limit, such as every write, is not changed by this.

use std::future::Future;
use std::time::{Duration, Instant};

use rations::wire::Deadline;
use rations_proto::{TIME_LIMIT, TIME_LIMIT_CLIENT, TIME_LIMIT_QUERY};
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::{Code, Request, Status};

use crate::acks::AckConfig;

/// The metadata key of the time that a query has left, in microseconds, in calls between pods.
pub(crate) const TIME_LEFT: &str = "x-rations-time-left";

/// The message of a step that ended at the limit. The pod that the client asked says instead which
/// limit it was ([`QueryLimit::hold`]).
pub(crate) const TIME_UP: &str = "the time that the query had left has passed";

/// A longer limit counts as this one, so that adding it to an `Instant` cannot overflow.
const LONGEST: Duration = Duration::from_secs(365 * 24 * 3600);

tokio::task_local! {
    /// The limit of the query whose future is being polled, or whose work runs on this thread.
    static LIMIT: QueryLimit;
}

/// Where a limit comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Source {
    /// The `timeout_ms` of the query, with its value.
    Query(u64),
    /// The deadline of the client's call.
    Client,
    /// The pod that asked for a part of the query.
    Pod,
}

#[derive(Clone, Copy, Debug)]
struct Limit {
    start: Instant,
    time: Duration,
    source: Source,
}

impl Limit {
    fn left(&self) -> Duration {
        self.time.saturating_sub(self.start.elapsed())
    }

    /// The error for whoever asked this pod.
    fn error(&self) -> Status {
        let (text, which) = match self.source {
            Source::Pod => return time_up(),
            Source::Query(ms) => (
                format!("the query did not finish within its timeout_ms of {ms}"),
                TIME_LIMIT_QUERY,
            ),
            Source::Client => (
                "the query did not finish before the deadline of the client's call".to_owned(),
                TIME_LIMIT_CLIENT,
            ),
        };
        let mut metadata = MetadataMap::new();
        metadata.insert(TIME_LIMIT, MetadataValue::from_static(which));
        Status::with_metadata(Code::DeadlineExceeded, text, metadata)
    }
}

fn time_up() -> Status {
    Status::deadline_exceeded(TIME_UP)
}

/// The time limit of a query; the default is none.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct QueryLimit(Option<Limit>);

impl QueryLimit {
    /// The limit of a client's call with this `metadata` and `timeout_ms`, counted from now. Of two
    /// that pass at the same moment it is `timeout_ms`.
    pub(crate) fn of_call(
        acks: &AckConfig,
        metadata: &MetadataMap,
        timeout_ms: Option<u64>,
    ) -> Self {
        let start = Instant::now();
        // The parser of the query refuses what is out of range.
        let own = timeout_ms.filter(|&ms| ms > 0 && i64::try_from(ms).is_ok());
        let own = own.map(|ms| (Duration::from_millis(ms), Source::Query(ms)));
        let client = acks.client_deadline(metadata);
        let client = client.map(|at| (at.saturating_duration_since(start), Source::Client));
        let first = own.into_iter().chain(client).min_by_key(|(time, _)| *time);
        Self(first.map(|(time, source)| Limit {
            start,
            time: time.min(LONGEST),
            source,
        }))
    }

    /// The limit that the asking pod sent with its call for a part of a query, counted from now. A
    /// pod of an earlier version sends none.
    pub(crate) fn of_part(metadata: &MetadataMap) -> Self {
        let left = metadata.get(TIME_LEFT).and_then(|left| left.to_str().ok());
        let micros = left.and_then(|left| left.parse().ok());
        Self(micros.map(|micros| Limit {
            start: Instant::now(),
            time: Duration::from_micros(micros).min(LONGEST),
            source: Source::Pod,
        }))
    }

    /// The limit of the query that this is run for.
    pub(crate) fn current() -> Self {
        LIMIT.try_with(|limit| *limit).unwrap_or_default()
    }

    /// For the work of the library.
    pub(crate) fn deadline(self) -> Deadline {
        self.0.map_or_else(Deadline::default, |limit| {
            Deadline::after(limit.start, limit.time)
        })
    }

    /// Fails if the limit has passed. Only for what runs under [`hold`](Self::hold), which words the
    /// error for the client.
    pub(crate) fn check(self) -> Result<(), Status> {
        match self.0 {
            Some(limit) if limit.left().is_zero() => Err(time_up()),
            _ => Ok(()),
        }
    }

    /// Sends the time that is left now along with a call to another pod.
    pub(crate) fn mark<T>(self, request: &mut Request<T>) {
        if let Some(limit) = self.0 {
            // Rounded up, so that the other pod does not end before this one.
            let micros = limit.left().as_nanos().div_ceil(1000);
            let micros = u64::try_from(micros).unwrap_or(u64::MAX);
            let metadata = request.metadata_mut();
            metadata.insert(TIME_LEFT, MetadataValue::from(micros));
        }
    }

    /// Runs the call `work` under this limit, and gives it up when the limit passes: also while it waits for
    /// a pod that says nothing.
    pub(crate) async fn hold<T>(
        self,
        work: impl Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        let Some(limit) = self.0 else {
            return work.await;
        };
        let end = limit.start + limit.time;
        let answer = tokio::select! {
            // The limit first: what waited past it does not go on.
            biased;
            () = tokio::time::sleep_until(end.into()) => return Err(limit.error()),
            answer = LIMIT.scope(self, work) => answer,
        };
        answer.map_err(|status| {
            // A step of the library or another pod noticed it first.
            if status.code() == Code::DeadlineExceeded && status.message() == TIME_UP {
                limit.error()
            } else {
                status
            }
        })
    }

    /// Runs `work` on a blocking thread under this limit, or not at all if that has passed.
    pub(crate) fn run<T>(self, work: impl FnOnce() -> Result<T, Status>) -> Result<T, Status> {
        if self.0.is_none() {
            return work();
        }
        self.check()?;
        LIMIT.sync_scope(self, work)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn named(client: Option<&str>, timeout_ms: Option<u64>) -> Option<Source> {
        let mut metadata = MetadataMap::new();
        if let Some(client) = client {
            metadata.insert("grpc-timeout", client.parse().unwrap());
        }
        let limit = QueryLimit::of_call(&AckConfig::default(), &metadata, timeout_ms);
        limit.0.map(|limit| limit.source)
    }

    #[test]
    fn the_earlier_limit_is_the_one_that_counts() {
        assert_eq!(named(None, None), None);
        assert_eq!(named(None, Some(0)), None);
        assert_eq!(named(None, Some(u64::MAX)), None);
        assert_eq!(
            named(None, Some(i64::MAX as u64)),
            Some(Source::Query(i64::MAX as u64))
        );
        assert_eq!(named(Some("5S"), Some(0)), Some(Source::Client));
        assert_eq!(named(Some("5S"), Some(1000)), Some(Source::Query(1000)));
        assert_eq!(named(Some("1S"), Some(5000)), Some(Source::Client));
    }

    #[test]
    fn a_part_has_the_time_that_was_sent_and_none_without_it() {
        let limit = QueryLimit::of_call(&AckConfig::default(), &MetadataMap::new(), Some(60_000));
        let mut request = Request::new(());
        limit.mark(&mut request);
        let part = QueryLimit::of_part(request.metadata()).0.unwrap();
        assert!(part.time <= Duration::from_secs(60), "{part:?}");
        assert!(part.time > Duration::from_secs(30), "{part:?}");
        QueryLimit::default().mark(&mut Request::new(()));
        for wrong in [None, Some("soon"), Some("-1")] {
            let mut metadata = MetadataMap::new();
            if let Some(wrong) = wrong {
                metadata.insert(TIME_LEFT, wrong.parse().unwrap());
            }
            assert!(QueryLimit::of_part(&metadata).0.is_none(), "{wrong:?}");
        }
    }

    #[tokio::test]
    async fn only_the_limits_own_error_names_it() {
        let limit = QueryLimit::of_call(&AckConfig::default(), &MetadataMap::new(), Some(60_000));
        let hold = |status| limit.hold(async move { Err::<(), _>(status) });
        let passed = hold(time_up()).await.unwrap_err();
        assert!(passed.metadata().contains_key(TIME_LIMIT), "{passed:?}");
        // As when the connection layer gives up a pod that does not answer.
        let silent = hold(Status::deadline_exceeded("Timeout expired")).await;
        let silent = silent.unwrap_err();
        assert!(!silent.metadata().contains_key(TIME_LIMIT), "{silent:?}");
    }
}

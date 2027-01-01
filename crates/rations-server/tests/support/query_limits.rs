//! Queries that are slow enough to pass a time limit, and how a test sees that one was stopped.
//!
//! The names of the metadata below are part of the tests: the server has to use the same ones.
#![allow(dead_code)] // each test file uses some of these

use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use rations_server::pb::{self, aggregate_step::Kind as Step, rations_client::RationsClient};
use tokio::runtime::Runtime;
use tonic::transport::Channel;
use tonic::{Code, Status};

use crate::support::typed_seed::{create_index, numeric_sortable, tag, text, IndexSpec};
use crate::support::{typed, Pod};

/// The metadata key of the error of a passed time limit. Its value says which limit passed:
/// [`BY_TIMEOUT_MS`] or [`BY_CLIENT`].
pub const TIME_LIMIT: &str = "rations-time-limit";
pub const BY_TIMEOUT_MS: &str = "timeout_ms";
pub const BY_CLIENT: &str = "client_deadline";

/// The metadata key with which a pod passes on how much time a query has left, in microseconds, as
/// a decimal number.
pub const TIME_LEFT: &str = "x-rations-time-left";

/// Longer than anything takes that is going to end.
pub const LONG: Duration = Duration::from_secs(120);

/// How many documents [`seed`] writes.
pub const DOCUMENTS: usize = 150_000;

pub type Client = RationsClient<Channel>;

/// A runtime with as many threads for blocking tasks as given: a test can use them all up, and so see
/// when the work of every pod has ended.
pub fn runtime(blocking: usize) -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .max_blocking_threads(blocking)
        .enable_all()
        .build()
        .unwrap()
}

/// How long until no blocking thread of a [`runtime`] with `threads` of them has work any more.
pub async fn until_idle(threads: usize) -> Duration {
    let start = Instant::now();
    let all = Arc::new(Barrier::new(threads));
    let tasks = (0..threads).map(|_| {
        let all = Arc::clone(&all);
        tokio::task::spawn_blocking(move || all.wait())
    });
    for task in tasks.collect::<Vec<_>>() {
        task.await.unwrap();
    }
    start.elapsed()
}

/// Creates the index `slow` over `s:` and writes [`DOCUMENTS`] hashes, each with words of its own.
pub async fn seed(pod: &Pod) {
    let spec = IndexSpec {
        name: "slow",
        prefixes: &["s:"],
        fields: vec![text("title"), tag("cat"), numeric_sortable("n")],
    };
    create_index(pod, &spec).await;
    let mut client = typed(pod).await;
    let field = |name: &str, value: String| pb::Field {
        name: name.to_owned(),
        value: value.into_bytes(),
    };
    for from in (0..DOCUMENTS).step_by(5_000) {
        let entries = (from..from + 5_000).map(|i| pb::HashEntry {
            key: format!("s:{i}"),
            fields: vec![
                field("title", format!("word{i} other{} common", i * 7)),
                field("cat", format!("c{}", i % 10)),
                field("n", i.to_string()),
            ],
        });
        let request = pb::HashSetManyRequest {
            entries: entries.collect(),
        };
        let written = client.hash_set_many(request).await.unwrap().into_inner();
        assert!(written.rejected.is_empty());
    }
}

/// A query that every partition works on for long: `parts` alternatives, each of which reads all the
/// words of the index.
pub fn slow_query(parts: usize) -> String {
    let parts = (0..parts).map(|i| format!("*{}*", i + 10));
    format!("({})", parts.collect::<Vec<_>>().join("|"))
}

pub fn search(query: &str, timeout_ms: Option<u64>) -> pb::SearchRequest {
    pb::SearchRequest {
        index: "slow".to_owned(),
        query: query.to_owned(),
        with_scores: true,
        limit: Some(pb::SearchLimit {
            offset: 0,
            count: 20,
        }),
        timeout_ms,
        ..Default::default()
    }
}

/// An aggregation that groups what `query` finds by the number, sorts the groups and gives the first.
pub fn aggregation(query: &str, timeout_ms: Option<u64>) -> pb::AggregateRequest {
    let reducers = (0..60).map(|i| pb::AggregateReducer {
        function: "TOLIST".to_owned(),
        args: vec![["@n", "@cat"][i % 2].to_owned()],
        alias: format!("list{i}"),
    });
    let steps = [
        Step::GroupBy(pb::AggregateGroupBy {
            fields: vec!["n".to_owned()],
            reducers: reducers.collect(),
        }),
        Step::SortBy(pb::AggregateSort {
            keys: vec![pb::AggregateSortKey {
                field: "n".to_owned(),
                order: pb::Order::Asc as i32,
            }],
            max: None,
        }),
        Step::Limit(pb::SearchLimit {
            offset: 0,
            count: 20,
        }),
    ];
    pb::AggregateRequest {
        index: "slow".to_owned(),
        query: query.to_owned(),
        steps: steps
            .map(|kind| pb::AggregateStep { kind: Some(kind) })
            .to_vec(),
        timeout_ms,
        ..Default::default()
    }
}

/// An aggregation with a light start and a long end, which only the pod asked works on: 40 expressions
/// for each group, or with `load` for each document.
pub fn long_end(load: bool, timeout_ms: Option<u64>) -> pb::AggregateRequest {
    let first = if load {
        Step::Load(pb::AggregateLoad {
            fields: vec![pb::ReturnField {
                name: "n".to_owned(),
                alias: String::new(),
            }],
            all: false,
        })
    } else {
        Step::GroupBy(pb::AggregateGroupBy {
            fields: vec!["n".to_owned()],
            reducers: Vec::new(),
        })
    };
    let applies = (0..40).map(|i| {
        Step::Apply(pb::AggregateApply {
            expression: format!("sqrt(@n * {i} + 1)"),
            alias: format!("a{i}"),
        })
    });
    let last = Step::Limit(pb::SearchLimit {
        offset: 0,
        count: 20,
    });
    // A limit before the sort would let the expressions be worked out for 20 rows only.
    let sort = Step::SortBy(pb::AggregateSort {
        keys: vec![pb::AggregateSortKey {
            field: "a39".to_owned(),
            order: pb::Order::Asc as i32,
        }],
        max: None,
    });
    let steps = std::iter::once(first).chain(applies).chain([sort, last]);
    pb::AggregateRequest {
        index: "slow".to_owned(),
        query: "*".to_owned(),
        steps: steps
            .map(|kind| pb::AggregateStep { kind: Some(kind) })
            .collect(),
        timeout_ms,
        ..Default::default()
    }
}

/// The same request by the key prefix of the index and not by its name.
pub fn search_by_prefix(request: pb::SearchRequest, prefix: &str) -> pb::SearchRequest {
    pb::SearchRequest {
        index: String::new(),
        key_prefix: Some(prefix.to_owned()),
        ..request
    }
}

/// As [`search_by_prefix`].
pub fn aggregation_by_prefix(request: pb::AggregateRequest, prefix: &str) -> pb::AggregateRequest {
    pb::AggregateRequest {
        index: String::new(),
        key_prefix: Some(prefix.to_owned()),
        ..request
    }
}

pub fn cursor(aggregate: pb::AggregateRequest) -> pb::AggregateCursorRequest {
    pb::AggregateCursorRequest {
        aggregate: Some(aggregate),
        count: Some(1),
        max_idle_ms: None,
    }
}

/// The metadata of `status` that names the limit that passed.
pub fn passed(status: &Status) -> Option<&str> {
    status.metadata().get(TIME_LIMIT)?.to_str().ok()
}

/// Checks that `status` is the error of a passed `timeout_ms`.
pub fn assert_query_limit(status: &Status) {
    assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
    assert!(status.message().contains("timeout_ms"), "{status:?}");
    assert_eq!(passed(status), Some(BY_TIMEOUT_MS), "{status:?}");
}

/// Checks that `status` is the server's error of a passed deadline of the client.
pub fn assert_client_deadline(status: &Status) {
    assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
    let text = status.message().to_lowercase();
    assert!(
        text.contains("client") && text.contains("deadline"),
        "{status:?}"
    );
    assert!(!text.contains("timeout_ms"), "{status:?}");
    assert_eq!(passed(status), Some(BY_CLIENT), "{status:?}");
}

/// Whether the connection layer gave the call up before the server's own error arrived. The server
/// has at most 20 ms for that, which a busy machine may not leave it.
pub fn cut_off(status: &Status) -> bool {
    status.code() == Code::Cancelled && status.message() == "Timeout expired"
}

/// A call that a time limit covers.
// A test has a few of them at most, so their size does not matter.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug)]
pub enum Ask {
    Search(pb::SearchRequest),
    Aggregate(pb::AggregateRequest),
    /// Opens a cursor whose first batch has one row.
    Cursor(pb::AggregateRequest),
}

/// What an [`Ask`] gave. A cursor's id is another one each time, so it is not a part of it.
#[derive(Clone, Debug, PartialEq)]
pub enum Answer {
    Search(pb::SearchResponse),
    Aggregate(pb::AggregateResponse),
    Cursor(u64, Vec<pb::AggregateRow>),
}

impl Ask {
    #[must_use]
    pub fn limited(&self, timeout_ms: Option<u64>) -> Self {
        let mut ask = self.clone();
        match &mut ask {
            Self::Search(request) => request.timeout_ms = timeout_ms,
            Self::Aggregate(request) | Self::Cursor(request) => request.timeout_ms = timeout_ms,
        }
        ask
    }

    /// Makes the call, with the deadline `client` if given.
    pub async fn run(&self, to: &mut Client, client: Option<Duration>) -> Result<Answer, Status> {
        fn with<T>(message: T, client: Option<Duration>) -> tonic::Request<T> {
            let mut request = tonic::Request::new(message);
            if let Some(client) = client {
                request.set_timeout(client);
            }
            request
        }
        match self.clone() {
            Self::Search(request) => {
                let reply = to.search(with(request, client)).await?;
                Ok(Answer::Search(reply.into_inner()))
            }
            Self::Aggregate(request) => {
                let reply = to.aggregate(with(request, client)).await?;
                Ok(Answer::Aggregate(reply.into_inner()))
            }
            Self::Cursor(request) => {
                let reply = to.aggregate_cursor(with(cursor(request), client)).await?;
                let batch = reply.into_inner();
                Ok(Answer::Cursor(batch.total, batch.rows))
            }
        }
    }

    /// Makes the call without a limit: its answer and how long it took, which must be long enough to
    /// stop it on the way.
    pub async fn whole(&self, to: &mut Client) -> (Answer, Duration) {
        let start = Instant::now();
        let answer = self.limited(None).run(to, None).await.unwrap();
        let took = start.elapsed();
        assert!(
            took > Duration::from_millis(400),
            "{took:?} is no slow query"
        );
        (answer, took)
    }
}

/// An eighth of the time that a query takes as a whole: it is then in the middle of its work.
pub fn early(whole: Duration) -> Duration {
    Duration::from_millis(u64::try_from((whole / 8).as_millis()).unwrap())
}

/// Checks that a passed `timeout_ms` ends the slow call `ask` and the work of every pod for it soon
/// after, and that a generous one changes nothing. `threads` is that of the [`runtime`].
pub async fn assert_stops(to: &mut Client, ask: &Ask, threads: usize) {
    let (answer, whole) = ask.whole(to).await;
    let generous = ask.limited(Some(600_000)).run(to, None).await.unwrap();
    assert!(generous == answer, "a generous limit changed the answer");
    until_idle(threads).await;

    let limit = early(whole);
    let limited = ask.limited(Some(u64::try_from(limit.as_millis()).unwrap()));
    let start = Instant::now();
    let status = limited.run(to, None).await.unwrap_err();
    let took = start.elapsed();
    assert_query_limit(&status);
    assert!(
        took >= limit,
        "ended after {took:?}, before the limit of {limit:?}"
    );
    assert!(
        took < whole / 2,
        "ended after {took:?}, a whole one takes {whole:?}"
    );
    until_idle(threads).await;
    let idle = start.elapsed();
    assert!(
        idle < whole * 2 / 3,
        "a pod worked on for {idle:?}, a whole query takes {whole:?}"
    );
}

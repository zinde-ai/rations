//! The data side of the playground: run the library's queries, look up single records, and write the
//! load of the failure tests, all through the rations client Service over gRPC. Every response lists
//! the partition generations the server reported.
//!
//! The load is a collection of its own, `load`, with the records of [`crate::dummy`]. No page shows
//! it: `deploy/playground/test.sh` and experiments that choose `acks` per write use it, because the
//! typed hash calls have no `acks`.
//!
//! There is **no authentication**: local clusters only.
//!
//! | Route | Does |
//! |---|---|
//! | `POST /api/data/seed` | creates `load` if missing and writes `count` records |
//! | `POST /api/data/churn` | updates a random share of the records, adds some, deletes some |
//! | `POST /api/data/query` | runs a query ([`QueryBody`]) and returns rows or groups |
//! | `GET`, `PUT`, `DELETE /api/data/records/{key}` | one record (a key may contain `/`) |
//! | `GET /api/data/jobs/{id}` | progress of a seed, a churn or an import ([`crate::dataset`]) |
//!
//! Bodies are JSON and every field of `seed` and `churn` is optional. A seed or churn of
//! more than [`INLINE_MAX`] records runs in the background: the call returns `202` and the
//! [`JobView`] to poll; smaller ones return `200` with the finished job. `acks` is `"none"`,
//! `"leader"` or `"all"` (default: the server's default).
//!
//! `seed`: `{"count": 50000, "seed": 1, "acks": "leader", "batch_size": 500, "background": null}`.
//! `churn`: `{"update_share": 0.1, "add": 1000, "delete": 500, "acks": "leader"}`.
//!
//! `query` takes (everything optional; `collection` defaults to `load`):
//!
//! ```json
//! { "filter": {"all_of": [{"eq": {"field": "category", "value": "books"}},
//!                         {"range": {"field": "price", "min": {"inclusive": 10}, "max": {"exclusive": 50}}}]},
//!   "sort": [{"field": "price", "order": "desc"}],
//!   "group_by": ["brand"],
//!   "reducers": [{"kind": "count"}, {"kind": "avg", "field": "price"}],
//!   "group_sort": [{"reducer": 0, "order": "desc"}],
//!   "offset": 0, "limit": 10,
//!   "projection": "all",
//!   "read_preference": "master" }
//! ```
//!
//! Filters are `eq`, `one_of`, `range`, `exists`, `missing`, `all_of`, `any_of`, `not` and
//! `match_all`; `projection` is `"all"`, `"keys_only"`, `"count_only"` or `{"fields": [...]}`;
//! `read_preference` is `"master"` or `"replica_ok"`. The answer is
//! `{"total", "rows": [{"key", "fields": {..}}], "groups": [{"values": [..], "reduced": [..]}],
//! "generations": [{"partition", "generation"}], "elapsed_ms"}`; a group value is `null` for the
//! missing group and a reducer result is `{"count": n}`, `{"number": x}` or `{"no_input": true}`.
//!
//! Records: `GET /api/data/records/p-1?collection=load&read_preference=replica_ok` gives
//! `{"found", "fields", "generations"}` (found `false` is still `200`);
//! `PUT` takes `{"fields": {"price": 9.5, "brand": "acme"}, "ttl_ms": null, "acks": null}` and
//! replaces the record; `DELETE ?acks=leader` gives `{"deleted", "generations"}`.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures::stream::{self, StreamExt};
use parking_lot::Mutex;
use rations_server::pb;
use rations_server::pb::admin_client::AdminClient;
use rations_server::pb::data_client::DataClient;
use rations_server::pb::rations_client::RationsClient;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tonic::transport::{Channel, Endpoint};

use crate::dummy::{self, Rng};
use crate::playground::Clock;
use crate::ports::PortError;

/// Seeds and churns up to this many records run inside the HTTP call; bigger ones run in the
/// background.
pub const INLINE_MAX: u64 = 10_000;
/// The most records one seed may write.
pub const SEED_MAX: u64 = 5_000_000;
/// How many jobs are remembered.
const JOBS_KEPT: usize = 50;
/// How many batches are in flight at once.
const PARALLEL_BATCHES: usize = 4;

// ------------------------------------------------------------------ errors

/// Why a data call failed; the API maps it to an HTTP status.
#[derive(Debug, Clone)]
pub enum DataError {
    /// The request is wrong (400).
    Bad(String),
    /// Nothing to answer with (404).
    NotFound(String),
    /// The request does not fit the current state (409).
    Conflict(String),
    /// The rations server answered with an error status.
    Rpc(tonic::Status),
}

impl From<tonic::Status> for DataError {
    fn from(s: tonic::Status) -> Self {
        Self::Rpc(s)
    }
}

impl DataError {
    /// The HTTP status and the message of this error.
    fn parts(&self) -> (StatusCode, String) {
        match self {
            Self::Bad(m) => (StatusCode::BAD_REQUEST, m.clone()),
            Self::NotFound(m) => (StatusCode::NOT_FOUND, m.clone()),
            Self::Conflict(m) => (StatusCode::CONFLICT, m.clone()),
            Self::Rpc(s) => {
                use tonic::Code;
                let status = match s.code() {
                    Code::InvalidArgument | Code::OutOfRange => StatusCode::BAD_REQUEST,
                    Code::NotFound => StatusCode::NOT_FOUND,
                    Code::AlreadyExists => StatusCode::CONFLICT,
                    Code::FailedPrecondition | Code::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
                    Code::DeadlineExceeded => StatusCode::GATEWAY_TIMEOUT,
                    Code::ResourceExhausted => StatusCode::INSUFFICIENT_STORAGE,
                    _ => StatusCode::BAD_GATEWAY,
                };
                (status, format!("{:?}: {}", s.code(), s.message()))
            }
        }
    }
}

impl IntoResponse for DataError {
    fn into_response(self) -> Response {
        let (status, message) = self.parts();
        (status, Json(json!({ "error": message }))).into_response()
    }
}

type ApiResult<T> = Result<T, DataError>;

// ------------------------------------------------------------------ jobs

/// The state of a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    /// Still writing.
    Running,
    /// Finished.
    Done,
    /// Stopped by an error (see `error`).
    Failed,
}

/// A partition and its generation, as the server reported them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Generation {
    /// Partition number.
    pub partition: u32,
    /// Its generation.
    pub generation: u64,
}

fn generations(list: &[pb::PartitionGeneration]) -> Vec<Generation> {
    list.iter()
        .map(|g| Generation {
            partition: g.partition,
            generation: g.generation,
        })
        .collect()
}

/// A seed, churn or import and its progress, as `GET /api/data/jobs/{id}` returns it.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct JobView {
    /// The job number.
    pub id: u64,
    /// `seed`, `churn` or `import`.
    pub kind: &'static str,
    /// Running, done or failed.
    pub state: JobState,
    /// How many operations the job will do (records written or deleted).
    pub total: u64,
    /// How many are done.
    pub done: u64,
    /// How many records the server rejected.
    pub rejected: u64,
    /// The error that stopped it.
    pub error: Option<String>,
    /// The first record the server rejected (key and reason), if any. `done` counts the
    /// records written; `done + rejected` is what was sent.
    pub first_rejection: Option<String>,
    /// When it started, Unix milliseconds.
    pub started_unix_ms: u64,
    /// When it ended, Unix milliseconds.
    pub finished_unix_ms: Option<u64>,
    /// How long it has run (or ran), milliseconds.
    pub elapsed_ms: u64,
    /// Records per second so far (0 until something is done).
    pub records_per_sec: u64,
    /// The generations the server reported in its latest responses.
    pub generations: Vec<Generation>,
    /// The rows an import left out, as `skipped` and `skipped_count`; other jobs have neither.
    #[serde(flatten)]
    pub skipped: Option<Skipped>,
}

/// How many skipped rows a job lists; [`Skipped::skipped_count`] counts them all.
pub const MAX_SKIPPED: usize = 100;

/// A row of an imported text that was not written.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SkippedRow {
    /// The line it starts on, from 1.
    pub line: usize,
    /// The key it would have had; `null` if it has none.
    pub key: Option<String>,
    /// Why it was skipped.
    pub reason: String,
}

/// The rows an import left out.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Skipped {
    /// The first [`MAX_SKIPPED`] of them, by line.
    pub skipped: Vec<SkippedRow>,
    /// How many there are.
    pub skipped_count: u64,
}

impl Skipped {
    /// Counts `row` and lists it if it is among the first by line. Rows may come in any order.
    ///
    /// ```
    /// use rations_playground::data::{Skipped, SkippedRow};
    ///
    /// let mut skipped = Skipped::default();
    /// for line in [7, 3] {
    ///     skipped.add(SkippedRow { line, key: None, reason: "bad".into() });
    /// }
    /// assert_eq!(skipped.skipped[0].line, 3);
    /// assert_eq!(skipped.skipped_count, 2);
    /// ```
    pub fn add(&mut self, row: SkippedRow) {
        self.skipped_count += 1;
        let at = self.skipped.partition_point(|r| r.line <= row.line);
        if at < MAX_SKIPPED {
            self.skipped.insert(at, row);
            self.skipped.truncate(MAX_SKIPPED);
        }
    }
}

/// A job as the service keeps it; [`JobView`] is what a caller sees.
#[derive(Debug)]
pub(crate) struct Job {
    /// The progress; the work updates it.
    pub(crate) view: JobView,
    failure: Option<DataError>,
    started: Instant,
}

impl Job {
    /// Brings the elapsed time and the rate up to date.
    pub(crate) fn refresh(&mut self) {
        if self.view.state == JobState::Running {
            self.view.elapsed_ms = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(0);
        }
        self.view.records_per_sec = self
            .view
            .done
            .saturating_mul(1000)
            .checked_div(self.view.elapsed_ms)
            .unwrap_or(0);
    }
}

/// A job shared by its work and the readers of its progress.
pub(crate) type JobRef = Arc<Mutex<Job>>;

/// What the playground believes about the data it wrote.
#[derive(Debug, Clone, Default)]
struct Products {
    /// The seed of the data set, once one was written.
    seed: Option<u64>,
    /// Keys `p-0 .. p-(next_key - 1)` were written (some may be deleted since).
    next_key: u64,
    /// How many churns ran, so each one picks other records.
    churns: u64,
    /// Keys that churns deleted (a later churn does not bring them back).
    deleted: HashSet<u64>,
}

// ------------------------------------------------------------------ requests

/// The `acks` of a write.
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AcksJson {
    /// Fire and forget.
    None,
    /// The master applied it.
    Leader,
    /// Every in-sync replica applied it.
    All,
}

impl AcksJson {
    fn pb(self) -> i32 {
        match self {
            Self::None => pb::Acks::None,
            Self::Leader => pb::Acks::Leader,
            Self::All => pb::Acks::All,
        }
        .into()
    }
}

fn acks_of(acks: Option<AcksJson>) -> i32 {
    acks.map_or(pb::Acks::Unspecified.into(), AcksJson::pb)
}

/// Where a read may be served from.
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ReadJson {
    /// The master (the default).
    Master,
    /// Any in-sync replica or the master.
    ReplicaOk,
}

fn read_of(read: Option<ReadJson>) -> i32 {
    match read {
        None | Some(ReadJson::Master) => pb::ReadPreference::Master,
        Some(ReadJson::ReplicaOk) => pb::ReadPreference::ReplicaOk,
    }
    .into()
}

/// Body of `POST /api/data/seed`.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct SeedBody {
    /// How many records (default 50 000).
    pub count: Option<u64>,
    /// The seed of the generator (default 1).
    pub seed: Option<u64>,
    /// The acks of the writes.
    pub acks: Option<AcksJson>,
    /// Records per `WriteBatch` message (default 500).
    pub batch_size: Option<u64>,
    /// Force the background (`true`) or the inline (`false`) mode.
    pub background: Option<bool>,
}

/// Body of `POST /api/data/churn`.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct ChurnBody {
    /// The share of the records to change, 0 to 1 (default 0.1).
    pub update_share: Option<f64>,
    /// How many new records to add (default 1000).
    pub add: Option<u64>,
    /// How many random records to delete (default 500).
    pub delete: Option<u64>,
    /// The acks of the writes.
    pub acks: Option<AcksJson>,
    /// Force the background (`true`) or the inline (`false`) mode.
    pub background: Option<bool>,
}

/// A filter as JSON.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FilterJson {
    /// The field equals the value.
    Eq {
        /// Field name.
        field: String,
        /// The value (text or number).
        value: Value,
    },
    /// The field equals one of the values.
    OneOf {
        /// Field name.
        field: String,
        /// The values.
        values: Vec<Value>,
    },
    /// A numeric range; no bound means unbounded.
    Range {
        /// Field name.
        field: String,
        /// Lower bound.
        min: Option<BoundJson>,
        /// Upper bound.
        max: Option<BoundJson>,
    },
    /// The record has the field.
    Exists(String),
    /// The record lacks the field.
    Missing(String),
    /// All of the filters.
    AllOf(Vec<FilterJson>),
    /// Any of the filters.
    AnyOf(Vec<FilterJson>),
    /// None of the filter.
    Not(Box<FilterJson>),
    /// Every record.
    MatchAll(bool),
}

/// A numeric bound.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BoundJson {
    /// The value itself is in the range.
    Inclusive(f64),
    /// The value itself is outside the range.
    Exclusive(f64),
}

impl From<BoundJson> for pb::Bound {
    fn from(bound: BoundJson) -> Self {
        Self {
            kind: Some(match bound {
                BoundJson::Inclusive(v) => pb::bound::Kind::Inclusive(v),
                BoundJson::Exclusive(v) => pb::bound::Kind::Exclusive(v),
            }),
        }
    }
}

/// One sort key.
#[derive(Debug, Deserialize)]
pub struct SortJson {
    /// Field name.
    pub field: String,
    /// `asc` (default) or `desc`.
    #[serde(default)]
    pub order: Option<OrderJson>,
}

/// Sort direction.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderJson {
    /// Ascending.
    Asc,
    /// Descending.
    Desc,
}

fn order_of(order: Option<OrderJson>) -> i32 {
    match order {
        None | Some(OrderJson::Asc) => pb::Order::Asc,
        Some(OrderJson::Desc) => pb::Order::Desc,
    }
    .into()
}

/// A reducer of a grouped query.
#[derive(Debug, Deserialize)]
pub struct ReducerJson {
    /// `count`, `sum`, `min`, `max` or `avg`.
    pub kind: ReducerKindJson,
    /// The numeric field (not for `count`).
    #[serde(default)]
    pub field: Option<String>,
}

/// The kinds of reducer.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReducerKindJson {
    /// Number of records.
    Count,
    /// Sum of a field.
    Sum,
    /// Smallest value.
    Min,
    /// Largest value.
    Max,
    /// Average.
    Avg,
}

/// How groups are sorted: by a `group_by` field or by the position of a reducer.
#[derive(Debug, Deserialize)]
pub struct GroupSortJson {
    /// A `group_by` field.
    #[serde(default)]
    pub field: Option<String>,
    /// The position in `reducers`.
    #[serde(default)]
    pub reducer: Option<u32>,
    /// `asc` (default) or `desc`.
    #[serde(default)]
    pub order: Option<OrderJson>,
}

/// What each row carries.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectionJson {
    /// Every field.
    All,
    /// The key only.
    KeysOnly,
    /// No rows, only the total.
    CountOnly,
    /// The named fields.
    Fields(Vec<String>),
}

/// Body of `POST /api/data/query` (see the module docs).
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct QueryBody {
    /// The collection (default `load`).
    pub collection: Option<String>,
    /// The filter; absent means every record.
    pub filter: Option<FilterJson>,
    /// Sort keys.
    pub sort: Vec<SortJson>,
    /// Group-by fields.
    pub group_by: Vec<String>,
    /// Reducers of the groups.
    pub reducers: Vec<ReducerJson>,
    /// How to sort the groups.
    pub group_sort: Vec<GroupSortJson>,
    /// Rows to skip.
    pub offset: Option<u64>,
    /// Rows to return; absent means all.
    pub limit: Option<u64>,
    /// What rows carry.
    pub projection: Option<ProjectionJson>,
    /// Master or replica reads.
    pub read_preference: Option<ReadJson>,
}

/// A JSON value as the text the gRPC API takes.
fn text_of(value: &Value) -> ApiResult<Vec<u8>> {
    match value {
        Value::String(s) => Ok(s.clone().into_bytes()),
        Value::Number(n) => Ok(n.to_string().into_bytes()),
        other => Err(DataError::Bad(format!(
            "a value must be a string or a number, not {other}"
        ))),
    }
}

impl FilterJson {
    fn to_pb(&self) -> ApiResult<pb::Filter> {
        use pb::filter::Kind;
        let list = |filters: &[FilterJson]| -> ApiResult<pb::FilterList> {
            Ok(pb::FilterList {
                filters: filters
                    .iter()
                    .map(FilterJson::to_pb)
                    .collect::<ApiResult<_>>()?,
            })
        };
        let kind = match self {
            Self::Eq { field, value } => Kind::Eq(pb::EqFilter {
                field: field.clone(),
                value: text_of(value)?,
            }),
            Self::OneOf { field, values } => Kind::OneOf(pb::InFilter {
                field: field.clone(),
                values: values.iter().map(text_of).collect::<ApiResult<_>>()?,
            }),
            Self::Range { field, min, max } => Kind::Range(pb::RangeFilter {
                field: field.clone(),
                min: min.map(Into::into),
                max: max.map(Into::into),
            }),
            Self::Exists(f) => Kind::Exists(f.clone()),
            Self::Missing(f) => Kind::Missing(f.clone()),
            Self::AllOf(filters) => Kind::AllOf(list(filters)?),
            Self::AnyOf(filters) => Kind::AnyOf(list(filters)?),
            Self::Not(inner) => Kind::Negated(Box::new(inner.to_pb()?)),
            Self::MatchAll(true) => Kind::MatchAll(true),
            Self::MatchAll(false) => {
                return Err(DataError::Bad(
                    "match_all takes true; use a missing filter to match nothing".into(),
                ))
            }
        };
        Ok(pb::Filter { kind: Some(kind) })
    }
}

impl QueryBody {
    fn to_pb(&self) -> ApiResult<pb::QueryRequest> {
        use pb::reducer::Kind;
        let reducers = self
            .reducers
            .iter()
            .map(|r| pb::Reducer {
                kind: match r.kind {
                    ReducerKindJson::Count => Kind::Count,
                    ReducerKindJson::Sum => Kind::Sum,
                    ReducerKindJson::Min => Kind::Min,
                    ReducerKindJson::Max => Kind::Max,
                    ReducerKindJson::Avg => Kind::Avg,
                }
                .into(),
                field: r.field.clone().unwrap_or_default(),
            })
            .collect();
        let group_sort = self
            .group_sort
            .iter()
            .map(|g| {
                let key = match (&g.field, g.reducer) {
                    (Some(f), None) => pb::group_sort::Key::Field(f.clone()),
                    (None, Some(r)) => pb::group_sort::Key::Reducer(r),
                    _ => {
                        return Err(DataError::Bad(
                            "a group_sort entry needs exactly one of field and reducer".into(),
                        ))
                    }
                };
                Ok(pb::GroupSort {
                    key: Some(key),
                    order: order_of(g.order),
                })
            })
            .collect::<ApiResult<_>>()?;
        let projection = self.projection.as_ref().map(|p| pb::Projection {
            kind: Some(match p {
                ProjectionJson::All => pb::projection::Kind::AllFields(true),
                ProjectionJson::KeysOnly => pb::projection::Kind::KeysOnly(true),
                ProjectionJson::CountOnly => pb::projection::Kind::CountOnly(true),
                ProjectionJson::Fields(names) => pb::projection::Kind::Fields(pb::FieldList {
                    names: names.clone(),
                }),
            }),
        });
        Ok(pb::QueryRequest {
            collection: collection_of(self.collection.as_deref()),
            filter: self.filter.as_ref().map(FilterJson::to_pb).transpose()?,
            sort: self
                .sort
                .iter()
                .map(|s| pb::SortField {
                    field: s.field.clone(),
                    order: order_of(s.order),
                })
                .collect(),
            group_by: self.group_by.clone(),
            reducers,
            group_sort,
            offset: self.offset.unwrap_or(0),
            limit: self.limit,
            projection,
            read_preference: read_of(self.read_preference),
        })
    }
}

fn collection_of(name: Option<&str>) -> String {
    name.filter(|n| !n.is_empty())
        .unwrap_or(dummy::COLLECTION)
        .to_owned()
}

fn parse_body<T: DeserializeOwned + Default>(body: &Bytes) -> ApiResult<T> {
    if body.is_empty() {
        return Ok(T::default());
    }
    serde_json::from_slice(body).map_err(|e| DataError::Bad(format!("bad JSON body: {e}")))
}

// ------------------------------------------------------------------ responses

/// The body of a query answer.
#[derive(Debug, Serialize)]
pub struct QueryOut {
    /// Matches before paging (groups before paging, for a grouped query).
    pub total: u64,
    /// The rows.
    pub rows: Vec<RowOut>,
    /// The groups.
    pub groups: Vec<GroupOut>,
    /// The partition generations the server reported.
    pub generations: Vec<Generation>,
    /// How long the call took, milliseconds.
    pub elapsed_ms: u64,
}

/// One row.
#[derive(Debug, Serialize)]
pub struct RowOut {
    /// The record key.
    pub key: String,
    /// Its fields.
    pub fields: BTreeMap<String, String>,
}

/// One group.
#[derive(Debug, Serialize)]
pub struct GroupOut {
    /// The `group_by` values; `null` for the missing group.
    pub values: Vec<Option<String>>,
    /// The reducer results, in the order of `reducers`.
    pub reduced: Vec<Value>,
}

fn lossy(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn fields_out(fields: &[pb::Field]) -> BTreeMap<String, String> {
    fields
        .iter()
        .map(|f| (f.name.clone(), lossy(&f.value)))
        .collect()
}

fn fields_in(fields: &BTreeMap<String, Value>) -> ApiResult<Vec<pb::Field>> {
    fields
        .iter()
        .map(|(name, value)| {
            Ok(pb::Field {
                name: name.clone(),
                value: text_of(value)?,
            })
        })
        .collect()
}

fn aggregate_out(a: &pb::Aggregate) -> Value {
    match &a.kind {
        Some(pb::aggregate::Kind::Count(n)) => json!({ "count": n }),
        Some(pb::aggregate::Kind::Number(x)) => json!({ "number": x }),
        Some(pb::aggregate::Kind::NoInput(_)) | None => json!({ "no_input": true }),
    }
}

// ------------------------------------------------------------------ the service

/// The largest reply the typed `Rations` client decodes. tonic's default of 4 MiB is too small for
/// a lab search page of 1000 large documents and for the key list of a dataset with millions of
/// documents; the playground is a local dev aid, so it takes as much as the pods do among themselves.
const MAX_REPLY_BYTES: usize = 1024 * 1024 * 1024;

/// The data side of the playground: a gRPC client and the jobs.
pub struct DataService {
    data: DataClient<Channel>,
    admin: AdminClient<Channel>,
    rations: RationsClient<Channel>,
    clock: Clock,
    products: Mutex<Products>,
    jobs: Mutex<VecDeque<(u64, JobRef)>>,
    next_job: AtomicU64,
    busy: AtomicBool,
}

/// Held while a seed, churn or import runs: only one runs at a time.
pub(crate) struct Busy(Arc<DataService>);

impl Drop for Busy {
    fn drop(&mut self) {
        self.0.busy.store(false, Ordering::Release);
    }
}

impl std::fmt::Debug for DataService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DataService").finish_non_exhaustive()
    }
}

impl DataService {
    /// A service that talks to the rations client Service at `addr` (`http://host:port`).
    /// The connection is made on first use.
    pub fn new(addr: &str, clock: Clock) -> Result<Self, PortError> {
        let channel = Endpoint::from_shared(addr.to_owned())
            .map_err(|e| PortError(format!("bad rations address {addr}: {e}")))?
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(120))
            .connect_lazy();
        Ok(Self {
            data: DataClient::new(channel.clone()),
            admin: AdminClient::new(channel.clone()),
            rations: RationsClient::new(channel).max_decoding_message_size(MAX_REPLY_BYTES),
            clock,
            products: Mutex::new(Products::default()),
            jobs: Mutex::new(VecDeque::new()),
            next_job: AtomicU64::new(1),
            busy: AtomicBool::new(false),
        })
    }

    /// A client of the typed `Rations` calls, on the channel the service already has.
    pub(crate) fn rations(&self) -> RationsClient<Channel> {
        self.rations.clone()
    }

    /// The time now, Unix milliseconds.
    pub(crate) fn now_unix_ms(&self) -> u64 {
        (self.clock)()
    }

    /// Claims the right to run a seed, churn or import; `409` while another one runs.
    pub(crate) fn try_busy(self: &Arc<Self>) -> ApiResult<Busy> {
        self.busy
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| {
                DataError::Conflict("a seed, churn or import is already running".into())
            })?;
        Ok(Busy(Arc::clone(self)))
    }

    /// Remembers a new running job of `total` operations.
    pub(crate) fn new_job(&self, kind: &'static str, total: u64) -> JobRef {
        let id = self.next_job.fetch_add(1, Ordering::Relaxed);
        let job = Arc::new(Mutex::new(Job {
            view: JobView {
                id,
                kind,
                state: JobState::Running,
                total,
                done: 0,
                rejected: 0,
                error: None,
                first_rejection: None,
                started_unix_ms: (self.clock)(),
                finished_unix_ms: None,
                elapsed_ms: 0,
                records_per_sec: 0,
                generations: Vec::new(),
                skipped: None,
            },
            failure: None,
            started: Instant::now(),
        }));
        let mut jobs = self.jobs.lock();
        jobs.push_back((id, Arc::clone(&job)));
        while jobs.len() > JOBS_KEPT {
            jobs.pop_front();
        }
        job
    }

    /// Ends a job with the result of its work.
    pub(crate) fn finish(&self, job: &JobRef, result: ApiResult<()>) {
        let mut job = job.lock();
        job.view.elapsed_ms = u64::try_from(job.started.elapsed().as_millis()).unwrap_or(0);
        job.view.finished_unix_ms = Some((self.clock)());
        match result {
            Ok(()) => job.view.state = JobState::Done,
            Err(e) => {
                job.view.state = JobState::Failed;
                job.view.error = Some(e.parts().1);
                job.failure = Some(e);
            }
        }
        job.refresh();
    }

    /// The view of job `id`.
    pub fn job(&self, id: u64) -> ApiResult<JobView> {
        let found = self
            .jobs
            .lock()
            .iter()
            .find(|(i, _)| *i == id)
            .map(|(_, j)| Arc::clone(j));
        let Some(job) = found else {
            return Err(DataError::NotFound(format!("no job {id}")));
        };
        let mut job = job.lock();
        job.refresh();
        Ok(job.view.clone())
    }

    /// Writes `records` as `WriteBatch` messages of `batch` records, several at a time,
    /// counting progress in `job`.
    async fn write_records(
        &self,
        job: &JobRef,
        records: Vec<dummy::Product>,
        batch: usize,
        acks: i32,
    ) -> ApiResult<()> {
        let chunks: Vec<Vec<pb::BatchRecord>> = records
            .chunks(batch.max(1))
            .map(|chunk| {
                chunk
                    .iter()
                    .map(|p| pb::BatchRecord {
                        key: p.key.clone(),
                        fields: p
                            .fields
                            .iter()
                            .map(|(name, value)| pb::Field {
                                name: (*name).to_owned(),
                                value: value.clone().into_bytes(),
                            })
                            .collect(),
                        ttl_ms: None,
                    })
                    .collect()
            })
            .collect();
        let mut calls = stream::iter(chunks.into_iter().map(|records| {
            let mut client = self.data.clone();
            async move {
                let count = records.len() as u64;
                let request = pb::WriteBatchRequest {
                    collection: dummy::COLLECTION.to_owned(),
                    records,
                    acks,
                };
                let reply = client
                    .write_batch(stream::iter(vec![request]))
                    .await?
                    .into_inner();
                Ok::<_, tonic::Status>((count, reply))
            }
        }))
        .buffer_unordered(PARALLEL_BATCHES);
        while let Some(result) = calls.next().await {
            let (count, reply) = result?;
            let mut job = job.lock();
            let _ = count;
            job.view.done += reply.written;
            job.view.rejected += reply.rejected.len() as u64;
            if job.view.first_rejection.is_none() {
                job.view.first_rejection = reply
                    .rejected
                    .first()
                    .map(|r| format!("{}: {}", r.key, r.message));
            }
            if !reply.generations.is_empty() {
                job.view.generations = generations(&reply.generations);
            }
            job.refresh();
        }
        Ok(())
    }

    async fn create_load(&self) -> ApiResult<Vec<Generation>> {
        let schema = dummy::schema()
            .into_iter()
            .map(|(name, kind)| pb::FieldDef {
                name: name.to_owned(),
                r#type: kind.into(),
            })
            .collect();
        let reply = self
            .admin
            .clone()
            .create_collection(pb::CreateCollectionRequest {
                name: dummy::COLLECTION.to_owned(),
                schema,
            })
            .await?
            .into_inner();
        Ok(generations(&reply.generations))
    }

    /// Writes `count` generated records in groups, so a big run never holds them all.
    async fn write_generated(
        &self,
        job: &JobRef,
        count: u64,
        mut make: impl FnMut(u64) -> dummy::Product,
        batch: usize,
        acks: i32,
    ) -> ApiResult<()> {
        let group = (batch * PARALLEL_BATCHES * 4) as u64;
        let mut from = 0;
        while from < count {
            let to = (from + group).min(count);
            let records = (from..to).map(&mut make).collect();
            self.write_records(job, records, batch, acks).await?;
            from = to;
        }
        Ok(())
    }

    async fn run_seed(
        &self,
        job: &JobRef,
        count: u64,
        seed: u64,
        batch: usize,
        acks: i32,
    ) -> ApiResult<()> {
        let generations = self.create_load().await?;
        job.lock().view.generations = generations;
        {
            // Records of an earlier, bigger seed stay: the data counts up to the larger end.
            let mut products = self.products.lock();
            products.seed = Some(seed);
            products.next_key = products.next_key.max(count);
            products.deleted.clear();
        }
        self.write_generated(job, count, |n| dummy::product(seed, n), batch, acks)
            .await?;
        let job = job.lock();
        if job.view.done == 0 && job.view.rejected > 0 {
            return Err(DataError::Conflict(format!(
                "the server rejected every record: {}",
                job.view.first_rejection.clone().unwrap_or_default()
            )));
        }
        Ok(())
    }

    async fn run_churn(&self, job: &JobRef, plan: ChurnPlan, acks: i32) -> ApiResult<()> {
        let ChurnPlan {
            seed,
            version,
            next_key,
            updates,
            adds,
            deletes,
        } = plan;
        self.write_generated(
            job,
            updates.len() as u64,
            |i| dummy::product_version(seed, updates[i as usize], version),
            500,
            acks,
        )
        .await?;
        self.write_generated(job, adds, |i| dummy::product(seed, next_key + i), 500, acks)
            .await?;
        let mut calls = stream::iter(deletes.into_iter().map(|n| {
            let mut client = self.data.clone();
            async move {
                client
                    .delete(pb::KeyRequest {
                        collection: dummy::COLLECTION.to_owned(),
                        key: dummy::key_of(n),
                        acks,
                    })
                    .await
                    .map(tonic::Response::into_inner)
            }
        }))
        .buffer_unordered(16);
        while let Some(reply) = calls.next().await {
            let reply = reply?;
            let mut job = job.lock();
            job.view.done += 1;
            job.view.generations = generations(&reply.generations);
            job.refresh();
        }
        Ok(())
    }
}

/// What a churn will do.
#[derive(Debug)]
struct ChurnPlan {
    seed: u64,
    version: u64,
    /// The first key that is added (the keys below it exist or were deleted).
    next_key: u64,
    /// The keys to rewrite: distinct, and none that was deleted.
    updates: Vec<u64>,
    /// How many new records to add, from `next_key` on.
    adds: u64,
    /// The keys to delete: distinct, and not deleted before.
    deletes: Vec<u64>,
}

fn gcd(a: u64, b: u64) -> u64 {
    if b == 0 {
        a
    } else {
        gcd(b, a % b)
    }
}

/// Plans a churn over the keys `0..products.next_key` and notes the deletions.
fn plan_churn(products: &mut Products, share: f64, add: u64, delete: u64) -> Option<ChurnPlan> {
    let seed = products.seed.filter(|_| products.next_key > 0)?;
    products.churns += 1;
    let version = products.churns;
    let next_key = products.next_key;
    let mut rng = Rng::derived(seed, version, 0xC4);
    // Deletions: random keys that are still there.
    let mut deletes = Vec::new();
    let mut chosen = HashSet::new();
    let mut tries = delete.saturating_mul(4).saturating_add(64);
    while (deletes.len() as u64) < delete && tries > 0 {
        tries -= 1;
        let n = rng.below(next_key);
        if !products.deleted.contains(&n) && chosen.insert(n) {
            deletes.push(n);
        }
    }
    // Updates: `share` of the keys, all different (a walk around the key range with a step
    // that has no common factor with it), skipping the deleted ones.
    let wanted = ((next_key as f64) * share) as u64;
    let mut step = rng.below(next_key).max(1);
    while gcd(step, next_key) != 1 {
        step = step % next_key + 1;
    }
    let start = rng.below(next_key);
    let mut updates = Vec::new();
    for i in 0..wanted {
        let n = u64::try_from(
            (u128::from(start) + u128::from(i) * u128::from(step)) % u128::from(next_key),
        )
        .unwrap_or(0);
        if !products.deleted.contains(&n) && !chosen.contains(&n) {
            updates.push(n);
        }
    }
    products.deleted.extend(deletes.iter().copied());
    products.next_key += add;
    Some(ChurnPlan {
        seed,
        version,
        next_key,
        updates,
        adds: add,
        deletes,
    })
}

// ------------------------------------------------------------------ handlers

/// The data routes (see the module docs), the lab routes ([`crate::lab`]) and the dataset routes
/// ([`crate::dataset`]), behind one guard.
pub fn router(service: Arc<DataService>) -> Router {
    crate::guard::guarded(
        Router::new()
            .route("/api/data/seed", post(seed))
            .route("/api/data/churn", post(churn))
            .route("/api/data/query", post(query))
            .route(
                "/api/data/records/{*key}",
                get(get_record).put(put_record).delete(delete_record),
            )
            .route("/api/data/jobs/{id}", get(job))
            .with_state(Arc::clone(&service))
            .merge(crate::lab::router(Arc::clone(&service)))
            .merge(crate::dataset::router(service)),
    )
}

type Svc = State<Arc<DataService>>;

/// Runs `work` in the background, or inline if the job is small, and answers with the job.
/// The work always runs in its own task, so a client that goes away does not stop it.
pub(crate) async fn start_job<F, Fut>(
    service: &Arc<DataService>,
    busy: Busy,
    kind: &'static str,
    total: u64,
    background: Option<bool>,
    work: F,
) -> Response
where
    F: FnOnce(Arc<DataService>, JobRef) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ApiResult<()>> + Send + 'static,
{
    let job = service.new_job(kind, total);
    run_job(service, busy, job, background, work).await
}

/// [`start_job`] for a job that [`DataService::new_job`] made.
pub(crate) async fn run_job<F, Fut>(
    service: &Arc<DataService>,
    busy: Busy,
    job: JobRef,
    background: Option<bool>,
    work: F,
) -> Response
where
    F: FnOnce(Arc<DataService>, JobRef) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ApiResult<()>> + Send + 'static,
{
    let task = {
        let service = Arc::clone(service);
        let job = Arc::clone(&job);
        async move {
            let result = work(Arc::clone(&service), Arc::clone(&job)).await;
            service.finish(&job, result);
            drop(busy);
        }
    };
    let background = background.unwrap_or(job.lock().view.total > INLINE_MAX);
    let handle = tokio::spawn(task);
    let mut guard = job.lock();
    if background {
        guard.refresh();
        return (StatusCode::ACCEPTED, Json(guard.view.clone())).into_response();
    }
    drop(guard);
    let _ = handle.await;
    let mut guard = job.lock();
    guard.refresh();
    match guard.failure.clone() {
        None => (StatusCode::OK, Json(guard.view.clone())).into_response(),
        Some(e) => {
            let (status, message) = e.parts();
            (
                status,
                Json(json!({ "error": message, "job": guard.view.clone() })),
            )
                .into_response()
        }
    }
}

async fn seed(State(service): Svc, body: Bytes) -> ApiResult<Response> {
    let body: SeedBody = parse_body(&body)?;
    let count = body.count.unwrap_or(50_000);
    if count > SEED_MAX {
        return Err(DataError::Bad(format!("count is at most {SEED_MAX}")));
    }
    let batch = body.batch_size.unwrap_or(500);
    if !(1..=2_000).contains(&batch) {
        return Err(DataError::Bad("batch_size is between 1 and 2000".into()));
    }
    let (seed, acks) = (body.seed.unwrap_or(1), acks_of(body.acks));
    let busy = service.try_busy()?;
    Ok(start_job(
        &service,
        busy,
        "seed",
        count,
        body.background,
        move |s, job| {
            // `batch` is at most 2000 here.
            async move { s.run_seed(&job, count, seed, batch as usize, acks).await }
        },
    )
    .await)
}

async fn churn(State(service): Svc, body: Bytes) -> ApiResult<Response> {
    let body: ChurnBody = parse_body(&body)?;
    let share = body.update_share.unwrap_or(0.1);
    if !(0.0..=1.0).contains(&share) {
        return Err(DataError::Bad("update_share is between 0 and 1".into()));
    }
    let busy = service.try_busy()?;
    let add = body.add.unwrap_or(1_000).min(SEED_MAX);
    let delete = body.delete.unwrap_or(500).min(SEED_MAX);
    let plan = plan_churn(&mut service.products.lock(), share, add, delete).ok_or_else(|| {
        DataError::Conflict("there is no data yet: call /api/data/seed first".into())
    })?;
    let total = plan.updates.len() as u64 + plan.adds + plan.deletes.len() as u64;
    let acks = acks_of(body.acks);
    Ok(start_job(
        &service,
        busy,
        "churn",
        total,
        body.background,
        move |s, job| async move { s.run_churn(&job, plan, acks).await },
    )
    .await)
}

async fn job(State(service): Svc, Path(id): Path<u64>) -> ApiResult<Json<JobView>> {
    Ok(Json(service.job(id)?))
}

async fn query(State(service): Svc, body: Bytes) -> ApiResult<Json<QueryOut>> {
    let body: QueryBody = parse_body(&body)?;
    let request = body.to_pb()?;
    let started = Instant::now();
    let reply = service.data.clone().query(request).await?.into_inner();
    Ok(Json(QueryOut {
        total: reply.total,
        rows: reply
            .rows
            .iter()
            .map(|r| RowOut {
                key: r.key.clone(),
                fields: fields_out(&r.fields),
            })
            .collect(),
        groups: reply
            .groups
            .iter()
            .map(|g| GroupOut {
                values: g
                    .values
                    .iter()
                    .map(|v| v.present.then(|| lossy(&v.value)))
                    .collect(),
                reduced: g.reduced.iter().map(aggregate_out).collect(),
            })
            .collect(),
        generations: generations(&reply.generations),
        elapsed_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(0),
    }))
}

/// Query string of the record routes.
#[derive(Debug, Default, Deserialize)]
pub struct RecordQuery {
    /// The collection (default `load`).
    pub collection: Option<String>,
    /// For `GET`: master or replica reads.
    pub read_preference: Option<ReadJson>,
    /// For `PUT` and `DELETE`: the acks (the body of `PUT` may also give them).
    pub acks: Option<AcksJson>,
}

async fn get_record(
    State(service): Svc,
    Path(key): Path<String>,
    Query(q): Query<RecordQuery>,
) -> ApiResult<Json<Value>> {
    let reply = service
        .data
        .clone()
        .get(pb::GetRequest {
            collection: collection_of(q.collection.as_deref()),
            key: key.clone(),
            read_preference: read_of(q.read_preference),
        })
        .await?
        .into_inner();
    Ok(Json(json!({
        "key": key,
        "found": reply.found,
        "fields": fields_out(&reply.fields),
        "generations": generations(&reply.generations),
    })))
}

/// Body of `PUT /api/data/records/{key}`.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct PutBody {
    /// The fields, name to text or number.
    pub fields: BTreeMap<String, Value>,
    /// Optional time to live in milliseconds.
    pub ttl_ms: Option<u64>,
    /// The acks (overrides the query string).
    pub acks: Option<AcksJson>,
}

async fn put_record(
    State(service): Svc,
    Path(key): Path<String>,
    Query(q): Query<RecordQuery>,
    body: Bytes,
) -> ApiResult<Json<Value>> {
    let body: PutBody = parse_body(&body)?;
    if body.fields.is_empty() {
        return Err(DataError::Bad("fields must not be empty".into()));
    }
    let reply = service
        .data
        .clone()
        .insert(pb::InsertRequest {
            collection: collection_of(q.collection.as_deref()),
            key: key.clone(),
            fields: fields_in(&body.fields)?,
            ttl_ms: body.ttl_ms,
            acks: acks_of(body.acks.or(q.acks)),
        })
        .await?
        .into_inner();
    Ok(Json(json!({
        "key": key,
        "generations": generations(&reply.generations),
    })))
}

async fn delete_record(
    State(service): Svc,
    Path(key): Path<String>,
    Query(q): Query<RecordQuery>,
) -> ApiResult<Json<Value>> {
    let reply = service
        .data
        .clone()
        .delete(pb::KeyRequest {
            collection: collection_of(q.collection.as_deref()),
            key: key.clone(),
            acks: acks_of(q.acks),
        })
        .await?
        .into_inner();
    Ok(Json(json!({
        "key": key,
        "deleted": reply.deleted,
        "generations": generations(&reply.generations),
    })))
}

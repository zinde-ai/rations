//! Aggregation and cursors: [`AggregateOptions`] (the steps of an aggregation, with the methods
//! of the embedded library's `rations::engine::AggregateOptions`), rows and [`Cursor`].

use std::time::Duration;

use rations_proto::pb;

use crate::client::{Client, Kind};
use crate::error::{Error, Result};
use crate::search::Order;

/// A reducer of a group-by step: a function, its arguments and the name of its result.
#[derive(Clone, Debug, PartialEq)]
pub struct Reduce(pb::AggregateReducer);

impl Reduce {
    /// A reducer: `Reduce::new("SUM", &["@price"])`.
    pub fn new(function: &str, args: &[&str]) -> Reduce {
        Reduce(pb::AggregateReducer {
            function: function.to_owned(),
            args: args.iter().map(|a| (*a).to_owned()).collect(),
            alias: String::new(),
        })
    }

    /// The number of rows in the group.
    pub fn count() -> Reduce {
        Reduce::new("COUNT", &[])
    }

    /// The name the result is shown under.
    #[must_use]
    pub fn alias(mut self, alias: &str) -> Reduce {
        self.0.alias = alias.to_owned();
        self
    }
}

/// The pipeline of an aggregation: steps in the order they are added. Build one with
/// [`AggregateOptions::new`] and the methods below.
///
/// ```
/// use rations_client::{AggregateOptions, Order, Reduce};
///
/// let options = AggregateOptions::new()
///     .group_by(&["cat"], &[Reduce::count().alias("n"), Reduce::new("SUM", &["@price"]).alias("total")])
///     .sort_by(&[("total", Order::Desc)], None);
/// # let _ = options;
/// ```
#[derive(Clone, Debug, Default)]
pub struct AggregateOptions {
    request: pb::AggregateRequest,
}

impl AggregateOptions {
    /// No steps.
    pub fn new() -> AggregateOptions {
        AggregateOptions::default()
    }

    fn step(mut self, kind: pb::aggregate_step::Kind) -> AggregateOptions {
        self.request
            .steps
            .push(pb::AggregateStep { kind: Some(kind) });
        self
    }

    /// Loads document fields into the rows.
    #[must_use]
    pub fn load(self, fields: &[&str]) -> AggregateOptions {
        self.step(pb::aggregate_step::Kind::Load(pb::AggregateLoad {
            fields: fields
                .iter()
                .map(|f| pb::ReturnField {
                    name: (*f).to_owned(),
                    alias: String::new(),
                })
                .collect(),
            all: false,
        }))
    }

    /// Loads a document field under another name.
    #[must_use]
    pub fn load_as(self, field: &str, name: &str) -> AggregateOptions {
        self.step(pb::aggregate_step::Kind::Load(pb::AggregateLoad {
            fields: vec![pb::ReturnField {
                name: field.to_owned(),
                alias: name.to_owned(),
            }],
            all: false,
        }))
    }

    /// Loads every field of the document.
    #[must_use]
    pub fn load_all(self) -> AggregateOptions {
        self.step(pb::aggregate_step::Kind::Load(pb::AggregateLoad {
            fields: Vec::new(),
            all: true,
        }))
    }

    /// Groups the rows by fields and reduces each group.
    #[must_use]
    pub fn group_by(self, fields: &[&str], reducers: &[Reduce]) -> AggregateOptions {
        self.step(pb::aggregate_step::Kind::GroupBy(pb::AggregateGroupBy {
            fields: fields.iter().map(|f| (*f).to_owned()).collect(),
            reducers: reducers.iter().map(|r| r.0.clone()).collect(),
        }))
    }

    /// Computes an expression into a new field.
    #[must_use]
    pub fn apply(self, expression: &str, name: &str) -> AggregateOptions {
        self.step(pb::aggregate_step::Kind::Apply(pb::AggregateApply {
            expression: expression.to_owned(),
            alias: name.to_owned(),
        }))
    }

    /// Keeps the rows for which an expression is true.
    #[must_use]
    pub fn filter(self, expression: &str) -> AggregateOptions {
        self.step(pb::aggregate_step::Kind::Filter(expression.to_owned()))
    }

    /// Sorts the rows, keeping only the first `max` if given.
    #[must_use]
    pub fn sort_by(self, keys: &[(&str, Order)], max: Option<usize>) -> AggregateOptions {
        self.step(pb::aggregate_step::Kind::SortBy(pb::AggregateSort {
            keys: keys
                .iter()
                .map(|(field, order)| pb::AggregateSortKey {
                    field: (*field).to_owned(),
                    order: order.proto(),
                })
                .collect(),
            max: max.map(|m| m as u64),
        }))
    }

    /// The page: skips `offset` rows and returns at most `count`.
    #[must_use]
    pub fn limit(self, offset: usize, count: usize) -> AggregateOptions {
        self.step(pb::aggregate_step::Kind::Limit(pb::SearchLimit {
            offset: offset as u64,
            count: count as u64,
        }))
    }

    /// The `$name`s of the query. Calls add up.
    #[must_use]
    pub fn params(mut self, params: &[(&str, &str)]) -> AggregateOptions {
        for (name, value) in params {
            self.request
                .params
                .insert((*name).to_owned(), value.as_bytes().to_vec());
        }
        self
    }

    /// The query dialect.
    #[must_use]
    pub fn dialect(mut self, dialect: u32) -> AggregateOptions {
        self.request.dialect = Some(dialect);
        self
    }

    /// No stemming.
    #[must_use]
    pub fn verbatim(mut self) -> AggregateOptions {
        self.request.verbatim = true;
        self
    }

    /// Words are looked for in these text fields only. Calls add up.
    #[must_use]
    pub fn in_fields(mut self, fields: &[&str]) -> AggregateOptions {
        self.request
            .in_fields
            .extend(fields.iter().map(|f| (*f).to_owned()));
        self
    }

    /// Each row starts with its document's score as `__score`.
    #[must_use]
    pub fn add_scores(mut self) -> AggregateOptions {
        self.request.add_scores = true;
        self
    }

    /// The longest the server works on the aggregation, in milliseconds, waiting included; 0 is no limit. When
    /// it passes, the call fails without rows or a cursor and is not tried again:
    /// [`Error::is_query_timeout`](crate::Error::is_query_timeout). Reading an open cursor has no such limit.
    #[must_use]
    pub fn timeout_ms(mut self, ms: u64) -> AggregateOptions {
        self.request.timeout_ms = Some(ms);
        self
    }

    /// The request for `query` on the index `index`.
    fn request(&self, index: &str, query: &str) -> pb::AggregateRequest {
        pb::AggregateRequest {
            index: index.to_owned(),
            query: query.to_owned(),
            ..self.request.clone()
        }
    }

    /// The request for `query` over the keys under `prefix`.
    fn prefix_request(&self, prefix: &str, query: &str) -> pb::AggregateRequest {
        pb::AggregateRequest {
            key_prefix: Some(prefix.to_owned()),
            ..self.request("", query)
        }
    }
}

/// A value of a row. Numbers come as their decimal text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    /// No value.
    Nil,
    /// A text.
    Text(Vec<u8>),
    /// A list of texts (`TOLIST`, `RANDOM_SAMPLE`).
    List(Vec<Vec<u8>>),
}

impl Value {
    /// The text as a string, if it is a text in UTF-8.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Text(text) => std::str::from_utf8(text).ok(),
            _ => None,
        }
    }

    /// The text read as a number.
    pub fn as_f64(&self) -> Option<f64> {
        self.as_str()?.parse().ok()
    }
}

impl From<pb::AggregateValue> for Value {
    fn from(v: pb::AggregateValue) -> Value {
        match v.kind {
            Some(pb::aggregate_value::Kind::Text(t)) => Value::Text(t),
            Some(pb::aggregate_value::Kind::List(l)) => Value::List(l.items),
            Some(pb::aggregate_value::Kind::Null(_)) | None => Value::Nil,
        }
    }
}

/// A row: names and values, in order.
pub type Row = Vec<(String, Value)>;

fn rows(from: Vec<pb::AggregateRow>) -> Vec<Row> {
    from.into_iter()
        .map(|row| {
            row.fields
                .into_iter()
                .map(|f| (f.name, f.value.map(Value::from).unwrap_or(Value::Nil)))
                .collect()
        })
        .collect()
}

/// The rows of an aggregation.
#[derive(Clone, Debug, PartialEq)]
pub struct AggregateResult {
    /// How many groups (or documents, once sorted) there are.
    pub total: u64,
    /// The rows: each a list of names and values.
    pub rows: Vec<Row>,
    /// The name of the index that answered, also if the call named an alias. A server of a version
    /// that does not tell leaves it empty.
    pub index: String,
    /// Why the rows ended early: an `apply` or `filter` read a field that a document lacks, so
    /// the rows stop before it. Empty when nothing did; at most one text today. A server of a
    /// version that does not tell leaves it empty.
    pub warnings: Vec<String>,
}

/// One batch of the rows of an aggregation read through a cursor.
#[derive(Clone, Debug, PartialEq)]
pub struct CursorBatch {
    /// The id to read the next batch by; 0 when this is the last batch (the cursor is gone).
    pub id: i64,
    /// The total in this batch: a count of groups in the first batch and 0
    /// after it.
    pub total: u64,
    /// The batch's rows.
    pub rows: Vec<Row>,
    /// The name of the index that answered, also if the call named an alias. A server of a version
    /// that does not tell leaves it empty.
    pub index: String,
    /// As [`AggregateResult::warnings`]. Only the last batch (id 0) has them, also when it has
    /// no row.
    pub warnings: Vec<String>,
}

impl From<pb::CursorBatchResponse> for CursorBatch {
    fn from(b: pb::CursorBatchResponse) -> CursorBatch {
        CursorBatch {
            id: b.id,
            total: b.total,
            rows: rows(b.rows),
            index: b.index,
            warnings: b.warnings,
        }
    }
}

/// An open cursor over the rows of an aggregation: read its batches with [`Cursor::next`].
/// The server frees a cursor that sits idle for too long, so read it, or [`close`](Cursor::close)
/// it, soon.
#[derive(Debug)]
pub struct Cursor {
    client: Client,
    index: String,
    id: i64,
    first: Option<CursorBatch>,
    done: bool,
}

impl Cursor {
    /// The next batch, `None` after the last one. The first call returns the batch the
    /// aggregation answered with.
    pub async fn next(&mut self) -> Result<Option<CursorBatch>> {
        if let Some(batch) = self.first.take() {
            return Ok(Some(batch));
        }
        if self.done {
            return Ok(None);
        }
        let batch = self.client.cursor_read(&self.index, self.id, None).await?;
        self.id = batch.id;
        self.done = batch.id == 0;
        Ok(Some(batch))
    }

    /// Deletes the cursor on the server if it is still open.
    pub async fn close(mut self) -> Result<()> {
        self.first = None;
        if self.done {
            return Ok(());
        }
        self.done = true;
        self.client.cursor_delete(&self.index, self.id).await
    }
}

impl Client {
    /// Runs an aggregation and returns all the rows. `index` may be an alias.
    pub async fn aggregate(
        &self,
        index: &str,
        query: &str,
        options: &AggregateOptions,
    ) -> Result<AggregateResult> {
        self.run_aggregate(options.request(index, query)).await
    }

    /// [`aggregate`](Self::aggregate) over the hashes whose key starts with `prefix`, on an index
    /// that Rations picks as [`search_prefix`](Self::search_prefix) does; [`AggregateResult::index`]
    /// names it. The index has every field that a step reads from the documents.
    pub async fn aggregate_prefix(
        &self,
        prefix: &str,
        query: &str,
        options: &AggregateOptions,
    ) -> Result<AggregateResult> {
        self.run_aggregate(options.prefix_request(prefix, query))
            .await
    }

    async fn run_aggregate(&self, message: pb::AggregateRequest) -> Result<AggregateResult> {
        let reply = self
            .call(Kind::Read, |mut c| {
                let request = message.clone();
                async move { c.aggregate(request).await }
            })
            .await?;
        Ok(AggregateResult {
            total: reply.total,
            rows: rows(reply.rows),
            index: reply.index,
            warnings: reply.warnings,
        })
    }

    /// Runs an aggregation and opens a cursor over the rows, in
    /// batches of `count` (1000 without it). The cursor stays on the pod that answered for
    /// `max_idle` (at most and by default 300 s) after each read; any pod answers its reads. An
    /// index has at most 128 open cursors. Not tried again after the request was sent: a lost
    /// reply would leave a cursor open.
    pub async fn aggregate_cursor(
        &self,
        index: &str,
        query: &str,
        options: &AggregateOptions,
        count: Option<usize>,
        max_idle: Option<Duration>,
    ) -> Result<Cursor> {
        let mut cursor = self
            .open_cursor(options.request(index, query), count, max_idle)
            .await?;
        cursor.index = index.to_owned();
        Ok(cursor)
    }

    /// [`aggregate_cursor`](Self::aggregate_cursor) over the hashes whose key starts with `prefix`,
    /// on an index that Rations picks as [`aggregate_prefix`](Self::aggregate_prefix) does. The
    /// cursor reads the rest through that index, which [`CursorBatch::index`] names.
    pub async fn aggregate_prefix_cursor(
        &self,
        prefix: &str,
        query: &str,
        options: &AggregateOptions,
        count: Option<usize>,
        max_idle: Option<Duration>,
    ) -> Result<Cursor> {
        self.open_cursor(options.prefix_request(prefix, query), count, max_idle)
            .await
    }

    /// Opens a cursor on `aggregate`, to be read through the index that answered.
    async fn open_cursor(
        &self,
        aggregate: pb::AggregateRequest,
        count: Option<usize>,
        max_idle: Option<Duration>,
    ) -> Result<Cursor> {
        let message = pb::AggregateCursorRequest {
            aggregate: Some(aggregate),
            count: count.map(to_u32).transpose()?,
            max_idle_ms: max_idle
                .map(|d| to_u32(d.as_millis() as usize))
                .transpose()?,
        };
        let batch: CursorBatch = self
            .call(Kind::Once, |mut c| {
                let request = message.clone();
                async move { c.aggregate_cursor(request).await }
            })
            .await?
            .into();
        Ok(Cursor {
            client: self.clone(),
            index: batch.index.clone(),
            id: batch.id,
            done: batch.id == 0,
            first: Some(batch),
        })
    }

    /// Reads the next batch of a cursor, of `count` rows or the cursor's own
    /// size. Not tried again after the request was sent: a lost reply would skip a batch.
    pub async fn cursor_read(
        &self,
        index: &str,
        id: i64,
        count: Option<usize>,
    ) -> Result<CursorBatch> {
        let message = pb::CursorReadRequest {
            index: index.to_owned(),
            id,
            count: count.map(to_u32).transpose()?,
        };
        self.call(Kind::Once, |mut c| {
            let request = message.clone();
            async move { c.cursor_read(request).await }
        })
        .await
        .map(CursorBatch::from)
    }

    /// Deletes a cursor.
    pub async fn cursor_delete(&self, index: &str, id: i64) -> Result<()> {
        let message = pb::CursorRequest {
            index: index.to_owned(),
            id,
        };
        self.call(Kind::Once, |mut c| {
            let request = message.clone();
            async move { c.cursor_delete(request).await }
        })
        .await
        .map(|_| ())
    }

    /// Frees the cursors of one pod that are idle for too long; how many.
    pub async fn cursor_sweep(&self, index: &str) -> Result<u64> {
        let message = pb::CursorSweepRequest {
            index: index.to_owned(),
        };
        self.call(Kind::Idempotent, |mut c| {
            let request = message.clone();
            async move { c.cursor_sweep(request).await }
        })
        .await
        .map(|r| r.freed)
    }
}

fn to_u32(n: usize) -> Result<u32> {
    u32::try_from(n).map_err(|_| Error::new(tonic::Code::InvalidArgument, "a number is too big"))
}

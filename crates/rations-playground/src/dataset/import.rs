//! Import routes: they read a CSV or JSON text and write its rows as hashes (see [`super`] for the conventions,
//! [`parse`](super::parse) for how a text is read and [`suggest`] for the rules
//! of the suggestions).
//!
//! `POST /api/datasets/import/preview` takes
//!
//! ```json
//! { "format": "auto", "text": "id,title\n1,Alien\n2,Arrival\n3\n", "file_name": "movies.csv" }
//! ```
//!
//! Only `text` is required. `format` is `"auto"` (also when absent), `"csv"`, `"json"` (an array
//! of objects) or `"json_lines"`. It calls no server and writes nothing. It answers
//!
//! ```json
//! { "format": "csv", "row_count": 2,
//!   "rows": [ {"line": 2, "number": 1, "values": {"id": "1", "title": "Alien"}} ],
//!   "errors": [ {"line": 4, "reason": "the row has 1 cells, the header has 2"} ], "error_count": 1,
//!   "fields": [ {"name": "id", "type": "numeric", "sortable": true, "reason": "every value is a number"} ],
//!   "id_column": "id", "suggested_name": "movies", "suggested_prefix": "movies:" }
//! ```
//!
//! - `row_count` counts the good rows; `rows` has the first [`PREVIEW_ROWS`] of them. `number` is
//!   the row number that names a document when there is no id column; bad rows count in it.
//! - `errors` has the first [`MAX_ERRORS`](super::parse::MAX_ERRORS) bad rows, `error_count` counts
//!   them all.
//! - `fields` has every column in order, with all options of [`FieldJson`](crate::lab::index::FieldJson)
//!   and the `reason`, which an index body does not take.
//! - `id_column` is `null` if the row number names the documents. `suggested_name` and
//!   `suggested_prefix` are `null` without a `file_name`, or if nothing in it can be a name.
//!
//! `POST /api/datasets/import/load` takes
//!
//! ```json
//! { "format": "csv", "text": "id,title\n1,Alien\n", "prefix": "movies:", "id_column": "id", "background": null }
//! ```
//!
//! and writes every good row as the hash `<prefix><id>`. `text` and `prefix` are required.
//!
//! - `id_column` names the column with the ids; it stays a field of the hash too. `null` (also when
//!   absent) means the row number, the `number` of the preview. A column the text does not have is
//!   a 400, and so is an empty `prefix`.
//! - The values are those of the preview. A hash that exists already gets the values of the row and
//!   keeps its other fields.
//! - It answers with a job of kind `import`, like a load of [`super::generate`]: `200` when it is
//!   finished, or `202` for more than [`INLINE_MAX`](crate::data::INLINE_MAX) rows (`background`
//!   overrides it). `total` counts the rows to write: `done` and `rejected` together.
//! - Rows that cannot be written are skipped: the bad rows of the preview, a row without any value,
//!   a missing or empty id, an id an earlier row has (also if the server refused that row), and a
//!   row the server refuses (a value that does not fit an index, a key that is a suggestion
//!   dictionary) or that is larger than a message to it may be (4 MiB); these two count in
//!   `rejected` too. The job lists the first [`MAX_SKIPPED`](crate::data::MAX_SKIPPED) by line and
//!   counts them all:
//!   `"skipped": [{"line": 4, "key": "movies:1", "reason": "..."}], "skipped_count": 1`. `key` is
//!   `null` if the row has none.
//! - A call that fails as a whole (`HashSetMany`, many rows each) fails the job; the rows written
//!   before it stay.
//!
//! `POST /api/datasets/import/check` takes the body of a load, writes nothing, and tells which rows would
//! change a hash that exists (`KeyExists`):
//!
//! ```json
//! { "existing_count": 1, "existing": [ {"line": 2, "key": "movies:1"} ] }
//! ```
//!
//! `existing` has the first [`PREVIEW_ROWS`] of them by line, `existing_count` counts them all.
//!
//! A text that cannot be read as a whole is a 400 with the line and the reason.
//!
//! The body of an import route is at most [`MAX_BODY_MIB`] MiB, the JSON around and inside `text`
//! included; a larger one is a 413.

use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, FromRequest, Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use rations_server::pb;
use serde::Deserialize;
use serde_json::{json, Map, Value};

use super::list::key_chunks;
use super::parse::{parse, Cell, Format, Parsed, Row, RowError};
use super::suggest;
use super::write::{write_hashes, Document};
use crate::data::{run_job, DataError, DataService, Skipped, SkippedRow};
use crate::lab::{parse_body, LabResult};

/// The largest body of an import route, in MiB.
pub const MAX_BODY_MIB: usize = 20;
/// How many rows a preview shows, and a check lists.
pub const PREVIEW_ROWS: usize = 20;

/// Body of `POST /api/datasets/import/preview`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreviewBody {
    /// How `text` is written; absent means [`Format::Auto`].
    #[serde(default)]
    pub format: Format,
    /// The text to read.
    pub text: String,
    /// The name of the file the text comes from, for the suggested name.
    pub file_name: Option<String>,
}

/// Body of `POST /api/datasets/import/load` and `POST /api/datasets/import/check`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoadBody {
    /// How `text` is written; absent means [`Format::Auto`].
    #[serde(default)]
    pub format: Format,
    /// The text to read.
    pub text: String,
    /// What every key starts with.
    pub prefix: String,
    /// The column with the ids; absent means the row number.
    pub id_column: Option<String>,
    /// Force the background (`true`) or the inline (`false`) mode.
    pub background: Option<bool>,
}

/// The body of an import route; one over the limit is a 413 that names it.
pub(crate) struct ImportBody(pub Bytes);

impl<S: Send + Sync> FromRequest<S> for ImportBody {
    type Rejection = Response;

    async fn from_request(request: Request, state: &S) -> Result<Self, Response> {
        let rejection = match Bytes::from_request(request, state).await {
            Ok(body) => return Ok(Self(body)),
            Err(rejection) => rejection.into_response(),
        };
        if rejection.status() != StatusCode::PAYLOAD_TOO_LARGE {
            return Err(rejection);
        }
        let error = format!("the request body is larger than the limit of {MAX_BODY_MIB} MiB");
        Err((rejection.status(), Json(json!({ "error": error }))).into_response())
    }
}

/// The import routes, to be merged into [`super::router`].
pub(crate) fn routes() -> Router<Arc<DataService>> {
    Router::new()
        .route("/api/datasets/import/preview", post(preview))
        .route("/api/datasets/import/check", post(check))
        .route("/api/datasets/import/load", post(load))
        .layer(DefaultBodyLimit::max(MAX_BODY_MIB * 1024 * 1024))
}

/// The error of a text that cannot be read as a whole.
fn unreadable(error: &RowError) -> DataError {
    DataError::Bad(format!("InvalidArgument: {error}"))
}

/// Runs `work` on a thread of its own: reading a big text takes a while, so it must not hold up
/// the other requests.
async fn read<T: Send + 'static>(
    work: impl FnOnce() -> LabResult<T> + Send + 'static,
) -> LabResult<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|e| tonic::Status::internal(format!("reading the text failed: {e}")))?
}

async fn preview(ImportBody(body): ImportBody) -> LabResult<Json<Value>> {
    read(move || {
        let body: PreviewBody = parse_body(&body)?;
        let parsed = parse(body.format, &body.text).map_err(|e| unreadable(&e))?;
        Ok(Json(answer(&parsed, body.file_name.as_deref())))
    })
    .await
}

/// Reads the body of a load: what it writes, and whether in the background.
async fn read_plan(body: Bytes) -> LabResult<(Plan, Option<bool>)> {
    read(move || {
        let body: LoadBody = parse_body(&body)?;
        if body.prefix.is_empty() {
            return Err(DataError::Bad("prefix must not be empty".into()));
        }
        let parsed = parse(body.format, &body.text).map_err(|e| unreadable(&e))?;
        let plan = plan(parsed, &body.prefix, body.id_column.as_deref())?;
        Ok((plan, body.background))
    })
    .await
}

async fn check(
    State(service): State<Arc<DataService>>,
    ImportBody(body): ImportBody,
) -> LabResult<Json<Value>> {
    let (plan, _) = read_plan(body).await?;
    let (lines, keys): (Vec<usize>, Vec<String>) =
        plan.rows.into_iter().map(|row| (row.line, row.key)).unzip();
    let (count, first) = existing(&service, &keys).await?;
    let rows: Vec<Value> = first
        .into_iter()
        .map(|at| json!({ "line": lines[at], "key": keys[at] }))
        .collect();
    Ok(Json(json!({ "existing_count": count, "existing": rows })))
}

/// How many of `keys` exist, and where the first [`PREVIEW_ROWS`] of them stand. The server only
/// counts, so a chunk is halved until each part has all of its keys or none.
async fn existing(service: &DataService, keys: &[String]) -> LabResult<(usize, Vec<usize>)> {
    let mut total = 0;
    let mut first = Vec::new();
    let mut start = 0;
    for chunk in key_chunks(keys) {
        let count = count_existing(service, chunk).await?;
        total += count;
        let mut parts = vec![(start..start + chunk.len(), count)];
        start += chunk.len();
        while let Some((part, count)) = parts.pop() {
            let room = PREVIEW_ROWS - first.len();
            if count == 0 || room == 0 {
                continue;
            }
            if count >= part.len() {
                first.extend(part.take(room));
                continue;
            }
            let middle = part.start + part.len() / 2;
            let left = count_existing(service, &keys[part.start..middle]).await?;
            // Keys can come and go between the calls.
            parts.push((middle..part.end, count.saturating_sub(left)));
            parts.push((part.start..middle, left));
        }
    }
    Ok((total, first))
}

async fn count_existing(service: &DataService, keys: &[String]) -> LabResult<usize> {
    let keys = keys.to_vec();
    let reply = service
        .rations()
        .key_exists(pb::KeysRequest { keys })
        .await?;
    Ok(usize::try_from(reply.into_inner().count).unwrap_or(usize::MAX))
}

async fn load(
    State(service): State<Arc<DataService>>,
    ImportBody(body): ImportBody,
) -> LabResult<Response> {
    let (plan, background) = read_plan(body).await?;
    let busy = service.try_busy()?;
    let job = service.new_job("import", plan.rows.len() as u64);
    job.lock().view.skipped = Some(plan.skipped);
    let (columns, rows) = (plan.columns, plan.rows);
    let work = move |service: Arc<DataService>, job| async move {
        let documents = rows.into_iter().map(move |row| row.document(&columns));
        write_hashes(&service, &job, documents).await
    };
    Ok(run_job(&service, busy, job, background, work).await)
}

/// A row to write.
struct PlannedRow {
    line: usize,
    key: String,
    cells: Vec<Cell>,
}

impl PlannedRow {
    fn document(self, columns: &[String]) -> Document {
        let field = |cell: Cell| pb::Field {
            name: columns[cell.column].clone(),
            value: cell.text.into_bytes(),
        };
        Document {
            key: self.key,
            fields: self.cells.into_iter().map(field).collect(),
            line: Some(self.line),
        }
    }
}

/// What a load writes, and what it leaves out before it calls the server.
struct Plan {
    columns: Vec<String>,
    rows: Vec<PlannedRow>,
    skipped: Skipped,
}

/// Gives every good row its key.
fn plan(parsed: Parsed, prefix: &str, id_column: Option<&str>) -> LabResult<Plan> {
    let id_column = id_column
        .map(|name| {
            let column = parsed.columns.iter().position(|column| column == name);
            column
                .map(|column| (column, name))
                .ok_or_else(|| DataError::Bad(format!("the text has no column {name:?}")))
        })
        .transpose()?;
    // The errors that `parsed` only counts are behind those it lists, so they are not among the
    // first skipped rows either.
    let mut skipped = Skipped {
        skipped: Vec::new(),
        skipped_count: (parsed.error_count - parsed.errors.len()) as u64,
    };
    for RowError { line, reason } in parsed.errors {
        let key = None;
        skipped.add(SkippedRow { line, key, reason });
    }
    let mut rows = Vec::with_capacity(parsed.rows.len());
    // The keys so far, each with its line.
    let mut used: HashMap<String, usize> = HashMap::new();
    for Row {
        line,
        number,
        cells,
    } in parsed.rows
    {
        let mut skip = |key, reason| skipped.add(SkippedRow { line, key, reason });
        let key = match id_column {
            None => Some(format!("{prefix}{number}")),
            Some((column, _)) => cells
                .iter()
                .find(|cell| cell.column == column && !cell.text.is_empty())
                .map(|cell| format!("{prefix}{}", cell.text)),
        };
        if cells.is_empty() {
            skip(key, "the row has no value".into());
            continue;
        }
        let Some(key) = key else {
            let name = id_column.map_or("", |(_, name)| name);
            skip(None, format!("the id in {name:?} is missing or empty"));
            continue;
        };
        match used.entry(key.clone()) {
            Entry::Occupied(first) => {
                let reason = format!("the id is already used on line {}", first.get());
                skip(Some(key), reason);
            }
            Entry::Vacant(free) => {
                free.insert(line);
                rows.push(PlannedRow { line, key, cells });
            }
        }
    }
    Ok(Plan {
        columns: parsed.columns,
        rows,
        skipped,
    })
}

fn answer(parsed: &Parsed, file_name: Option<&str>) -> Value {
    let row = |row: &Row| {
        let values: Map<String, Value> = row
            .cells
            .iter()
            .map(|cell| (parsed.columns[cell.column].clone(), json!(cell.text)))
            .collect();
        json!({ "line": row.line, "number": row.number, "values": values })
    };
    let rows: Vec<Value> = parsed.rows.iter().take(PREVIEW_ROWS).map(row).collect();
    let name = file_name.and_then(suggest::dataset_name);
    json!({
        "format": parsed.format,
        "row_count": parsed.rows.len(),
        "rows": rows,
        "errors": parsed.errors,
        "error_count": parsed.error_count,
        "fields": suggest::fields(parsed),
        "id_column": suggest::id_column(parsed),
        "suggested_prefix": name.as_ref().map(|name| format!("{name}:")),
        "suggested_name": name,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::MAX_SKIPPED;

    fn planned(text: &str, id_column: Option<&str>) -> Plan {
        plan(parse(Format::Auto, text).unwrap(), "m:", id_column).unwrap()
    }

    fn keys(plan: &Plan) -> Vec<&str> {
        plan.rows.iter().map(|row| row.key.as_str()).collect()
    }

    #[test]
    fn row_numbers_count_the_bad_rows() {
        let plan = planned("a,b\n1,x\nbad\n,\n1,x\n", None);
        assert_eq!(keys(&plan), ["m:1", "m:4"]);
        let skipped: Vec<_> = plan
            .skipped
            .skipped
            .iter()
            .map(|row| (row.line, row.key.as_deref()))
            .collect();
        assert_eq!(skipped, [(3, None), (4, Some("m:3"))]);
    }

    #[test]
    fn the_first_skipped_rows_are_listed_by_line_and_all_are_counted() {
        // Lines 2 and 3 repeat: a row the parser refuses, and one with a used id.
        let text = format!("id,t\n{}", "bad\n1,x\n".repeat(150));
        let plan = planned(&text, Some("id"));
        assert_eq!(keys(&plan), ["m:1"]);
        assert_eq!(plan.skipped.skipped_count, 299);
        let lines: Vec<usize> = plan.skipped.skipped.iter().map(|row| row.line).collect();
        let want: Vec<usize> = (2..).filter(|line| *line != 3).take(MAX_SKIPPED).collect();
        assert_eq!(lines, want);
    }

    #[test]
    fn an_unknown_id_column_is_refused() {
        let parsed = parse(Format::Auto, "a\n1\n").unwrap();
        assert!(matches!(
            plan(parsed, "m:", Some("id")),
            Err(DataError::Bad(_))
        ));
    }
}

//! The aggregation cursor routes of the Search lab (see [`super`] for the conventions).
//!
//! A cursor runs an aggregation once and hands its rows out in batches. The pod that answered
//! keeps the rest in memory until the last batch is read, the cursor is deleted or it has been
//! idle for too long.
//!
//! - `POST /api/lab/cursors` opens a cursor (`AggregateCursor`). The body is the one of
//!   [`aggregate`](super::aggregate) (`index` or `key_prefix`, `query`, `steps`,
//!   `add_scores`, `in_fields`, `params`, `dialect`, `verbatim`) without `trace` and
//!   `row_limit`, plus two optional names: `count`, the rows in a batch (default
//!   [`DEFAULT_BATCH`], at most [`MAX_BATCH`]), and `max_idle_ms`, how long the cursor may stay
//!   unread (the server's limits apply).
//! - `POST /api/lab/cursors/read` reads the next batch (`CursorRead`). The body is
//!   `{"index": "docs", "id": "123", "count": 5}`; `count` is optional and defaults to the cursor's
//!   own batch size.
//! - `DELETE /api/lab/cursors/{index}/{id}` frees a cursor (`CursorDelete`) and answers `{}`.
//!
//! Opening and reading answer `{"id", "index", "total", "rows", "truncated", "elapsed_ms"}`:
//!
//! - `id` is a string, because a 64-bit number is not exact in a browser. `"0"` means this was the
//!   last batch and the cursor is gone.
//! - `index` is the index that answered. A read or a delete must name it (or an alias of it), also when the
//!   cursor was opened with a `key_prefix`.
//! - `total` is the server's count (a count of groups in the first batch and 0 after it), `rows` is
//!   the batch in the shape of [`aggregate`](super::aggregate), and `truncated` is `false`: a batch
//!   is never cut here, since rows cut from a batch could not be read again.
//!
//! An `id` is decimal digits only and fits a signed 64-bit number; anything else is a 400 from
//! the playground, before any call. A cursor that is gone (read to its end, deleted, idle for too
//! long, or its index dropped) is the server's `NotFound` text (404), and so is an id no cursor
//! ever had. Nothing is retried.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use axum::extract::{Path, State};
use axum::routing::{delete, post};
use axum::{Json, Router};
use rations_server::pb;
use serde::Deserialize;
use serde_json::{json, Value};

use super::aggregate::{rows_json, to_request, AggregateBody, StepBody, MAX_ROW_LIMIT};
use super::search::invalid;
use super::{parse_body, LabResult};
use crate::data::DataService;

/// The rows in a batch when an opening body gives no `count`.
pub const DEFAULT_BATCH: u32 = 100;
/// The most rows a batch holds.
pub const MAX_BATCH: u32 = MAX_ROW_LIMIT as u32;

/// Body of `POST /api/lab/cursors`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct OpenBody {
    /// An index name or an alias; required without `key_prefix`.
    pub index: Option<String>,
    /// In place of `index`: the server picks an index over this key prefix.
    pub key_prefix: Option<String>,
    /// The query; required.
    pub query: Option<String>,
    /// The pipeline, as in [`AggregateBody`].
    #[serde(deserialize_with = "super::objects")]
    pub steps: Vec<StepBody>,
    /// Start each row with its document's score as `__score`.
    pub add_scores: bool,
    /// Look for the words of the query in these text fields only.
    pub in_fields: Vec<String>,
    /// The texts of the `$name`s of the query.
    pub params: BTreeMap<String, String>,
    /// How the query is read, 1 to 4.
    pub dialect: Option<u32>,
    /// Look for the words as typed, without their other forms.
    pub verbatim: bool,
    /// Rows in a batch, at most [`MAX_BATCH`].
    pub count: Option<u32>,
    /// How long the cursor may stay unread, in milliseconds.
    pub max_idle_ms: Option<u32>,
}

/// Body of `POST /api/lab/cursors/read`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ReadBody {
    /// The index the cursor was opened on; required.
    pub index: Option<String>,
    /// The cursor's id, a string of digits; required.
    pub id: Option<String>,
    /// Rows in the batch, at most [`MAX_BATCH`]; absent: the cursor's own size.
    pub count: Option<u32>,
}

/// The cursor id a string names: decimal digits only, at most `i64::MAX`.
pub fn parse_id(text: &str) -> LabResult<i64> {
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid(&format!(
            "a cursor id is a string of digits, got {text:?}"
        )));
    }
    text.parse::<i64>()
        .map_err(|_| invalid(&format!("the cursor id {text:?} is too large")))
}

/// The string a cursor id travels as.
pub fn id_string(id: i64) -> String {
    id.to_string()
}

/// A batch size of a body, or the 400 for one too large.
fn batch_size(count: Option<u32>) -> LabResult<Option<u32>> {
    match count {
        Some(count) if count > MAX_BATCH => Err(invalid(&format!("count is at most {MAX_BATCH}"))),
        other => Ok(other),
    }
}

/// The cursor routes, to be merged into [`super::router`].
pub(crate) fn routes() -> Router<Arc<DataService>> {
    Router::new()
        .route("/api/lab/cursors", post(open))
        .route("/api/lab/cursors/read", post(read))
        .route("/api/lab/cursors/{index}/{id}", delete(delete_cursor))
}

/// The answer for a batch the server sent.
fn answer(reply: &pb::CursorBatchResponse, started: Instant) -> Json<Value> {
    // A batch is never cut: it holds at most `MAX_BATCH` rows, which is the most a limit lets by.
    let (rows, truncated) = rows_json(&reply.rows, reply.rows.len());
    Json(json!({
        "id": id_string(reply.id),
        "index": reply.index,
        "total": reply.total,
        "rows": rows,
        "truncated": truncated,
        "warnings": reply.warnings,
        "elapsed_ms": started.elapsed().as_millis() as u64,
    }))
}

async fn open(
    State(service): State<Arc<DataService>>,
    body: axum::body::Bytes,
) -> LabResult<Json<Value>> {
    let body: OpenBody = parse_body(&body)?;
    let count = batch_size(body.count)?.unwrap_or(DEFAULT_BATCH);
    let aggregate = to_request(AggregateBody {
        index: body.index,
        key_prefix: body.key_prefix,
        query: body.query,
        steps: body.steps,
        add_scores: body.add_scores,
        in_fields: body.in_fields,
        params: body.params,
        dialect: body.dialect,
        verbatim: body.verbatim,
        ..Default::default()
    })?;
    let started = Instant::now();
    let reply = service
        .rations()
        .aggregate_cursor(pb::AggregateCursorRequest {
            aggregate: Some(aggregate),
            count: Some(count),
            max_idle_ms: body.max_idle_ms,
        })
        .await?
        .into_inner();
    Ok(answer(&reply, started))
}

async fn read(
    State(service): State<Arc<DataService>>,
    body: axum::body::Bytes,
) -> LabResult<Json<Value>> {
    let body: ReadBody = parse_body(&body)?;
    let index = match body.index {
        Some(index) if !index.is_empty() => index,
        _ => return Err(invalid("an index name is required")),
    };
    let Some(id) = body.id else {
        return Err(invalid("a cursor id is required"));
    };
    let id = parse_id(&id)?;
    let count = batch_size(body.count)?;
    let started = Instant::now();
    let reply = service
        .rations()
        .cursor_read(pb::CursorReadRequest { index, id, count })
        .await?
        .into_inner();
    Ok(answer(&reply, started))
}

async fn delete_cursor(
    State(service): State<Arc<DataService>>,
    Path((index, id)): Path<(String, String)>,
) -> LabResult<Json<Value>> {
    let id = parse_id(&id)?;
    service
        .rations()
        .cursor_delete(pb::CursorRequest { index, id })
        .await?;
    Ok(Json(json!({})))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::DataError;

    fn message(err: DataError) -> String {
        match err {
            DataError::Bad(m) => m,
            other => format!("{other:?}"),
        }
    }

    #[test]
    fn ids_above_2_pow_53_print_as_they_were_read() {
        for text in [
            "0",
            "1",
            "9007199254740992",
            "9007199254740993",
            "9223372036854775807",
        ] {
            let id = parse_id(text).unwrap();
            assert_eq!(id_string(id), text);
        }
        assert_eq!(parse_id("9007199254740993").unwrap(), (1 << 53) + 1);
        assert_eq!(id_string(i64::MAX), "9223372036854775807");
    }

    #[test]
    fn malformed_ids_are_refused() {
        for text in [
            "",
            " 1",
            "1 ",
            "+1",
            "-1",
            "1.5",
            "1e3",
            "0x10",
            "abc",
            "9223372036854775808",
            "١٢",
        ] {
            let m = message(parse_id(text).unwrap_err());
            assert!(m.starts_with("InvalidArgument: "), "{text:?}: {m}");
        }
    }

    #[test]
    fn batch_sizes_stop_at_the_most() {
        assert_eq!(batch_size(None).unwrap(), None);
        assert_eq!(batch_size(Some(MAX_BATCH)).unwrap(), Some(MAX_BATCH));
        assert!(message(batch_size(Some(MAX_BATCH + 1)).unwrap_err()).contains("at most 1000"));
    }
}

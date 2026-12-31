//! Suggestion routes of the Search lab (see [`super`] for the conventions): dictionaries of
//! strings for a type-ahead box.
//!
//! Every route is a `POST`, and the dictionary name is `dict` in the body, so it may hold any
//! character. A dictionary is made by the first string added to it; one that does not exist
//! reads as empty. The name of a hash is the server's error on every route.
//!
//! | Route under `/api/lab/suggestions` | Body | Answer |
//! |---|---|---|
//! | `/add` | `{"dict", "text", "score", "incr": false, "payload": null}` | `{"size": n}` |
//! | `/get` | `{"dict", "prefix", "fuzzy": false, "max": null, "with_scores": false, "with_payloads": false, "trim": false}` | `{"suggestions": [{"text", "score", "payload"}]}` |
//! | `/delete` | `{"dict", "text"}` | `{"deleted": true}` |
//! | `/len` | `{"dict"}` | `{"len": n}` |
//! | `/fill` | `{"dict", "index", "field"}` | `{"values": n, "size": n}` |
//!
//! The names shown without a value are required: a missing one, or an empty `dict` or `index`, is
//! a 400 from the playground before any call. Names with a value may be left out and then have it.
//!
//! - `add` (`SuggestAdd`) sets the score of the string, or adds to it with `incr`. `size` is the
//!   number of strings after it. The server ignores an empty string and one longer than 255
//!   characters: the size then stays as it was. Without a `payload` (or with an empty one) the
//!   string keeps the payload it has.
//! - `get` (`SuggestGet`) answers the strings that start with `prefix`, best score first. Without
//!   `max` the server gives at most 5. `score` is `null` without `with_scores`; `payload` is
//!   `null` without `with_payloads` and for a string that has none, else lossy UTF-8 text. The
//!   score is the one the server ranks by, not the one stored: it depends on the prefix. Scores
//!   are 32-bit floats on the server; one that is not finite is the text `"inf"` or `"-inf"`,
//!   because JSON has no such number.
//! - `delete` (`SuggestDelete`) answers `false` for a string that is not there.
//! - `fill` adds the distinct values of a tag field (`TagValues`) with score 1, as lossy UTF-8
//!   text. `values` is how many the field has and `size` the number of strings in the dictionary
//!   afterwards. A field with more than [`MAX_FILL`] values is a 400 and nothing is added. A
//!   string that is already there gets score 1. If a call fails half way, the strings added before
//!   it stay; filling again is safe.
//!
//! **There is no call that lists the dictionaries**: a client that wants to show them keeps the
//! names it used itself.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::State;
use axum::routing::post;
use axum::{Json, Router};
use futures::stream::{self, StreamExt};
use rations_server::pb;
use serde::Deserialize;
use serde_json::{json, Value};

use super::{parse_body, LabResult};
use crate::data::{DataError, DataService};

/// The most tag values one fill adds.
pub const MAX_FILL: usize = 5000;
/// The score of the strings a fill adds.
const FILL_SCORE: f64 = 1.0;
/// How many `SuggestAdd` calls of a fill are in flight at once.
const PARALLEL_ADDS: usize = 16;

/// Body of `POST /api/lab/suggestions/add`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AddBody {
    /// The dictionary; required.
    pub dict: Option<String>,
    /// The string; required.
    pub text: Option<String>,
    /// Its score; required.
    pub score: Option<f64>,
    /// Add `score` to the string's score instead of replacing it.
    pub incr: bool,
    /// Text that comes back with the string.
    pub payload: Option<String>,
}

/// Body of `POST /api/lab/suggestions/get`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GetBody {
    /// The dictionary; required.
    pub dict: Option<String>,
    /// What the strings start with; required.
    pub prefix: Option<String>,
    /// Also strings within one edit of the prefix.
    pub fuzzy: bool,
    /// At most this many; absent means the server's default.
    pub max: Option<u32>,
    /// Give each string its score.
    pub with_scores: bool,
    /// Give each string its payload.
    pub with_payloads: bool,
    /// Drop the strings that score far below the best.
    pub trim: bool,
}

/// Body of `POST /api/lab/suggestions/delete`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DeleteBody {
    /// The dictionary; required.
    pub dict: Option<String>,
    /// The string to delete; required.
    pub text: Option<String>,
}

/// Body of `POST /api/lab/suggestions/len`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LenBody {
    /// The dictionary; required.
    pub dict: Option<String>,
}

/// Body of `POST /api/lab/suggestions/fill`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FillBody {
    /// The dictionary to add to; required.
    pub dict: Option<String>,
    /// An index name or an alias; required.
    pub index: Option<String>,
    /// A tag field of the index; required.
    pub field: Option<String>,
}

/// The suggestion routes, to be merged into [`super::router`].
pub(crate) fn routes() -> Router<Arc<DataService>> {
    Router::new()
        .route("/api/lab/suggestions/add", post(add))
        .route("/api/lab/suggestions/get", post(get))
        .route("/api/lab/suggestions/delete", post(delete))
        .route("/api/lab/suggestions/len", post(len))
        .route("/api/lab/suggestions/fill", post(fill))
}

type Svc = State<Arc<DataService>>;

/// A 400 in the shape of a server error (`Code: text`), so the page shows it like one.
fn invalid(text: &str) -> DataError {
    DataError::Bad(format!("InvalidArgument: {text}"))
}

/// The value of a required name, or the 400 that says `what` is required.
fn required<T>(value: Option<T>, what: &str) -> LabResult<T> {
    value.ok_or_else(|| invalid(&format!("{what} is required")))
}

/// Like [`required`], and an empty name counts as missing.
fn required_name(value: Option<String>, what: &str) -> LabResult<String> {
    required(value.filter(|v| !v.is_empty()), what)
}

fn dict_name(value: Option<String>) -> LabResult<String> {
    required_name(value, "a dictionary name")
}

async fn add(State(service): Svc, body: Bytes) -> LabResult<Json<Value>> {
    let body: AddBody = parse_body(&body)?;
    let request = pb::SuggestAddRequest {
        dict: dict_name(body.dict)?,
        text: required(body.text, "a text")?,
        score: required(body.score, "a score")?,
        incr: body.incr,
        payload: body.payload.map(String::into_bytes),
    };
    let reply = service.rations().suggest_add(request).await?.into_inner();
    Ok(Json(json!({ "size": reply.size })))
}

async fn get(State(service): Svc, body: Bytes) -> LabResult<Json<Value>> {
    let body: GetBody = parse_body(&body)?;
    let request = pb::SuggestGetRequest {
        dict: dict_name(body.dict)?,
        prefix: required(body.prefix, "a prefix")?,
        fuzzy: body.fuzzy,
        max: body.max,
        with_scores: body.with_scores,
        with_payloads: body.with_payloads,
        trim: body.trim,
    };
    let reply = service.rations().suggest_get(request).await?.into_inner();
    let suggestions: Vec<Value> = reply
        .suggestions
        .into_iter()
        .map(|s| {
            let payload = s.payload.map(|p| String::from_utf8_lossy(&p).into_owned());
            json!({ "text": s.text, "score": s.score.map(score_json), "payload": payload })
        })
        .collect();
    Ok(Json(json!({ "suggestions": suggestions })))
}

/// A score as JSON: a number, or its text (`"inf"`) when it is not finite.
fn score_json(score: f64) -> Value {
    if score.is_finite() {
        json!(score)
    } else {
        json!(score.to_string())
    }
}

async fn delete(State(service): Svc, body: Bytes) -> LabResult<Json<Value>> {
    let body: DeleteBody = parse_body(&body)?;
    let request = pb::SuggestDeleteRequest {
        dict: dict_name(body.dict)?,
        text: required(body.text, "a text")?,
    };
    let reply = service
        .rations()
        .suggest_delete(request)
        .await?
        .into_inner();
    Ok(Json(json!({ "deleted": reply.deleted })))
}

/// The number of strings in `dict`.
async fn size_of(service: &DataService, dict: String) -> LabResult<u64> {
    let request = pb::SuggestLenRequest { dict };
    let reply = service.rations().suggest_len(request).await?.into_inner();
    Ok(reply.len)
}

async fn len(State(service): Svc, body: Bytes) -> LabResult<Json<Value>> {
    let body: LenBody = parse_body(&body)?;
    let len = size_of(&service, dict_name(body.dict)?).await?;
    Ok(Json(json!({ "len": len })))
}

async fn fill(State(service): Svc, body: Bytes) -> LabResult<Json<Value>> {
    let body: FillBody = parse_body(&body)?;
    let dict = dict_name(body.dict)?;
    let request = pb::TagValuesRequest {
        index: required_name(body.index, "an index name")?,
        field: required_name(body.field, "a field")?,
    };
    let values = service
        .rations()
        .tag_values(request)
        .await?
        .into_inner()
        .values;
    let count = values.len();
    if count > MAX_FILL {
        return Err(invalid(&format!(
            "the field has {count} values, a fill takes at most {MAX_FILL}"
        )));
    }
    let mut calls = stream::iter(values.into_iter().map(|value| {
        let mut client = service.rations();
        let request = pb::SuggestAddRequest {
            dict: dict.clone(),
            text: String::from_utf8_lossy(&value).into_owned(),
            score: FILL_SCORE,
            incr: false,
            payload: None,
        };
        async move { client.suggest_add(request).await }
    }))
    .buffer_unordered(PARALLEL_ADDS);
    while let Some(reply) = calls.next().await {
        reply?;
    }
    let size = size_of(&service, dict.clone()).await?;
    Ok(Json(json!({ "values": count, "size": size })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_or_empty_name_is_a_400_that_says_which() {
        for missing in [None, Some(String::new())] {
            assert!(matches!(
                dict_name(missing),
                Err(DataError::Bad(m)) if m == "InvalidArgument: a dictionary name is required"
            ));
        }
        assert!(matches!(dict_name(Some(" /?".into())), Ok(n) if n == " /?"));
        // An empty text or prefix is the server's to judge.
        assert!(matches!(required(Some(String::new()), "a text"), Ok(t) if t.is_empty()));
    }

    #[test]
    fn options_default_to_off_and_unknown_names_are_refused() {
        let parse = |s: &'static str| parse_body::<GetBody>(&Bytes::from_static(s.as_bytes()));
        let body = parse(r#"{"dict": "d", "prefix": "he"}"#).unwrap();
        assert!(!(body.fuzzy || body.with_scores || body.with_payloads || body.trim));
        assert_eq!(body.max, None);
        assert!(matches!(parse(r#"{"fuzy": true}"#), Err(DataError::Bad(m)) if m.contains("fuzy")));
    }
}

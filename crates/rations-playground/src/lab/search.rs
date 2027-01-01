//! The full-text search route of the Search lab (see [`super`] for the conventions).
//!
//! `POST /api/lab/search` runs the typed `Search` call. Only `index` and `query` are required,
//! and with `field_filters`, `text` or `should` only `index`; a missing `query` is a 400 before any call (an
//! empty `query` goes to the server, which answers for it). In place of `index` a body can have
//! `key_prefix`, and the server picks an index over exactly that prefix (`""`: over all keys). Both, or
//! neither, is a 400 before any call; an empty `index` counts as none. Every other name is optional:
//!
//! ```json
//! {"index": "docs", "query": "search index", "offset": 0, "limit": 10,
//!  "sort_by": {"field": "price", "order": "desc"},
//!  "return_fields": [{"name": "title", "alias": "t"}],
//!  "no_content": false, "with_scores": true, "explain_score": false,
//!  "in_fields": ["title"], "in_keys": ["doc:1"], "slop": 2, "in_order": true,
//!  "summarize": {"fields": ["description"], "frags": 2, "len": 10, "separator": " ... "},
//!  "highlight": {"fields": ["title"], "open": "<mark>", "close": "</mark>"},
//!  "filters": [{"field": "price", "min": {"inclusive": 10}, "max": {"exclusive": 50}}],
//!  "params": {"low": "10"}, "dialect": 2, "verbatim": false, "with_sort_keys": true,
//!  "with_page_token": true, "after": "AQID", "timeout_ms": 500,
//!  "field_filters": [{"tag": {"field": "brand", "values": ["x"]}},
//!                    {"range": {"field": "price", "min": {"inclusive": 10}}}],
//!  "text": {"words": "red shoes", "fields": ["category", "description"],
//!           "analyzer": {"builtin": "english"}, "language": "en"},
//!  "should": {"words": "leather"}}
//! ```
//!
//! - `limit` is the number of documents (absent: the engine's default, 10) and `offset` how many
//!   matches are skipped (absent: 0). `limit` above 1000 is a 400 from the playground; the page
//!   pages with `offset`. An `offset` with no `limit` pages by the default 10.
//! - `sort_by.order` is `"asc"` (the default) or `"desc"`, in any case; another text is a 400.
//! - `return_fields` is a list of `{"name", "alias"}`; `alias` is optional (empty means none).
//! - `summarize` and `highlight` take `{}` for the engine's defaults (every text field; `<b>` and
//!   `</b>` for `highlight`).
//! - `in_fields`, `in_keys` and `return_fields` default to none, `slop` to the engine's default.
//! - `filters` keep the documents whose numeric field is in the range, besides what the query asks.
//!   A bound is `{"inclusive": n}` or `{"exclusive": n}`; one that is absent does not limit.
//! - `field_filters` must all hold too. `tag` wants one of the `values` in a tag field, or as a word
//!   of a text field; `range` has the shape of one of the `filters`. The values are not query syntax.
//!   A field that does not fit is the server's error here, where `filters` find nothing.
//! - `text` wants every one of the `words` in any of the `fields` (none: every text field). With
//!   `analyzer`, in the shape of [`super::analyzer`], that one reads the words instead of the one of
//!   each field. With `language` only that version of each field is searched.
//! - `should` has the shape of `text`. Its words only raise the score of the documents that have them, and
//!   never decide which are found.
//! - `params` gives each `$name` of the query its text; the server reads them from `dialect` 2 on.
//!   `dialect` is 1 to 4 (absent: the engine's default, 1).
//! - `verbatim` looks for the words as typed, without their other forms (`run` for `running`).
//! - `with_page_token` asks for a token with the page. `after` takes the `page_token` of the page
//!   before and returns what follows it, with the next token; empty or `null` is from the start.
//!   A token is base64 text here, and another text is a 400 from the playground. Whether the token
//!   fits the search is for the server to say; it refuses one with an `offset`.
//! - `timeout_ms` is the time the server gives the query (absent or 0: no limit). Past it the answer is a 504
//!   with the server's text.
//! - Left out on purpose: `scorer` (there is one) and `language` beside `text` (only english). A body that
//!   names them, or any other unknown name, is a 400.
//!
//! The answer is
//! `{"index": "docs", "total": n, "elapsed_ms": n, "page_token": "...",
//! "documents": [{"key", "score", "explanation", "sort_key", "fields"}]}`:
//!
//! - `index` is the index that answered: the one an alias stands for, or the one the server picked.
//! - `total` counts every match, not only the page; `elapsed_ms` is the time the call took as the
//!   playground saw it.
//! - `page_token` is `null` when the body did not ask for a token or the page is not full, so nothing
//!   follows it.
//! - `score` is a number with `with_scores` or `explain_score`, else `null`; `explanation` is
//!   `{"text", "children": [...]}` (the same shape in every child) with `explain_score`, else `null`.
//! - `sort_key` is the value the document was sorted by with `with_sort_keys`: a number (text for an
//!   infinite one) or a text. It is `null` without a sort, or when the document lacks the field.
//! - `fields` is a list of `{"name", "value"}` in the order the server sent them (not an object,
//!   so the order and repeated names survive); values are lossy UTF-8 text. It is empty with
//!   `no_content`.
//!
//! A wrong query (a syntax error, a field the index does not have, ...) is the server's
//! `InvalidArgument` text; an index that does not exist is its `NotFound`. Nothing is retried or
//! rewritten.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Instant;

use axum::extract::{DefaultBodyLimit, State};
use axum::routing::post;
use axum::{Json, Router};
use k8s_openapi::ByteString;
use rations_server::pb;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{json, Value};

use super::analyzer::AnalyzerRefJson;
use super::{parse_body, LabResult};
use crate::data::{BoundJson, DataError, DataService};

/// The most documents one call returns.
pub const MAX_LIMIT: u64 = 1000;
/// What the engine returns when a call gives no `limit` (see `SearchRequest.limit`).
const DEFAULT_LIMIT: u64 = 10;
/// The largest body, in bytes. A request to the server holds at most 4 MiB, nearly all of it a page
/// token at worst; as base64 text that is 5.4 MiB. So the server's limit is met before this one.
const MAX_BODY_BYTES: usize = 8 * 1024 * 1024;

/// `sort_by` of the body.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SortByBody {
    /// The field to sort by.
    pub field: String,
    /// `"asc"` (the default) or `"desc"`.
    pub order: Option<String>,
}

/// One of `return_fields`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ReturnFieldBody {
    /// The field to return.
    pub name: String,
    /// The name it is shown under; empty or absent: its own name.
    pub alias: String,
}

/// `summarize` of the body.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SummarizeBody {
    /// The fields to cut down; none means every text field.
    pub fields: Vec<String>,
    /// How many fragments per field.
    pub frags: Option<u32>,
    /// How many words a fragment has.
    pub len: Option<u32>,
    /// The text between fragments.
    pub separator: Option<String>,
}

/// `highlight` of the body.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HighlightBody {
    /// The fields to mark up; none means every text field.
    pub fields: Vec<String>,
    /// The text before a matched word; empty means `<b>`.
    pub open: String,
    /// The text after a matched word; empty means `</b>`.
    pub close: String,
}

/// One of the numeric `filters`, or a `range` of the `field_filters`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct NumericFilterBody {
    /// The numeric field.
    pub field: String,
    /// The lower bound; absent: none.
    pub min: Option<BoundJson>,
    /// The upper bound; absent: none.
    pub max: Option<BoundJson>,
}

impl From<NumericFilterBody> for pb::NumericFilter {
    fn from(filter: NumericFilterBody) -> Self {
        Self {
            field: filter.field,
            min: filter.min.map(Into::into),
            max: filter.max.map(Into::into),
        }
    }
}

/// `tag` of one of the `field_filters`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TagFilterBody {
    /// The tag or text field.
    pub field: String,
    /// The values, any one of which is enough.
    pub values: Vec<String>,
}

/// One of the `field_filters`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldFilterBody {
    /// The field has one of the values.
    #[serde(deserialize_with = "super::object")]
    Tag(TagFilterBody),
    /// The number of the field is in the range.
    #[serde(deserialize_with = "super::object")]
    Range(NumericFilterBody),
}

impl From<FieldFilterBody> for pb::FieldFilter {
    fn from(filter: FieldFilterBody) -> Self {
        use pb::field_filter::Kind;
        let kind = match filter {
            FieldFilterBody::Tag(TagFilterBody { field, values }) => {
                Kind::Tag(pb::TagFilter { field, values })
            }
            FieldFilterBody::Range(range) => Kind::Range(range.into()),
        };
        Self { kind: Some(kind) }
    }
}

/// `text` or `should` of the body.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TextBody {
    /// The words: all of those of `text` must be found, and those of `should` only raise the score.
    pub words: String,
    /// The text fields to look in; none means every text field.
    pub fields: Vec<String>,
    /// Reads the words in place of the analyzer of each field.
    pub analyzer: Option<AnalyzerRefJson>,
    /// The code of the version of the fields that is searched; absent: all of them.
    pub language: Option<String>,
}

impl From<TextBody> for pb::TextQuery {
    fn from(text: TextBody) -> Self {
        Self {
            words: text.words,
            fields: text.fields,
            analyzer: text.analyzer.map(Into::into),
            language: text.language,
        }
    }
}

/// Body of `POST /api/lab/search`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SearchBody {
    /// An index name or an alias; required without `key_prefix`.
    pub index: Option<String>,
    /// In place of `index`: the server picks an index over this key prefix.
    pub key_prefix: Option<String>,
    /// The query; required without `field_filters`, `text` and `should`.
    pub query: Option<String>,
    /// How many matches are skipped.
    pub offset: Option<u64>,
    /// How many documents are returned, at most [`MAX_LIMIT`].
    pub limit: Option<u64>,
    /// One field to sort by.
    #[serde(deserialize_with = "super::option_object")]
    pub sort_by: Option<SortByBody>,
    /// The fields to return, and their names.
    #[serde(deserialize_with = "super::objects")]
    pub return_fields: Vec<ReturnFieldBody>,
    /// Keys only.
    pub no_content: bool,
    /// Give each document its score.
    pub with_scores: bool,
    /// Give each document the explanation of its score.
    pub explain_score: bool,
    /// Look for words in these text fields only.
    pub in_fields: Vec<String>,
    /// Search these documents only.
    pub in_keys: Vec<String>,
    /// How far apart the words of a plain query may be.
    pub slop: Option<u32>,
    /// The words must come in order.
    pub in_order: bool,
    /// Cut text fields down to fragments around the words.
    #[serde(deserialize_with = "super::option_object")]
    pub summarize: Option<SummarizeBody>,
    /// Wrap the words found in tags.
    #[serde(deserialize_with = "super::option_object")]
    pub highlight: Option<HighlightBody>,
    /// Keep the documents whose numeric fields are in these ranges.
    #[serde(deserialize_with = "super::objects")]
    pub filters: Vec<NumericFilterBody>,
    /// The texts of the `$name`s of the query.
    pub params: BTreeMap<String, String>,
    /// How the query is read, 1 to 4.
    pub dialect: Option<u32>,
    /// Look for the words as typed, without their other forms.
    pub verbatim: bool,
    /// How long the query may take, in milliseconds; 0: no limit.
    pub timeout_ms: Option<u64>,
    /// Give each document the value it was sorted by.
    pub with_sort_keys: bool,
    /// Give a token with the page, to continue after it.
    pub with_page_token: bool,
    /// The token of the page before (base64 text in JSON); empty: from the start.
    #[serde(deserialize_with = "token")]
    pub after: Vec<u8>,
    /// Conditions on single fields that must all hold.
    #[serde(deserialize_with = "super::objects")]
    pub field_filters: Vec<FieldFilterBody>,
    /// Words to look for in chosen fields.
    #[serde(deserialize_with = "super::option_object")]
    pub text: Option<TextBody>,
    /// Words that only raise the score.
    #[serde(deserialize_with = "super::option_object")]
    pub should: Option<TextBody>,
}

/// Reads a page token from its base64 text.
fn token<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
    ByteString::deserialize(deserializer)
        .map(|token| token.0)
        .map_err(|e| serde::de::Error::custom(format!("`after` is not base64 text: {e}")))
}

/// One `{"name", "value"}` of a document.
#[derive(Debug, Serialize)]
struct FieldJson {
    name: String,
    value: String,
}

/// A score explanation: its text and the parts it is made of.
#[derive(Debug, Serialize)]
struct ExplanationJson {
    text: String,
    children: Vec<ExplanationJson>,
}

impl From<&pb::ScoreExplanation> for ExplanationJson {
    fn from(e: &pb::ScoreExplanation) -> Self {
        Self {
            text: e.text.clone(),
            children: e.children.iter().map(ExplanationJson::from).collect(),
        }
    }
}

/// One document of the answer.
#[derive(Debug, Serialize)]
struct DocumentJson {
    key: String,
    score: Option<f64>,
    explanation: Option<ExplanationJson>,
    sort_key: Value,
    fields: Vec<FieldJson>,
}

/// A sort key as a number or a text; JSON has no infinite number, so that is a text too.
fn sort_key_json(key: Option<pb::SortKey>) -> Value {
    match key.and_then(|key| key.kind) {
        Some(pb::sort_key::Kind::Number(n)) if n.is_finite() => json!(n),
        Some(pb::sort_key::Kind::Number(n)) => json!(n.to_string()),
        Some(pb::sort_key::Kind::Text(text)) => json!(String::from_utf8_lossy(&text)),
        None => Value::Null,
    }
}

impl From<pb::SearchDocument> for DocumentJson {
    fn from(d: pb::SearchDocument) -> Self {
        Self {
            key: d.key,
            score: d.score,
            explanation: d.explanation.as_ref().map(ExplanationJson::from),
            sort_key: sort_key_json(d.sort_key),
            fields: d
                .fields
                .iter()
                .map(|f| FieldJson {
                    name: f.name.clone(),
                    value: String::from_utf8_lossy(&f.value).into_owned(),
                })
                .collect(),
        }
    }
}

/// The error of a request the playground finds wrong, in the shape of a server error.
pub(super) fn invalid(text: &str) -> DataError {
    DataError::Bad(format!("InvalidArgument: {text}"))
}

/// The `index` and the `key_prefix` of a server request; a body must have exactly one of the two. An empty
/// `index` counts as none, an empty `key_prefix` stands for all keys.
pub(super) fn target(
    index: Option<String>,
    key_prefix: Option<String>,
) -> LabResult<(String, Option<String>)> {
    match (index.filter(|index| !index.is_empty()), key_prefix) {
        (Some(index), None) => Ok((index, None)),
        (None, Some(prefix)) => Ok((String::new(), Some(prefix))),
        (Some(_), Some(_)) => Err(invalid("give an index name or a key_prefix, not both")),
        (None, None) => Err(invalid("an index name is required, or a key_prefix")),
    }
}

/// Reads a sort order: `"asc"` (also when absent) or `"desc"`, in any case; another text is a 400
/// that names `what`.
pub(super) fn parse_order(order: Option<&str>, what: &str) -> LabResult<pb::Order> {
    match order.map(str::to_ascii_lowercase).as_deref() {
        None | Some("asc") => Ok(pb::Order::Asc),
        Some("desc") => Ok(pb::Order::Desc),
        Some(other) => Err(invalid(&format!(
            "{what} is \"asc\" or \"desc\", not \"{other}\""
        ))),
    }
}

/// The `params` of a body as the server takes them.
pub(super) fn to_params(params: BTreeMap<String, String>) -> HashMap<String, Vec<u8>> {
    params
        .into_iter()
        .map(|(name, text)| (name, text.into_bytes()))
        .collect()
}

/// The server request a body asks for, or the 400 for a body that is wrong by itself.
pub fn to_request(body: SearchBody) -> LabResult<pb::SearchRequest> {
    let (index, key_prefix) = target(body.index, body.key_prefix)?;
    let query = match body.query {
        Some(query) => query,
        None if body.text.is_some() || body.should.is_some() || !body.field_filters.is_empty() => {
            String::new()
        }
        None => return Err(invalid("a query is required")),
    };
    if body.limit.is_some_and(|limit| limit > MAX_LIMIT) {
        return Err(invalid(&format!("limit is at most {MAX_LIMIT}")));
    }
    let limit = match (body.offset, body.limit) {
        (None, None) => None,
        (offset, count) => Some(pb::SearchLimit {
            offset: offset.unwrap_or(0),
            count: count.unwrap_or(DEFAULT_LIMIT),
        }),
    };
    let sort_by = body
        .sort_by
        .map(|sort| {
            Ok::<_, DataError>(pb::SortField {
                field: sort.field,
                order: parse_order(sort.order.as_deref(), "sort_by.order")? as i32,
            })
        })
        .transpose()?;
    Ok(pb::SearchRequest {
        index,
        key_prefix,
        query,
        limit,
        sort_by,
        return_fields: body
            .return_fields
            .into_iter()
            .map(|f| pb::ReturnField {
                name: f.name,
                alias: f.alias,
            })
            .collect(),
        no_content: body.no_content,
        with_scores: body.with_scores,
        explain_score: body.explain_score,
        in_fields: body.in_fields,
        in_keys: body.in_keys,
        slop: body.slop,
        in_order: body.in_order,
        summarize: body.summarize.map(|s| pb::Summarize {
            fields: s.fields,
            frags: s.frags,
            len: s.len,
            separator: s.separator,
        }),
        highlight: body.highlight.map(|h| pb::Highlight {
            fields: h.fields,
            open: h.open,
            close: h.close,
        }),
        filters: body.filters.into_iter().map(Into::into).collect(),
        params: to_params(body.params),
        dialect: body.dialect,
        verbatim: body.verbatim,
        timeout_ms: body.timeout_ms,
        with_sort_keys: body.with_sort_keys,
        with_page_token: body.with_page_token,
        after: body.after,
        field_filters: body.field_filters.into_iter().map(Into::into).collect(),
        text: body.text.map(Into::into),
        should: body.should.map(Into::into),
        ..Default::default()
    })
}

/// The search route, to be merged into [`super::router`].
pub(crate) fn routes() -> Router<Arc<DataService>> {
    Router::new()
        .route("/api/lab/search", post(search))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
}

async fn search(
    State(service): State<Arc<DataService>>,
    body: axum::body::Bytes,
) -> LabResult<Json<Value>> {
    let request = to_request(parse_body(&body)?)?;
    let started = Instant::now();
    let reply = service.rations().search(request).await?.into_inner();
    let elapsed_ms = started.elapsed().as_millis() as u64;
    let page_token = (!reply.page_token.is_empty()).then_some(ByteString(reply.page_token));
    let documents: Vec<DocumentJson> = reply.documents.into_iter().map(Into::into).collect();
    Ok(Json(json!({
        "index": reply.index,
        "total": reply.total,
        "elapsed_ms": elapsed_ms,
        "page_token": page_token,
        "documents": documents,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body(json: &str) -> LabResult<SearchBody> {
        parse_body(&axum::body::Bytes::from(json.to_owned()))
    }

    fn message(err: DataError) -> String {
        match err {
            DataError::Bad(m) => m,
            other => format!("{other:?}"),
        }
    }

    #[test]
    fn a_minimal_body_leaves_every_option_unset() {
        let request = to_request(body(r#"{"index": "docs", "query": "*"}"#).unwrap()).unwrap();
        assert_eq!(request.index, "docs");
        assert_eq!(request.query, "*");
        assert!(request.limit.is_none() && request.sort_by.is_none());
        assert!(request.slop.is_none() && request.summarize.is_none());
        assert!(request.return_fields.is_empty() && !request.no_content);
    }

    #[test]
    fn offset_and_limit_make_one_page() {
        let page = |json: &str| to_request(body(json).unwrap()).unwrap().limit;
        let limit = page(r#"{"index": "i", "query": "*", "offset": 5}"#).unwrap();
        assert_eq!((limit.offset, limit.count), (5, 10));
        let limit = page(r#"{"index": "i", "query": "*", "limit": 3}"#).unwrap();
        assert_eq!((limit.offset, limit.count), (0, 3));
        let limit = page(r#"{"index": "i", "query": "*", "limit": 1000}"#).unwrap();
        assert_eq!(limit.count, 1000);
    }

    #[test]
    fn requests_the_playground_finds_wrong_are_400s_with_their_own_text() {
        for (json, text) in [
            (r#"{"query": "*"}"#, "an index name is required"),
            (
                r#"{"index": "", "query": "*"}"#,
                "an index name is required",
            ),
            (r#"{"index": "i"}"#, "a query is required"),
            (
                r#"{"index": "i", "field_filters": [], "text": null}"#,
                "a query is required",
            ),
            (
                r#"{"index": "i", "query": "*", "limit": 1001}"#,
                "at most 1000",
            ),
            (
                r#"{"index": "i", "query": "*", "sort_by": {"field": "f", "order": "up"}}"#,
                "\"up\"",
            ),
        ] {
            let err = to_request(body(json).unwrap()).unwrap_err();
            let m = message(err);
            assert!(
                m.starts_with("InvalidArgument: ") && m.contains(text),
                "{m}"
            );
        }
        // Names left out on purpose are refused, like any unknown name.
        for name in ["scorer", "language", "filter", "param"] {
            let json = format!(r#"{{"index": "i", "query": "*", "{name}": 1}}"#);
            assert!(message(body(&json).unwrap_err()).contains(name));
        }
    }

    #[test]
    fn a_sort_key_is_a_number_a_text_or_null() {
        let key = |kind| sort_key_json(Some(pb::SortKey { kind: Some(kind) }));
        assert_eq!(key(pb::sort_key::Kind::Number(1.5)), json!(1.5));
        assert_eq!(key(pb::sort_key::Kind::Number(f64::INFINITY)), json!("inf"));
        assert_eq!(key(pb::sort_key::Kind::Text(b"a".to_vec())), json!("a"));
        assert_eq!(sort_key_json(None), Value::Null);
    }

    #[test]
    fn the_order_is_read_in_any_case() {
        let json =
            r#"{"index": "i", "query": "*", "sort_by": {"field": "price", "order": "DESC"}}"#;
        let sort = to_request(body(json).unwrap()).unwrap().sort_by.unwrap();
        assert_eq!(sort.order, pb::Order::Desc as i32);
        let json = r#"{"index": "i", "query": "*", "sort_by": {"field": "price"}}"#;
        let sort = to_request(body(json).unwrap()).unwrap().sort_by.unwrap();
        assert_eq!(sort.order, pb::Order::Asc as i32);
    }
}

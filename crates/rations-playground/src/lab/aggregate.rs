//! The aggregation route of the Search lab (see [`super`] for the conventions).
//!
//! `POST /api/lab/aggregate` runs the typed `Aggregate` call: a query, then a pipeline of steps.
//! `index` (not empty) and `query` are required; `key_prefix` can stand in place of `index`, as in a
//! [`search`](super::search). Every other name is optional:
//!
//! ```json
//! {"index": "docs", "query": "*", "add_scores": false, "trace": false, "row_limit": 100,
//!  "in_fields": ["title"], "params": {"low": "10"}, "dialect": 2, "verbatim": false,
//!  "timeout_ms": 500,
//!  "steps": [
//!    {"load": {"fields": [{"name": "price", "alias": "p"}], "all": false}},
//!    {"apply": {"expression": "@price * 2", "alias": "double"}},
//!    {"filter": "@price > 10"},
//!    {"group_by": {"fields": ["tags"],
//!                  "reducers": [{"function": "AVG", "args": ["@price"], "alias": "avg_price"}]}},
//!    {"sort_by": {"keys": [{"field": "avg_price", "order": "desc"}], "max": 10}},
//!    {"limit": {"offset": 0, "count": 5}}
//!  ]}
//! ```
//!
//! - A step is an object with exactly one of `load`, `apply`, `filter`, `group_by`, `sort_by` and
//!   `limit`; a step with none or several of them is a 400, and so are more than [`MAX_STEPS`]
//!   steps. The steps run in the order given. Names that are not shown above are refused in the
//!   body and in every step.
//! - `timeout_ms` is the time the server gives the query (absent or 0: no limit). Past it the answer is a 504
//!   with the server's text. With `trace` each call to the server has this time.
//! - `load` takes `fields` (`{"name", "alias"}` each, `alias` optional) and `all` (every field).
//!   `apply` takes `expression` and `alias` (empty or absent: none). `filter` is the expression
//!   itself, a string. `group_by` takes field names (with or without `@`) and `reducers`
//!   (`function`, `args` such as `"@price"`, `alias`). `sort_by` takes `keys` (`field`, and
//!   `order`: `"asc"`, the default, or `"desc"`, in any case) and `max`. `limit` takes `count`
//!   (required) and `offset` (default 0). Expressions and reducers are the server's: see
//!   `docs/FEATURES.md`, section 6. A `sort_by` with no `max` and no later `limit`
//!   step keeps only its first 10 rows.
//! - `in_fields`, `params`, `dialect` and `verbatim` are those of a search (see
//!   [`search`](super::search)): they decide which documents the query finds.
//! - `add_scores` starts every row with its document's score as `__score`.
//! - Rows returned are cut to `row_limit` (default [`DEFAULT_ROW_LIMIT`], at most
//!   [`MAX_ROW_LIMIT`]; 0 returns none). The engine still computes the whole result, so a pipeline
//!   with no `limit` step may read many documents (the engine's own limits apply).
//!
//! The answer is `{"index", "total", "rows", "truncated", "elapsed_ms"}`:
//!
//! - `index` is the index that answered: the one an alias stands for, or the one the server picked.
//! - `total` is the server's count (groups, or documents once sorted, as the engine counts them), not
//!   the number of rows returned. `truncated` says that rows were cut to `row_limit`.
//! - `rows` is a list of rows; a row is a list of `{"name", "value"}` in the order the server sent
//!   the fields (not an object, so the order and repeated names survive). A value is `null`, a
//!   string (numbers are decimal text; bytes are lossy UTF-8) or a list of strings.
//!
//! With `"trace": true` the pipeline is run once per prefix of its steps (the first `k` steps for
//! `k` = 1 to `n`; each run is a plain `Aggregate` and nothing is cached) and the answer is
//! `{"index", "stages": [{"step", "total", "rows", "truncated"}], "elapsed_ms"}`, where `step` counts from
//! 1 and `elapsed_ms` covers all the calls. The last stage equals the answer without `trace`. A
//! traced body with no steps has no stages, no `index` (`null`) and makes no call. With `key_prefix` the
//! whole pipeline runs first, and the shorter ones run on the index that answered it: the pick depends on
//! the steps, so alone they could be answered by another one. An error of any run is the
//! answer, as without `trace`.
//!
//! A wrong expression, a field the index does not have, ... is the server's `InvalidArgument`
//! text; an index that does not exist is its `NotFound`. Nothing is retried or rewritten.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use axum::extract::State;
use axum::routing::post;
use axum::{Json, Router};
use rations_server::pb;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::search::{invalid, parse_order, target, to_params, ReturnFieldBody};
use super::{parse_body, LabResult};
use crate::data::DataService;

/// The most steps a pipeline has.
pub const MAX_STEPS: usize = 12;
/// The rows returned when a body gives no `row_limit`.
pub const DEFAULT_ROW_LIMIT: u64 = 100;
/// The most rows one answer holds.
pub const MAX_ROW_LIMIT: u64 = 1000;

/// `load` of a step.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LoadBody {
    /// The fields to read, and the names they get.
    #[serde(deserialize_with = "super::objects")]
    pub fields: Vec<ReturnFieldBody>,
    /// Read every field.
    pub all: bool,
}

/// `apply` of a step.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ApplyBody {
    /// The expression to compute.
    pub expression: String,
    /// The field it is written to; empty or absent: none.
    pub alias: String,
}

/// One of the `reducers` of a `group_by`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ReducerBody {
    /// The reducer, such as `"COUNT"` or `"AVG"`.
    pub function: String,
    /// Its arguments, such as `"@price"`.
    pub args: Vec<String>,
    /// The field it is written to; empty or absent: the server's name.
    pub alias: String,
}

/// `group_by` of a step.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GroupByBody {
    /// The fields to group by.
    pub fields: Vec<String>,
    /// What to compute for each group.
    #[serde(deserialize_with = "super::objects")]
    pub reducers: Vec<ReducerBody>,
}

/// One of the `keys` of a `sort_by`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SortKeyBody {
    /// The field to sort by.
    pub field: String,
    /// `"asc"` (the default) or `"desc"`.
    pub order: Option<String>,
}

/// `sort_by` of a step.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SortByStepBody {
    /// The keys, most important first.
    #[serde(deserialize_with = "super::objects")]
    pub keys: Vec<SortKeyBody>,
    /// Keep only this many rows.
    pub max: Option<u64>,
}

/// `limit` of a step.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LimitBody {
    /// How many rows are skipped.
    pub offset: Option<u64>,
    /// How many rows are kept; required.
    pub count: Option<u64>,
}

/// One step of `steps`: exactly one of its names is set.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StepBody {
    /// Loads document fields.
    #[serde(deserialize_with = "super::option_object")]
    pub load: Option<LoadBody>,
    /// Sets a value on every row.
    #[serde(deserialize_with = "super::option_object")]
    pub apply: Option<ApplyBody>,
    /// Keeps the rows the expression is true for.
    pub filter: Option<String>,
    /// Groups the rows, with reducers.
    #[serde(deserialize_with = "super::option_object")]
    pub group_by: Option<GroupByBody>,
    /// Sorts the rows.
    #[serde(deserialize_with = "super::option_object")]
    pub sort_by: Option<SortByStepBody>,
    /// Pages the rows.
    #[serde(deserialize_with = "super::option_object")]
    pub limit: Option<LimitBody>,
}

/// Body of `POST /api/lab/aggregate`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AggregateBody {
    /// An index name or an alias; required without `key_prefix`.
    pub index: Option<String>,
    /// In place of `index`: the server picks an index over this key prefix.
    pub key_prefix: Option<String>,
    /// The query; required.
    pub query: Option<String>,
    /// The pipeline, at most [`MAX_STEPS`] steps.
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
    /// How long the query may take, in milliseconds; 0: no limit.
    pub timeout_ms: Option<u64>,
    /// Give the rows after every step (see the module docs).
    pub trace: bool,
    /// How many rows are returned, at most [`MAX_ROW_LIMIT`].
    pub row_limit: Option<u64>,
}

/// The kinds a step can be, for the text of a 400.
const STEP_KINDS: &str = "load, apply, filter, group_by, sort_by, limit";

/// The server step a body step asks for; `n` counts from 1.
fn to_step(n: usize, step: StepBody) -> LabResult<pb::AggregateStep> {
    let given = [
        step.load.is_some(),
        step.apply.is_some(),
        step.filter.is_some(),
        step.group_by.is_some(),
        step.sort_by.is_some(),
        step.limit.is_some(),
    ]
    .iter()
    .filter(|set| **set)
    .count();
    if given != 1 {
        let what = if given == 0 { "none" } else { "several" };
        return Err(invalid(&format!(
            "step {n} must have exactly one of {STEP_KINDS}, it has {what}"
        )));
    }
    use pb::aggregate_step::Kind;
    let kind = if let Some(load) = step.load {
        Kind::Load(pb::AggregateLoad {
            fields: load
                .fields
                .into_iter()
                .map(|f| pb::ReturnField {
                    name: f.name,
                    alias: f.alias,
                })
                .collect(),
            all: load.all,
        })
    } else if let Some(apply) = step.apply {
        Kind::Apply(pb::AggregateApply {
            expression: apply.expression,
            alias: apply.alias,
        })
    } else if let Some(expression) = step.filter {
        Kind::Filter(expression)
    } else if let Some(group) = step.group_by {
        Kind::GroupBy(pb::AggregateGroupBy {
            fields: group.fields,
            reducers: group
                .reducers
                .into_iter()
                .map(|r| pb::AggregateReducer {
                    function: r.function,
                    args: r.args,
                    alias: r.alias,
                })
                .collect(),
        })
    } else if let Some(sort) = step.sort_by {
        let keys = sort
            .keys
            .into_iter()
            .map(|k| {
                let order = parse_order(k.order.as_deref(), &format!("step {n}: key order"))?;
                Ok(pb::AggregateSortKey {
                    field: k.field,
                    order: order as i32,
                })
            })
            .collect::<LabResult<Vec<_>>>()?;
        Kind::SortBy(pb::AggregateSort {
            keys,
            max: sort.max,
        })
    } else if let Some(limit) = step.limit {
        let Some(count) = limit.count else {
            return Err(invalid(&format!("step {n}: limit needs a count")));
        };
        Kind::Limit(pb::SearchLimit {
            offset: limit.offset.unwrap_or(0),
            count,
        })
    } else {
        // Unreachable: exactly one name is set.
        return Err(invalid(&format!("step {n} has no kind")));
    };
    Ok(pb::AggregateStep { kind: Some(kind) })
}

/// The server request a body asks for (all its steps), or the 400 for a body that is wrong by
/// itself. `trace` and `row_limit` are not part of it.
pub(super) fn to_request(body: AggregateBody) -> LabResult<pb::AggregateRequest> {
    let (index, key_prefix) = target(body.index, body.key_prefix)?;
    let Some(query) = body.query else {
        return Err(invalid("a query is required"));
    };
    if body.steps.len() > MAX_STEPS {
        return Err(invalid(&format!("at most {MAX_STEPS} steps")));
    }
    let steps = body
        .steps
        .into_iter()
        .enumerate()
        .map(|(i, step)| to_step(i + 1, step))
        .collect::<LabResult<Vec<_>>>()?;
    Ok(pb::AggregateRequest {
        index,
        key_prefix,
        query,
        steps,
        add_scores: body.add_scores,
        in_fields: body.in_fields,
        params: to_params(body.params),
        dialect: body.dialect,
        verbatim: body.verbatim,
        timeout_ms: body.timeout_ms,
    })
}

/// How many rows an answer holds: `row_limit` or the default, or the 400 for one too large.
pub(super) fn row_limit(row_limit: Option<u64>) -> LabResult<usize> {
    let limit = row_limit.unwrap_or(DEFAULT_ROW_LIMIT);
    if limit > MAX_ROW_LIMIT {
        return Err(invalid(&format!("row_limit is at most {MAX_ROW_LIMIT}")));
    }
    Ok(limit as usize)
}

/// A value of a row.
#[derive(Debug, Serialize, PartialEq)]
#[serde(untagged)]
enum ValueJson {
    Null,
    Text(String),
    List(Vec<String>),
}

fn lossy(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

impl From<&pb::AggregateValue> for ValueJson {
    fn from(value: &pb::AggregateValue) -> Self {
        match &value.kind {
            Some(pb::aggregate_value::Kind::Text(text)) => ValueJson::Text(lossy(text)),
            Some(pb::aggregate_value::Kind::List(list)) => {
                ValueJson::List(list.items.iter().map(|item| lossy(item)).collect())
            }
            Some(pb::aggregate_value::Kind::Null(_)) | None => ValueJson::Null,
        }
    }
}

/// One `{"name", "value"}` of a row.
#[derive(Debug, Serialize)]
struct CellJson {
    name: String,
    value: ValueJson,
}

/// The rows of an answer cut to `limit`, and whether any were cut.
pub(super) fn rows_json(rows: &[pb::AggregateRow], limit: usize) -> (Value, bool) {
    let cells: Vec<Vec<CellJson>> = rows
        .iter()
        .take(limit)
        .map(|row| {
            row.fields
                .iter()
                .map(|f| CellJson {
                    name: f.name.clone(),
                    value: f.value.as_ref().map_or(ValueJson::Null, ValueJson::from),
                })
                .collect()
        })
        .collect();
    // `Vec<Vec<CellJson>>` always serializes; the fallback only keeps the type total.
    let value = serde_json::to_value(cells).unwrap_or(Value::Null);
    (value, rows.len() > limit)
}

/// The aggregation route, to be merged into [`super::router`].
pub(crate) fn routes() -> Router<Arc<DataService>> {
    Router::new().route("/api/lab/aggregate", post(aggregate))
}

async fn aggregate(
    State(service): State<Arc<DataService>>,
    body: axum::body::Bytes,
) -> LabResult<Json<Value>> {
    let body: AggregateBody = parse_body(&body)?;
    let (trace, limit) = (body.trace, row_limit(body.row_limit)?);
    let mut request = to_request(body)?;
    let started = Instant::now();
    if !trace {
        let reply = service.rations().aggregate(request).await?.into_inner();
        let (rows, truncated) = rows_json(&reply.rows, limit);
        return Ok(Json(json!({
            "index": reply.index,
            "total": reply.total,
            "rows": rows,
            "truncated": truncated,
            "warnings": reply.warnings,
            "elapsed_ms": started.elapsed().as_millis() as u64,
        })));
    }
    let steps = request.steps.len();
    let mut whole = None;
    if steps > 0 && request.key_prefix.is_some() {
        let reply = service.rations().aggregate(request.clone()).await?;
        let reply = reply.into_inner();
        request.key_prefix = None;
        request.index = reply.index.clone();
        whole = Some(reply);
    }
    let mut index = None;
    // Those of the whole pipeline, the last run: a shorter one can meet a gap that a full page
    // hides in the whole one.
    let mut warnings = Vec::new();
    let mut stages = Vec::with_capacity(steps);
    for k in 1..=steps {
        let reply = match whole.take_if(|_| k == steps) {
            Some(reply) => reply,
            None => {
                let mut shorter = request.clone();
                shorter.steps.truncate(k);
                service.rations().aggregate(shorter).await?.into_inner()
            }
        };
        let (rows, truncated) = rows_json(&reply.rows, limit);
        stages.push(json!({
            "step": k,
            "total": reply.total,
            "rows": rows,
            "truncated": truncated,
        }));
        index = Some(reply.index);
        warnings = reply.warnings;
    }
    Ok(Json(json!({
        "index": index,
        "stages": stages,
        "warnings": warnings,
        "elapsed_ms": started.elapsed().as_millis() as u64,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::DataError;

    fn body(json: &str) -> LabResult<AggregateBody> {
        parse_body(&axum::body::Bytes::from(json.to_owned()))
    }

    fn message(err: DataError) -> String {
        match err {
            DataError::Bad(m) => m,
            other => format!("{other:?}"),
        }
    }

    fn request(json: &str) -> LabResult<pb::AggregateRequest> {
        to_request(body(json)?)
    }

    #[test]
    fn every_step_kind_converts() {
        let r = request(
            r#"{"index": "docs", "query": "*", "add_scores": true, "steps": [
                {"load": {"fields": [{"name": "price", "alias": "p"}], "all": true}},
                {"apply": {"expression": "@p * 2", "alias": "d"}},
                {"filter": "@p > 1"},
                {"group_by": {"fields": ["tags"],
                    "reducers": [{"function": "AVG", "args": ["@p"], "alias": "a"}]}},
                {"sort_by": {"keys": [{"field": "a", "order": "DESC"}, {"field": "b"}], "max": 3}},
                {"limit": {"count": 4}}]}"#,
        )
        .unwrap();
        assert!(r.add_scores && r.steps.len() == 6);
        use pb::aggregate_step::Kind;
        let kinds: Vec<_> = r.steps.into_iter().map(|s| s.kind.unwrap()).collect();
        assert!(matches!(&kinds[0], Kind::Load(l) if l.all && l.fields[0].alias == "p"));
        assert!(matches!(&kinds[1], Kind::Apply(a) if a.expression == "@p * 2" && a.alias == "d"));
        assert!(matches!(&kinds[2], Kind::Filter(f) if f == "@p > 1"));
        assert!(matches!(&kinds[3], Kind::GroupBy(g)
            if g.fields == ["tags"] && g.reducers[0].function == "AVG" && g.reducers[0].args == ["@p"]));
        assert!(matches!(&kinds[4], Kind::SortBy(s) if s.max == Some(3)
            && s.keys[0].order == pb::Order::Desc as i32 && s.keys[1].order == pb::Order::Asc as i32));
        assert!(matches!(&kinds[5], Kind::Limit(l) if l.offset == 0 && l.count == 4));
    }

    #[test]
    fn bodies_the_playground_finds_wrong_are_400s_with_their_own_text() {
        for (json, text) in [
            (r#"{"query": "*"}"#, "an index name is required"),
            (
                r#"{"index": "", "query": "*"}"#,
                "an index name is required",
            ),
            (r#"{"index": "i"}"#, "a query is required"),
            (
                r#"{"index": "i", "query": "*", "steps": [{}]}"#,
                "step 1 must have exactly one",
            ),
            (
                r#"{"index": "i", "query": "*", "steps": [{"filter": "1"}, {"filter": "1", "limit": {"count": 1}}]}"#,
                "step 2 must have exactly one",
            ),
            (
                r#"{"index": "i", "query": "*", "steps": [{"limit": {"offset": 1}}]}"#,
                "limit needs a count",
            ),
            (
                r#"{"index": "i", "query": "*", "steps": [{"sort_by": {"keys": [{"field": "f", "order": "up"}]}}]}"#,
                "\"up\"",
            ),
        ] {
            let m = message(request(json).unwrap_err());
            assert!(
                m.starts_with("InvalidArgument: ") && m.contains(text),
                "{m}"
            );
        }
        let steps = vec![r#"{"filter": "1"}"#; MAX_STEPS + 1].join(",");
        let json = format!(r#"{{"index": "i", "query": "*", "steps": [{steps}]}}"#);
        assert!(message(request(&json).unwrap_err()).contains("at most 12"));
        assert!(message(row_limit(Some(1001)).unwrap_err()).contains("at most 1000"));
        assert_eq!(row_limit(None).unwrap(), 100);
        assert_eq!(row_limit(Some(0)).unwrap(), 0);
    }

    #[test]
    fn unknown_names_are_refused_in_the_body_and_in_every_step() {
        for name in ["param", "scorer", "language"] {
            let json = format!(r#"{{"index": "i", "query": "*", "{name}": 1}}"#);
            assert!(message(body(&json).unwrap_err()).contains(name));
        }
        for step in [
            r#"{"filter": "1", "params": {}}"#,
            r#"{"load": {"all": true, "x": 1}}"#,
            r#"{"apply": {"expression": "1", "x": 1}}"#,
            r#"{"group_by": {"fields": [], "x": 1}}"#,
            r#"{"group_by": {"reducers": [{"function": "COUNT", "x": 1}]}}"#,
            r#"{"sort_by": {"keys": [{"field": "f", "x": 1}]}}"#,
            r#"{"limit": {"count": 1, "x": 1}}"#,
        ] {
            let json = format!(r#"{{"index": "i", "query": "*", "steps": [{step}]}}"#);
            assert!(
                message(body(&json).unwrap_err()).contains("unknown field"),
                "{step}"
            );
        }
    }

    #[test]
    fn steps_and_their_bodies_must_be_objects() {
        for steps in [
            r#"[[1]]"#,
            r#"[["x"]]"#,
            r#"[{"limit": [0, 1]}]"#,
            r#"[{"load": {"fields": [["a", "b"]]}}]"#,
            r#"[{"group_by": {"reducers": [["COUNT"]]}}]"#,
            r#"[{"sort_by": {"keys": [["f"]]}}]"#,
        ] {
            let json = format!(r#"{{"index": "i", "query": "*", "steps": {steps}}}"#);
            assert!(body(&json).is_err(), "{steps}");
        }
    }

    #[test]
    fn rows_keep_order_and_values_and_are_cut() {
        let value = |kind| pb::AggregateValue { kind: Some(kind) };
        let row = |n: u8| pb::AggregateRow {
            fields: vec![
                pb::AggregateField {
                    name: "b".into(),
                    value: Some(value(pb::aggregate_value::Kind::Text(vec![b'x', 0xff, n]))),
                },
                pb::AggregateField {
                    name: "a".into(),
                    value: Some(value(pb::aggregate_value::Kind::List(pb::AggregateList {
                        items: vec![b"p".to_vec(), b"q".to_vec()],
                    }))),
                },
                pb::AggregateField {
                    name: "n".into(),
                    value: Some(value(pb::aggregate_value::Kind::Null(true))),
                },
                pb::AggregateField {
                    name: "m".into(),
                    value: None,
                },
            ],
        };
        let rows = [row(b'1'), row(b'2'), row(b'3')];
        let (cut, truncated) = rows_json(&rows, 2);
        assert!(truncated);
        assert_eq!(
            cut,
            json!([
                [{"name": "b", "value": "x\u{fffd}1"}, {"name": "a", "value": ["p", "q"]},
                 {"name": "n", "value": null}, {"name": "m", "value": null}],
                [{"name": "b", "value": "x\u{fffd}2"}, {"name": "a", "value": ["p", "q"]},
                 {"name": "n", "value": null}, {"name": "m", "value": null}]
            ])
        );
        let (all, truncated) = rows_json(&rows, 3);
        assert!(!truncated && all.as_array().unwrap().len() == 3);
        assert_eq!(rows_json(&[], 0), (json!([]), false));
    }
}

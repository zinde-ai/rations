//! Edge cases of the Search lab's aggregation route: every reducer, several group fields, odd
//! expressions, load forms, sort keys, limits past the rows, `row_limit` and step-count limits
//! with and without `trace`, errors in late steps, scores, huge queries, wrong step shapes,
//! aliases as the index, concurrent traces, expiry, non-UTF-8, list and null values.
//!
//! Where the right answer is "whatever the server says", a test compares the route with the typed
//! `Aggregate` call built by the test itself (`pb_step` below, written apart from the product
//! code): the same total, rows (in the same order, cut to the row limit) or error text.

use std::collections::{BTreeMap, BTreeSet};

use crate::lab_support::sample::document;
use crate::lab_support::Lab;
use axum::http::StatusCode;
use rations_server::pb;
use serde_json::{json, Value};

const SEED: u64 = 1;
const COUNT: u64 = 200;

/// A lab with the sample index `docs` and the 200 sample documents.
async fn sample_lab() -> Lab {
    Lab::with_documents(COUNT).await
}

/// The route with a body of `docs`, `*` and these steps; `extra` holds other names.
async fn run(lab: &Lab, steps: Value, extra: Value) -> (StatusCode, Value) {
    lab.call("POST", "/api/lab/aggregate", Some(body(steps, extra)))
        .await
}

fn body(steps: Value, extra: Value) -> Value {
    let mut body = json!({"index": "docs", "query": "*", "steps": steps});
    if let Value::Object(extra) = extra {
        for (name, value) in extra {
            body[name] = value;
        }
    }
    body
}

async fn run_ok(lab: &Lab, steps: Value, extra: Value) -> Value {
    let (status, out) = run(lab, steps, extra).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    out
}

/// The text of the `error` of an answer.
fn error_text(out: &Value) -> &str {
    out["error"]
        .as_str()
        .unwrap_or_else(|| panic!("no error in {out}"))
}

fn rows(out: &Value) -> &Vec<Value> {
    out["rows"].as_array().unwrap()
}

/// The value of the cell `name` of a row, or `None` if the row has no such cell.
fn cell<'a>(row: &'a Value, name: &str) -> Option<&'a Value> {
    row.as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == name)
        .map(|c| &c["value"])
}

fn text(row: &Value, name: &str) -> String {
    cell(row, name)
        .unwrap_or_else(|| panic!("no {name} in {row}"))
        .as_str()
        .unwrap_or_else(|| panic!("{name} is not text in {row}"))
        .to_owned()
}

fn number(row: &Value, name: &str) -> f64 {
    text(row, name).parse().unwrap()
}

fn names(row: &Value) -> Vec<String> {
    row.as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap().to_owned())
        .collect()
}

/// The value of a sample document's field as written.
fn field(n: u64, name: &str) -> String {
    document(SEED, n)
        .fields
        .iter()
        .find(|(k, _)| *k == name)
        .map(|(_, v)| v.clone())
        .unwrap()
}

fn price(n: u64) -> f64 {
    field(n, "price").parse().unwrap()
}

// ---------------------------------------------------------------- the typed call as the oracle

/// The server step a test step (in the body's own shape, well formed) means.
fn pb_step(step: &Value) -> pb::AggregateStep {
    use pb::aggregate_step::Kind;
    let (kind, b) = step.as_object().unwrap().iter().next().unwrap();
    let strs = |v: &Value| -> Vec<String> {
        v.as_array()
            .map(|a| a.iter().map(|s| s.as_str().unwrap().to_owned()).collect())
            .unwrap_or_default()
    };
    let s = |v: &Value| v.as_str().unwrap_or_default().to_owned();
    let order = |v: &Value| match v.as_str().map(str::to_ascii_lowercase).as_deref() {
        Some("desc") => pb::Order::Desc as i32,
        _ => pb::Order::Asc as i32,
    };
    let kind = match kind.as_str() {
        "load" => Kind::Load(pb::AggregateLoad {
            fields: b["fields"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .map(|f| pb::ReturnField {
                            name: s(&f["name"]),
                            alias: s(&f["alias"]),
                        })
                        .collect()
                })
                .unwrap_or_default(),
            all: b["all"].as_bool().unwrap_or(false),
        }),
        "apply" => Kind::Apply(pb::AggregateApply {
            expression: s(&b["expression"]),
            alias: s(&b["alias"]),
        }),
        "filter" => Kind::Filter(s(b)),
        "group_by" => Kind::GroupBy(pb::AggregateGroupBy {
            fields: strs(&b["fields"]),
            reducers: b["reducers"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .map(|r| pb::AggregateReducer {
                            function: s(&r["function"]),
                            args: strs(&r["args"]),
                            alias: s(&r["alias"]),
                        })
                        .collect()
                })
                .unwrap_or_default(),
        }),
        "sort_by" => Kind::SortBy(pb::AggregateSort {
            keys: b["keys"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .map(|k| pb::AggregateSortKey {
                            field: s(&k["field"]),
                            order: order(&k["order"]),
                        })
                        .collect()
                })
                .unwrap_or_default(),
            max: b["max"].as_u64(),
        }),
        "limit" => Kind::Limit(pb::SearchLimit {
            offset: b["offset"].as_u64().unwrap_or(0),
            count: b["count"].as_u64().unwrap(),
        }),
        other => panic!("no step {other}"),
    };
    pb::AggregateStep { kind: Some(kind) }
}

fn lossy(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// The rows of a typed answer as the route shows them, cut to `limit`.
fn oracle_rows(reply: &pb::AggregateResponse, limit: usize) -> Value {
    use pb::aggregate_value::Kind;
    Value::Array(
        reply
            .rows
            .iter()
            .take(limit)
            .map(|row| {
                Value::Array(
                    row.fields
                        .iter()
                        .map(|f| {
                            let value = match f.value.as_ref().and_then(|v| v.kind.as_ref()) {
                                Some(Kind::Text(t)) => json!(lossy(t)),
                                Some(Kind::List(l)) => {
                                    Value::Array(l.items.iter().map(|i| json!(lossy(i))).collect())
                                }
                                Some(Kind::Null(_)) | None => Value::Null,
                            };
                            json!({"name": f.name, "value": value})
                        })
                        .collect(),
                )
            })
            .collect(),
    )
}

/// The typed `Aggregate` call for a route body (steps in the body's shape).
async fn typed(lab: &Lab, body: &Value) -> Result<pb::AggregateResponse, tonic::Status> {
    lab.client()
        .await
        .aggregate(pb::AggregateRequest {
            index: body["index"].as_str().unwrap().to_owned(),
            query: body["query"].as_str().unwrap().to_owned(),
            steps: body["steps"]
                .as_array()
                .unwrap()
                .iter()
                .map(pb_step)
                .collect(),
            add_scores: body["add_scores"].as_bool().unwrap_or(false),
            ..Default::default()
        })
        .await
        .map(|r| r.into_inner())
}

/// Runs the route and the typed call and checks they agree: the same rows and total, or the
/// server's error text and its HTTP status. Gives the route's status and answer.
async fn same_as_typed(lab: &Lab, steps: Value, extra: Value) -> (StatusCode, Value) {
    let body = body(steps, extra);
    let limit = body["row_limit"].as_u64().unwrap_or(100) as usize;
    let (status, out) = lab
        .call("POST", "/api/lab/aggregate", Some(body.clone()))
        .await;
    match typed(lab, &body).await {
        Ok(reply) => {
            assert_eq!(status, StatusCode::OK, "{body}: {out}");
            assert_eq!(out["total"], reply.total, "{body}: {out}");
            assert_eq!(out["rows"], oracle_rows(&reply, limit), "{body}");
            assert_eq!(out["truncated"], reply.rows.len() > limit, "{body}");
        }
        Err(err) => {
            let want = match err.code() {
                tonic::Code::InvalidArgument | tonic::Code::OutOfRange => StatusCode::BAD_REQUEST,
                tonic::Code::NotFound => StatusCode::NOT_FOUND,
                other => panic!("{body}: {other:?} {}", err.message()),
            };
            assert_eq!(status, want, "{body}: {out}");
            assert_eq!(
                error_text(&out),
                format!("{:?}: {}", err.code(), err.message()),
                "{body}"
            );
        }
    }
    assert!(status.as_u16() < 500, "{body}: {status} {out}");
    (status, out)
}

// ---------------------------------------------------------------------------------- reducers

/// How many documents have each value of `tags` (the whole text, as grouped), with their prices.
fn prices_per_tag() -> BTreeMap<String, Vec<f64>> {
    let mut map: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for n in 0..COUNT {
        map.entry(field(n, "tags")).or_default().push(price(n));
    }
    map
}

/// Every one of `cases` (a `steps` value) agrees with the typed call.
async fn agree(lab: &Lab, cases: Vec<Value>, extra: Value) {
    for steps in cases {
        same_as_typed(lab, steps, extra.clone()).await;
    }
}

/// Every one of `bodies` is a 400 with an `error` text, with `trace` off and on.
async fn all_400(lab: &Lab, bodies: Vec<Value>) {
    for body in bodies {
        for trace in [false, true] {
            let mut body = body.clone();
            body["trace"] = json!(trace);
            let (status, out) = lab
                .call("POST", "/api/lab/aggregate", Some(body.clone()))
                .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {out}");
            assert!(out["error"].is_string(), "{body}: {out}");
        }
    }
}

/// Every one of `steps` alone as a step of a body is a 400.
async fn steps_400(lab: &Lab, steps: Vec<Value>) {
    all_400(
        lab,
        steps
            .into_iter()
            .map(|s| body(json!([s]), json!({})))
            .collect(),
    )
    .await;
}

/// A raw JSON text posted to the route.
async fn raw(lab: &Lab, text: &str) -> (StatusCode, Value) {
    let headers = [("x-playground", "1"), ("content-type", "application/json")];
    let body = Some(text.to_owned());
    lab.request("POST", "/api/lab/aggregate", &headers, body)
        .await
}

fn load(fields: &[&str]) -> Value {
    let fields: Vec<Value> = fields.iter().map(|f| json!({"name": f})).collect();
    json!({"load": {"fields": fields}})
}

fn count_by_tags() -> Value {
    json!({"group_by": {"fields": ["tags"], "reducers": [{"function": "COUNT", "alias": "n"}]}})
}

// ---------------------------------------------------------------------------------- reducers

#[tokio::test]
async fn every_reducer_function_answers_like_the_typed_call() {
    let lab = sample_lab().await;
    let reducers = json!([
        {"function": "COUNT", "alias": "count"},
        {"function": "SUM", "args": ["@price"], "alias": "sum"},
        {"function": "AVG", "args": ["@price"], "alias": "avg"},
        {"function": "MIN", "args": ["@price"], "alias": "min"},
        {"function": "MAX", "args": ["@price"], "alias": "max"},
        {"function": "STDDEV", "args": ["@price"], "alias": "stddev"},
        {"function": "TOLIST", "args": ["@rating"], "alias": "list"},
        {"function": "FIRST_VALUE", "args": ["@price"], "alias": "first"},
        {"function": "COUNT_DISTINCT", "args": ["@rating"], "alias": "distinct"},
        {"function": "COUNT_DISTINCTISH", "args": ["@rating"], "alias": "ish"},
        {"function": "QUANTILE", "args": ["@price", "0.5"], "alias": "median"},
    ]);
    let steps = json!([{"group_by": {"fields": ["tags"], "reducers": reducers}},
                       {"sort_by": {"keys": [{"field": "tags"}]}}, {"limit": {"count": 1000}}]);
    let (_, out) = same_as_typed(&lab, steps, json!({"row_limit": 1000})).await;
    let expected = prices_per_tag();
    assert_eq!(rows(&out).len(), expected.len(), "{out}");
    for (row, (tag, prices)) in rows(&out).iter().zip(&expected) {
        assert_eq!(&text(row, "tags"), tag);
        assert_eq!(number(row, "count"), prices.len() as f64, "{tag}");
        let sum: f64 = prices.iter().sum();
        assert!((number(row, "sum") - sum).abs() < 1e-6, "{tag}: {row}");
        assert!((number(row, "avg") - sum / prices.len() as f64).abs() < 1e-6);
        let min = prices.iter().cloned().fold(f64::INFINITY, f64::min);
        let max = prices.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
        assert!((number(row, "min") - min).abs() < 1e-9 && (number(row, "max") - max).abs() < 1e-9);
        assert!(prices
            .iter()
            .any(|p| (number(row, "first") - p).abs() < 1e-9));
        assert!(cell(row, "list").unwrap().is_array(), "TOLIST is a list");
        assert!(number(row, "stddev") >= 0.0);
        assert!(number(row, "median") >= min - 1e-9 && number(row, "median") <= max + 1e-9);
    }
    // RANDOM_SAMPLE: a list of at most n of the group's values.
    let reducer = json!({"function": "RANDOM_SAMPLE", "args": ["@price", "3"], "alias": "s"});
    let out = run_ok(
        &lab,
        json!([{"group_by": {"fields": ["tags"], "reducers": [reducer]}}]),
        json!({"row_limit": 1000}),
    )
    .await;
    for row in rows(&out) {
        let group = &expected[&text(row, "tags")];
        let sample = cell(row, "s").unwrap().as_array().unwrap();
        assert_eq!(sample.len(), group.len().min(3), "{row}");
        for value in sample {
            let value: f64 = value.as_str().unwrap().parse().unwrap();
            assert!(group.iter().any(|p| (p - value).abs() < 1e-9));
        }
    }
    // Odd names, arguments and aliases are whatever the server says.
    let odd = [
        json!({"function": "count", "alias": "n"}),
        json!({"function": "Avg", "args": ["@price"], "alias": "n"}),
        json!({"function": "NOPE", "args": ["@price"], "alias": "n"}),
        json!({"function": "SUM", "alias": "n"}),
        json!({"function": "SUM", "args": ["@price", "@rating"], "alias": "n"}),
        json!({"function": "COUNT", "args": ["@price"], "alias": "n"}),
        json!({"function": "QUANTILE", "args": ["@price"], "alias": "n"}),
        json!({"function": "QUANTILE", "args": ["@price", "2"], "alias": "n"}),
        json!({"function": "QUANTILE", "args": ["@price", "x"], "alias": "n"}),
        json!({"function": "", "alias": "n"}),
        json!({"function": "SUM", "args": ["@nofield"], "alias": "n"}),
        json!({"function": "SUM", "args": ["@title"], "alias": "n"}),
        json!({"function": "COUNT"}),
        json!({"function": "SUM", "args": ["@price"]}),
        json!({"function": "COUNT", "alias": "tags"}),
        json!({"function": "COUNT", "alias": "日本語"}),
    ];
    for reducer in odd {
        let group = json!({"group_by": {"fields": ["tags"], "reducers": [reducer]}});
        agree(
            &lab,
            vec![json!([group, {"sort_by": {"keys": [{"field": "tags"}]}}])],
            json!({}),
        )
        .await;
    }
    let twice = |alias: &str| json!({"function": "COUNT", "alias": alias});
    for reducers in [
        json!([twice("n"), twice("n")]),
        json!([twice(""), twice("")]),
    ] {
        agree(
            &lab,
            vec![json!([{"group_by": {"fields": ["tags"], "reducers": reducers}}])],
            json!({}),
        )
        .await;
    }
    lab.stop().await;
}

#[tokio::test]
async fn group_by_on_several_fields_or_none() {
    let lab = sample_lab().await;
    let normal = |n| field(n, "rating").parse::<f64>().unwrap().to_string();
    let pairs: BTreeSet<(String, String)> =
        (0..COUNT).map(|n| (field(n, "tags"), normal(n))).collect();
    let reducers = json!([{"function": "COUNT", "alias": "n"}]);
    let out = run_ok(
        &lab,
        json!([{"group_by": {"fields": ["tags", "rating"], "reducers": reducers}}]),
        json!({"row_limit": 1000}),
    )
    .await;
    assert_eq!(
        (out["total"].as_u64(), rows(&out).len()),
        (Some(pairs.len() as u64), pairs.len())
    );
    let got: BTreeSet<_> = rows(&out)
        .iter()
        .map(|r| (text(r, "tags"), text(r, "rating")))
        .collect();
    assert_eq!(got, pairs);
    assert_eq!(
        rows(&out).iter().map(|r| number(r, "n")).sum::<f64>(),
        COUNT as f64
    );
    assert_eq!(names(&rows(&out)[0]), ["tags", "rating", "n"], "{out}");

    // With and without `@` the same rows, in the order of the fields.
    let sorted = json!({"sort_by": {"keys": [{"field": "rating"}, {"field": "tags"}]}});
    let group = |f: [&str; 2]| json!({"group_by": {"fields": f, "reducers": []}});
    let extra = json!({"row_limit": 1000});
    let plain = same_as_typed(
        &lab,
        json!([group(["rating", "tags"]), sorted]),
        extra.clone(),
    )
    .await
    .1;
    let at = same_as_typed(&lab, json!([group(["@rating", "@tags"]), sorted]), extra)
        .await
        .1;
    assert_eq!(plain["rows"], at["rows"]);
    assert_eq!(names(&rows(&plain)[0]), ["rating", "tags"]);

    // No fields: the whole result is one group.
    let out = run_ok(
        &lab,
        json!([{"group_by": {"fields": [], "reducers": reducers}}]),
        json!({}),
    )
    .await;
    assert_eq!(
        (rows(&out).len(), number(&rows(&out)[0], "n")),
        (1, COUNT as f64),
        "{out}"
    );
    let count = json!([{"function": "COUNT"}]);
    let n = json!({"function": "COUNT", "alias": "n"});
    let by = |fields: Value, reducers: Value| json!({"group_by": {"fields": fields, "reducers": reducers}});
    agree(
        &lab,
        vec![
            json!([{"group_by": {}}]),
            json!([by(json!([]), json!([]))]),
            json!([by(json!(["tags", "tags"]), json!([]))]),
            json!([by(json!(["nofield"]), count)]),
            json!([by(json!([""]), json!([]))]),
            json!([by(json!(["@"]), json!([]))]),
            json!([by(json!(["title"]), json!([]))]),
            json!([by(json!(["description"]), json!([]))]),
            json!([by(json!(["price"]), json!([]))]),
            json!([
                by(json!(["tags"]), json!([n])),
                by(json!(["n"]), json!([n]))
            ]),
            json!([
                by(json!(["tags"]), json!([n])),
                by(json!(["price"]), json!([]))
            ]),
            json!([load(&["price"]), by(json!(["tags"]), json!([]))]),
        ],
        json!({"row_limit": 1000}),
    )
    .await;
    lab.stop().await;
}

// ------------------------------------------------------------------------------ expressions

/// The sample documents and a few odd ones: Unicode text, missing fields.
async fn odd_lab() -> Lab {
    let lab = sample_lab().await;
    let unicode = [
        ("title", "日本語 ✓ ñandú 🚀"),
        ("description", "unicode oddity"),
    ];
    lab.hset(
        "doc:7000",
        &[
            unicode[0],
            unicode[1],
            ("tags", "unicode"),
            ("price", "12.5"),
            ("rating", "3"),
        ],
    )
    .await;
    lab.hset(
        "doc:7001",
        &[
            ("title", "no numbers"),
            ("description", "bare"),
            ("tags", "bare"),
        ],
    )
    .await;
    lab.hset("doc:7002", &[("title", "only a title")]).await;
    lab
}

#[tokio::test]
async fn apply_expressions_with_unicode_zero_division_and_missing_fields() {
    let lab = odd_lab().await;
    let apply = |expression: &str, alias: &str| {
        json!([load(&["title", "price", "rating"]),
               {"apply": {"expression": expression, "alias": alias}}])
    };
    let one = |query: &str| json!({"query": query, "row_limit": 1000});
    // Unicode in a literal, in a field and in the alias; the engine's upper and lower are ASCII
    // only and strlen counts bytes.
    let unicode = [
        "upper(\"héllo wörld\")",
        "strlen(\"日本語\")",
        "upper(@title)",
        "lower(@title)",
        "strlen(@title)",
        "substr(@title, 0, 2)",
        "contains(@title, \"日本\")",
        "startswith(@title, \"日\")",
        "format(\"%s ✓\", @title)",
        "\"🚀\"",
        "@title",
    ];
    agree(
        &lab,
        unicode.iter().map(|e| apply(e, "結果")).collect(),
        one("unicode"),
    )
    .await;
    let out = run_ok(&lab, apply("upper(@title)", "結果"), one("unicode")).await;
    assert_eq!(rows(&out).len(), 1, "{out}");
    assert_eq!(text(&rows(&out)[0], "title"), "日本語 ✓ ñandú 🚀");
    assert_eq!(text(&rows(&out)[0], "結果"), "日本語 ✓ ñANDú 🚀", "{out}");

    // Division by zero and its relatives: the engine's answer, as valid JSON.
    let zero = [
        "1 / 0",
        "0 / 0",
        "-1 / 0",
        "@price / 0",
        "@price % 0",
        "1 % 0",
        "sqrt(-1)",
        "log(0)",
        "@price / (@rating - @rating)",
        "1e308 * 10",
        "9223372036854775807 + 1",
    ];
    agree(&lab, zero.iter().map(|e| apply(e, "x")).collect(), one("*")).await;
    // A field some documents do not have ends the rows there, with the engine's warning
    // (use exists()).
    let (status, out) = same_as_typed(&lab, apply("@rating * 2", "double"), one("*")).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    let warning = out["warnings"][0].as_str().unwrap_or_default();
    assert!(warning.contains("exists()"), "{out}");
    let missing = [
        "@nofield * 2",
        "@nofield",
        "exists(@nofield)",
        "@price + @nofield",
    ];
    agree(
        &lab,
        missing.iter().map(|e| apply(e, "x")).collect(),
        one("*"),
    )
    .await;
    // Odd aliases and expressions.
    let odd = [
        ("@price * 2", ""),
        ("@price * 2", "price"),
        ("@price * 2", "__score"),
        ("", "x"),
        ("   ", "x"),
        ("@price +", "x"),
        ("nofunction(@price)", "x"),
        ("upper(", "x"),
        ("1 2", "x"),
        ("\"unterminated", "x"),
        ("@price * 2", "with space"),
        ("@price * 2", "<b>"),
        ("@price * 2", "a\u{0}b"),
    ];
    agree(
        &lab,
        odd.iter().map(|(e, a)| apply(e, a)).collect(),
        one("*"),
    )
    .await;
    for expression in ["@price +", "upper(", "nofunction(@price)"] {
        let (status, out) = run(&lab, apply(expression, "x"), json!({})).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{expression}: {out}");
        assert!(error_text(&out).starts_with("InvalidArgument: "), "{out}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn filter_expressions_good_and_bad() {
    let lab = sample_lab().await;
    let filtered = |e: &str| json!([load(&["price", "tags", "title"]), {"filter": e}]);
    let extra = json!({"row_limit": 1000});
    let cheap = (0..COUNT).filter(|&n| price(n) < 50.0).count();
    let out = run_ok(&lab, filtered("@price < 50"), extra.clone()).await;
    assert_eq!(rows(&out).len(), cheap, "{out}");
    assert!(rows(&out).iter().all(|r| number(r, "price") < 50.0));
    let both = (0..COUNT)
        .filter(|&n| price(n) < 50.0 && field(n, "tags").contains("faq"))
        .count();
    let out = run_ok(
        &lab,
        filtered("@price < 50 && contains(@tags, \"faq\")"),
        extra.clone(),
    )
    .await;
    assert_eq!(rows(&out).len(), both, "{out}");
    let (zero, one) = (
        run_ok(&lab, filtered("0"), extra.clone()).await,
        run_ok(&lab, filtered("1"), extra.clone()).await,
    );
    assert_eq!((rows(&zero).len(), &zero["truncated"]), (0, &json!(false)));
    assert_eq!(rows(&one).len(), COUNT as usize);
    // Good, odd and bad expressions are whatever the server says.
    let expressions = [
        "1",
        "0",
        "\"\"",
        "\"x\"",
        "@title == \"Escaping check for search\"",
        "@price",
        "@price > 5 || @price <= 5",
        "!(@price > 5)",
        "@nofield > 1",
        "@nofield == 1",
        "exists(@nofield)",
        "!exists(@nofield)",
        "@title > \"m\"",
        "1 / 0",
        "@price / 0 > 1",
        "upper(@title) == \"X\"",
        "startswith(@title, \"日\")",
        "",
        "@price >",
        ">",
        "(@price",
        "@price)",
        "@price @price",
        "1 +* 2",
        "&&",
        "\"open",
    ];
    agree(
        &lab,
        expressions.iter().map(|e| filtered(e)).collect(),
        extra.clone(),
    )
    .await;
    agree(
        &lab,
        vec![
            json!([{"filter": "@price > 100"}]),
            json!([count_by_tags(), {"filter": "@n > 3"}]),
        ],
        extra,
    )
    .await;
    for expression in ["@price >", "(@price", "&&"] {
        let (status, out) = run(&lab, filtered(expression), json!({})).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{expression}: {out}");
        assert!(error_text(&out).starts_with("InvalidArgument: "), "{out}");
    }
    lab.stop().await;
}

// ------------------------------------------------------------------------ load, sort, limit

#[tokio::test]
async fn load_all_or_named_fields() {
    let lab = odd_lab().await;
    let all = json!([{"load": {"all": true}}]);
    let out = run_ok(
        &lab,
        all.clone(),
        json!({"query": "unicode", "row_limit": 10}),
    )
    .await;
    assert_eq!(rows(&out).len(), 1, "{out}");
    let mut got = names(&rows(&out)[0]);
    got.sort();
    assert_eq!(got, ["description", "price", "rating", "tags", "title"]);
    assert_eq!(text(&rows(&out)[0], "title"), "日本語 ✓ ñandú 🚀");
    // A document with fewer fields has fewer cells.
    let query = "@title:\"only a title\"";
    let out = run_ok(&lab, all, json!({"query": query, "row_limit": 10})).await;
    assert_eq!(names(&rows(&out)[0]), ["title"], "{out}");
    let field = |name: &str, alias: &str| json!({"name": name, "alias": alias});
    let loads = [
        json!({}),
        json!({"all": false}),
        json!({"fields": []}),
        json!({"fields": [{"name": "price"}], "all": true}),
        json!({"fields": [field("price", "p")], "all": true}),
        json!({"fields": [field("price", ""), field("price", "")]}),
        json!({"fields": [field("price", "p"), field("price", "q")]}),
        json!({"fields": [field("price", "x"), field("rating", "x")]}),
        json!({"fields": [field("price", "rating"), field("rating", "")]}),
        json!({"fields": [field("rating", ""), field("price", "")]}),
        json!({"fields": [field("nofield", "")]}),
        json!({"fields": [field("nofield", "x")]}),
        json!({"fields": [field("", "")]}),
        json!({"fields": [field("@price", "")]}),
        json!({"fields": [field("title", "日本語")]}),
        json!({"fields": [field("title", "AS")]}),
        json!({"fields": [field("title", "a b")]}),
        json!({"fields": [field("__score", "")]}),
        json!({"fields": [{"alias": "x"}]}),
    ];
    let extra = json!({"row_limit": 1000});
    agree(
        &lab,
        loads.iter().map(|l| json!([{"load": l}])).collect(),
        extra.clone(),
    )
    .await;
    let group = json!({"group_by": {"fields": ["tags"], "reducers": []}});
    agree(
        &lab,
        vec![
            json!([load(&["price"]), load(&["rating"])]),
            json!([group, {"load": {"all": true}}]),
        ],
        extra,
    )
    .await;
    let out = run_ok(
        &lab,
        json!([{"load": {"fields": [field("price", "cost")]}}]),
        json!({"query": "unicode"}),
    )
    .await;
    assert_eq!(names(&rows(&out)[0]), ["cost"], "{out}");
    assert_eq!(text(&rows(&out)[0], "cost"), "12.5");
    lab.stop().await;
}

#[tokio::test]
async fn sort_by_several_keys_and_max() {
    let lab = sample_lab().await;
    let loaded = load(&["rating", "price"]);
    let sort = |keys: Value, max: Value| json!({"sort_by": {"keys": keys, "max": max}});
    let key = |f: &str, o: &str| json!({"field": f, "order": o});
    let mut docs: Vec<(f64, f64)> = (0..COUNT)
        .map(|n| (field(n, "rating").parse().unwrap(), price(n)))
        .collect();
    docs.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.total_cmp(&b.1)));
    let two = json!([key("rating", "desc"), key("price", "asc")]);
    let out = run_ok(
        &lab,
        json!([loaded, sort(two, json!(30))]),
        json!({"row_limit": 1000}),
    )
    .await;
    assert_eq!(rows(&out).len(), 30, "{out}");
    for (row, want) in rows(&out).iter().zip(&docs) {
        assert_eq!(
            (number(row, "rating"), number(row, "price")),
            *want,
            "{out}"
        );
    }
    // Any case for the order; ascending when absent.
    let mixed = json!([key("rating", "DeSc"), {"field": "price"}]);
    let again = same_as_typed(
        &lab,
        json!([loaded, sort(mixed, json!(30))]),
        json!({"row_limit": 1000}),
    )
    .await
    .1;
    assert_eq!(again["rows"], out["rows"]);
    for max in [0u64, 1, 199, 200, 201, 100_000, u64::MAX] {
        agree(
            &lab,
            vec![json!([
                loaded,
                sort(json!([key("price", "asc")]), json!(max))
            ])],
            json!({"row_limit": 1000}),
        )
        .await;
    }
    let cheapest = (0..COUNT).map(price).fold(f64::INFINITY, f64::min);
    let out = run_ok(
        &lab,
        json!([loaded, sort(json!([key("price", "asc")]), json!(1))]),
        json!({}),
    )
    .await;
    assert_eq!(
        (rows(&out).len(), number(&rows(&out)[0], "price")),
        (1, cheapest),
        "{out}"
    );
    // Without max and without a later limit the rows are cut to 10 (as in Redis).
    let by_price = json!({"sort_by": {"keys": [{"field": "price"}]}});
    let out = run_ok(&lab, json!([loaded, by_price]), json!({"row_limit": 1000})).await;
    assert_eq!(
        (rows(&out).len(), &out["truncated"]),
        (10, &json!(false)),
        "{out}"
    );
    let out = run_ok(
        &lab,
        json!([loaded, by_price, {"limit": {"count": 150}}]),
        json!({"row_limit": 1000}),
    )
    .await;
    assert_eq!(rows(&out).len(), 150, "{out}");
    let key_only = |f: &str| json!({"sort_by": {"keys": [{"field": f}]}});
    agree(
        &lab,
        vec![
            json!([loaded, key_only("price"), key_only("rating")]),
            json!([loaded, {"sort_by": {"keys": []}}]),
            json!([loaded, {"sort_by": {}}]),
            json!([loaded, {"sort_by": {"max": 3}}]),
            json!([loaded, key_only("nofield")]),
            json!([loaded, key_only("")]),
            json!([loaded, key_only("@price")]),
            json!([
                load(&["title"]),
                sort(json!([key("title", "desc")]), json!(20))
            ]),
            json!([
                loaded,
                sort(
                    json!([key("price", "asc"), key("price", "desc")]),
                    json!(20)
                )
            ]),
            json!([sort(json!([key("price", "asc")]), json!(5))]),
            json!([sort(json!([key("title", "asc")]), json!(5))]),
        ],
        json!({"row_limit": 1000}),
    )
    .await;
    let bad_keys = [
        json!({"field": "p", "order": ""}),
        json!({"field": "p", "order": "up"}),
        json!({"field": "p", "order": " asc"}),
        json!({"field": "p", "order": 1}),
        json!({"field": "p", "order": null, "x": 1}),
    ];
    steps_400(
        &lab,
        bad_keys
            .iter()
            .map(|k| json!({"sort_by": {"keys": [k]}}))
            .collect(),
    )
    .await;
    lab.stop().await;
}

#[tokio::test]
async fn limit_with_offsets_past_the_rows() {
    let lab = sample_lab().await;
    let sorted = [
        load(&["price"]),
        json!({"sort_by": {"keys": [{"field": "price"}], "max": 1000}}),
    ];
    let step = |offset: u64, count: u64| json!({"limit": {"offset": offset, "count": count}});
    let max = i64::MAX as u64;
    for (offset, count) in [
        (0u64, 0u64),
        (0, 1),
        (199, 1),
        (199, 5),
        (200, 1),
        (201, 1),
        (1_000, 10),
        (0, 1_000_000),
        (0, max),
        (max, 1),
        (max, max),
        (max + 1, 1),
        (0, u64::MAX),
        (u64::MAX, 1),
        (u64::MAX, u64::MAX),
        (1, u64::MAX),
        (u64::MAX - 1, 5),
        (10, 0),
    ] {
        let steps = json!([sorted[0], sorted[1], step(offset, count)]);
        let (status, out) = same_as_typed(&lab, steps, json!({"row_limit": 1000})).await;
        // The engine reads the numbers as signed 64-bit, as Redis does: a larger one is its
        // InvalidArgument, not a crash.
        let big = offset > max || count > max;
        let want = if big {
            StatusCode::BAD_REQUEST
        } else {
            StatusCode::OK
        };
        assert_eq!(status, want, "offset {offset} count {count}: {out}");
    }
    let page = |offset: u64, count: u64| json!([sorted[0], sorted[1], step(offset, count)]);
    let out = run_ok(&lab, page(500, 10), json!({})).await;
    assert_eq!(
        (rows(&out).len(), &out["truncated"]),
        (0, &json!(false)),
        "{out}"
    );
    assert_eq!(rows(&run_ok(&lab, page(195, 10), json!({})).await).len(), 5);
    agree(
        &lab,
        vec![
            json!([sorted[0], sorted[1], step(10, 50), step(5, 10)]),
            json!([step(3, 4)]),
        ],
        json!({"row_limit": 1000}),
    )
    .await;
    // Wrong numbers are 400 and never reach the server.
    let wrong = [
        json!({"count": -1}),
        json!({"count": 1.5}),
        json!({"count": "1"}),
        json!({"count": null}),
        json!({"count": 1, "offset": -1}),
        json!({"count": 1, "offset": 1.5}),
        json!({"count": 1, "offset": "0"}),
        json!({}),
        json!({"offset": 3}),
    ];
    steps_400(&lab, wrong.iter().map(|l| json!({"limit": l})).collect()).await;
    let text =
        r#"{"index": "docs", "query": "*", "steps": [{"limit": {"count": 18446744073709551616}}]}"#;
    assert_eq!(raw(&lab, text).await.0, StatusCode::BAD_REQUEST);
    lab.stop().await;
}

// ------------------------------------------------------------------------------------ limits

#[tokio::test]
async fn row_limit_edges() {
    let lab = sample_lab().await;
    let steps = json!([load(&["price"])]);
    for (limit, back, truncated) in [
        (json!(0), 0, true),
        (json!(1), 1, true),
        (json!(199), 199, true),
        (json!(200), 200, false),
        (json!(201), 200, false),
        (json!(1000), 200, false),
        (json!(null), 100, true),
    ] {
        let out = run_ok(&lab, steps.clone(), json!({"row_limit": limit})).await;
        assert_eq!(
            (rows(&out).len(), &out["truncated"]),
            (back, &json!(truncated)),
            "{limit}: {out}"
        );
    }
    // Over the maximum or of the wrong type: 400, with trace too, whatever the steps.
    let wrong = [
        json!(1001),
        json!(100_000),
        json!(-1),
        json!(1.5),
        json!("5"),
        json!([5]),
        json!(true),
    ];
    all_400(
        &lab,
        wrong
            .iter()
            .flat_map(|l| {
                [
                    body(steps.clone(), json!({"row_limit": l})),
                    body(json!([]), json!({"row_limit": l})),
                ]
            })
            .collect(),
    )
    .await;
    for number in [
        "18446744073709551615",
        "18446744073709551616",
        "1e3",
        "1000.0",
        "1001.0",
    ] {
        let text =
            format!(r#"{{"index": "docs", "query": "*", "row_limit": {number}, "steps": []}}"#);
        assert_eq!(
            raw(&lab, &text).await.0,
            StatusCode::BAD_REQUEST,
            "{number}"
        );
    }
    let one = run_ok(
        &lab,
        json!([]),
        json!({"query": "escaping", "row_limit": 0}),
    )
    .await;
    assert_eq!(
        (
            one["total"].clone(),
            rows(&one).len(),
            one["truncated"].clone()
        ),
        (json!(1), 0, json!(true))
    );
    let none = run_ok(
        &lab,
        json!([]),
        json!({"query": "zzzznomatch", "row_limit": 0}),
    )
    .await;
    assert_eq!(
        (rows(&none).len(), none["truncated"].clone()),
        (0, json!(false))
    );
    lab.stop().await;
}

/// `n` steps, each of a kind that works on the sample documents.
fn steps_of(n: usize) -> Value {
    let all = [
        load(&["price", "rating", "tags"]),
        json!({"filter": "@price > 1"}),
        json!({"apply": {"expression": "@price * 2", "alias": "double"}}),
        json!({"filter": "@double > 4"}),
        json!({"apply": {"expression": "@rating + 1", "alias": "r1"}}),
        json!({"sort_by": {"keys": [{"field": "double", "order": "desc"}], "max": 150}}),
        json!({"limit": {"offset": 1, "count": 120}}),
        json!({"filter": "@r1 > 2"}),
        count_by_tags(),
        json!({"sort_by": {"keys": [{"field": "n", "order": "desc"}, {"field": "tags"}]}}),
        json!({"limit": {"count": 5}}),
        json!({"filter": "@n > 0"}),
        json!({"filter": "1"}),
        json!({"filter": "1"}),
    ];
    Value::Array(all.iter().cycle().take(n).cloned().collect())
}

#[tokio::test]
async fn twelve_steps_run_and_thirteen_do_not_with_or_without_trace() {
    let lab = sample_lab().await;
    let extra = json!({"row_limit": 1000});
    let plain = run_ok(&lab, steps_of(12), extra.clone()).await;
    let traced = run_ok(
        &lab,
        steps_of(12),
        json!({"trace": true, "row_limit": 1000}),
    )
    .await;
    let stages = traced["stages"].as_array().unwrap();
    assert_eq!(stages.len(), 12, "{traced}");
    for (i, stage) in stages.iter().enumerate() {
        let prefix = steps_of(12).as_array().unwrap()[..=i].to_vec();
        let prefix = run_ok(&lab, Value::Array(prefix), extra.clone()).await;
        assert_eq!(stage["step"], i + 1);
        for name in ["rows", "total", "truncated"] {
            assert_eq!(stage[name], prefix[name], "stage {} {name}", i + 1);
        }
    }
    assert_eq!(
        (&stages[11]["rows"], &stages[11]["total"]),
        (&plain["rows"], &plain["total"])
    );
    for n in [13, 14, 100] {
        for trace in [false, true] {
            let (status, out) = run(&lab, steps_of(n), json!({"trace": trace})).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{n} {trace}: {out}");
            assert!(error_text(&out).contains("at most 12 steps"), "{out}");
        }
    }
    // The count wins over everything else that is wrong: bad steps, an unknown index.
    let (status, out) = run(&lab, Value::Array(vec![json!({}); 13]), json!({})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    assert!(error_text(&out).contains("at most 12 steps"), "{out}");
    let unknown = json!({"index": "nope", "query": "*", "steps": steps_of(13)});
    let (status, out) = lab.call("POST", "/api/lab/aggregate", Some(unknown)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    lab.stop().await;
}

// -------------------------------------------------------------------------------------- trace

#[tokio::test]
async fn trace_with_an_error_in_a_late_step_or_none() {
    let lab = sample_lab().await;
    let good = load(&["price"]);
    let bad = json!({"apply": {"expression": "@price +* ((", "alias": "x"}});
    // The error of step k is the answer, whatever the steps around it: the typed call's text.
    for k in 1..=12usize {
        let mut steps = vec![good.clone(); k - 1];
        steps.push(bad.clone());
        steps.extend(vec![good.clone(); 12 - k]);
        let steps = Value::Array(steps);
        let (status, out) = run(&lab, steps.clone(), json!({"trace": true})).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "k {k}: {out}");
        let want = typed(&lab, &body(steps.clone(), json!({})))
            .await
            .unwrap_err();
        assert_eq!(
            error_text(&out),
            format!("{:?}: {}", want.code(), want.message()),
            "k {k}"
        );
        assert!(out.get("stages").is_none(), "{out}");
        let (_, plain) = run(&lab, steps, json!({})).await;
        assert_eq!(plain["error"], out["error"], "k {k}");
    }
    let (status, out) = run(
        &lab,
        json!([good, {"sort_by": {"keys": [{"field": "nofield"}]}}]),
        json!({"trace": true}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    let unknown = json!({"index": "nope", "query": "*", "trace": true, "steps": [good]});
    let (status, out) = lab.call("POST", "/api/lab/aggregate", Some(unknown)).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    let (status, out) = run(
        &lab,
        json!([good]),
        json!({"trace": true, "query": "(unclosed"}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    assert!(error_text(&out).starts_with("InvalidArgument: "), "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn trace_with_no_steps_has_no_stages_and_makes_no_call() {
    let lab = sample_lab().await;
    let out = run_ok(&lab, json!([]), json!({"trace": true})).await;
    assert_eq!(out["stages"], json!([]), "{out}");
    assert!(out["elapsed_ms"].is_u64() && out.get("rows").is_none() && out.get("total").is_none());
    // No call is made, so an unknown index or a bad query is no error here (the route documents
    // it); without trace it is the server's error. `steps` left out is an empty list.
    for body in [
        json!({"index": "nope", "query": "(bad", "trace": true}),
        json!({"index": "docs", "query": "*", "trace": true}),
    ] {
        let (status, out) = lab.call("POST", "/api/lab/aggregate", Some(body)).await;
        assert_eq!(
            (status, out["stages"].clone()),
            (StatusCode::OK, json!([])),
            "{out}"
        );
    }
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/aggregate",
            Some(json!({"index": "nope", "query": "*"})),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/aggregate",
            Some(json!({"index": "docs", "query": "*", "steps": null})),
        )
        .await;
    assert!(status.as_u16() < 500, "{out}");
    let out = same_as_typed(&lab, json!([]), json!({"row_limit": 1000}))
        .await
        .1;
    assert_eq!(rows(&out).len() as u64, COUNT);
    lab.stop().await;
}

#[tokio::test]
async fn trace_runs_fresh_every_time_and_follows_writes_and_expiry() {
    let lab = sample_lab().await;
    let steps = json!([load(&["price"]), {"group_by": {"fields": [], "reducers": [{"function": "COUNT", "alias": "n"}]}}]);
    let trace = json!({"trace": true, "row_limit": 1000});
    let first = run_ok(&lab, steps.clone(), trace.clone()).await;
    assert_eq!(rows(&first["stages"][0]).len() as u64, COUNT);
    assert_eq!(number(&rows(&first["stages"][1])[0], "n"), COUNT as f64);
    // Nothing is cached: a new document, and one that expires, change the next trace.
    lab.hset("doc:8000", &[("title", "extra"), ("price", "1")])
        .await;
    lab.hset("doc:8001", &[("title", "short lived"), ("price", "2")])
        .await;
    let request = pb::ExpireKeyRequest {
        key: "doc:8001".into(),
        seconds: 1,
    };
    assert!(
        lab.client()
            .await
            .expire_key(request)
            .await
            .unwrap()
            .into_inner()
            .applied
    );
    let second = run_ok(&lab, steps.clone(), trace.clone()).await;
    assert_eq!(
        rows(&second["stages"][0]).len() as u64,
        COUNT + 2,
        "{second}"
    );
    tokio::time::sleep(std::time::Duration::from_millis(2200)).await;
    let third = run_ok(&lab, steps.clone(), trace.clone()).await;
    assert_eq!(rows(&third["stages"][0]).len() as u64, COUNT + 1, "{third}");
    assert_eq!(
        number(&rows(&third["stages"][1])[0], "n"),
        (COUNT + 1) as f64
    );
    assert_eq!(run_ok(&lab, steps, trace).await["stages"], third["stages"]);
    lab.stop().await;
}

#[tokio::test]
async fn add_scores_in_plain_and_traced_runs() {
    let lab = sample_lab().await;
    let query = json!({"query": "search index", "row_limit": 1000});
    let scored = json!({"query": "search index", "row_limit": 1000, "add_scores": true});
    let cases = vec![
        json!([]),
        json!([load(&["price"])]),
        json!([{"load": {"all": true}}, {"limit": {"count": 5}}]),
        json!([count_by_tags()]),
        json!([{"sort_by": {"keys": [{"field": "__score", "order": "desc"}], "max": 5}}]),
        json!([{"apply": {"expression": "@__score * 2", "alias": "s2"}}, {"limit": {"count": 3}}]),
        json!([{"filter": "@__score > 0"}]),
    ];
    agree(&lab, cases.clone(), scored.clone()).await;
    agree(&lab, cases, query.clone()).await;
    // The score comes first in each row, as text; scores differ; none without add_scores.
    let out = run_ok(&lab, json!([load(&["title"])]), scored).await;
    assert!(!rows(&out).is_empty());
    let scores: BTreeSet<String> = rows(&out)
        .iter()
        .map(|r| {
            assert_eq!(names(r), ["__score", "title"], "{r}");
            assert!(number(r, "__score") >= 0.0);
            text(r, "__score")
        })
        .collect();
    assert!(scores.len() > 1, "scores are not all the same");
    let out = run_ok(&lab, json!([load(&["title"])]), query).await;
    assert!(rows(&out).iter().all(|r| cell(r, "__score").is_none()));
    // Traced: stage k equals the prefix, and keeps the score first.
    let steps = json!([load(&["title"]),
                       {"sort_by": {"keys": [{"field": "__score", "order": "desc"}], "max": 5}},
                       {"limit": {"count": 2}}]);
    let extra = json!({"query": "search index", "add_scores": true});
    let traced = run_ok(
        &lab,
        steps.clone(),
        json!({"query": "search index", "add_scores": true, "trace": true}),
    )
    .await;
    let stages = traced["stages"].as_array().unwrap();
    assert_eq!(stages.len(), 3);
    for (i, stage) in stages.iter().enumerate() {
        let prefix = steps.as_array().unwrap()[..=i].to_vec();
        assert_eq!(
            stage["rows"],
            run_ok(&lab, Value::Array(prefix), extra.clone()).await["rows"]
        );
        assert_eq!(names(&rows(stage)[0])[0], "__score");
    }
    for value in [json!("yes"), json!(1), json!(null)] {
        let (status, out) = run(&lab, json!([]), json!({"add_scores": value})).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    }
    lab.stop().await;
}

// -------------------------------------------------------------------------------------- query

#[tokio::test]
async fn empty_and_huge_queries() {
    let lab = sample_lab().await;
    let steps = json!([load(&["price"])]);
    let odd = [
        "",
        " ",
        "   \t\n",
        "*",
        "( )",
        "-",
        "@",
        "@price:[0 10]",
        "日本語",
        "🚀",
        "a\u{0}b",
        "\\",
        "\"",
        "{}",
        "@price:[1 5] @nofield:x",
        "search -index",
        "~search",
        "%searh%",
    ];
    for query in odd {
        same_as_typed(
            &lab,
            steps.clone(),
            json!({"query": query, "row_limit": 1000}),
        )
        .await;
    }
    // Huge: 100000 terms, one long term, many alternatives, deep nesting.
    let queries = [
        "search ".repeat(100_000),
        "x".repeat(500_000),
        vec!["search"; 5_000].join(" | "),
        format!("{}search{}", "(".repeat(5_000), ")".repeat(5_000)),
    ];
    for query in queries {
        let b = body(steps.clone(), json!({"query": query}));
        let (status, out) = lab.call("POST", "/api/lab/aggregate", Some(b)).await;
        let ok = [
            StatusCode::OK,
            StatusCode::BAD_REQUEST,
            StatusCode::PAYLOAD_TOO_LARGE,
        ];
        assert!(
            ok.contains(&status),
            "{} bytes: {status} {out}",
            query.len()
        );
    }
    let (b400, b404) = (StatusCode::BAD_REQUEST, StatusCode::NOT_FOUND);
    for (body, want) in [
        (json!({"index": "", "query": "*"}), b400),
        (json!({"index": "docs"}), b400),
        (json!({"index": null, "query": "*"}), b400),
        (json!({"index": "docs", "query": null}), b400),
        (json!({"index": 1, "query": "*"}), b400),
        (json!({"index": "docs", "query": 1}), b400),
        (json!({"index": "日本語", "query": "*"}), b404),
        (json!({"index": "do cs", "query": "*"}), b404),
        (json!({"index": "docs ", "query": "*"}), b404),
        (json!({"index": "DOCS", "query": "*"}), b404),
    ] {
        let (status, out) = lab
            .call("POST", "/api/lab/aggregate", Some(body.clone()))
            .await;
        assert_eq!(status, want, "{body}: {out}");
    }
    lab.stop().await;
}

// ------------------------------------------------------------------------------ step shapes

#[tokio::test]
async fn step_kinds_with_array_string_or_other_bodies_are_400() {
    let lab = sample_lab().await;
    steps_400(
        &lab,
        vec![
            json!({"load": "price"}),
            json!({"load": ["price"]}),
            json!({"load": 1}),
            json!({"load": {"fields": "price"}}),
            json!({"load": {"fields": ["price"]}}),
            json!({"load": {"fields": [{"name": ["price"]}]}}),
            json!({"load": {"all": "yes"}}),
            json!({"load": {"all": 1}}),
            json!({"apply": "@price * 2"}),
            json!({"apply": ["@price * 2", "x"]}),
            json!({"apply": {"expression": ["@price"]}}),
            json!({"apply": {"expression": "1", "alias": 1}}),
            json!({"filter": ["@price > 1"]}),
            json!({"filter": {"expression": "1"}}),
            json!({"filter": 1}),
            json!({"filter": true}),
            json!({"group_by": "tags"}),
            json!({"group_by": ["tags"]}),
            json!({"group_by": {"fields": "tags"}}),
            json!({"group_by": {"fields": [1]}}),
            json!({"group_by": {"reducers": "COUNT"}}),
            json!({"group_by": {"reducers": ["COUNT"]}}),
            json!({"group_by": {"reducers": [{"function": "COUNT", "args": "@price"}]}}),
            json!({"group_by": {"reducers": [{"function": "SUM", "args": [1]}]}}),
            json!({"group_by": {"reducers": [{"function": 1}]}}),
            json!({"sort_by": "price"}),
            json!({"sort_by": ["price"]}),
            json!({"sort_by": {"keys": "price"}}),
            json!({"sort_by": {"keys": ["price"]}}),
            json!({"sort_by": {"keys": [{"field": 1}]}}),
            json!({"sort_by": {"keys": [{"field": "price"}], "max": "3"}}),
            json!({"sort_by": {"keys": [{"field": "price"}], "max": -1}}),
            json!({"sort_by": {"keys": [{"field": "price"}], "max": 1.5}}),
            json!({"limit": 5}),
            json!({"limit": "5"}),
            json!({"limit": [0, 5]}),
            json!({"limit": true}),
            json!("filter"),
            json!(5),
            json!(true),
            json!(null),
            json!([]),
            json!([{"filter": "1"}]),
            json!({"filter": null}),
        ],
    )
    .await;
    for steps in [
        json!("filter"),
        json!({"filter": "1"}),
        json!(5),
        json!(true),
    ] {
        let (status, out) = run(&lab, steps.clone(), json!({})).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{steps}: {out}");
    }
    let (_, out) = run(&lab, json!([{"filter": null}]), json!({})).await;
    assert!(
        error_text(&out).contains("step 1 must have exactly one"),
        "{out}"
    );
    lab.stop().await;
}

#[tokio::test]
async fn two_kinds_in_one_step_or_a_kind_twice_are_400() {
    let lab = sample_lab().await;
    let kinds = [
        ("load", json!({"all": true})),
        ("apply", json!({"expression": "1", "alias": "x"})),
        ("filter", json!("1")),
        ("group_by", json!({"fields": ["tags"]})),
        ("sort_by", json!({"keys": [{"field": "price"}]})),
        ("limit", json!({"count": 1})),
    ];
    for (a, va) in &kinds {
        for (b, vb) in kinds.iter().filter(|(b, _)| b != a) {
            let step = json!({ *a: va.clone(), *b: vb.clone() });
            let (status, out) = run(&lab, json!([step]), json!({})).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
            assert!(
                error_text(&out).contains("step 1 must have exactly one"),
                "{out}"
            );
            let steps = json!([{"filter": "1"}, {"filter": "1"}, step]);
            let (status, out) = run(&lab, steps, json!({"trace": true})).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
            assert!(
                error_text(&out).contains("step 3 must have exactly one"),
                "{out}"
            );
        }
    }
    let all: serde_json::Map<String, Value> = kinds
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.clone()))
        .collect();
    steps_400(&lab, vec![Value::Object(all)]).await;
    // A name written twice (duplicate JSON key): in a step, in a nested body, in the body.
    for text in [
        r#"{"index": "docs", "query": "*", "steps": [{"filter": "1", "filter": "0"}]}"#,
        r#"{"index": "docs", "query": "*", "steps": [{"limit": {"count": 1}, "limit": {"count": 2}}]}"#,
        r#"{"index": "docs", "query": "*", "steps": [{"limit": {"count": 1, "count": 2}}]}"#,
        r#"{"index": "docs", "query": "*", "steps": [], "steps": []}"#,
        r#"{"index": "docs", "index": "other", "query": "*"}"#,
        r#"{"index": "docs", "query": "*", "trace": true, "trace": false}"#,
        r#"{"index": "docs", "query": "*", "row_limit": 1, "row_limit": 2}"#,
    ] {
        let (status, out) = raw(&lab, text).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{text}: {out}");
        assert!(error_text(&out).contains("duplicate"), "{text}: {out}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn unknown_step_names_are_400() {
    let lab = sample_lab().await;
    steps_400(
        &lab,
        vec![
            json!({"foo": 1}),
            json!({"LOAD": {"all": true}}),
            json!({"Filter": "1"}),
            json!({"groupby": {"fields": []}}),
            json!({"sortby": {"keys": []}}),
            json!({"sort": {"keys": []}}),
            json!({"reducers": []}),
            json!({"filter": "1", "foo": 1}),
            json!({"": 1}),
            json!({"日本語": 1}),
            json!({"limit": {"count": 1, "cursor": 5}}),
            json!({"load": {"fields": [{"name": "price", "extra": 1}]}}),
            json!({"load": {"fields": [{"name": "price"}], "star": true}}),
            json!({"apply": {"expression": "1", "name": "x"}}),
            json!({"group_by": {"fields": ["tags"], "reducer": []}}),
            json!({"group_by": {"reducers": [{"function": "COUNT", "arg": []}]}}),
            json!({"sort_by": {"keys": [{"field": "price", "direction": "asc"}]}}),
            json!({"sort_by": {"keys": [], "limit": 3}}),
        ],
    )
    .await;
    for name in [
        "cursor",
        "count",
        "scorer",
        "limit",
        "offset",
        "load",
        "row_limits",
        "Trace",
        "stage",
    ] {
        let (status, out) = run(&lab, json!([]), json!({name: 1})).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{name}: {out}");
        assert!(error_text(&out).contains(name), "{name}: {out}");
    }
    lab.stop().await;
}

// ------------------------------------------------------------------------------ aliases

#[tokio::test]
async fn an_alias_as_the_index_aggregates_like_the_index() {
    let lab = sample_lab().await;
    let alias = |index: &str, replace: bool| json!({"index": index, "replace": replace});
    let (status, out) = lab
        .call("POST", "/api/lab/aliases/live", Some(alias("docs", false)))
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    let steps = json!([count_by_tags(),
                       {"sort_by": {"keys": [{"field": "n", "order": "desc"}, {"field": "tags"}]}},
                       {"limit": {"count": 5}}]);
    for trace in [false, true] {
        let by_index = run_ok(&lab, steps.clone(), json!({"trace": trace})).await;
        let b = body(steps.clone(), json!({"index": "live", "trace": trace}));
        let (status, by_alias) = lab.call("POST", "/api/lab/aggregate", Some(b)).await;
        assert_eq!(status, StatusCode::OK, "{by_alias}");
        for name in ["rows", "total", "stages"] {
            assert_eq!(by_alias.get(name), by_index.get(name), "{name}");
        }
    }
    // Moved to another index the answer changes; deleted, the index is unknown.
    let other = json!({"name": "other", "prefixes": ["other:"], "fields": [{"name": "title", "type": "text"}]});
    let (status, out) = lab.call("POST", "/api/lab/indexes", Some(other)).await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    lab.hset("other:1", &[("title", "alpha")]).await;
    let (status, out) = lab
        .call("POST", "/api/lab/aliases/live", Some(alias("other", true)))
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    let b = body(json!([load(&["title"])]), json!({"index": "live"}));
    let (_, out) = lab.call("POST", "/api/lab/aggregate", Some(b)).await;
    assert_eq!(rows(&out).len(), 1, "{out}");
    assert_eq!(
        lab.call("DELETE", "/api/lab/aliases/live", None).await.0,
        StatusCode::OK
    );
    for trace in [false, true] {
        let b = body(
            json!([{"filter": "1"}]),
            json!({"index": "live", "trace": trace}),
        );
        let (status, out) = lab.call("POST", "/api/lab/aggregate", Some(b)).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    }
    lab.stop().await;
}

// ------------------------------------------------------------------------------- concurrency

#[tokio::test]
async fn concurrent_traces_each_get_their_own_answer() {
    let lab = sample_lab().await;
    let bodies: Vec<(usize, Value)> = (0..48usize)
        .map(|n| {
            let steps = match n % 4 {
                0 => json!([load(&["price"]), {"filter": "@price > 100"},
                            {"sort_by": {"keys": [{"field": "price"}], "max": 1000}}]),
                1 => json!([count_by_tags(),
                            {"sort_by": {"keys": [{"field": "n", "order": "desc"}, {"field": "tags"}]}},
                            {"limit": {"count": 3}}]),
                2 => json!([{"filter": "1"}, {"apply": {"expression": "@price +* ((", "alias": "x"}}]),
                _ => json!([{"load": {"all": true}}, {"limit": {"offset": n, "count": 2}}]),
            };
            (n, body(steps, json!({"trace": true, "row_limit": 1000})))
        })
        .collect();
    let calls = bodies
        .iter()
        .map(|(_, b)| lab.call("POST", "/api/lab/aggregate", Some(b.clone())));
    let answers = futures::future::join_all(calls).await;
    for ((n, b), (status, out)) in bodies.iter().zip(answers) {
        // The answer of each equals the answer it gets alone, later.
        let (alone_status, alone) = lab
            .call("POST", "/api/lab/aggregate", Some(b.clone()))
            .await;
        assert_eq!(status, alone_status, "{n}: {out}");
        if n % 4 == 2 {
            assert_eq!(status, StatusCode::BAD_REQUEST, "{n}: {out}");
            assert_eq!(out["error"], alone["error"]);
            continue;
        }
        assert_eq!(status, StatusCode::OK, "{n}: {out}");
        assert_eq!(out["stages"], alone["stages"], "{n}");
        let stages = out["stages"].as_array().unwrap().len();
        assert_eq!(stages, if n % 4 == 3 { 2 } else { 3 }, "{out}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn traces_during_writes_see_whole_documents() {
    let lab = sample_lab().await;
    let writer = async {
        for n in 0..60 {
            let fields = [("title", "marker"), ("price", "1"), ("rating", "2")];
            lab.hset(&format!("doc:{}", 5000 + n), &fields).await;
        }
    };
    let steps = json!([load(&["title", "price"]), {"filter": "@title == \"marker\""},
                       {"group_by": {"fields": [], "reducers": [{"function": "COUNT", "alias": "n"}]}}]);
    let reader = async {
        let mut outs = Vec::new();
        for _ in 0..10 {
            outs.push(
                run(
                    &lab,
                    steps.clone(),
                    json!({"trace": true, "row_limit": 1000}),
                )
                .await,
            );
        }
        outs
    };
    let ((), outs) = tokio::join!(writer, reader);
    for (status, out) in outs {
        assert_eq!(status, StatusCode::OK, "{out}");
        // A marker document is whole (it has its price); the count is that of its own stage's
        // call or later.
        for row in rows(&out["stages"][1]) {
            assert_eq!(text(row, "price"), "1", "{row}");
        }
        let seen = rows(&out["stages"][1]).len() as f64;
        assert!(number(&rows(&out["stages"][2])[0], "n") >= seen, "{out}");
    }
    let steps = json!([load(&["title"]), {"filter": "@title == \"marker\""}]);
    assert_eq!(
        rows(&run_ok(&lab, steps, json!({"row_limit": 1000})).await).len(),
        60
    );
    lab.stop().await;
}

// ------------------------------------------------------------------------------------ values

#[tokio::test]
async fn non_utf8_list_and_null_values() {
    let lab = sample_lab().await;
    let mut client = lab.client().await;
    let bytes: [(&str, &[u8], &str); 4] = [
        ("doc:6000", b"caf\xff", "caf\u{fffd}"),
        ("doc:6001", b"\xff\xfe", "\u{fffd}\u{fffd}"),
        ("doc:6002", b"x\xe2\x82", "x\u{fffd}"),
        ("doc:6003", b"nul\x00byte", "nul\u{0}byte"),
    ];
    for (key, value, _) in &bytes {
        let field = |name: &str, value: &[u8]| pb::Field {
            name: name.into(),
            value: value.to_vec(),
        };
        let fields = vec![
            field("title", b"oddbytes"),
            field("tags", value),
            field("price", b"1"),
        ];
        client
            .hash_set(pb::HashSetRequest {
                key: (*key).into(),
                fields,
            })
            .await
            .unwrap();
    }
    // Loaded and grouped: shown lossily, like the typed call's bytes; the answer is valid JSON.
    let extra = json!({"query": "oddbytes", "row_limit": 1000});
    let (_, out) = same_as_typed(&lab, json!([load(&["tags", "title"])]), extra.clone()).await;
    let shown: BTreeSet<String> = rows(&out).iter().map(|r| text(r, "tags")).collect();
    for (_, _, want) in &bytes {
        assert!(shown.contains(*want), "{want:?} in {shown:?}");
    }
    let reducers = json!([{"function": "TOLIST", "args": ["@title"], "alias": "titles"},
                          {"function": "FIRST_VALUE", "args": ["@tags"], "alias": "first"}]);
    let group = json!({"group_by": {"fields": ["tags"], "reducers": reducers}});
    let (_, out) = same_as_typed(&lab, json!([group]), extra).await;
    assert_eq!(rows(&out).len(), 4, "{out}");
    // Invalid UTF-8 in the body is a 400.
    let headers = [("x-playground", "1"), ("content-type", "application/json")];
    let bad_body = b"{\"index\": \"docs\", \"query\": \"caf\xff\", \"steps\": []}".to_vec();
    let (status, _) = lab
        .request_bytes("POST", "/api/lab/aggregate", &headers, bad_body)
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    // List values: a TOLIST is a list of text, a group with no values has an empty list.
    lab.hset(
        "doc:6100",
        &[("title", "listy"), ("tags", "x"), ("price", "1")],
    )
    .await;
    lab.hset(
        "doc:6101",
        &[("title", "listy"), ("tags", "x"), ("price", "2")],
    )
    .await;
    lab.hset("doc:6102", &[("title", "listy"), ("tags", "y")])
        .await;
    let names = [
        "prices", "titles", "d", "avg", "min", "max", "sum", "sd", "first", "list", "q",
    ];
    let reducers = json!([
        {"function": "TOLIST", "args": ["@price"], "alias": names[0]},
        {"function": "TOLIST", "args": ["@title"], "alias": names[1]},
        {"function": "COUNT_DISTINCT", "args": ["@price"], "alias": names[2]},
        {"function": "AVG", "args": ["@price"], "alias": names[3]},
        {"function": "MIN", "args": ["@price"], "alias": names[4]},
        {"function": "MAX", "args": ["@price"], "alias": names[5]},
        {"function": "SUM", "args": ["@price"], "alias": names[6]},
        {"function": "STDDEV", "args": ["@price"], "alias": names[7]},
        {"function": "FIRST_VALUE", "args": ["@price"], "alias": names[8]},
        {"function": "TOLIST", "args": ["@price"], "alias": names[9]},
        {"function": "QUANTILE", "args": ["@price", "0.5"], "alias": names[10]},
    ]);
    let steps = json!([{"group_by": {"fields": ["tags"], "reducers": reducers}},
                       {"sort_by": {"keys": [{"field": "tags"}]}}]);
    let (_, out) = same_as_typed(&lab, steps, json!({"query": "listy", "row_limit": 1000})).await;
    let (x, y) = (&rows(&out)[0], &rows(&out)[1]);
    assert_eq!(
        (text(x, "tags"), text(y, "tags")),
        ("x".to_owned(), "y".to_owned())
    );
    let mut prices: Vec<&str> = cell(x, "prices")
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p.as_str().unwrap())
        .collect();
    prices.sort();
    assert_eq!(prices, ["1", "2"], "{out}");
    // A group with no values: FIRST_VALUE is null, TOLIST an empty list, and the numeric
    // reducers are text (the engine's "nan", "inf", "-inf"), never a bare JSON number.
    assert_eq!(cell(y, "first"), Some(&Value::Null), "{y}");
    assert_eq!(cell(y, "list"), Some(&json!([])), "{y}");
    for name in ["avg", "min", "max", "sum", "sd", "d", "q"] {
        assert!(cell(y, name).unwrap().is_string(), "{name}: {y}");
    }
    // A list value can be sorted by, filtered on and applied to: whatever the server says.
    let list = json!({"group_by": {"fields": ["tags"], "reducers": [{"function": "TOLIST", "args": ["@price"], "alias": "l"}]}});
    agree(
        &lab,
        vec![
            json!([list, {"sort_by": {"keys": [{"field": "l"}]}}]),
            json!([list, {"filter": "@l == 1"}]),
            json!([list, {"apply": {"expression": "@l", "alias": "m"}}]),
            json!([list, {"apply": {"expression": "strlen(@l)", "alias": "m"}}]),
            json!([{"group_by": {"fields": ["l"], "reducers": []}}]),
        ],
        json!({"query": "listy"}),
    )
    .await;
    // A name no step loaded is the engine's 400, with and without trace.
    for trace in [false, true] {
        let steps =
            json!([load(&["title"]), {"apply": {"expression": "@nofield", "alias": "gone"}}]);
        let (status, out) =
            same_as_typed(&lab, steps, json!({"query": "listy", "trace": trace})).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
        assert!(error_text(&out).contains("nofield"), "{out}");
    }
    // Every cell is null, text or a list of text; never a number, a bool or an object.
    let out = run_ok(
        &lab,
        json!([{"load": {"all": true}}]),
        json!({"query": "listy", "row_limit": 1000}),
    )
    .await;
    assert_eq!(rows(&out).len(), 3);
    for cell in rows(&out).iter().flat_map(|r| r.as_array().unwrap()) {
        let value = &cell["value"];
        assert!(
            value.is_string() || value.is_null() || value.is_array(),
            "{cell}"
        );
    }
    lab.stop().await;
}

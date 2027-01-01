//! The Search lab's aggregation route against an in-process rations server, on the sample
//! documents.

use std::collections::BTreeMap;

use crate::lab_support::sample::document;
use crate::lab_support::Lab;
use axum::http::StatusCode;
use rations_server::pb;
use serde_json::{json, Value};

/// The seed and count of the sample documents these tests write.
const SEED: u64 = 1;
const COUNT: u64 = 200;

/// A lab with the sample index `docs` and the 200 sample documents.
async fn sample_lab() -> Lab {
    Lab::with_documents(COUNT).await
}

/// Calls the route with a body of `docs`, `*` and these steps; `extra` holds other names.
async fn run(lab: &Lab, steps: Value, extra: Value) -> (StatusCode, Value) {
    let mut body = json!({"index": "docs", "query": "*", "steps": steps});
    if let Value::Object(extra) = extra {
        for (name, value) in extra {
            body[name] = value;
        }
    }
    lab.call("POST", "/api/lab/aggregate", Some(body)).await
}

async fn run_ok(lab: &Lab, steps: Value, extra: Value) -> Value {
    let (status, out) = run(lab, steps, extra).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    out
}

/// The value of the cell `name` of a row of the answer.
fn cell<'a>(row: &'a Value, name: &str) -> &'a Value {
    row.as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == name)
        .map(|c| &c["value"])
        .unwrap_or_else(|| panic!("no {name} in {row}"))
}

fn text(row: &Value, name: &str) -> String {
    cell(row, name).as_str().unwrap().to_owned()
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

fn rows(out: &Value) -> &Vec<Value> {
    out["rows"].as_array().unwrap()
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

/// How many documents have each value of `tags` (the whole text, as grouped), and the sum of
/// their prices.
fn per_tag() -> BTreeMap<String, (u64, f64)> {
    let mut map: BTreeMap<String, (u64, f64)> = BTreeMap::new();
    for n in 0..COUNT {
        let price: f64 = field(n, "price").parse().unwrap();
        let entry = map.entry(field(n, "tags")).or_default();
        entry.0 += 1;
        entry.1 += price;
    }
    map
}

#[tokio::test]
async fn every_step_kind_shapes_the_rows() {
    let lab = sample_lab().await;

    // load with an alias, then sorted ascending and limited: the cheapest documents.
    let out = run_ok(
        &lab,
        json!([
            {"load": {"fields": [{"name": "price", "alias": "cost"}, {"name": "title"}]}},
            {"sort_by": {"keys": [{"field": "cost", "order": "asc"}]}},
            {"limit": {"offset": 0, "count": 3}},
        ]),
        json!({}),
    )
    .await;
    let mut prices: Vec<f64> = (0..COUNT)
        .map(|n| field(n, "price").parse().unwrap())
        .collect();
    prices.sort_by(f64::total_cmp);
    assert_eq!(rows(&out).len(), 3, "{out}");
    for (i, row) in rows(&out).iter().enumerate() {
        assert_eq!(number(row, "cost"), prices[i], "{out}");
        assert!(!text(row, "title").is_empty());
    }
    assert_eq!(out["total"], COUNT, "{out}");
    assert_eq!(out["truncated"], false);
    assert!(out["elapsed_ms"].is_u64());

    // load *, with the title of document 0 coming back whole.
    let out = run_ok(
        &lab,
        json!([
            {"load": {"all": true}},
            {"sort_by": {"keys": [{"field": "price", "order": "DESC"}], "max": 2}},
        ]),
        json!({}),
    )
    .await;
    assert_eq!(rows(&out).len(), 2);
    let top = prices[prices.len() - 1];
    assert_eq!(number(&rows(&out)[0], "price"), top);
    assert!(names(&rows(&out)[0]).contains(&"description".to_owned()));

    // apply and filter: the price doubled, only above 400 (a few documents).
    let out = run_ok(
        &lab,
        json!([
            {"load": {"fields": [{"name": "price"}]}},
            {"apply": {"expression": "@price * 2", "alias": "double"}},
            {"filter": "@double > 400"},
            {"sort_by": {"keys": [{"field": "double", "order": "desc"}]}},
            {"limit": {"count": 1000}},
        ]),
        json!({}),
    )
    .await;
    let wanted: Vec<f64> = prices
        .iter()
        .rev()
        .map(|p| p * 2.0)
        .filter(|d| *d > 400.0)
        .collect();
    assert!(!wanted.is_empty(), "the sample has expensive documents");
    assert_eq!(rows(&out).len(), wanted.len(), "{out}");
    for (row, want) in rows(&out).iter().zip(&wanted) {
        assert!((number(row, "double") - want).abs() < 1e-6, "{out}");
        assert_eq!(names(row), ["price", "double"], "the order the server sent");
    }

    // group_by with reducers: a count and an average per value of tags, the biggest groups first.
    let out = run_ok(
        &lab,
        json!([
            {"group_by": {"fields": ["tags"], "reducers": [
                {"function": "COUNT", "alias": "n"},
                {"function": "AVG", "args": ["@price"], "alias": "avg_price"},
                {"function": "TOLIST", "args": ["@rating"], "alias": "ratings"},
            ]}},
            {"sort_by": {"keys": [{"field": "n", "order": "desc"}, {"field": "tags"}]}},
            {"limit": {"count": 3}},
        ]),
        json!({}),
    )
    .await;
    let expected = per_tag();
    assert_eq!(
        out["total"],
        expected.len(),
        "one group per value of tags: {out}"
    );
    assert_eq!(rows(&out).len(), 3);
    let mut by_count: Vec<(&String, &(u64, f64))> = expected.iter().collect();
    by_count.sort_by(|a, b| b.1 .0.cmp(&a.1 .0).then(a.0.cmp(b.0)));
    for (row, (tag, (count, sum))) in rows(&out).iter().zip(by_count) {
        assert_eq!(&text(row, "tags"), tag, "{out}");
        assert_eq!(number(row, "n"), *count as f64, "{out}");
        let avg = number(row, "avg_price");
        assert!((avg - sum / *count as f64).abs() < 1e-6, "{out}");
        // A list value is a list of strings: TOLIST gives each distinct rating once.
        let mut want: Vec<f64> = (0..COUNT)
            .filter(|&n| &field(n, "tags") == tag)
            .map(|n| field(n, "rating").parse().unwrap())
            .collect();
        want.sort_by(f64::total_cmp);
        want.dedup();
        let mut got: Vec<f64> = cell(row, "ratings")
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r.as_str().unwrap().parse().unwrap())
            .collect();
        got.sort_by(f64::total_cmp);
        assert_eq!(got, want, "{out}");
    }

    // limit with an offset skips rows.
    let first = run_ok(
        &lab,
        json!([
            {"load": {"fields": [{"name": "price"}]}},
            {"sort_by": {"keys": [{"field": "price"}]}},
            {"limit": {"offset": 2, "count": 2}},
        ]),
        json!({}),
    )
    .await;
    assert_eq!(number(&rows(&first)[0], "price"), prices[2]);
    assert_eq!(number(&rows(&first)[1], "price"), prices[3]);

    // add_scores starts a row with the score; a query narrows the documents; no steps is a
    // plain query.
    let out = run_ok(
        &lab,
        json!([{"limit": {"count": 1}}]),
        json!({"query": "escaping", "add_scores": true}),
    )
    .await;
    assert_eq!(out["total"], 1, "{out}");
    assert_eq!(names(&rows(&out)[0])[0], "__score", "{out}");
    let out = run_ok(&lab, json!([]), json!({"query": "escaping"})).await;
    assert_eq!(out["total"], 1, "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn trace_returns_the_rows_after_each_step() {
    let lab = sample_lab().await;
    let steps = json!([
        {"load": {"fields": [{"name": "price"}, {"name": "tags"}]}},
        {"filter": "@price > 100"},
        {"group_by": {"fields": ["tags"], "reducers": [{"function": "COUNT", "alias": "n"}]}},
        {"sort_by": {"keys": [{"field": "n", "order": "desc"}, {"field": "tags"}]}},
        {"limit": {"count": 4}},
    ]);
    let traced = run_ok(
        &lab,
        steps.clone(),
        json!({"trace": true, "row_limit": 1000}),
    )
    .await;
    let stages = traced["stages"].as_array().unwrap();
    assert_eq!(stages.len(), 5, "{traced}");
    assert!(traced["elapsed_ms"].is_u64());
    assert!(traced.get("rows").is_none());
    let all = steps.as_array().unwrap();
    for (i, stage) in stages.iter().enumerate() {
        assert_eq!(stage["step"], i + 1);
        // Stage k equals running the first k steps alone.
        let prefix = run_ok(
            &lab,
            Value::Array(all[..=i].to_vec()),
            json!({"row_limit": 1000}),
        )
        .await;
        assert_eq!(stage["total"], prefix["total"], "step {}", i + 1);
        assert_eq!(stage["rows"], prefix["rows"], "step {}", i + 1);
        assert_eq!(stage["truncated"], prefix["truncated"], "step {}", i + 1);
    }
    // The steps change the rows: all documents are loaded, then fewer, then groups, then four.
    let above_100 = (0..COUNT)
        .filter(|&n| field(n, "price").parse::<f64>().unwrap() > 100.0)
        .count();
    assert!(above_100 > 4 && above_100 < COUNT as usize);
    let lens: Vec<usize> = stages.iter().map(|s| rows(s).len()).collect();
    assert_eq!(lens[0], COUNT as usize, "{traced}");
    assert_eq!(lens[1], above_100, "{traced}");
    assert_eq!(stages[4]["rows"].as_array().unwrap().len(), 4);
    // The last stage equals the answer without trace.
    let plain = run_ok(&lab, steps, json!({"row_limit": 1000})).await;
    let last = stages.last().unwrap();
    assert_eq!(last["rows"], plain["rows"]);
    assert_eq!(last["total"], plain["total"]);
    assert_eq!(last["truncated"], plain["truncated"]);

    // Rows are cut in every stage; a traced body without steps has no stages.
    let cut = run_ok(
        &lab,
        json!([{"load": {"fields": [{"name": "price"}]}}, {"limit": {"count": 50}}]),
        json!({"trace": true, "row_limit": 10}),
    )
    .await;
    assert_eq!(cut["stages"][0]["rows"].as_array().unwrap().len(), 10);
    assert_eq!(cut["stages"][0]["truncated"], true);
    assert_eq!(cut["stages"][1]["rows"].as_array().unwrap().len(), 10);
    assert_eq!(cut["stages"][1]["truncated"], true);
    let none = run_ok(&lab, json!([]), json!({"trace": true})).await;
    assert_eq!(none["stages"], json!([]));
    lab.stop().await;
}

#[tokio::test]
async fn limits_and_bad_steps_are_400() {
    let lab = sample_lab().await;
    let load = json!([{"load": {"fields": [{"name": "price"}]}}]);

    // row_limit cuts the rows and says so; the total is the engine's.
    let out = run_ok(&lab, load.clone(), json!({"row_limit": 7})).await;
    assert_eq!(rows(&out).len(), 7);
    assert_eq!(out["truncated"], true);
    assert!(out["total"].is_u64());
    // The default is 100 rows.
    let out = run_ok(&lab, load.clone(), json!({})).await;
    assert_eq!((rows(&out).len(), &out["truncated"]), (100, &json!(true)));
    // A limit as large as the result does not truncate; 0 returns no rows.
    let out = run_ok(&lab, load.clone(), json!({"row_limit": 1000})).await;
    assert_eq!(
        (rows(&out).len() as u64, &out["truncated"]),
        (COUNT, &json!(false))
    );
    let out = run_ok(&lab, load.clone(), json!({"row_limit": 0})).await;
    assert_eq!((rows(&out).len(), &out["truncated"]), (0, &json!(true)));

    let bad = |text: &'static str| {
        move |out: &Value| {
            let error = out["error"].as_str().unwrap_or_default();
            assert!(
                error.starts_with("InvalidArgument: ") && error.contains(text),
                "{out}"
            );
        }
    };
    let (status, out) = run(&lab, load.clone(), json!({"row_limit": 1001})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    bad("at most 1000")(&out);

    let filters = |n: usize| Value::Array(vec![json!({"filter": "1"}); n]);
    let (status, out) = run(&lab, filters(12), json!({})).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    for trace in [false, true] {
        let (status, out) = run(&lab, filters(13), json!({"trace": trace})).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
        bad("at most 12 steps")(&out);
    }

    let (status, out) = run(&lab, json!([{}]), json!({})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    bad("step 1 must have exactly one")(&out);
    let (status, out) = run(
        &lab,
        json!([{"filter": "1"}, {"filter": "1", "limit": {"count": 1}}]),
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    bad("step 2 must have exactly one")(&out);
    let (status, out) = run(&lab, json!([{"limit": {"offset": 1}}]), json!({})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    bad("limit needs a count")(&out);
    let (status, out) = run(
        &lab,
        json!([{"sort_by": {"keys": [{"field": "price", "order": "up"}]}}]),
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    bad("\"up\"")(&out);

    // Names the page has no control for, a text as the time limit, an unknown name in a step, a step that is not an
    // object, and bodies of the wrong shape are all 400.
    for body in [
        json!({"index": "docs", "query": "*", "param": {}}),
        json!({"index": "docs", "query": "*", "scorer": "BM25STD"}),
        json!({"index": "docs", "query": "*", "language": "english"}),
        json!({"index": "docs", "query": "*", "timeout_ms": "5"}),
        json!({"index": "docs", "query": "*", "steps": [{"filter": "1", "extra": 1}]}),
        json!({"index": "docs", "query": "*", "steps": [{"limit": {"count": 1, "x": 1}}]}),
        json!({"index": "docs", "query": "*", "steps": [["filter", "1"]]}),
        json!({"index": "docs", "query": "*", "steps": [{"limit": [0, 1]}]}),
        json!({"index": "docs", "query": "*", "steps": "filter"}),
        json!({"index": "docs", "steps": []}),
        json!({"query": "*"}),
        json!({"index": "", "query": "*"}),
        json!(["docs", "*"]),
    ] {
        let (status, out) = lab
            .call("POST", "/api/lab/aggregate", Some(body.clone()))
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {out}");
        assert!(out["error"].is_string(), "{body}: {out}");
    }
    let (status, out) = lab.call("POST", "/api/lab/aggregate", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn engine_errors_pass_through() {
    let lab = sample_lab().await;
    // A bad apply expression: the server's text and status.
    let apply = |expression: &str| json!([{"apply": {"expression": expression, "alias": "x"}}]);
    let (status, out) = run(&lab, apply("@price +* (("), json!({})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    let step = pb::AggregateStep {
        kind: Some(pb::aggregate_step::Kind::Apply(pb::AggregateApply {
            expression: "@price +* ((".to_owned(),
            alias: "x".to_owned(),
        })),
    };
    let err = lab
        .client()
        .await
        .aggregate(pb::AggregateRequest {
            index: "docs".to_owned(),
            query: "*".to_owned(),
            steps: vec![step],
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        out["error"],
        format!("InvalidArgument: {}", err.message()),
        "the server's own text"
    );

    // An unknown index is the server's NotFound, with trace too.
    for trace in [false, true] {
        let (status, out) = lab
            .call(
                "POST",
                "/api/lab/aggregate",
                Some(json!({"index": "nope", "query": "*", "trace": trace,
                    "steps": [{"filter": "1"}]})),
            )
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
        assert!(
            out["error"].as_str().unwrap().starts_with("NotFound: "),
            "{out}"
        );
    }

    // Under trace the error of a later step is the answer, however good the first steps were.
    let (status, out) = run(
        &lab,
        json!([{"filter": "1"}, {"apply": {"expression": "@price +* ((", "alias": "x"}}]),
        json!({"trace": true}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    assert!(out["error"]
        .as_str()
        .unwrap()
        .starts_with("InvalidArgument: "));
    lab.stop().await;
}

#[tokio::test]
async fn params_dialect_and_verbatim_reach_the_engine() {
    let lab = sample_lab().await;
    // The number of documents an aggregation and a cursor count for a query; both must agree.
    let count = |query: &'static str, extra: Value| {
        let lab = &lab;
        async move {
            let steps = json!([{"group_by": {"fields": [],
                "reducers": [{"function": "COUNT", "args": [], "alias": "n"}]}}]);
            let mut body = extra;
            body["query"] = json!(query);
            let whole = run_ok(lab, steps.clone(), body.clone()).await;
            body["index"] = json!("docs");
            body["steps"] = steps;
            let (status, cursor) = lab.call("POST", "/api/lab/cursors", Some(body)).await;
            assert_eq!(status, StatusCode::OK, "{cursor}");
            assert_eq!(cursor["rows"], whole["rows"], "{query}");
            whole["rows"].get(0).map_or(0.0, |row| number(row, "n"))
        }
    };
    let tagged = count("@tags:{guide}", json!({})).await;
    assert!(tagged > 0.0);
    let params = json!({"dialect": 2, "params": {"tag": "guide"}});
    assert_eq!(count("@tags:{$tag}", params).await, tagged);

    let query = "@title:search|zzzz index";
    let one = count(query, json!({"dialect": 1})).await;
    assert_eq!(count(query, json!({})).await, one);
    assert_ne!(count(query, json!({"dialect": 2})).await, one);

    let typed = count("indexing", json!({"verbatim": true})).await;
    assert!(typed > 0.0 && typed < count("indexing", json!({})).await);

    let titles = count("search", json!({"in_fields": ["title"]})).await;
    assert_eq!(titles, count("@title:search", json!({})).await);
    assert!(titles < count("search", json!({})).await);

    // The server refuses what it cannot read, and both routes give its text.
    for route in ["/api/lab/aggregate", "/api/lab/cursors"] {
        let body = json!({"index": "docs", "query": "*", "dialect": 9});
        let (status, out) = lab.call("POST", route, Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
        assert!(out["error"].as_str().unwrap().contains("dialect"), "{out}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn warnings_are_passed_on() {
    let lab = sample_lab().await;
    let why = "Could not find the value for a parameter name, consider using exists() \
               if applicable for nosuch";
    let steps = json!([{"load": {"fields": [{"name": "nosuch"}]}}, {"filter": "@nosuch > 1"}]);
    let (status, out) = run(&lab, steps.clone(), json!({})).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out["warnings"], json!([why]), "{out}");
    let body = json!({"index": "docs", "query": "*", "steps": steps, "count": 5});
    let (status, out) = lab.call("POST", "/api/lab/cursors", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out["warnings"], json!([why]), "{out}");
    lab.stop().await;
}

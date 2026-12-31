//! The playground's aggregate and cursor routes pass on the warnings of the server.
//!
//! `cargo test -p rations-playground --all-features --test playground lab_warnings::`.

use crate::lab_support::Lab;
use axum::http::StatusCode;
use serde_json::{json, Value};

const WARNING: &str = "Could not find the value for a parameter name, consider using exists() if applicable for stock";

/// A lab with the index `gaps`: six documents by price, the fourth without a stock.
async fn gaps() -> Lab {
    let lab = Lab::start().await;
    let field = |name: &str| json!({"name": name, "type": "numeric", "sortable": true});
    lab.create_index(json!({
        "name": "gaps", "prefixes": ["gaps:"], "fields": [field("price"), field("stock")]
    }))
    .await;
    for i in 0..6 {
        let price = i.to_string();
        let mut fields = vec![("price", price.as_str())];
        if i != 3 {
            fields.push(("stock", "10"));
        }
        lab.hset(&format!("gaps:{i}"), &fields).await;
    }
    lab
}

fn sort() -> Value {
    json!({"sort_by": {"keys": [{"field": "price"}]}})
}

/// The answer of a call that has to succeed.
async fn post(lab: &Lab, route: &str, body: Value) -> Value {
    let (status, out) = lab.call("POST", route, Some(body.clone())).await;
    assert_eq!(status, StatusCode::OK, "{body}: {out}");
    out
}

async fn aggregate(lab: &Lab, query: &str, steps: Value, trace: bool) -> Value {
    let body = json!({"index": "gaps", "query": query, "steps": steps, "trace": trace});
    post(lab, "/api/lab/aggregate", body).await
}

#[tokio::test]
async fn the_aggregate_route_passes_warnings_on() {
    let lab = gaps().await;
    let reads = json!([sort(), {"filter": "@stock > 1"}]);
    let guarded = json!([sort(), {"filter": "exists(@stock) && @stock > 1"}]);
    for trace in [false, true] {
        let out = aggregate(&lab, "*", reads.clone(), trace).await;
        assert_eq!(out["warnings"], json!([WARNING]), "{out}");
        let rows = if trace {
            &out["stages"][1]["rows"]
        } else {
            &out["rows"]
        };
        assert_eq!(rows.as_array().unwrap().len(), 3, "{out}");
        // No row left.
        let out = aggregate(&lab, "@price:[3 3]", reads.clone(), trace).await;
        assert_eq!(out["warnings"], json!([WARNING]), "{out}");
        let rows = if trace {
            &out["stages"][1]["rows"]
        } else {
            &out["rows"]
        };
        assert_eq!(rows, &json!([]), "{out}");
        let out = aggregate(&lab, "*", guarded.clone(), trace).await;
        assert_eq!(out["warnings"], json!([]), "{out}");
    }
    // The traced run of a call by key prefix answers its last step from another call.
    let body = json!({"key_prefix": "gaps:", "query": "*", "steps": reads, "trace": true});
    let out = post(&lab, "/api/lab/aggregate", body).await;
    assert_eq!(out["warnings"], json!([WARNING]), "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn a_warning_of_a_shorter_run_only_is_left_out() {
    let lab = Lab::start().await;
    let names = ["f0", "f1", "f2", "f3", "f4", "f5"];
    let fields: Vec<Value> = names
        .iter()
        .map(|name| json!({"name": name, "type": "numeric", "sortable": true}))
        .collect();
    lab.create_index(json!({"name": "gaps", "prefixes": ["gaps:"], "fields": fields}))
        .await;
    // Document `i` lacks the field `f<i>`, so there is one to read for a gap at any place.
    for i in 0..names.len() {
        let others = names.iter().filter(|name| **name != names[i]);
        let pairs: Vec<(&str, &str)> = others.map(|name| (*name, "10")).collect();
        lab.hset(&format!("gaps:{i}"), &pairs).await;
    }
    // The fourth document in the order the server reads them, and the field it lacks.
    let load = json!({"load": {"fields": [{"name": "__key"}]}});
    let out = aggregate(&lab, "*", json!([load]), false).await;
    let key = out["rows"][3][0]["value"].as_str().unwrap().to_owned();
    let reads = json!({"filter": format!("@f{} > 1", key.strip_prefix("gaps:").unwrap())});
    // The page is full before that document; the shorter run without the page meets it.
    let steps = json!([load, reads, {"limit": {"count": 3}}]);
    let out = aggregate(&lab, "*", steps, true).await;
    assert_eq!(out["stages"][1]["rows"].as_array().unwrap().len(), 3);
    assert_eq!(out["stages"][2]["rows"].as_array().unwrap().len(), 3);
    assert_eq!(out["warnings"], json!([]), "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn the_cursor_routes_pass_warnings_on() {
    let lab = gaps().await;
    let open = |query: &str, count: u64, filter: &str| {
        json!({
            "index": "gaps", "query": query, "count": count, "steps": [sort(), {"filter": filter}]
        })
    };
    // Three rows fill the first batch; the last is empty and has the warning.
    let first = post(&lab, "/api/lab/cursors", open("*", 3, "@stock > 1")).await;
    assert_eq!(first["rows"].as_array().unwrap().len(), 3);
    assert_eq!(first["warnings"], json!([]), "{first}");
    let read = json!({"index": "gaps", "id": first["id"]});
    let last = post(&lab, "/api/lab/cursors/read", read).await;
    assert_eq!((&last["id"], &last["rows"]), (&json!("0"), &json!([])));
    assert_eq!(last["warnings"], json!([WARNING]), "{last}");
    // The first batch is the last, without a row.
    let only = post(
        &lab,
        "/api/lab/cursors",
        open("@price:[3 3]", 3, "@stock > 1"),
    )
    .await;
    assert_eq!((&only["id"], &only["rows"]), (&json!("0"), &json!([])));
    assert_eq!(only["warnings"], json!([WARNING]), "{only}");
    let guarded = post(&lab, "/api/lab/cursors", open("*", 9, "exists(@stock)")).await;
    assert_eq!(guarded["id"], "0");
    assert_eq!(guarded["warnings"], json!([]), "{guarded}");
    lab.stop().await;
}

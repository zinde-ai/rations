//! The ready schemas against an in-process rations server.

use std::collections::BTreeSet;

use crate::lab_support::Lab;
use axum::http::StatusCode;
use rations_server::pb;
use serde_json::{json, Value};

/// Calls a route that must answer `status`.
async fn call(lab: &Lab, status: StatusCode, method: &str, uri: &str, body: Value) -> Value {
    let body = (!body.is_null()).then_some(body);
    let (got, out) = lab.call(method, uri, body).await;
    assert_eq!(got, status, "{method} {uri}: {out}");
    out
}

async fn examples(lab: &Lab) -> Vec<Value> {
    let uri = "/api/datasets/examples";
    let list = call(lab, StatusCode::OK, "GET", uri, Value::Null).await;
    list["examples"].as_array().unwrap().clone()
}

/// The names of the fields of every hash under `prefix`, one set for each hash.
async fn shapes(lab: &Lab, prefix: &str) -> Vec<BTreeSet<String>> {
    let mut client = lab.client().await;
    let pattern = format!("{prefix}*");
    let keys = client.list_keys(pb::ListKeysRequest { pattern }).await;
    let mut out = Vec::new();
    for key in keys.unwrap().into_inner().keys {
        let row = client.hash_get_all(pb::HashKeyRequest { key }).await;
        let fields = row.unwrap().into_inner().fields.into_iter();
        out.push(fields.map(|field| field.name).collect());
    }
    out
}

#[tokio::test]
async fn generated_rows_fill_every_ready_schema() {
    let lab = Lab::start().await;
    let queries = [
        ("articles", "search"),
        ("logs", "payment"),
        ("people", "engineer"),
    ];
    let examples = examples(&lab).await;
    assert_eq!(examples.len(), queries.len());
    for (example, (id, query)) in examples.iter().zip(queries) {
        assert_eq!(example["id"], id);
        assert!(!example["title"].as_str().unwrap().is_empty());
        assert_eq!(example["prefix"], format!("{id}:"));
        let index = example["index"].clone();
        assert_eq!(index["name"], id);
        assert_eq!(index["prefixes"], json!([format!("{id}:")]));
        let fields = index["fields"].as_array().unwrap().iter();
        let fields: BTreeSet<String> = fields
            .map(|field| field["name"].as_str().unwrap().to_owned())
            .collect();
        call(&lab, StatusCode::CREATED, "POST", "/api/lab/indexes", index).await;
        let body = json!({"index": id, "count": 300});
        let uri = "/api/datasets/generate/load";
        let job = call(&lab, StatusCode::OK, "POST", uri, body).await;
        assert_eq!(job["state"], "done", "{job}");
        assert_eq!((&job["done"], &job["rejected"]), (&json!(300), &json!(0)));
        // All of them are there together, and each index holds only its own rows.
        let uri = format!("/api/lab/indexes/{id}");
        let index = call(&lab, StatusCode::OK, "GET", &uri, Value::Null).await;
        assert_eq!(index["num_docs"], 300, "{id}");
        let shapes = shapes(&lab, &format!("{id}:")).await;
        assert_eq!(shapes.len(), 300, "{id}");
        assert!(shapes.iter().all(|shape| *shape == fields), "{id}");
        let body = json!({"index": id, "query": query});
        let found = call(&lab, StatusCode::OK, "POST", "/api/lab/search", body).await;
        let total = found["total"].as_u64().unwrap();
        assert!((1..300).contains(&total), "{id}: {query} finds {total}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn the_example_documents_are_gone() {
    let lab = Lab::start().await;
    let ids: Vec<Value> = examples(&lab)
        .await
        .into_iter()
        .map(|mut example| example["id"].take())
        .collect();
    assert_eq!(ids, ["articles", "logs", "people"]);
    for id in ["products", "articles", "logs", "people"] {
        let uri = format!("/api/datasets/examples/{id}/seed");
        call(&lab, StatusCode::NOT_FOUND, "POST", &uri, json!({})).await;
    }
    for method in ["GET", "POST"] {
        let body = (method == "POST").then(|| json!({}));
        let (status, _) = lab.call(method, "/api/lab/sample", body).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method}");
    }
    assert!(shapes(&lab, "").await.is_empty());
    lab.stop().await;
}

//! The Search lab's aggregation cursor routes against an in-process rations server, on the
//! sample documents.

use crate::lab_support::Lab;
use axum::http::StatusCode;
use serde_json::{json, Value};

/// A lab with the sample index `docs` and `count` sample documents.
async fn sample_lab(count: u64) -> Lab {
    Lab::with_documents(count).await
}

/// A body that lists every document by its title.
fn open_body(count: u64) -> Value {
    json!({
        "index": "docs", "query": "*", "count": count,
        "steps": [
            {"load": {"fields": [{"name": "title"}]}},
            {"sort_by": {"keys": [{"field": "title"}], "max": 100}}
        ]
    })
}

async fn open(lab: &Lab, body: Value) -> (StatusCode, Value) {
    lab.call("POST", "/api/lab/cursors", Some(body)).await
}

async fn read(lab: &Lab, id: &str, count: Option<u64>) -> (StatusCode, Value) {
    let mut body = json!({"index": "docs", "id": id});
    if let Some(count) = count {
        body["count"] = json!(count);
    }
    lab.call("POST", "/api/lab/cursors/read", Some(body)).await
}

fn titles(out: &Value) -> Vec<String> {
    out["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            let cell = row
                .as_array()
                .unwrap()
                .iter()
                .find(|c| c["name"] == "title")
                .unwrap();
            cell["value"].as_str().unwrap().to_owned()
        })
        .collect()
}

#[tokio::test]
async fn batches_follow_count_and_the_last_ends_the_cursor() {
    let lab = sample_lab(12).await;
    let (status, first) = open(&lab, open_body(5)).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["rows"].as_array().unwrap().len(), 5);
    assert_eq!(first["total"], 12);
    assert_eq!(first["truncated"], false);
    assert!(first["elapsed_ms"].is_u64());
    let id = first["id"].as_str().expect("the id is a string").to_owned();
    assert_ne!(id, "0");

    let (status, second) = read(&lab, &id, None).await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(second["rows"].as_array().unwrap().len(), 5);
    assert_eq!(second["id"], id);
    assert_eq!(second["total"], 0);

    let (status, third) = read(&lab, &id, None).await;
    assert_eq!(status, StatusCode::OK, "{third}");
    assert_eq!(third["rows"].as_array().unwrap().len(), 2);
    assert_eq!(third["id"], "0");

    // The batches are the sorted rows in order, none repeated or lost.
    let mut all = titles(&first);
    all.extend(titles(&second));
    all.extend(titles(&third));
    assert_eq!(all.len(), 12);
    let mut sorted = all.clone();
    sorted.sort();
    assert_eq!(all, sorted);

    let (status, gone) = read(&lab, &id, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{gone}");
    assert!(gone["error"].as_str().unwrap().starts_with("NotFound: "));
    lab.stop().await;
}

#[tokio::test]
async fn read_count_overrides_the_cursors_size_and_a_short_cursor_ends_at_once() {
    let lab = sample_lab(12).await;
    let (_, first) = open(&lab, open_body(5)).await;
    let id = first["id"].as_str().unwrap().to_owned();
    let (status, next) = read(&lab, &id, Some(3)).await;
    assert_eq!(status, StatusCode::OK, "{next}");
    assert_eq!(next["rows"].as_array().unwrap().len(), 3);
    assert_eq!(next["id"], id);

    // Fewer rows than a batch: the first answer is the last.
    let (status, all) = open(&lab, open_body(100)).await;
    assert_eq!(status, StatusCode::OK, "{all}");
    assert_eq!(all["rows"].as_array().unwrap().len(), 12);
    assert_eq!(all["id"], "0");

    // No count: the lab's own batch size.
    let mut body = open_body(5);
    body.as_object_mut().unwrap().remove("count");
    let (status, default) = open(&lab, body).await;
    assert_eq!(status, StatusCode::OK, "{default}");
    assert_eq!(default["rows"].as_array().unwrap().len(), 12);
    lab.stop().await;
}

#[tokio::test]
async fn delete_frees_the_cursor() {
    let lab = sample_lab(12).await;
    let (_, first) = open(&lab, open_body(5)).await;
    let id = first["id"].as_str().unwrap().to_owned();
    let uri = format!("/api/lab/cursors/docs/{id}");

    let (status, out) = lab.call("DELETE", &uri, None).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out, json!({}));

    let (status, out) = read(&lab, &id, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    let (status, out) = lab.call("DELETE", &uri, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    assert!(out["error"].as_str().unwrap().starts_with("NotFound: "));
    lab.stop().await;
}

#[tokio::test]
async fn large_ids_stay_exact() {
    // The server's own ids stay below 2^53 (see the unit tests of `lab::cursor` for the printing
    // and parsing of larger ones), so an id above it is one no cursor has: the call reaches the
    // server, which says NotFound, instead of the playground rounding the id or refusing it.
    let lab = sample_lab(12).await;
    for id in ["9007199254740993", "9223372036854775807"] {
        let (status, out) = read(&lab, id, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{id}: {out}");
        let (status, out) = lab
            .call("DELETE", &format!("/api/lab/cursors/docs/{id}"), None)
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{id}: {out}");
    }
    // An id the server gave is a string that is exactly the number, and a number in the body is
    // not an id.
    let (_, first) = open(&lab, open_body(5)).await;
    let id = first["id"].as_str().unwrap();
    assert!(id.parse::<i64>().unwrap() > 0 && id.chars().all(|c| c.is_ascii_digit()));
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/cursors/read",
            Some(json!({"index": "docs", "id": id.parse::<i64>().unwrap()})),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn malformed_ids_are_400() {
    let lab = sample_lab(12).await;
    for id in ["", "abc", "-1", "+1", "1.5", " 1", "9223372036854775808"] {
        let (status, out) = read(&lab, id, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{id:?}: {out}");
        assert!(out["error"]
            .as_str()
            .unwrap()
            .starts_with("InvalidArgument: "));
    }
    for id in ["abc", "-1", "1.5", "9223372036854775808"] {
        let (status, out) = lab
            .call("DELETE", &format!("/api/lab/cursors/docs/{id}"), None)
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{id}: {out}");
    }
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/cursors/read",
            Some(json!({"index": "docs"})),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn bodies_the_lab_finds_wrong_are_400() {
    let lab = sample_lab(12).await;
    for (name, body) in [
        ("no index", json!({"query": "*"})),
        ("no query", json!({"index": "docs"})),
        (
            "big count",
            json!({"index": "docs", "query": "*", "count": 1001}),
        ),
        (
            "trace",
            json!({"index": "docs", "query": "*", "trace": true}),
        ),
        (
            "row_limit",
            json!({"index": "docs", "query": "*", "row_limit": 5}),
        ),
        ("array", json!([])),
        (
            "bad step",
            json!({"index": "docs", "query": "*", "steps": [{}]}),
        ),
    ] {
        let (status, out) = open(&lab, body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{name}: {out}");
        assert!(out["error"].is_string(), "{name}: {out}");
    }
    for body in [
        json!({"id": "1"}),
        json!({"index": "docs", "id": "1", "count": 1001}),
        json!({"index": "docs", "id": "1", "x": 1}),
        json!([]),
    ] {
        let (status, out) = lab
            .call("POST", "/api/lab/cursors/read", Some(body.clone()))
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {out}");
    }
    // An empty body, too.
    let (status, out) = lab.call("POST", "/api/lab/cursors", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn the_servers_errors_pass_through() {
    let lab = sample_lab(12).await;
    let (status, out) = open(&lab, json!({"index": "nope", "query": "*", "steps": []})).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    let (status, out) = open(
        &lab,
        json!({"index": "docs", "query": "*", "steps": [{"filter": "@@@"}]}),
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
async fn a_cursor_of_a_dropped_index_is_gone() {
    let lab = sample_lab(12).await;
    let (_, first) = open(&lab, open_body(5)).await;
    let id = first["id"].as_str().unwrap().to_owned();
    let (status, out) = lab.call("DELETE", "/api/lab/indexes/docs", None).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    let (status, out) = read(&lab, &id, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    lab.stop().await;
}

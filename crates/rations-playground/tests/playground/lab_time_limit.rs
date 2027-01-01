//! The `timeout_ms` of the Search and the Aggregate page: it reaches the server, and its error comes
//! back.
//!
//! `main.rs` needs the line `mod lab_time_limit;`, as for every file here.

use std::time::Duration;

use crate::lab_support::Lab;
use axum::http::StatusCode;
use serde_json::{json, Value};

const ROUTES: [&str; 2] = ["/api/lab/search", "/api/lab/aggregate"];

fn body(extra: Value) -> Option<Value> {
    let mut body = json!({"index": "docs", "query": "*"});
    for (name, value) in extra.as_object().unwrap() {
        body[name] = value.clone();
    }
    Some(body)
}

/// A query waits behind a held thread, so that only a limit that reaches the server ends it.
#[test]
fn a_time_limit_reaches_the_server() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let lab = Lab::with_documents(20).await;
        for route in ROUTES {
            let (status, whole) = lab.call("POST", route, body(json!({}))).await;
            assert_eq!(status, StatusCode::OK, "{route}: {whole}");
            let generous = body(json!({"timeout_ms": 60_000}));
            let (status, out) = lab.call("POST", route, generous).await;
            assert_eq!(status, StatusCode::OK, "{route}: {out}");
            assert_eq!(out["total"], whole["total"], "{route}: {out}");

            let (release, released) = std::sync::mpsc::channel::<()>();
            let (holds, held) = tokio::sync::oneshot::channel();
            tokio::task::spawn_blocking(move || {
                holds.send(()).unwrap();
                let _ = released.recv_timeout(Duration::from_secs(120));
            });
            held.await.unwrap();
            let limited = lab.call("POST", route, body(json!({"timeout_ms": 200})));
            let (status, out) = tokio::time::timeout(Duration::from_secs(20), limited)
                .await
                .expect("the limit did not reach the server");
            drop(release);
            assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{route}: {out}");
            let error = out["error"].as_str().unwrap();
            assert!(error.contains("timeout_ms"), "{route}: {error}");
        }
        lab.stop().await;
    });
}

/// The server's own check of the value shows that it gets what was typed.
#[tokio::test]
async fn a_time_limit_that_is_no_number_or_too_large_is_refused() {
    let lab = Lab::with_documents(1).await;
    for route in ROUTES {
        for wrong in [json!(u64::MAX), json!(-1), json!("5"), json!(1.5)] {
            let asked = body(json!({ "timeout_ms": wrong }));
            let (status, out) = lab.call("POST", route, asked).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{route}, {wrong}: {out}");
            let error = out["error"].as_str().unwrap();
            assert!(!error.contains("unknown field"), "{route}: {error}");
        }
    }
    // The Cursors page goes on refusing the name.
    let asked = body(json!({"timeout_ms": 5}));
    let (status, out) = lab.call("POST", "/api/lab/cursors", asked).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    lab.stop().await;
}

#[test]
fn both_pages_have_an_input_and_the_option_list_has_it_as_a_control() {
    let here = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let read = |path: &str| std::fs::read_to_string(here.join(path)).unwrap();
    for (page, id) in [
        ("ui/lab-search.js", "lab-search-timeout"),
        ("ui/lab-aggregate.js", "lab-agg-timeout"),
    ] {
        let code = read(page);
        let input = format!("id: \"{id}\"");
        assert!(code.contains(&input), "{page} has no input {id}");
        assert!(code.contains("timeout_ms"), "{page} does not send it");
    }
    let options = read("tests/playground/coverage.rs");
    assert!(!options.contains("NO_TIMEOUT"), "it is still left out");
    for message in ["SearchRequest", "AggregateRequest"] {
        let row = format!("(\"{message}.timeout_ms\", Body(\"timeout_ms\"))");
        assert!(options.contains(&row), "no row {row}");
    }
}

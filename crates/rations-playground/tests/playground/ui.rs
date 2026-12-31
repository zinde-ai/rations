//! The embedded UI files are served with the right content types.

use std::sync::Arc;

use crate::lab_support::Lab;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use rations_playground::{local_app, system_clock, ui, DataService};
use serde_json::json;
use tower::ServiceExt;

async fn get(path: &str) -> (StatusCode, String, Vec<u8>) {
    let response = ui::router(true)
        .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let content_type = response
        .headers()
        .get("content-type")
        .map(|v| v.to_str().unwrap().to_owned())
        .unwrap_or_default();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, content_type, body.to_vec())
}

#[tokio::test]
async fn every_ui_file_is_served_with_its_content_type() {
    for path in ui::paths() {
        let (status, content_type, body) = get(path).await;
        assert_eq!(status, StatusCode::OK, "{path}");
        assert!(!body.is_empty(), "{path}");
        let expected = match path {
            "/" => "text/html",
            p if p.ends_with(".css") => "text/css",
            p if p.ends_with(".js") => "text/javascript",
            other => panic!("unexpected asset {other}"),
        };
        assert!(content_type.starts_with(expected), "{path}: {content_type}");
    }
}

#[tokio::test]
async fn unknown_paths_are_not_found() {
    assert_eq!(get("/nope.js").await.0, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn local_mode_has_no_cluster() {
    let lab = Lab::start().await;
    let app = local_app(Arc::new(
        DataService::new(&lab.addr, system_clock()).unwrap(),
    ));
    let call = |method: &str, path: &str, body: serde_json::Value| {
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let app = app.clone();
        async move {
            let response = app.oneshot(request).await.unwrap();
            let status = response.status();
            let body = response.into_body().collect().await.unwrap().to_bytes();
            (status, String::from_utf8(body.to_vec()).unwrap())
        }
    };

    for path in ["/api/cluster", "/api/events"] {
        assert_eq!(
            call("GET", path, json!(null)).await.0,
            StatusCode::NOT_FOUND
        );
    }
    for action in [
        "delete-pod",
        "isolate-master",
        "delete-master",
        "delete-partition",
        "delete-all",
        "minio-stop",
        "minio-start",
    ] {
        let path = format!("/api/actions/{action}");
        let body = json!({ "pod": "rations-p0-0", "partition": 0 });
        assert_eq!(
            call("POST", &path, body).await.0,
            StatusCode::NOT_FOUND,
            "{path}"
        );
    }

    let (_, mode) = call("GET", "/mode.js", json!(null)).await;
    assert_eq!(mode, "const HAS_CLUSTER = false;\n");
    let (_, _, with_cluster) = get("/mode.js").await;
    assert_eq!(with_cluster, b"const HAS_CLUSTER = true;\n");

    // The data and the lab routes work on the server behind them.
    let index = json!({
        "name": "films",
        "prefixes": ["film:"],
        "fields": [{ "name": "title", "type": "text" }],
    });
    let (status, body) = call("POST", "/api/lab/indexes", index).await;
    assert!(status.is_success(), "{status}: {body}");
    let film = json!({ "fields": { "title": "Heat" } });
    let (status, body) = call("PUT", "/api/lab/documents/film:1", film).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = call("GET", "/api/lab/documents/film:1", json!(null)).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("Heat"), "{body}");
    // A data route answers from the server: a job that does not exist is its own 404, with a reason.
    let (_, body) = call("GET", "/api/data/jobs/999", json!(null)).await;
    assert!(body.contains("error"), "{body}");
    let search = json!({ "index": "films", "query": "heat" });
    let (status, body) = call("POST", "/api/lab/search", search).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.contains("film:1"), "{body}");
    let (status, body) = call("GET", "/api/datasets", json!(null)).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("films"), "{body}");
}

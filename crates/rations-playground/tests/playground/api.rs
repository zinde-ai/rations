//! The playground API against fake Kubernetes and pod access (no cluster needed).

use crate::cluster_support::{fixture, lease, master, replica};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use rations_playground::PortError;
use serde_json::{json, Value};
use tower::ServiceExt;

async fn call(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header("x-playground", "1");
    let body = match body {
        Some(b) => {
            request = request.header("content-type", "application/json");
            Body::from(b.to_string())
        }
        None => Body::empty(),
    };
    let response = app
        .clone()
        .oneshot(request.body(body).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn keys(v: &Value) -> Vec<&str> {
    let mut keys: Vec<&str> = v.as_object().unwrap().keys().map(String::as_str).collect();
    keys.sort_unstable();
    keys
}

fn kinds(events: &Value) -> Vec<String> {
    events["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["kind"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn cluster_json_has_the_documented_field_names() {
    let f = fixture();
    let (status, cluster) = call(&f.app, "GET", "/api/cluster", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        keys(&cluster),
        [
            "at_unix_ms",
            "minio",
            "namespace",
            "partitions",
            "release",
            "shards_per_collection"
        ]
    );
    assert_eq!(cluster["release"], "rations");
    assert_eq!(cluster["shards_per_collection"], 8);
    assert_eq!(
        keys(&cluster["minio"]),
        ["deployment", "desired_replicas", "ready_replicas"]
    );
    let p0 = &cluster["partitions"][0];
    assert_eq!(
        keys(p0),
        [
            "generation",
            "last_change_lsn",
            "last_change_reason",
            "last_change_unix_ms",
            "last_upload_error",
            "lease_holder",
            "lease_renewed_ms_ago",
            "master",
            "master_lsn",
            "memory_limit_bytes",
            "memory_used_bytes",
            "partition",
            "pods",
            "restore_in_ms",
            "restore_note",
            "term",
            "upload_errors",
            "uploaded_lsn",
            "waiting_for_eligible_replica",
            "writes_refused"
        ]
    );
    assert_eq!(p0["master"], "rations-p0-0");
    assert_eq!(p0["term"], 1);
    assert_eq!(p0["generation"], 1);
    assert_eq!(p0["uploaded_lsn"], 40);
    assert_eq!(p0["lease_renewed_ms_ago"], 9_000);
    let pods = p0["pods"].as_array().unwrap();
    assert_eq!(pods.len(), 3);
    assert_eq!(
        keys(&pods[1]),
        [
            "age_secs",
            "applied_lsn",
            "error",
            "generation",
            "lag_entries",
            "lag_ms",
            "name",
            "phase",
            "present",
            "ready",
            "role",
            "terminating"
        ]
    );
    assert_eq!(pods[0]["role"], "master");
    assert_eq!(pods[1]["role"], "replica_in_sync");
    assert_eq!(pods[1]["lag_entries"], 2);
    assert_eq!(pods[1]["lag_ms"], 3);
    assert_eq!(pods[1]["age_secs"], 10);
}

#[tokio::test]
async fn events_json_has_the_documented_field_names() {
    let f = fixture();
    let (_, none) = call(&f.app, "GET", "/api/events", None).await;
    assert_eq!(none, json!({ "events": [] }));
    let (status, _) = call(&f.app, "POST", "/api/actions/minio-stop", None).await;
    assert_eq!(status, StatusCode::OK);
    let (_, events) = call(&f.app, "GET", "/api/events", None).await;
    assert_eq!(keys(&events), ["events"]);
    assert_eq!(
        keys(&events["events"][0]),
        ["at_unix_ms", "detail", "id", "kind", "partition", "pod"]
    );
    let (_, newer) = call(&f.app, "GET", "/api/events?since=1", None).await;
    assert_eq!(newer, json!({ "events": [] }));
}

#[tokio::test]
async fn an_unreachable_pod_is_down_and_does_not_fail_the_response() {
    let f = fixture();
    f.status.0.lock().remove("10.0.0.2");
    f.status.0.lock().insert(
        "10.0.1.1".into(),
        Err(PortError("deadline exceeded".into())),
    );
    f.kube.0.lock().pods.retain(|p| p.name != "rations-p1-2");
    let (status, cluster) = call(&f.app, "GET", "/api/cluster", None).await;
    assert_eq!(status, StatusCode::OK);
    let p0 = &cluster["partitions"][0]["pods"];
    assert_eq!(p0[2]["role"], "down");
    assert_eq!(p0[2]["error"], "connection refused");
    let p1 = &cluster["partitions"][1]["pods"];
    assert_eq!(p1[1]["role"], "down");
    assert_eq!(p1[1]["error"], "deadline exceeded");
    assert_eq!(p1[2]["role"], "down");
    assert_eq!(p1[2]["present"], false);
    assert_eq!(p1[2]["error"], "pod missing");
    assert_eq!(cluster["partitions"][1]["master"], "rations-p1-0");
}

#[tokio::test]
async fn the_poller_records_a_failover_once_each() {
    let f = fixture();
    let look = || call(&f.app, "GET", "/api/cluster", None);
    look().await;
    // The master of partition 0 dies: its pod is gone.
    f.status.0.lock().remove("10.0.0.0");
    f.status
        .0
        .lock()
        .insert("10.0.0.1".into(), Ok(replica(0, 1, 0, 1)));
    look().await;
    look().await;
    // Pod 1 takes over with a new generation and a new term.
    f.status
        .0
        .lock()
        .insert("10.0.0.1".into(), Ok(master(0, 1, 2)));
    f.status
        .0
        .lock()
        .insert("10.0.0.2".into(), Ok(replica(0, 2, 1, 2)));
    f.kube.0.lock().leases[0] = lease(0, "rations-p0-1", 1);
    look().await;
    look().await;
    look().await;
    let (_, events) = call(&f.app, "GET", "/api/events", None).await;
    assert_eq!(
        kinds(&events),
        [
            "leader_lost",
            "pod_lost",
            "leader_changed",
            "generation_changed"
        ]
    );
    let list = events["events"].as_array().unwrap();
    assert_eq!(list[1]["pod"], "rations-p0-0");
    assert_eq!(list[2]["pod"], "rations-p0-1");
    assert_eq!(list[2]["partition"], 0);
    // The old master comes back as a replica.
    f.status
        .0
        .lock()
        .insert("10.0.0.0".into(), Ok(replica(0, 0, 1, 2)));
    look().await;
    look().await;
    let (_, events) = call(&f.app, "GET", "/api/events", None).await;
    assert_eq!(kinds(&events).last().unwrap(), "pod_returned");
    assert_eq!(kinds(&events).len(), 5);
    // Partition 1 never changed.
    assert!(events["events"]
        .as_array()
        .unwrap()
        .iter()
        .all(|e| e["partition"] == 0));
}

#[tokio::test]
async fn delete_one_pod() {
    let f = fixture();
    let (status, out) = call(
        &f.app,
        "POST",
        "/api/actions/delete-pod",
        Some(json!({ "pod": "rations-p1-2" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(out["action"], "delete_pod");
    assert_eq!(out["deleted"], json!(["rations-p1-2"]));
    assert_eq!(out["failed"], json!([]));
    assert_eq!(out["scaled"], Value::Null);
    assert_eq!(f.kube.0.lock().deleted, [("rations-p1-2".to_owned(), None)]);
    let (_, events) = call(&f.app, "GET", "/api/events", None).await;
    assert_eq!(kinds(&events), ["action"]);
    assert_eq!(events["events"][0]["pod"], "rations-p1-2");
    assert_eq!(events["events"][0]["partition"], 1);
}

#[tokio::test]
async fn a_pod_that_is_not_ours_is_not_deleted() {
    let f = fixture();
    let (status, body) = call(
        &f.app,
        "POST",
        "/api/actions/delete-pod",
        Some(json!({ "pod": "kube-apiserver" })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(body["error"].as_str().unwrap().contains("kube-apiserver"));
    assert!(f.kube.0.lock().deleted.is_empty());
    let (_, events) = call(&f.app, "GET", "/api/events", None).await;
    assert!(kinds(&events).is_empty());
}

#[tokio::test]
async fn delete_a_partitions_master_kills_with_no_grace_on_request() {
    let f = fixture();
    let (status, out) = call(
        &f.app,
        "POST",
        "/api/actions/delete-master",
        Some(json!({ "partition": 1, "grace_seconds": 0 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(out["action"], "delete_master");
    assert_eq!(out["deleted"], json!(["rations-p1-0"]));
    assert_eq!(
        f.kube.0.lock().deleted,
        [("rations-p1-0".to_owned(), Some(0))]
    );
    let (_, events) = call(&f.app, "GET", "/api/events", None).await;
    assert_eq!(kinds(&events), ["action"]);
    assert!(events["events"][0]["detail"]
        .as_str()
        .unwrap()
        .contains("no grace"));
}

#[tokio::test]
async fn delete_master_without_a_master_or_partition_is_refused() {
    let f = fixture();
    for i in 0..3 {
        f.status.0.lock().remove(&format!("10.0.0.{i}"));
    }
    let (status, _) = call(
        &f.app,
        "POST",
        "/api/actions/delete-master",
        Some(json!({ "partition": 0 })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, _) = call(
        &f.app,
        "POST",
        "/api/actions/delete-master",
        Some(json!({ "partition": 9 })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(f.kube.0.lock().deleted.is_empty());
}

#[tokio::test]
async fn delete_all_pods_of_a_partition() {
    let f = fixture();
    let (status, out) = call(
        &f.app,
        "POST",
        "/api/actions/delete-partition",
        Some(json!({ "partition": 0 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(out["action"], "delete_partition");
    let mut deleted: Vec<String> = f
        .kube
        .0
        .lock()
        .deleted
        .iter()
        .map(|d| d.0.clone())
        .collect();
    deleted.sort();
    assert_eq!(deleted, ["rations-p0-0", "rations-p0-1", "rations-p0-2"]);
    let (_, events) = call(&f.app, "GET", "/api/events", None).await;
    assert_eq!(kinds(&events), ["action"]);
    assert_eq!(events["events"][0]["partition"], 0);
}

#[tokio::test]
async fn delete_every_pod_and_report_the_ones_that_failed() {
    let f = fixture();
    f.kube.0.lock().refuse_delete.insert("rations-p1-1".into());
    let (status, out) = call(&f.app, "POST", "/api/actions/delete-all", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(out["action"], "delete_all");
    assert_eq!(out["deleted"].as_array().unwrap().len(), 5);
    assert_eq!(out["failed"][0]["pod"], "rations-p1-1");
    assert_eq!(f.kube.0.lock().deleted.len(), 5);
    let (_, events) = call(&f.app, "GET", "/api/events", None).await;
    assert_eq!(kinds(&events), ["action"]);
    // With a body the grace period is passed on.
    let (status, _) = call(
        &f.app,
        "POST",
        "/api/actions/delete-all",
        Some(json!({ "grace_seconds": 0 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(f.kube.0.lock().deleted.last().unwrap().1, Some(0));
}

#[tokio::test]
async fn deleting_fails_when_kubernetes_refuses_every_pod() {
    let f = fixture();
    f.kube.0.lock().refuse_delete.insert("rations-p0-0".into());
    let (status, body) = call(
        &f.app,
        "POST",
        "/api/actions/delete-pod",
        Some(json!({ "pod": "rations-p0-0" })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert!(body["error"].as_str().unwrap().contains("protected"));
    let (_, events) = call(&f.app, "GET", "/api/events", None).await;
    // The attempt and its failure are both on the timeline.
    assert_eq!(kinds(&events), ["action", "action"]);
    assert!(events["events"][1]["detail"]
        .as_str()
        .unwrap()
        .contains("failed"));
}

#[tokio::test]
async fn stop_and_start_minio_scale_its_deployment() {
    let f = fixture();
    let (status, stop) = call(&f.app, "POST", "/api/actions/minio-stop", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(stop["action"], "minio_stop");
    assert_eq!(
        stop["scaled"],
        json!({ "deployment": "minio", "replicas": 0 })
    );
    let (_, start) = call(&f.app, "POST", "/api/actions/minio-start", None).await;
    assert_eq!(start["action"], "minio_start");
    assert_eq!(
        f.kube.0.lock().scaled,
        [("minio".to_owned(), 0), ("minio".to_owned(), 1)]
    );
    let (_, events) = call(&f.app, "GET", "/api/events", None).await;
    assert_eq!(kinds(&events), ["action", "action"]);
}

#[tokio::test]
async fn minio_actions_say_404_when_there_is_no_such_deployment() {
    let f = fixture();
    f.kube.0.lock().no_minio = true;
    let (status, body) = call(&f.app, "POST", "/api/actions/minio-stop", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(body["error"].as_str().unwrap().contains("minio"));
    assert!(f.kube.0.lock().scaled.is_empty());
}

#[tokio::test]
async fn delete_all_accepts_an_empty_body_with_a_json_content_type() {
    let f = fixture();
    let request = Request::builder()
        .method("POST")
        .uri("/api/actions/delete-all")
        .header("content-type", "application/json")
        .body(Body::empty())
        .unwrap();
    let response = f.app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(f.kube.0.lock().deleted.len(), 6);
    let (status, _) = call(
        &f.app,
        "POST",
        "/api/actions/delete-all",
        Some(json!("nonsense")),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn one_slow_answer_is_not_a_failover() {
    let f = fixture();
    let look = || call(&f.app, "GET", "/api/cluster", None);
    look().await;
    // The master misses one look (and a replica with it), then answers again.
    let saved = f.status.0.lock().remove("10.0.0.0").unwrap();
    look().await;
    f.status.0.lock().insert("10.0.0.0".into(), saved);
    look().await;
    look().await;
    let (_, events) = call(&f.app, "GET", "/api/events", None).await;
    assert!(kinds(&events).is_empty(), "{events}");
}

fn raw_post(uri: &str, headers: &[(&str, &str)]) -> Request<Body> {
    let mut request = Request::builder().method("POST").uri(uri);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    request.body(Body::empty()).unwrap()
}

#[tokio::test]
async fn a_blind_or_cross_site_post_is_refused_and_deletes_nothing() {
    let f = fixture();
    let attempts: [&[(&str, &str)]; 4] = [
        &[("host", "localhost:8080")],
        &[("host", "localhost:8080"), ("content-type", "text/plain")],
        &[
            ("host", "localhost:8080"),
            ("origin", "http://evil.example"),
            ("x-playground", "1"),
        ],
        &[
            ("host", "localhost:8080"),
            ("origin", "http://evil.example"),
            ("content-type", "application/json"),
        ],
    ];
    for headers in attempts {
        let response = f
            .app
            .clone()
            .oneshot(raw_post("/api/actions/delete-all", headers))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{headers:?}");
    }
    assert!(f.kube.0.lock().deleted.is_empty());
}

#[tokio::test]
async fn curl_with_the_header_and_no_origin_works_and_so_does_the_ui() {
    let f = fixture();
    let curl = raw_post(
        "/api/actions/delete-all",
        &[("host", "localhost:8080"), ("x-playground", "1")],
    );
    let response = f.app.clone().oneshot(curl).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(f.kube.0.lock().deleted.len(), 6);
    let browser = raw_post(
        "/api/actions/delete-all",
        &[
            ("host", "localhost:8080"),
            ("origin", "http://localhost:8080"),
            ("x-playground", "1"),
        ],
    );
    let response = f.app.clone().oneshot(browser).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn isolation_requires_durable_data_and_prepares_every_replica_before_the_master() {
    let f = fixture();
    let path = "/api/actions/isolate-master";
    let body = || Some(json!({ "partition": 0 }));
    assert_eq!(
        call(&f.app, "POST", path, body()).await.0,
        StatusCode::CONFLICT
    );
    assert!(f.status.1.lock().is_empty());
    f.status
        .0
        .lock()
        .get_mut("10.0.0.0")
        .unwrap()
        .as_mut()
        .unwrap()
        .last_uploaded_lsn = 42;
    assert_eq!(call(&f.app, "POST", path, body()).await.0, StatusCode::OK);
    let calls = f.status.1.lock();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[2], ("rations-p0-0".into(), 1, true));
    assert!(calls[..2].contains(&("rations-p0-1".into(), 1, false)));
    assert!(calls[..2].contains(&("rations-p0-2".into(), 1, false)));
    assert!(f.kube.0.lock().deleted.is_empty());
}

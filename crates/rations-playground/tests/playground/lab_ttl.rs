//! The Search lab's time-to-live routes against an in-process rations server.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::lab_support::Lab;
use axum::http::StatusCode;
use serde_json::{json, Value};

const TTL: &str = "/api/lab/ttl/t:1";

/// Calls a route that must answer 200.
async fn ok(lab: &Lab, method: &str, uri: &str, body: Option<Value>) -> Value {
    let (status, out) = lab.call(method, uri, body).await;
    assert_eq!(status, StatusCode::OK, "{method} {uri}: {out}");
    out
}

fn unix_now() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    i64::try_from(now.as_secs()).unwrap()
}

#[tokio::test]
async fn ttl_set_read_clear_and_expiry() {
    let lab = Lab::start().await;
    let missing = json!({"key": "t:1", "found": false, "has_expiry": false, "remaining_ms": 0});
    let not_applied = json!({"key": "t:1", "applied": false});
    let applied = json!({"key": "t:1", "applied": true});

    // A missing key is an answer, not an error.
    assert_eq!(ok(&lab, "GET", TTL, None).await, missing);
    let body = Some(json!({"seconds": 100}));
    assert_eq!(ok(&lab, "PUT", TTL, body.clone()).await, not_applied);
    assert_eq!(ok(&lab, "DELETE", TTL, None).await, not_applied);

    lab.hset("t:1", &[("a", "1")]).await;
    let forever = json!({"key": "t:1", "found": true, "has_expiry": false, "remaining_ms": 0});
    assert_eq!(ok(&lab, "GET", TTL, None).await, forever);

    // Seconds from now, then a time.
    assert_eq!(ok(&lab, "PUT", TTL, body).await, applied);
    let out = ok(&lab, "GET", TTL, None).await;
    assert_eq!(
        (&out["found"], &out["has_expiry"]),
        (&json!(true), &json!(true))
    );
    let left = out["remaining_ms"].as_u64().unwrap();
    assert!((40_000..=100_000).contains(&left), "{left}");
    let at = unix_now() + 5_000;
    assert_eq!(
        ok(&lab, "PUT", TTL, Some(json!({ "at": at }))).await,
        applied
    );
    let left = ok(&lab, "GET", TTL, None).await["remaining_ms"]
        .as_u64()
        .unwrap();
    assert!((4_900_000..=5_001_000).contains(&left), "{left}");

    // Clear; a second time there is nothing to clear.
    assert_eq!(ok(&lab, "DELETE", TTL, None).await, applied);
    assert_eq!(ok(&lab, "GET", TTL, None).await, forever);
    assert_eq!(ok(&lab, "DELETE", TTL, None).await, not_applied);

    // An expired key is gone from every route.
    ok(&lab, "PUT", TTL, Some(json!({"seconds": 1}))).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    while ok(&lab, "GET", TTL, None).await["found"] == true {
        assert!(Instant::now() < deadline, "the key does not expire");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(ok(&lab, "GET", TTL, None).await, missing);
    let out = ok(&lab, "GET", "/api/lab/documents/t:1", None).await;
    assert_eq!(out["found"], false);
    let out = ok(&lab, "GET", "/api/lab/keys?prefix=t:", None).await;
    assert_eq!(out["keys"], json!([]));

    // A time that has passed deletes at once.
    for body in [
        json!({"at": 1}),
        json!({"seconds": 0}),
        json!({"seconds": -5}),
    ] {
        lab.hset("t:1", &[("a", "1")]).await;
        assert_eq!(ok(&lab, "PUT", TTL, Some(body)).await, applied);
        assert!(!lab.hash_exists("t:1").await);
    }
    lab.stop().await;
}

#[tokio::test]
async fn ttl_body_needs_exactly_one_time() {
    let lab = Lab::start().await;
    lab.hset("t:1", &[("a", "1")]).await;
    for body in [
        json!({}),
        json!({"seconds": null}),
        json!({"seconds": 5, "at": 4_102_444_800_u64}),
    ] {
        let (status, out) = lab.call("PUT", TTL, Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
        assert_eq!(
            out["error"],
            "InvalidArgument: give exactly one of seconds and at"
        );
    }
    for body in [
        None,
        Some(json!({"seconds": "5"})),
        Some(json!({"seconds": 1.5})),
        Some(json!({"ms": 5})),
        Some(json!({"seconds": i64::MAX})), // the server's own limit
    ] {
        let (status, out) = lab.call("PUT", TTL, body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
        assert!(out["error"].is_string(), "{out}");
    }
    let out = ok(&lab, "GET", TTL, None).await;
    assert_eq!(
        (&out["found"], &out["has_expiry"]),
        (&json!(true), &json!(false))
    );
    lab.stop().await;
}

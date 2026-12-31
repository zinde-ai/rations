//! An index `filter` that is very long or deeply nested is answered, not a stack overflow. Each
//! of these lives apart from the other lab tests because a stack overflow aborts the whole test
//! process.

use crate::lab_support::Lab;
use axum::http::StatusCode;
use serde_json::{json, Value};

async fn create(lab: &Lab, filter: &str) -> (StatusCode, Value) {
    lab.call(
        "POST",
        "/api/lab/indexes",
        Some(json!({"name": "ix", "filter": filter,
                    "fields": [{"name": "n", "type": "numeric"}]})),
    )
    .await
}

#[tokio::test]
async fn a_two_thousand_clause_filter_is_answered_not_a_stack_overflow() {
    let lab = Lab::start().await;
    let filter = (0..2000).map(|_| "@n > 0").collect::<Vec<_>>().join(" && ");
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/indexes",
            Some(json!({"name": "ix", "filter": filter,
                        "fields": [{"name": "n", "type": "numeric"}]})),
        )
        .await;
    assert!(
        status == StatusCode::CREATED || status == StatusCode::BAD_REQUEST,
        "{status}: {}",
        out.to_string().chars().take(200).collect::<String>()
    );
    lab.stop().await;
}

#[tokio::test]
async fn a_filter_over_the_bound_is_refused_with_the_bound_in_the_text() {
    let lab = Lab::start().await;
    let clauses = |n: usize| vec!["@n > 0"; n].join(" && ");
    let (status, out) = create(&lab, &clauses(2000)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    let error = out["error"].as_str().unwrap();
    assert!(error.contains("1000"), "{error}");
    assert!(error.contains("InvalidArgument"), "{error}");
    // Nothing was created.
    let (status, out) = lab.call("GET", "/api/lab/indexes", None).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert!(!out.to_string().contains("\"ix\""), "{out}");
    // Hundreds of clauses are fine: 500 clauses are 1000 terms, the bound.
    let (status, out) = create(&lab, &clauses(500)).await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn a_deeply_nested_filter_is_refused_with_the_bound_in_the_text() {
    let lab = Lab::start().await;
    let nested = |n: usize| format!("{}@n > 0{}", "(".repeat(n), ")".repeat(n));
    let (status, out) = create(&lab, &nested(10_000)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    let error = out["error"].as_str().unwrap();
    assert!(error.contains("128"), "{error}");
    // `(` 127 times around a comparison is as deep as a comparison can go in 128 levels.
    let (status, out) = create(&lab, &nested(127)).await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    lab.stop().await;
}

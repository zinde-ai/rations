//! The Search lab's alias and tag-value routes against an in-process rations server.

use crate::lab_support::Lab;
use axum::http::StatusCode;
use serde_json::{json, Value};

async fn create(lab: &Lab, name: &str, prefix: &str) {
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/indexes",
            Some(json!({
                "name": name,
                "prefixes": [prefix],
                "fields": [
                    {"name": "title", "type": "text"},
                    {"name": "tags", "type": "tag"},
                ],
            })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
}

/// Runs a search through the typed call and gives the keys found, sorted.
async fn search_keys(lab: &Lab, index: &str, query: &str) -> Result<Vec<String>, tonic::Status> {
    let reply = lab
        .client()
        .await
        .search(rations_server::pb::SearchRequest {
            index: index.to_owned(),
            query: query.to_owned(),
            ..Default::default()
        })
        .await?
        .into_inner();
    let mut keys: Vec<String> = reply.documents.into_iter().map(|d| d.key).collect();
    keys.sort();
    Ok(keys)
}

fn error_text(out: &Value) -> &str {
    out["error"].as_str().unwrap_or_default()
}

#[tokio::test]
async fn alias_add_move_delete_and_errors() {
    let lab = Lab::start().await;
    create(&lab, "one", "one:").await;
    create(&lab, "two", "two:").await;
    lab.hset("one:1", &[("title", "alpha")]).await;
    lab.hset("two:1", &[("title", "alpha")]).await;
    lab.hset("two:2", &[("title", "alpha")]).await;

    // Add: the alias searches like the index.
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/aliases/live",
            Some(json!({"index": "one"})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(
        out,
        json!({"alias": "live", "index": "one", "replace": false})
    );
    assert_eq!(
        search_keys(&lab, "live", "alpha").await.unwrap(),
        search_keys(&lab, "one", "alpha").await.unwrap()
    );
    assert_eq!(search_keys(&lab, "live", "alpha").await.unwrap(), ["one:1"]);

    // Adding it again, even with `replace: false` spelled out, is 409 and changes nothing.
    for body in [
        json!({"index": "two"}),
        json!({"index": "two", "replace": false}),
    ] {
        let (status, out) = lab.call("POST", "/api/lab/aliases/live", Some(body)).await;
        assert_eq!(status, StatusCode::CONFLICT, "{out}");
        assert!(error_text(&out).starts_with("AlreadyExists: "), "{out}");
    }
    assert_eq!(search_keys(&lab, "live", "alpha").await.unwrap(), ["one:1"]);

    // Move with `replace`.
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/aliases/live",
            Some(json!({"index": "two", "replace": true})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(
        out,
        json!({"alias": "live", "index": "two", "replace": true})
    );
    assert_eq!(
        search_keys(&lab, "live", "alpha").await.unwrap(),
        ["two:1", "two:2"]
    );

    // `replace` also adds an alias that does not exist yet.
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/aliases/fresh",
            Some(json!({"index": "one", "replace": true})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(
        search_keys(&lab, "fresh", "alpha").await.unwrap(),
        ["one:1"]
    );

    // A missing index is 404, for add and for move, and moves nothing.
    for replace in [false, true] {
        let (status, out) = lab
            .call(
                "POST",
                "/api/lab/aliases/ghost",
                Some(json!({"index": "nope", "replace": replace})),
            )
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
        assert!(error_text(&out).starts_with("NotFound: "), "{out}");
    }
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/aliases/live",
            Some(json!({"index": "nope", "replace": true})),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    assert_eq!(
        search_keys(&lab, "live", "alpha").await.unwrap(),
        ["two:1", "two:2"]
    );

    // Delete: the alias stops answering, the index stays, a second delete is the server's error.
    let (status, out) = lab.call("DELETE", "/api/lab/aliases/live", None).await;
    assert_eq!((status, out), (StatusCode::OK, json!({"alias": "live"})));
    assert!(search_keys(&lab, "live", "alpha").await.is_err());
    assert_eq!(search_keys(&lab, "two", "alpha").await.unwrap().len(), 2);
    let (status, out) = lab.call("DELETE", "/api/lab/aliases/live", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    assert!(error_text(&out).starts_with("NotFound: "), "{out}");

    // The name is free again.
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/aliases/live",
            Some(json!({"index": "one"})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn a_bad_alias_body_is_a_json_400_before_any_call() {
    let lab = Lab::start().await;
    create(&lab, "one", "one:").await;
    let bodies = [
        None,
        Some(json!({})),
        Some(json!({"index": ""})),
        Some(json!({"replace": true})),
        Some(json!({"index": "one", "replce": true})),
        Some(json!({"index": "one", "replace": "yes"})),
        Some(json!([1])),
    ];
    for body in bodies {
        let (status, out) = lab
            .call("POST", "/api/lab/aliases/live", body.clone())
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}: {out}");
        assert!(!error_text(&out).is_empty(), "{body:?}: {out}");
    }
    // Nothing was created.
    assert!(search_keys(&lab, "live", "x").await.is_err());
    // Malformed JSON text.
    let (status, out) = lab
        .request(
            "POST",
            "/api/lab/aliases/live",
            &[("x-playground", "1"), ("content-type", "application/json")],
            Some("{not json".into()),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    assert!(error_text(&out).starts_with("bad JSON body"), "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn alias_writes_are_guarded_like_the_other_lab_writes() {
    let lab = Lab::start().await;
    create(&lab, "one", "one:").await;
    lab.call(
        "POST",
        "/api/lab/aliases/live",
        Some(json!({"index": "one"})),
    )
    .await;
    // A blind call (no marker, no JSON content type) or a cross-site one is refused.
    let blind: [&[(&str, &str)]; 2] = [
        &[("host", "localhost:8080")],
        &[
            ("x-playground", "1"),
            ("origin", "http://evil.example"),
            ("host", "localhost:8080"),
        ],
    ];
    for headers in blind {
        let body = json!({"index": "one", "replace": true}).to_string();
        let (status, out) = lab
            .request("POST", "/api/lab/aliases/other", headers, Some(body))
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{out}");
        let (status, out) = lab
            .request("DELETE", "/api/lab/aliases/live", headers, None)
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{out}");
    }
    // Nothing changed: `live` is still there, `other` was never made.
    assert!(search_keys(&lab, "live", "x").await.is_ok());
    assert!(search_keys(&lab, "other", "x").await.is_err());
    lab.stop().await;
}

#[tokio::test]
async fn tag_values_list_distinct_values_and_fail_on_other_fields() {
    let lab = Lab::start().await;
    create(&lab, "ix", "doc:").await;
    let (status, out) = lab.call("GET", "/api/lab/indexes/ix/tags/tags", None).await;
    assert_eq!((status, out), (StatusCode::OK, json!({"values": []})));

    lab.hset("doc:1", &[("title", "a"), ("tags", "pear,apple")])
        .await;
    lab.hset("doc:2", &[("title", "b"), ("tags", "apple,fig")])
        .await;
    lab.hset("doc:3", &[("title", "c"), ("tags", "zebra")])
        .await;
    lab.hset("other:1", &[("tags", "outside")]).await;
    let (status, out) = lab.call("GET", "/api/lab/indexes/ix/tags/tags", None).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out, json!({"values": ["apple", "fig", "pear", "zebra"]}));

    // A text field and an unknown field are the server's errors.
    for field in ["title", "nope"] {
        let (status, out) = lab
            .call("GET", &format!("/api/lab/indexes/ix/tags/{field}"), None)
            .await;
        assert!(status.is_client_error(), "{field}: {status} {out}");
        assert!(error_text(&out).contains(": "), "{field}: {out}");
    }
    // A missing index is 404.
    let (status, out) = lab
        .call("GET", "/api/lab/indexes/ghost/tags/tags", None)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    assert!(error_text(&out).starts_with("NotFound: "), "{out}");
    lab.stop().await;
}

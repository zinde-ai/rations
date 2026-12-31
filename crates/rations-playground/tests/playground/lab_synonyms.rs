//! The Search lab's synonym group routes against an in-process rations server.

use crate::lab_support::Lab;
use axum::http::StatusCode;
use serde_json::{json, Value};

async fn start() -> Lab {
    let lab = Lab::start().await;
    let index = json!({"name": "shop", "prefixes": ["shop:"], "fields": [{"name": "title", "type": "text"}]});
    let (status, out) = lab.call("POST", "/api/lab/indexes", Some(index)).await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    lab.hset("shop:1", &[("title", "car")]).await;
    lab.hset("shop:2", &[("title", "auto")]).await;
    lab
}

/// The keys that a search over the lab route finds, sorted.
async fn found(lab: &Lab, query: &str) -> Vec<String> {
    let body = json!({"index": "shop", "query": query});
    let (status, out) = lab.call("POST", "/api/lab/search", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    let mut keys: Vec<String> = out["documents"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["key"].as_str().unwrap().to_owned())
        .collect();
    keys.sort();
    keys
}

async fn groups(lab: &Lab) -> Value {
    let (status, out) = lab
        .call("GET", "/api/lab/indexes/shop/synonyms", None)
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    out["groups"].clone()
}

#[tokio::test]
async fn groups_are_edited_and_used_by_a_search() {
    let lab = start().await;
    assert_eq!(groups(&lab).await, json!([]));
    assert_eq!(found(&lab, "car").await, ["shop:1"]);

    // A group name with a slash and a space is one segment of the path.
    let group = "/api/lab/indexes/shop/synonyms/the%20cars%2Fautos";
    let (status, out) = lab
        .call("PUT", group, Some(json!({"words": ["car", "auto"]})))
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(
        out,
        json!({"index": "shop", "group": "the cars/autos", "words": ["car", "auto"]})
    );
    assert_eq!(
        groups(&lab).await,
        json!([{"name": "the cars/autos", "words": ["car", "auto"]}])
    );
    assert_eq!(found(&lab, "car").await, ["shop:1", "shop:2"]);
    assert_eq!(found(&lab, "auto").await, ["shop:1", "shop:2"]);

    // Setting it again replaces the words.
    let (status, out) = lab
        .call("PUT", group, Some(json!({"words": ["car", "van"]})))
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(found(&lab, "car").await, ["shop:1"]);
    assert_eq!(found(&lab, "van").await, ["shop:1"]);

    let (status, out) = lab.call("DELETE", group, None).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out, json!({"index": "shop", "group": "the cars/autos"}));
    assert_eq!(groups(&lab).await, json!([]));
    assert_eq!(found(&lab, "van").await, Vec::<String>::new());
    lab.stop().await;
}

#[tokio::test]
async fn bad_groups_show_the_servers_text() {
    let lab = start().await;
    let group = "/api/lab/indexes/shop/synonyms/g";
    let many: Vec<String> = (0..101).map(|i| format!("w{i}")).collect();
    let cases = [
        (
            "PUT",
            group,
            Some(json!({ "words": many })),
            400,
            "has 101 words, more than the limit of 100",
        ),
        (
            "PUT",
            group,
            Some(json!({"words": ["new york"]})),
            400,
            "a member is one word",
        ),
        (
            "PUT",
            group,
            Some(json!({"words": []})),
            400,
            "has no words",
        ),
        ("DELETE", group, None, 400, "no synonym group `g`"),
        (
            "PUT",
            "/api/lab/indexes/nope/synonyms/g",
            Some(json!({"words": ["a"]})),
            404,
            "nope",
        ),
        (
            "DELETE",
            "/api/lab/indexes/nope/synonyms/g",
            None,
            404,
            "nope",
        ),
        ("GET", "/api/lab/indexes/nope/synonyms", None, 404, "nope"),
    ];
    for (method, uri, body, code, text) in cases {
        let (status, out) = lab.call(method, uri, body).await;
        assert_eq!(status.as_u16(), code, "{method} {uri}: {out}");
        let error = out["error"].as_str().unwrap_or_default();
        let kind = if code == 404 {
            "NotFound: "
        } else {
            "InvalidArgument: "
        };
        assert!(error.starts_with(kind), "{method} {uri}: {error}");
        assert!(error.contains(text), "{method} {uri}: {error}");
    }
    assert_eq!(groups(&lab).await, json!([]));
    lab.stop().await;
}

#[tokio::test]
async fn a_group_named_as_a_dot_segment_is_refused() {
    let lab = start().await;
    for name in ["%2E%2E", "%2E"] {
        let uri = format!("/api/lab/indexes/shop/synonyms/{name}");
        let (status, out) = lab.call("PUT", &uri, Some(json!({"words": ["a"]}))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {out}");
        assert_eq!(
            out["error"], "InvalidArgument: a group name cannot be . or ..",
            "{uri}"
        );
    }
    assert_eq!(groups(&lab).await, json!([]));
    lab.stop().await;
}

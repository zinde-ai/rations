//! Every lab body is a JSON object: an array, a string or a number is a 400 with a JSON error,
//! at the top level and in nested structs (serde would read an array as a struct's fields).

use crate::lab_support::Lab;
use axum::http::StatusCode;

const HEADERS: [(&str, &str); 2] = [("x-playground", "1"), ("content-type", "application/json")];

/// Posts a raw body and checks for a 400 with a JSON `{"error": ...}` that says an object is
/// expected (the playground's own text, as for every request it finds wrong itself).
async fn expect_400(lab: &Lab, uri: &str, body: &str, wrong: &mut Vec<String>) {
    let (status, out) = lab
        .request("POST", uri, &HEADERS, Some(body.to_owned()))
        .await;
    let ok = status == StatusCode::BAD_REQUEST
        && out["error"]
            .as_str()
            .is_some_and(|e| e.contains("expected a JSON object"));
    if !ok {
        wrong.push(format!("POST {uri} {body}: {status} {out}"));
    }
}

#[tokio::test]
async fn an_array_body_is_a_400_on_every_lab_route() {
    let lab = Lab::start().await;
    let mut wrong = Vec::new();
    let cases: [(&str, &[&str]); 7] = [
        (
            "/api/lab/indexes",
            &[
                r#"["docs", ["doc:"], "", 1, []]"#,
                r#"["docs"]"#,
                r#"{"name": "docs", "fields": [["title", "text"]]}"#,
                r#"{"name": "docs", "fields": ["title"]}"#,
                r#""docs""#,
                r#"42"#,
                r#"null"#,
            ],
        ),
        (
            "/api/lab/indexes/docs/fields",
            &[
                r#"[[]]"#,
                r#"{"fields": [["title", "", "text"]]}"#,
                r#"{"fields": [[]]}"#,
            ],
        ),
        (
            "/api/lab/aliases/live",
            &[r#"["docs", false]"#, r#"["docs"]"#, r#""docs""#],
        ),
        (
            "/api/datasets/generate/load",
            &[r#"["docs", "doc:", 10, 1]"#, r#"[]"#, r#""docs""#, r#"7"#],
        ),
        (
            "/api/datasets/generate/preview",
            &[
                r#"{"fields": [["title", "", "text"]]}"#,
                r#"{"fields": [[]]}"#,
            ],
        ),
        (
            "/api/lab/search",
            &[
                r#"["docs", "*"]"#,
                r#"{"index": "docs", "query": "*", "sort_by": ["price"]}"#,
                r#"{"index": "docs", "query": "*", "return_fields": [["title", "t"]]}"#,
                r#"{"index": "docs", "query": "*", "highlight": []}"#,
                r#"{"index": "docs", "query": "*", "summarize": []}"#,
            ],
        ),
        (
            "/api/lab/aggregate",
            &[
                r#"["docs", "*"]"#,
                r#"{"index": "docs", "query": "*", "steps": [["filter", "1"]]}"#,
                r#"{"index": "docs", "query": "*", "steps": [{"limit": [0, 1]}]}"#,
                r#"{"index": "docs", "query": "*", "steps": [{"group_by": []}]}"#,
                r#"{"index": "docs", "query": "*", "steps": [{"load": {"fields": [["a"]]}}]}"#,
            ],
        ),
    ];
    for (uri, bodies) in cases {
        for body in bodies {
            expect_400(&lab, uri, body, &mut wrong).await;
        }
    }
    assert!(wrong.is_empty(), "not a JSON 400: {wrong:#?}");
    lab.stop().await;
}

#[tokio::test]
async fn objects_in_the_same_places_are_still_accepted() {
    let lab = Lab::start().await;
    let (status, out) = lab
        .request(
            "POST",
            "/api/lab/indexes",
            &HEADERS,
            Some(r#"{"name": "docs", "prefixes": ["doc:"], "fields": [{"name": "title", "type": "text", "sortable": true}]}"#.into()),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    let (status, out) = lab
        .request(
            "POST",
            "/api/lab/search",
            &HEADERS,
            Some(r#"{"index": "docs", "query": "*", "sort_by": {"field": "title"}, "return_fields": [{"name": "title", "alias": "t"}], "highlight": null, "summarize": null}"#.into()),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    lab.stop().await;
}

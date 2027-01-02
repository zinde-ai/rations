//! The language of an index through the lab routes, and its choice in the form that makes one.
//!
//! This file needs the line `mod lab_index_language;` in `main.rs`.

use crate::lab_support::Lab;
use axum::http::StatusCode;
use serde_json::{json, Value};

/// Creates the index `name` with a plain text field and one that names its analyzer.
async fn create(lab: &Lab, name: &str, language: Option<&str>) -> (StatusCode, Value) {
    let mut body = json!({
        "name": name, "prefixes": [format!("{name}:")],
        "fields": [
            {"name": "title", "type": "text"},
            {"name": "code", "type": "text", "analyzer": "keyword"},
        ],
    });
    if let Some(language) = language {
        body["language"] = json!(language);
    }
    lab.call("POST", "/api/lab/indexes", Some(body)).await
}

#[tokio::test]
async fn an_index_shows_its_plain_text_field_with_the_language() {
    let lab = Lab::start().await;
    // `GetIndex` names no analyzer for a field of an index in English that was given none.
    for (name, language, wanted) in [
        ("es", Some("spanish"), json!("spanish")),
        ("en", Some("english"), json!(null)),
        ("none", None, json!(null)),
    ] {
        let (status, out) = create(&lab, name, language).await;
        assert_eq!(status, StatusCode::CREATED, "{name}: {out}");
        let route = format!("/api/lab/indexes/{name}");
        let (status, out) = lab.call("GET", &route, None).await;
        assert_eq!(status, StatusCode::OK, "{out}");
        assert_eq!(out["fields"][0]["analyzer"], wanted, "{name}: {out}");
        assert_eq!(out["fields"][1]["analyzer"], "keyword", "{name}: {out}");
    }

    // A field that is added follows the language too, and a search finds its Spanish stem.
    lab.hset("es:1", &[("title", "zapatos"), ("body", "gatos")])
        .await;
    let fields = json!({"fields": [{"name": "body", "type": "text"}]});
    let route = "/api/lab/indexes/es/fields";
    let (status, out) = lab.call("POST", route, Some(fields)).await;
    assert!(status.is_success(), "{out}");
    for query in ["@title:zapata", "@body:gata"] {
        let body = json!({"index": "es", "query": query});
        let (_, out) = lab.call("POST", "/api/lab/search", Some(body)).await;
        assert_eq!(out["documents"][0]["key"], "es:1", "{query}: {out}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn an_unknown_language_shows_the_error_of_the_server() {
    let lab = Lab::start().await;
    let (status, out) = create(&lab, "k", Some("klingon")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    let error = out["error"].as_str().unwrap();
    let wanted = "the language klingon is not supported by Rations";
    assert!(error.contains(wanted), "{error}");
    let (_, out) = lab.call("GET", "/api/lab/indexes", None).await;
    assert_eq!(out, json!({"names": []}));
    lab.stop().await;
}

/// The form has a select with the id `ds-new-language`, which names its default `english`, and sends what
/// is chosen as `language`.
#[test]
fn the_form_has_a_choice_for_the_language() {
    let script = include_str!("../../ui/datasets.js");
    let select = script
        .split("el(\"select\", {")
        .find(|rest| rest.trim_start().starts_with("id: \"ds-new-language\""))
        .expect("the form has a select `ds-new-language`");
    let near: String = select.chars().take(500).collect();
    assert!(near.contains("\"english\""), "{near}");
    assert!(script.contains("$(\"ds-new-language\").value"));
    // The sample rows follow the choice, and are drawn again when it changes.
    assert!(near.contains("onchange: datasetsPreview"), "{near}");
    assert!(script.contains("preview({ fields, language: $(\"ds-new-language\").value }"));
    // `OPTIONS` says that the page has this option.
    let coverage = include_str!("coverage.rs");
    assert!(coverage.contains("(\"CreateIndexRequest.language\", Body(\"language\")),"));
}

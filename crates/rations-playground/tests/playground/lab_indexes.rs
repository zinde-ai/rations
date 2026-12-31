//! The Search lab's index routes against an in-process rations server.

use crate::lab_support::Lab;
use axum::http::StatusCode;
use serde_json::json;

fn articles() -> serde_json::Value {
    json!({
        "name": "articles",
        "prefixes": ["article:"],
        "default_score": 0.5,
        "fields": [
            {"name": "title", "type": "text", "weight": 2.0, "sortable": true},
            {"name": "tags", "type": "tag", "separator": ";", "case_sensitive": true},
            {"name": "price", "type": "numeric"},
        ],
    })
}

#[tokio::test]
async fn create_get_list_alter_drop_round_trip() {
    let lab = Lab::start().await;
    let (status, out) = lab.call("GET", "/api/lab/indexes", None).await;
    assert_eq!((status, out), (StatusCode::OK, json!({"names": []})));

    let (status, out) = lab.call("POST", "/api/lab/indexes", Some(articles())).await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    assert_eq!(out, json!({"name": "articles"}));
    let (_, out) = lab.call("GET", "/api/lab/indexes", None).await;
    assert_eq!(out, json!({"names": ["articles"]}));

    let (status, def) = lab.call("GET", "/api/lab/indexes/articles", None).await;
    assert_eq!(status, StatusCode::OK, "{def}");
    assert_eq!(def["name"], "articles");
    assert_eq!(def["prefixes"], json!(["article:"]));
    assert_eq!(def["filter"], "");
    assert_eq!(def["default_score"], 0.5);
    assert_eq!(def["num_docs"], 0);
    let fields = def["fields"].as_array().unwrap();
    assert_eq!(fields.len(), 3);
    assert_eq!(fields[0]["name"], "title");
    assert_eq!(fields[0]["type"], "text");
    assert_eq!(fields[0]["weight"], 2.0);
    assert_eq!(fields[0]["sortable"], true);
    assert_eq!(fields[1]["type"], "tag");
    assert_eq!(fields[1]["separator"], ";");
    assert_eq!(fields[1]["case_sensitive"], true);
    assert_eq!(fields[2]["type"], "numeric");

    // num_docs follows the hashes written under the prefix.
    lab.hset(
        "article:1",
        &[("title", "rust search"), ("tags", "a;b"), ("price", "10")],
    )
    .await;
    lab.hset("article:2", &[("title", "go search"), ("price", "20")])
        .await;
    lab.hset("other:1", &[("title", "elsewhere")]).await;
    let (_, def) = lab.call("GET", "/api/lab/indexes/articles", None).await;
    assert_eq!(def["num_docs"], 2);

    // Alter adds fields; the existing hashes are indexed under them.
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/indexes/articles/fields",
            Some(json!({"fields": [{"name": "body", "type": "text", "no_stem": true}]})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out, json!({"name": "articles", "added": 1}));
    let (_, def) = lab.call("GET", "/api/lab/indexes/articles", None).await;
    let fields = def["fields"].as_array().unwrap();
    assert_eq!(fields.len(), 4);
    assert_eq!(fields[3]["name"], "body");
    assert_eq!(fields[3]["no_stem"], true);
    assert_eq!(def["num_docs"], 2);

    let (status, out) = lab.call("DELETE", "/api/lab/indexes/articles", None).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out, json!({"name": "articles", "deleted_documents": false}));
    let (_, out) = lab.call("GET", "/api/lab/indexes", None).await;
    assert_eq!(out, json!({"names": []}));
    lab.stop().await;
}

#[tokio::test]
async fn drop_with_and_without_documents() {
    let lab = Lab::start().await;
    let index = |name: &str, prefix: &str| json!({"name": name, "prefixes": [prefix], "fields": [{"name": "title", "type": "text"}]});
    for n in 0..3 {
        lab.hset(&format!("keep:{n}"), &[("title", "kept")]).await;
        lab.hset(&format!("gone:{n}"), &[("title", "removed")])
            .await;
    }
    for (name, prefix) in [("keep", "keep:"), ("gone", "gone:")] {
        let (status, out) = lab
            .call("POST", "/api/lab/indexes", Some(index(name, prefix)))
            .await;
        assert_eq!(status, StatusCode::CREATED, "{out}");
        let (_, def) = lab
            .call("GET", &format!("/api/lab/indexes/{name}"), None)
            .await;
        assert_eq!(def["num_docs"], 3);
    }

    let (status, out) = lab.call("DELETE", "/api/lab/indexes/keep", None).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out["deleted_documents"], false);
    let (status, out) = lab
        .call(
            "DELETE",
            "/api/lab/indexes/gone?delete_documents=true",
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out["deleted_documents"], true);

    assert!(lab.hash_exists("keep:0").await);
    assert!(!lab.hash_exists("gone:0").await);
    // Re-creating the indexes counts what is left under the prefixes.
    for (name, prefix, left) in [("keep", "keep:", 3), ("gone", "gone:", 0)] {
        lab.call("POST", "/api/lab/indexes", Some(index(name, prefix)))
            .await;
        let (_, def) = lab
            .call("GET", &format!("/api/lab/indexes/{name}"), None)
            .await;
        assert_eq!(def["num_docs"], left, "{name}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn errors_carry_the_servers_text_and_a_status() {
    let lab = Lab::start().await;
    let (status, _) = lab.call("POST", "/api/lab/indexes", Some(articles())).await;
    assert_eq!(status, StatusCode::CREATED);

    // A duplicate name is 409 with the server's text.
    let (status, out) = lab.call("POST", "/api/lab/indexes", Some(articles())).await;
    assert_eq!(status, StatusCode::CONFLICT);
    let text = out["error"].as_str().unwrap();
    assert!(text.starts_with("AlreadyExists: "), "{text}");
    assert!(text.to_lowercase().contains("already exists"), "{text}");

    // A missing index is 404 on get, alter and drop.
    for (method, uri, body) in [
        ("GET", "/api/lab/indexes/nope", None),
        (
            "POST",
            "/api/lab/indexes/nope/fields",
            Some(json!({"fields": [{"name": "a", "type": "text"}]})),
        ),
        ("DELETE", "/api/lab/indexes/nope", None),
    ] {
        let (status, out) = lab.call(method, uri, body).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {uri}: {out}");
        let text = out["error"].as_str().unwrap();
        assert!(text.starts_with("NotFound: "), "{text}");
        assert!(text.to_lowercase().contains("index"), "{text}");
    }

    // A missing or unknown field type is a 400 from the playground, before any call.
    for (field, expected) in [
        (json!({"name": "a"}), "type is required"),
        (json!({"name": "a", "type": "date"}), "unknown type"),
        (json!({"name": "a", "type": "TEXT"}), "unknown type"),
    ] {
        let body = json!({"name": "typed", "fields": [field]});
        let (status, out) = lab.call("POST", "/api/lab/indexes", Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
        let text = out["error"].as_str().unwrap();
        assert!(text.contains(expected), "{text}");
        assert!(!text.starts_with("InvalidArgument"), "{text}");
    }
    let (_, out) = lab.call("GET", "/api/lab/indexes", None).await;
    assert_eq!(out, json!({"names": ["articles"]}), "nothing was created");

    // A bad filter expression is the server's InvalidArgument.
    let body = json!({
        "name": "filtered",
        "filter": "@price >",
        "fields": [{"name": "price", "type": "numeric"}],
    });
    let (status, out) = lab.call("POST", "/api/lab/indexes", Some(body)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    assert!(
        out["error"]
            .as_str()
            .unwrap()
            .starts_with("InvalidArgument: "),
        "{out}"
    );

    // A malformed or missing body is a 400 too.
    let (status, out) = lab
        .call("POST", "/api/lab/indexes", Some(json!({"nmae": "x"})))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(out["error"].as_str().unwrap().contains("nmae"), "{out}");
    let (status, _) = lab.call("POST", "/api/lab/indexes", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    lab.stop().await;
}

#[tokio::test]
async fn lab_writes_are_guarded() {
    let lab = Lab::start().await;
    let create = articles().to_string();
    // A blind POST (no marker, no JSON content type) creates nothing.
    let (status, out) = lab
        .request("POST", "/api/lab/indexes", &[], Some(create.clone()))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{out}");
    // A cross-site call is refused even with the marker.
    let (status, _) = lab
        .request(
            "POST",
            "/api/lab/indexes",
            &[
                ("x-playground", "1"),
                ("origin", "http://evil.example"),
                ("host", "localhost:8080"),
            ],
            Some(create.clone()),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (_, out) = lab.call("GET", "/api/lab/indexes", None).await;
    assert_eq!(out, json!({"names": []}));

    let (status, _) = lab.call("POST", "/api/lab/indexes", Some(articles())).await;
    assert_eq!(status, StatusCode::CREATED);
    // A blind alter, PUT and DELETE change nothing.
    let alter = json!({"fields": [{"name": "body", "type": "text"}]}).to_string();
    let (status, _) = lab
        .request("POST", "/api/lab/indexes/articles/fields", &[], Some(alter))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = lab
        .request("PUT", "/api/lab/indexes/articles", &[], Some(create))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = lab
        .request("DELETE", "/api/lab/indexes/articles", &[], None)
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (_, def) = lab.call("GET", "/api/lab/indexes/articles", None).await;
    assert_eq!(def["fields"].as_array().unwrap().len(), 3);
    // Reads are not guarded.
    let (status, _) = lab
        .request("GET", "/api/lab/indexes/articles", &[], None)
        .await;
    assert_eq!(status, StatusCode::OK);
    lab.stop().await;
}

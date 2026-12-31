//! The Search lab's document and key routes against an in-process rations server.

use crate::lab_support::Lab;
use axum::http::StatusCode;
use rations_server::pb;
use serde_json::{json, Value};

/// Percent-encodes every byte that is not unreserved, like `encodeURIComponent`.
fn enc(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

fn document(key: &str) -> String {
    format!("/api/lab/documents/{}", enc(key))
}

/// Calls a route that must answer 200.
async fn ok(lab: &Lab, method: &str, uri: &str, body: Option<Value>) -> Value {
    let (status, out) = lab.call(method, uri, body).await;
    assert_eq!(status, StatusCode::OK, "{method} {uri}: {out}");
    out
}

fn keys_of(out: &Value) -> Vec<String> {
    out["keys"]
        .as_array()
        .unwrap()
        .iter()
        .map(|k| k["key"].as_str().unwrap().to_owned())
        .collect()
}

/// Every page of a prefix; checks the sizes, `total` and `next` on the way.
async fn all_pages(lab: &Lab, prefix: &str, limit: usize, total: usize) -> Vec<String> {
    let mut seen: Vec<String> = Vec::new();
    let mut after = String::new();
    loop {
        let uri = format!("/api/lab/keys?prefix={}&limit={limit}{after}", enc(prefix));
        let out = ok(lab, "GET", &uri, None).await;
        assert_eq!(out["total"], total, "{out}");
        let page = keys_of(&out);
        seen.extend(page.iter().cloned());
        assert!(seen.len() <= total, "a key is repeated: {seen:?}");
        match out["next"].as_str() {
            Some(next) => {
                assert_eq!(page.len(), limit);
                assert_eq!(page.last().unwrap(), next);
                after = format!("&after={}", enc(next));
            }
            None => return seen,
        }
    }
}

/// The keys the index `docs` finds for `query`, sorted.
async fn found(lab: &Lab, query: &str) -> Vec<String> {
    let reply = lab
        .client()
        .await
        .search(pb::SearchRequest {
            index: "docs".into(),
            query: query.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let mut keys: Vec<String> = reply.documents.into_iter().map(|d| d.key).collect();
    keys.sort();
    keys
}

async fn create_index(lab: &Lab) {
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/indexes",
            Some(json!({
                "name": "docs",
                "prefixes": ["doc:"],
                "fields": [{"name": "title", "type": "text"}, {"name": "tags", "type": "tag"}],
            })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
}

#[tokio::test]
async fn keys_page_through_one_prefix() {
    let lab = Lab::start().await;
    create_index(&lab).await; // the keys of an index and plain ones are listed alike
    let mut want = Vec::new();
    for n in 0..60 {
        let key = format!("doc:{n}");
        lab.hset(&key, &[("n", &n.to_string())]).await;
        want.push(key);
    }
    want.sort();
    for other in ["dob:1", "doc", "doc;1", "docs:1", "x:doc:1"] {
        lab.hset(other, &[("n", "0")]).await;
    }
    assert_eq!(all_pages(&lab, "doc:", 7, 60).await, want);
    assert_eq!(all_pages(&lab, "doc:", 60, 60).await, want);
    assert_eq!(all_pages(&lab, "", 9, 65).await.len(), 65);
    assert_eq!(all_pages(&lab, "none:", 9, 0).await, [""; 0]);

    // 50 keys by default, with their fields; `after` need not exist.
    let out = ok(&lab, "GET", "/api/lab/keys?prefix=doc:", None).await;
    assert_eq!(keys_of(&out), want[..50]);
    assert_eq!(
        out["keys"][0],
        json!({"key": "doc:0", "kind": "hash", "fields": {"n": "0"}, "binary": []})
    );
    let out = ok(&lab, "GET", "/api/lab/keys?prefix=doc:&after=doc:58x", None).await;
    assert_eq!(
        keys_of(&out),
        ["doc:59", "doc:6", "doc:7", "doc:8", "doc:9"]
    );

    // A glob character in a prefix is only itself.
    for key in ["g*:1", "gx:1", "g?:1", "g[x]:1", "g\\:1", "g\\*:1"] {
        lab.hset(key, &[("n", "0")]).await;
    }
    for prefix in ["g*", "g?", "g[x]", "g\\:", "g\\*"] {
        let keys = all_pages(&lab, prefix, 9, 1).await;
        assert!(keys[0].starts_with(prefix), "{prefix}: {keys:?}");
    }

    for limit in ["0", "501", "-1", "x"] {
        let uri = format!("/api/lab/keys?limit={limit}");
        let (status, out) = lab.call("GET", &uri, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{limit}: {out}");
        assert!(out["error"].is_string(), "{out}");
    }
    ok(&lab, "GET", "/api/lab/keys?limit=500", None).await;
    lab.stop().await;
}

#[tokio::test]
async fn a_suggestion_dictionary_is_listed_as_one() {
    let lab = Lab::start().await;
    lab.hset("s:hash", &[("a", "1")]).await;
    lab.client()
        .await
        .suggest_add(pb::SuggestAddRequest {
            dict: "s:dict".into(),
            text: "hello".into(),
            score: 1.0,
            ..Default::default()
        })
        .await
        .unwrap();
    let out = ok(&lab, "GET", "/api/lab/keys?prefix=s:", None).await;
    assert_eq!(
        out,
        json!({
            "total": 2,
            "keys": [
                {"key": "s:dict", "kind": "suggestions", "fields": {}, "binary": []},
                {"key": "s:hash", "kind": "hash", "fields": {"a": "1"}, "binary": []},
            ],
            "next": null,
        })
    );
    lab.stop().await;
}

#[tokio::test]
async fn patch_and_put_differ() {
    let lab = Lab::start().await;
    create_index(&lab).await;
    let uri = document("doc:1");
    let out = ok(&lab, "GET", &uri, None).await;
    assert_eq!(
        out,
        json!({"key": "doc:1", "found": false, "fields": {}, "binary": []})
    );

    // Both create a missing document.
    let body = json!({"fields": {"title": "red fox", "tags": "old", "note": "n"}});
    let out = ok(&lab, "PATCH", &uri, Some(body)).await;
    assert_eq!(out, json!({"key": "doc:1", "added": 3}));
    let out = ok(
        &lab,
        "PUT",
        &document("doc:2"),
        Some(json!({"fields": {"title": "cat"}})),
    )
    .await;
    assert_eq!(out, json!({"key": "doc:2", "added": 1, "removed": 0}));

    // Patch keeps the other fields.
    let out = ok(
        &lab,
        "PATCH",
        &uri,
        Some(json!({"fields": {"title": "blue fox"}})),
    )
    .await;
    assert_eq!(out, json!({"key": "doc:1", "added": 0}));
    let out = ok(&lab, "GET", &uri, None).await;
    assert_eq!(out["found"], true);
    assert_eq!(
        out["fields"],
        json!({"title": "blue fox", "tags": "old", "note": "n"})
    );
    assert_eq!(found(&lab, "@tags:{old} blue").await, ["doc:1"]);
    assert_eq!(found(&lab, "red").await, [""; 0]);

    // Put removes them, and keeps the key: its expiry is still there.
    ok(
        &lab,
        "PUT",
        "/api/lab/ttl/doc:1",
        Some(json!({"seconds": 1000})),
    )
    .await;
    let out = ok(
        &lab,
        "PUT",
        &uri,
        Some(json!({"fields": {"title": "green fox", "new": ""}})),
    )
    .await;
    assert_eq!(out, json!({"key": "doc:1", "added": 1, "removed": 2}));
    let out = ok(&lab, "GET", &uri, None).await;
    assert_eq!(out["fields"], json!({"title": "green fox", "new": ""}));
    assert_eq!(found(&lab, "@tags:{old}").await, [""; 0]);
    assert_eq!(found(&lab, "green").await, ["doc:1"]);
    let out = ok(&lab, "GET", "/api/lab/ttl/doc:1", None).await;
    assert_eq!(out["has_expiry"], true, "{out}");

    // No fields and values that are not text are refused, and nothing changes.
    for method in ["PATCH", "PUT"] {
        for body in [json!({"fields": {}}), json!({"fields": {"title": 1}})] {
            let (status, out) = lab.call(method, &uri, Some(body)).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
        }
        // The guard covers these methods too.
        let (status, _) = lab.request(method, &uri, &[], None).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }
    let out = ok(&lab, "GET", &uri, None).await;
    assert_eq!(out["fields"], json!({"title": "green fox", "new": ""}));
    lab.stop().await;
}

#[tokio::test]
async fn odd_keys_round_trip() {
    let lab = Lab::start().await;
    let keys = [
        "a/b",
        "/lead/",
        "a//b",
        "a b",
        "100%",
        "%2F",
        "é日本😀",
        "q?x=1&y#z",
        "a+b",
    ];
    for key in keys {
        let uri = document(key);
        let ttl = format!("/api/lab/ttl/{}", enc(key));
        ok(&lab, "PATCH", &uri, Some(json!({"fields": {"a": "1"}}))).await;
        assert!(lab.hash_exists(key).await, "{key:?}");
        let out = ok(&lab, "PUT", &uri, Some(json!({"fields": {"b": "2"}}))).await;
        assert_eq!(out["key"], key);
        let out = ok(&lab, "GET", &uri, None).await;
        assert_eq!(
            out,
            json!({"key": key, "found": true, "fields": {"b": "2"}, "binary": []})
        );

        let out = ok(&lab, "PUT", &ttl, Some(json!({"seconds": 1000}))).await;
        assert_eq!(out, json!({"key": key, "applied": true}));
        assert_eq!(ok(&lab, "GET", &ttl, None).await["has_expiry"], true);
        assert_eq!(ok(&lab, "DELETE", &ttl, None).await["applied"], true);

        assert_eq!(all_pages(&lab, key, 5, 1).await, [key]);
        let body = Some(json!({"keys": [key]}));
        let out = ok(&lab, "POST", "/api/lab/keys/exists", body.clone()).await;
        assert_eq!(out["count"], 1);

        let out = ok(&lab, "DELETE", &uri, None).await;
        assert_eq!(out, json!({"key": key, "deleted": true}));
        assert!(!lab.hash_exists(key).await, "{key:?}");
        assert_eq!(ok(&lab, "DELETE", &uri, None).await["deleted"], false);

        lab.hset(key, &[("a", "1")]).await;
        let out = ok(&lab, "POST", "/api/lab/keys/delete", body).await;
        assert_eq!(out["count"], 1);
        assert!(!lab.hash_exists(key).await, "{key:?}");
    }
    // They page in order as well.
    for key in keys {
        lab.hset(key, &[("a", "1")]).await;
    }
    let mut want = keys.to_vec();
    want.sort_unstable();
    assert_eq!(all_pages(&lab, "", 1, keys.len()).await, want);
    lab.stop().await;
}

#[tokio::test]
async fn binary_fields_are_marked() {
    let lab = Lab::start().await;
    lab.client()
        .await
        .hash_set(pb::HashSetRequest {
            key: "bin:1".into(),
            fields: vec![
                pb::Field {
                    name: "raw".into(),
                    value: b"a\xff".to_vec(),
                },
                pb::Field {
                    name: "text".into(),
                    value: "é".into(),
                },
            ],
        })
        .await
        .unwrap();
    let fields = json!({"raw": "a\u{fffd}", "text": "é"});
    let one = ok(&lab, "GET", &document("bin:1"), None).await;
    let list = ok(&lab, "GET", "/api/lab/keys?prefix=bin:", None).await;
    for out in [&one, &list["keys"][0]] {
        assert_eq!(out["fields"], fields, "{out}");
        assert_eq!(out["binary"], json!(["raw"]), "{out}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn exists_and_delete_count_keys() {
    let lab = Lab::start().await;
    for key in ["k:1", "k:2", "k:3"] {
        lab.hset(key, &[("a", "1")]).await;
    }
    let count = |route: &'static str, keys: Value| {
        let lab = &lab;
        async move {
            let uri = format!("/api/lab/keys/{route}");
            ok(lab, "POST", &uri, Some(json!({ "keys": keys }))).await
        }
    };
    let out = count("exists", json!(["k:1", "k:2", "nope"])).await;
    assert_eq!(out, json!({"count": 2}));
    assert_eq!(count("exists", json!(["k:1", "k:1"])).await["count"], 2);
    let out = count("delete", json!(["k:1", "k:1", "k:2", "nope"])).await;
    assert_eq!(out, json!({"count": 2}));
    assert_eq!(count("exists", json!(["k:1", "k:2"])).await["count"], 0);
    assert!(lab.hash_exists("k:3").await);

    for route in ["exists", "delete"] {
        let uri = format!("/api/lab/keys/{route}");
        for body in [None, Some(json!({})), Some(json!({"keys": []}))] {
            let (status, out) = lab.call("POST", &uri, body).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
        }
    }
    lab.stop().await;
}

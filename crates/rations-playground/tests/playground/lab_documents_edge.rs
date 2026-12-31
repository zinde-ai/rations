//! Edge cases of the Search lab's document, key and time-to-live routes: the empty key, control
//! characters, paging while keys change, malformed queries and paths, repeated names, bodies over
//! the size limit, suggestion dictionaries, and expiry times at the ends of the range.

use crate::lab_support::Lab;
use axum::http::StatusCode;
use rations_server::pb;
use serde_json::{json, Value};

const JSON: [(&str, &str); 2] = [("x-playground", "1"), ("content-type", "application/json")];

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

/// Calls a route that must answer 200.
async fn ok(lab: &Lab, method: &str, uri: &str, body: Option<Value>) -> Value {
    let (status, out) = lab.call(method, uri, body).await;
    assert_eq!(status, StatusCode::OK, "{method} {uri}: {out}");
    out
}

/// Calls a route that must answer 400 with an error text.
async fn refused(lab: &Lab, method: &str, uri: &str, body: Option<Value>) -> String {
    let (status, out) = lab.call(method, uri, body).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{method} {uri}: {out}");
    out["error"].as_str().unwrap().to_owned()
}

fn keys_of(out: &Value) -> Vec<&str> {
    let keys = out["keys"].as_array().unwrap();
    keys.iter().map(|k| k["key"].as_str().unwrap()).collect()
}

async fn add_suggestion(lab: &Lab, dict: &str) {
    lab.client()
        .await
        .suggest_add(pb::SuggestAddRequest {
            dict: dict.into(),
            text: "hello".into(),
            score: 1.0,
            ..Default::default()
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn the_empty_key_pages_and_an_empty_after_is_not_a_missing_one() {
    let lab = Lab::start().await;
    for key in ["", "a", "b"] {
        lab.hset(key, &[("f", "1")]).await;
    }
    let first = ok(&lab, "GET", "/api/lab/keys?limit=1", None).await;
    assert_eq!(keys_of(&first), [""]);
    assert_eq!((&first["next"], &first["total"]), (&json!(""), &json!(3)));
    let second = ok(&lab, "GET", "/api/lab/keys?limit=1&after=", None).await;
    assert_eq!(keys_of(&second), ["a"]);
    assert_eq!(second["next"], "a");
    // `after` past every key, and before the prefix.
    let out = ok(&lab, "GET", "/api/lab/keys?after=zz", None).await;
    assert_eq!(out, json!({"total": 3, "keys": [], "next": null}));
    let out = ok(&lab, "GET", "/api/lab/keys?prefix=b&after=a", None).await;
    assert_eq!(keys_of(&out), ["b"]);

    // No document route reaches the empty key; the body route deletes it.
    let (status, _) = lab.call("GET", "/api/lab/documents/", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let body = Some(json!({"keys": [""]}));
    let out = ok(&lab, "POST", "/api/lab/keys/delete", body).await;
    assert_eq!(out["count"], 1);
    assert!(!lab.hash_exists("").await);
    lab.stop().await;
}

#[tokio::test]
async fn control_characters_dots_and_long_keys_round_trip() {
    let lab = Lab::start().await;
    let long = "k/é".repeat(2000);
    for key in [
        "\0", "a\0b", "l\n\r\t", "\u{7f}", "../x", "a/../b", "e\u{301}", "[*?\\", &long,
    ] {
        let uri = format!("/api/lab/documents/{}", enc(key));
        let ttl = format!("/api/lab/ttl/{}", enc(key));
        let fields = json!({"": "no name", "a\0\n": "\0\u{1b}", "é*": ""});
        let body = Some(json!({ "fields": fields }));
        let out = ok(&lab, "PUT", &uri, body).await;
        assert_eq!(out, json!({"key": key, "added": 3, "removed": 0}));
        assert!(lab.hash_exists(key).await, "{key:?}");
        assert_eq!(ok(&lab, "GET", &uri, None).await["fields"], fields);
        let out = ok(&lab, "PUT", &ttl, Some(json!({"seconds": 1000}))).await;
        assert_eq!(out["applied"], true);
        let list = format!("/api/lab/keys?prefix={}", enc(key));
        let out = ok(&lab, "GET", &list, None).await;
        assert_eq!(keys_of(&out), [key]);
        assert_eq!(out["keys"][0]["fields"], fields);
        assert_eq!(ok(&lab, "DELETE", &uri, None).await["deleted"], true);
    }
    lab.stop().await;
}

#[tokio::test]
async fn paging_goes_on_when_keys_change_between_pages() {
    let lab = Lab::start().await;
    for key in ["p:a", "p:b", "p:c", "p:d"] {
        lab.hset(key, &[("f", "1")]).await;
    }
    let out = ok(&lab, "GET", "/api/lab/keys?prefix=p:&limit=2", None).await;
    assert_eq!(out["next"], "p:b");
    // The key `next` names goes, one appears before it and one behind it.
    ok(&lab, "DELETE", "/api/lab/documents/p:b", None).await;
    lab.hset("p:aa", &[("f", "1")]).await;
    lab.hset("p:bb", &[("f", "1")]).await;
    let out = ok(
        &lab,
        "GET",
        "/api/lab/keys?prefix=p:&limit=2&after=p:b",
        None,
    )
    .await;
    assert_eq!(keys_of(&out), ["p:bb", "p:c"]);
    assert_eq!((&out["next"], &out["total"]), (&json!("p:c"), &json!(5)));
    let out = ok(
        &lab,
        "GET",
        "/api/lab/keys?prefix=p:&limit=2&after=p:c",
        None,
    )
    .await;
    assert_eq!(keys_of(&out), ["p:d"]);
    assert_eq!(out["next"], Value::Null);
    lab.stop().await;
}

#[tokio::test]
async fn malformed_queries_paths_and_bodies_are_json_400s() {
    let lab = Lab::start().await;
    lab.hset("k", &[("a", "1")]).await;
    for query in [
        "limit=",
        "limit=1.5",
        "limit=99999999999999999999999",
        "prefix=a&prefix=b",
    ] {
        refused(&lab, "GET", &format!("/api/lab/keys?{query}"), None).await;
    }
    // A path that is not UTF-8.
    for route in ["documents", "ttl"] {
        refused(&lab, "GET", &format!("/api/lab/{route}/%FF"), None).await;
    }
    for body in [
        "",
        "null",
        "[]",
        r#"[{"a": "2"}]"#,
        r#"{"fields": null}"#,
        r#"{"fields": {"a": null}}"#,
        r#"{"fields": {"a": "2"}, "fields": {"b": "2"}}"#,
        r#"{"fields": {"a": "2"}} x"#,
        r#"{"fields": {"a": "\ud800"}}"#,
    ] {
        for method in ["PATCH", "PUT"] {
            let (status, out) = lab
                .request(method, "/api/lab/documents/k", &JSON, Some(body.into()))
                .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{method} {body}: {out}");
            assert!(out["error"].is_string(), "{method} {body}: {out}");
        }
    }
    let out = ok(&lab, "GET", "/api/lab/documents/k", None).await;
    assert_eq!(out["fields"], json!({"a": "1"}));
    lab.stop().await;
}

/// `HashSet` lets the last of a repeated name win, and so does `JSON.parse`.
#[tokio::test]
async fn the_last_of_a_repeated_field_name_wins() {
    let lab = Lab::start().await;
    for method in ["PATCH", "PUT"] {
        let body = r#"{"fields": {"a": "1", "b": "x", "a": "2"}}"#;
        let uri = format!("/api/lab/documents/{method}");
        let (status, out) = lab.request(method, &uri, &JSON, Some(body.into())).await;
        assert_eq!(status, StatusCode::OK, "{out}");
        assert_eq!(out["added"], 2);
        let out = ok(&lab, "GET", &uri, None).await;
        assert_eq!(out["fields"], json!({"a": "2", "b": "x"}));
    }
    lab.stop().await;
}

#[tokio::test]
async fn a_body_over_the_limit_is_a_json_error_and_writes_nothing() {
    let lab = Lab::start().await;
    let uri = "/api/lab/documents/big";
    let fits = "x".repeat(1024 * 1024);
    ok(&lab, "PUT", uri, Some(json!({"fields": {"v": fits}}))).await;
    let out = ok(&lab, "GET", "/api/lab/keys", None).await;
    assert_eq!(out["keys"][0]["fields"]["v"], fits.as_str());
    let over = "y".repeat(3 * 1024 * 1024);
    let body = Some(json!({"fields": {"v": over}}));
    let (status, out) = lab.call("PATCH", uri, body).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(out["error"].is_string(), "{out}");
    assert_eq!(
        ok(&lab, "GET", uri, None).await["fields"]["v"],
        fits.as_str()
    );
    lab.stop().await;
}

#[tokio::test]
async fn document_writes_do_not_touch_a_suggestion_dictionary() {
    let lab = Lab::start().await;
    add_suggestion(&lab, "dict").await;
    let uri = "/api/lab/documents/dict";
    for (method, body) in [
        ("GET", None),
        ("PATCH", Some(json!({"fields": {"a": "1"}}))),
        ("PUT", Some(json!({"fields": {"a": "1"}}))),
    ] {
        let (status, out) = lab.call(method, uri, body).await;
        assert!(!status.is_success(), "{method}: {out}");
        assert!(
            out["error"].as_str().unwrap().contains("WRONGTYPE"),
            "{out}"
        );
    }
    // Its expiry and its deletion work as for any key.
    let ttl = "/api/lab/ttl/dict";
    let out = ok(&lab, "PUT", ttl, Some(json!({"seconds": 1000}))).await;
    assert_eq!(out["applied"], true);
    assert_eq!(ok(&lab, "GET", ttl, None).await["has_expiry"], true);
    assert_eq!(ok(&lab, "DELETE", ttl, None).await["applied"], true);
    let out = ok(&lab, "GET", "/api/lab/keys", None).await;
    assert_eq!(out["keys"][0]["kind"], "suggestions");
    assert_eq!(ok(&lab, "DELETE", uri, None).await["deleted"], true);
    assert_eq!(ok(&lab, "GET", "/api/lab/keys", None).await["total"], 0);
    lab.stop().await;
}

#[tokio::test]
async fn expiry_times_at_the_ends_of_the_range() {
    let lab = Lab::start().await;
    let uri = "/api/lab/ttl/k";
    // Long past: the key is deleted at once.
    for body in [
        json!({"at": 0}),
        json!({"at": -1}),
        json!({"seconds": -9_000_000_000_000_i64}),
    ] {
        lab.hset("k", &[("a", "1")]).await;
        let out = ok(&lab, "PUT", uri, Some(body.clone())).await;
        assert_eq!(out["applied"], true, "{body}");
        assert!(!lab.hash_exists("k").await, "{body}");
    }
    // Out of range: refused, and the key and its expiry stay.
    lab.hset("k", &[("a", "1")]).await;
    ok(&lab, "PUT", uri, Some(json!({"seconds": 1000}))).await;
    for name in ["seconds", "at"] {
        for time in [
            json!(i64::MAX),
            json!(i64::MIN),
            json!(u64::MAX),
            json!(1e30),
        ] {
            refused(&lab, "PUT", uri, Some(json!({ name: time }))).await;
        }
    }
    let twice = r#"{"seconds": 5, "seconds": 6}"#.to_owned();
    let (status, _) = lab.request("PUT", uri, &JSON, Some(twice)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let left = ok(&lab, "GET", uri, None).await["remaining_ms"].clone();
    assert!((1..=1_000_000).contains(&left.as_u64().unwrap()), "{left}");
    // Far ahead is fine, for the key and for the listing.
    ok(&lab, "PUT", uri, Some(json!({"at": 253_402_300_799_i64}))).await;
    assert_eq!(ok(&lab, "GET", uri, None).await["has_expiry"], true);
    assert_eq!(ok(&lab, "GET", "/api/lab/keys", None).await["total"], 1);
    lab.stop().await;
}

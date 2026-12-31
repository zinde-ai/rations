//! Edge cases of the Search lab's suggestion routes: malformed bodies, limits of a prefix, a text
//! and a number, scores at the ends of their range, odd names, expiry, and fills from odd tags.

use std::time::Duration;

use crate::lab_support::Lab;
use axum::http::StatusCode;
use rations_server::pb;
use serde_json::{json, Value};

/// Calls a suggestion route with a raw body.
async fn raw(lab: &Lab, call: &str, body: String) -> (StatusCode, Value) {
    let headers = [("x-playground", "1"), ("content-type", "application/json")];
    let uri = format!("/api/lab/suggestions/{call}");
    lab.request("POST", &uri, &headers, Some(body)).await
}

/// Calls a suggestion route that must answer 200.
async fn ok(lab: &Lab, call: &str, body: Value) -> Value {
    let (status, out) = raw(lab, call, body.to_string()).await;
    assert_eq!(status, StatusCode::OK, "{call} {body}: {out}");
    out
}

/// Calls a suggestion route that must answer 400 with an error text.
async fn refused(lab: &Lab, call: &str, body: &str) -> String {
    let (status, out) = raw(lab, call, body.to_owned()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{call} {body}: {out}");
    out["error"].as_str().unwrap().to_owned()
}

async fn add(lab: &Lab, dict: &str, text: &str, score: f64) -> Value {
    ok(
        lab,
        "add",
        json!({"dict": dict, "text": text, "score": score}),
    )
    .await["size"]
        .clone()
}

async fn len(lab: &Lab, dict: &str) -> Value {
    ok(lab, "len", json!({ "dict": dict })).await["len"].clone()
}

/// The strings a `get` answers, in order.
async fn texts(lab: &Lab, body: Value) -> Vec<String> {
    let out = ok(lab, "get", body).await;
    let hits = out["suggestions"].as_array().unwrap();
    hits.iter()
        .map(|s| s["text"].as_str().unwrap().to_owned())
        .collect()
}

/// An index over `<name>:` with a tag field `tags`.
async fn create_index(lab: &Lab, name: &str) {
    let body = json!({
        "name": name,
        "prefixes": [format!("{name}:")],
        "fields": [{"name": "tags", "type": "tag", "separator": ","}],
    });
    let (status, out) = lab.call("POST", "/api/lab/indexes", Some(body)).await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
}

#[tokio::test]
async fn malformed_bodies_are_400s_on_every_route() {
    let lab = Lab::start().await;
    for (call, good) in [
        ("add", r#"{"dict": "d", "text": "hello", "score": 1}"#),
        ("get", r#"{"dict": "d", "prefix": "he"}"#),
        ("delete", r#"{"dict": "d", "text": "hello"}"#),
        ("len", r#"{"dict": "d"}"#),
        ("fill", r#"{"dict": "d", "index": "i", "field": "f"}"#),
    ] {
        for body in [
            "",
            "null",
            "[]",
            "{",
            "\"d\"",
            r#"{"dict": 1}"#,
            r#"{"dict": null}"#,
        ] {
            refused(&lab, call, body).await;
        }
        let twice = refused(&lab, call, &format!(r#"{{"dict": "x", {}"#, &good[1..])).await;
        assert!(twice.contains("duplicate"), "{call}: {twice}");
        refused(&lab, call, &format!("{good} x")).await;
    }
    for score in ["\"1\"", "1e999", "NaN", "null"] {
        let body = format!(r#"{{"dict": "d", "text": "hello", "score": {score}}}"#);
        refused(&lab, "add", &body).await;
    }
    for max in ["-1", "4294967296", "1.5", "\"5\""] {
        let body = format!(r#"{{"dict": "d", "prefix": "he", "max": {max}}}"#);
        refused(&lab, "get", &body).await;
    }
    assert_eq!(len(&lab, "d").await, 0);
    lab.stop().await;
}

#[tokio::test]
async fn texts_and_prefixes_at_their_limits() {
    let lab = Lab::start().await;
    // 255 characters (not bytes) are kept, 256 and none are ignored without an error.
    let longest = "é".repeat(255);
    assert_eq!(add(&lab, "d", &longest, 1.0).await, 1);
    assert_eq!(add(&lab, "d", &"é".repeat(256), 1.0).await, 1);
    assert_eq!(add(&lab, "d", "", 1.0).await, 1);
    assert_eq!(add(&lab, "new", "", 1.0).await, 0);
    let get = |prefix: String| json!({"dict": "d", "prefix": prefix, "max": u32::MAX});
    assert_eq!(texts(&lab, get("é".repeat(100))).await, [longest]);
    for prefix in ["é".repeat(101), "h".into(), String::new()] {
        refused(&lab, "get", &get(prefix).to_string()).await;
    }
    lab.stop().await;
}

#[tokio::test]
async fn odd_names_texts_and_payloads_are_taken_as_they_are() {
    let lab = Lab::start().await;
    for dict in [" ", "\0", "a\nb", "*", "[x]", "日本😀"] {
        for text in ["FUZZY", "a\0b\n", "*?[x]", "日本語"] {
            let body = json!({"dict": dict, "text": text, "score": 1, "payload": "INCR"});
            ok(&lab, "add", body).await;
            let prefix: String = text.chars().take(2).collect();
            let body = json!({"dict": dict, "prefix": prefix, "with_payloads": true});
            let out = ok(&lab, "get", body).await;
            let want = json!([{"text": text, "score": null, "payload": "INCR"}]);
            assert_eq!(out["suggestions"], want, "{dict:?} {text:?}");
        }
        assert_eq!(len(&lab, dict).await, 4, "{dict:?}");
        // Deleting takes the exact text only.
        for (text, gone) in [("fuzzy", false), ("*", false), ("*?[x]", true)] {
            let out = ok(&lab, "delete", json!({"dict": dict, "text": text})).await;
            assert_eq!(out["deleted"], gone, "{dict:?} {text:?}");
        }
    }
    // Names that run into the texts stay apart.
    add(&lab, "x", "yhello", 1.0).await;
    assert_eq!(len(&lab, "xy").await, 0);
    lab.stop().await;
}

#[tokio::test]
async fn a_payload_stays_until_another_one_replaces_it() {
    let lab = Lab::start().await;
    let get = json!({"dict": "d", "prefix": "he", "with_payloads": true});
    for (payload, want) in [
        (json!(null), json!(null)),
        (json!("one"), json!("one")),
        (json!(null), json!("one")),
        (json!(""), json!("one")),
        (json!("zw\0ei"), json!("zw\0ei")),
    ] {
        let body = json!({"dict": "d", "text": "hello", "score": 1, "payload": payload});
        ok(&lab, "add", body).await;
        let out = ok(&lab, "get", get.clone()).await;
        assert_eq!(out["suggestions"][0]["payload"], want, "after {payload}");
    }
    lab.stop().await;
}

/// The server keeps 32-bit scores; JSON has no infinity, so the route gives its text, not `null`.
#[tokio::test]
async fn a_score_beyond_a_32_bit_float_is_shown_as_inf() {
    let lab = Lab::start().await;
    add(&lab, "d", "hello", 1e39).await; // a JSON number, beyond a 32-bit float
    let body = json!({"dict": "d", "prefix": "he", "with_scores": true});
    let out = ok(&lab, "get", body).await;
    assert_eq!(out["suggestions"][0]["score"], "inf", "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn negative_and_zero_scores_rank_last() {
    let lab = Lab::start().await;
    for (text, score) in [("he-neg", -5.0), ("he-zero", 0.0), ("he-one", 1.0)] {
        add(&lab, "d", text, score).await;
    }
    let body = json!({"dict": "d", "prefix": "he", "with_scores": true});
    assert_eq!(
        texts(&lab, body.clone()).await,
        ["he-one", "he-zero", "he-neg"]
    );
    let out = ok(&lab, "get", body).await;
    assert!(
        out["suggestions"][2]["score"].as_f64().unwrap() < 0.0,
        "{out}"
    );
    lab.stop().await;
}

#[tokio::test]
async fn an_expired_dictionary_starts_empty_again() {
    let lab = Lab::start().await;
    add(&lab, "d", "hello", 1.0).await;
    let request = pb::ExpireKeyRequest {
        key: "d".into(),
        seconds: 1,
    };
    lab.client().await.expire_key(request).await.unwrap();
    // A string added now goes with the rest.
    assert_eq!(add(&lab, "d", "help", 1.0).await, 2);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(len(&lab, "d").await, 0);
    assert!(texts(&lab, json!({"dict": "d", "prefix": "he"}))
        .await
        .is_empty());
    assert_eq!(add(&lab, "d", "helm", 1.0).await, 1);
    lab.stop().await;
}

#[tokio::test]
async fn fill_from_odd_tags_an_alias_and_an_empty_field() {
    let lab = Lab::start().await;
    create_index(&lab, "docs").await;
    create_index(&lab, "bare").await;
    let long = "x".repeat(300);
    let tags = format!("日本語, two words ,{long},q");
    lab.hset("docs:1", &[("tags", &tags)]).await;
    lab.hset("docs:2", &[("other", "no tags here")]).await;
    let alias = json!({"index": "docs"});
    let (status, out) = lab.call("POST", "/api/lab/aliases/al", Some(alias)).await;
    assert!(status.is_success(), "{out}");

    // An existing string gets score 1 and keeps its payload.
    let own = json!({"dict": "d", "text": "two words", "score": 9, "payload": "p"});
    ok(&lab, "add", own).await;
    // `values` counts the tag that is too long for a dictionary, `size` does not.
    let body = json!({"dict": "d", "index": "al", "field": "tags"});
    assert_eq!(
        ok(&lab, "fill", body).await,
        json!({"values": 4, "size": 3})
    );
    let get = json!({"dict": "d", "prefix": "two w", "with_payloads": true, "with_scores": true});
    let out = ok(&lab, "get", get).await;
    assert_eq!(out["suggestions"][0]["payload"], "p");
    assert!(
        out["suggestions"][0]["score"].as_f64().unwrap() < 1.0,
        "{out}"
    );
    assert_eq!(
        texts(&lab, json!({"dict": "d", "prefix": "日本"})).await,
        ["日本語"]
    );

    // A field without values fills nothing and makes no dictionary.
    let body = json!({"dict": "none", "index": "bare", "field": "tags"});
    assert_eq!(
        ok(&lab, "fill", body).await,
        json!({"values": 0, "size": 0})
    );
    let request = pb::KeysRequest {
        keys: vec!["none".into()],
    };
    let exists = lab.client().await.key_exists(request).await.unwrap();
    assert_eq!(exists.into_inner().count, 0);
    lab.stop().await;
}

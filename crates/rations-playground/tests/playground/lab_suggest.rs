//! The Search lab's suggestion routes against an in-process rations server.

use crate::lab_support::Lab;
use axum::http::StatusCode;
use serde_json::{json, Value};

/// Calls a suggestion route.
async fn post(lab: &Lab, call: &str, body: Value) -> (StatusCode, Value) {
    lab.call("POST", &format!("/api/lab/suggestions/{call}"), Some(body))
        .await
}

/// Calls a suggestion route that must answer 200.
async fn ok(lab: &Lab, call: &str, body: Value) -> Value {
    let (status, out) = post(lab, call, body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{call} {body}: {out}");
    out
}

/// The strings a `get` answers, in order.
async fn texts(lab: &Lab, body: Value) -> Vec<String> {
    ok(lab, "get", body).await["suggestions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["text"].as_str().unwrap().to_owned())
        .collect()
}

/// An index `docs` over `doc:` with a tag field `tags` and a text field `title`.
async fn create_index(lab: &Lab) {
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/indexes",
            Some(json!({
                "name": "docs",
                "prefixes": ["doc:"],
                "fields": [
                    {"name": "title", "type": "text"},
                    {"name": "tags", "type": "tag", "separator": ","},
                ],
            })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
}

#[tokio::test]
async fn suggestions_round_trip() {
    let lab = Lab::start().await;
    // The name is in the body, so characters a path could not hold are fine.
    let dict = "movies/a b?%2F#é";
    let out = ok(&lab, "len", json!({"dict": dict})).await;
    assert_eq!(out, json!({"len": 0}));

    let out = ok(
        &lab,
        "add",
        json!({"dict": dict, "text": "hello world", "score": 1, "payload": "naïve <b>"}),
    )
    .await;
    assert_eq!(out, json!({"size": 1}));
    let out = ok(
        &lab,
        "add",
        json!({"dict": dict, "text": "hello there", "score": 5.5}),
    )
    .await;
    assert_eq!(out, json!({"size": 2}));
    let out = ok(&lab, "len", json!({"dict": dict})).await;
    assert_eq!(out, json!({"len": 2}));

    // Best first, with the payload of the one that has it.
    let out = ok(
        &lab,
        "get",
        json!({"dict": dict, "prefix": "hel", "with_scores": true, "with_payloads": true}),
    )
    .await;
    let hits = out["suggestions"].as_array().unwrap();
    assert_eq!(hits.len(), 2, "{out}");
    assert_eq!(hits[0]["text"], "hello there");
    assert_eq!(hits[0]["payload"], Value::Null);
    assert_eq!(hits[1]["text"], "hello world");
    assert_eq!(hits[1]["payload"], "naïve <b>");
    assert!(
        hits[0]["score"].as_f64().unwrap() > hits[1]["score"].as_f64().unwrap(),
        "{out}"
    );
    // Neither comes back when it is not asked for.
    let out = ok(&lab, "get", json!({"dict": dict, "prefix": "hello w"})).await;
    assert_eq!(
        out,
        json!({"suggestions": [{"text": "hello world", "score": null, "payload": null}]})
    );

    let gone = json!({"dict": dict, "text": "hello there"});
    assert_eq!(
        ok(&lab, "delete", gone.clone()).await,
        json!({"deleted": true})
    );
    assert_eq!(ok(&lab, "delete", gone).await, json!({"deleted": false}));
    assert_eq!(
        ok(&lab, "len", json!({"dict": dict})).await,
        json!({"len": 1})
    );
    assert_eq!(
        texts(&lab, json!({"dict": dict, "prefix": "hel"})).await,
        ["hello world"]
    );
    lab.stop().await;
}

#[tokio::test]
async fn a_payload_that_is_not_text_is_shown_lossy() {
    let lab = Lab::start().await;
    lab.client()
        .await
        .suggest_add(rations_server::pb::SuggestAddRequest {
            dict: "d".into(),
            text: "hello".into(),
            score: 1.0,
            incr: false,
            payload: Some(vec![b'a', 0xff]),
        })
        .await
        .unwrap();
    let out = ok(
        &lab,
        "get",
        json!({"dict": "d", "prefix": "he", "with_payloads": true}),
    )
    .await;
    assert_eq!(out["suggestions"][0]["payload"], "a\u{fffd}");
    lab.stop().await;
}

#[tokio::test]
async fn options_reach_the_server() {
    let lab = Lab::start().await;
    let score_of = |prefix: &'static str| {
        let lab = &lab;
        async move {
            let body = json!({"dict": "d", "prefix": prefix, "with_scores": true});
            ok(lab, "get", body).await["suggestions"][0]["score"]
                .as_f64()
                .unwrap()
        }
    };
    let add = |text: &'static str, score: f64, incr: bool| {
        let lab = &lab;
        async move {
            let body = json!({"dict": "d", "text": text, "score": score, "incr": incr});
            ok(lab, "add", body).await
        }
    };

    // incr adds to the score; without it the score is replaced.
    add("hello", 2.0, false).await;
    let once = score_of("hel").await;
    add("hello", 2.0, true).await;
    assert!((score_of("hel").await / once - 2.0).abs() < 1e-3);
    add("hello", 2.0, false).await;
    assert!((score_of("hel").await / once - 1.0).abs() < 1e-3);

    // fuzzy finds a string one edit away.
    assert!(texts(&lab, json!({"dict": "d", "prefix": "hxl"}))
        .await
        .is_empty());
    assert_eq!(
        texts(&lab, json!({"dict": "d", "prefix": "hxl", "fuzzy": true})).await,
        ["hello"]
    );

    // max: 5 without it, and one below 1 is the server's error.
    for text in ["help01", "help02", "help03", "help04", "help05", "help06"] {
        add(text, 1.0, false).await;
    }
    for (max, count) in [(json!(null), 5), (json!(2), 2), (json!(50), 7)] {
        let body = json!({"dict": "d", "prefix": "hel", "max": max});
        assert_eq!(texts(&lab, body).await.len(), count, "max {max}");
    }
    let (status, out) = post(&lab, "get", json!({"dict": "d", "prefix": "hel", "max": 0})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    assert!(out["error"].as_str().unwrap().contains("max"), "{out}");

    // trim drops what scores far below the best.
    add("helium", 1000.0, false).await;
    assert_eq!(
        texts(&lab, json!({"dict": "d", "prefix": "hel", "trim": true})).await,
        ["helium"]
    );
    assert_eq!(
        texts(&lab, json!({"dict": "d", "prefix": "hel"}))
            .await
            .len(),
        5
    );
    lab.stop().await;
}

#[tokio::test]
async fn fill_from_a_tag_field() {
    let lab = Lab::start().await;
    create_index(&lab).await;
    lab.hset("doc:1", &[("title", "one"), ("tags", "guitar,guide")])
        .await;
    lab.hset("doc:2", &[("title", "two"), ("tags", "guide,piano")])
        .await;

    let body = json!({"dict": "tags", "index": "docs", "field": "tags"});
    assert_eq!(
        ok(&lab, "fill", body.clone()).await,
        json!({"values": 3, "size": 3})
    );
    assert_eq!(
        texts(&lab, json!({"dict": "tags", "prefix": "gui"})).await,
        ["guide", "guitar"]
    );
    assert_eq!(
        texts(&lab, json!({"dict": "tags", "prefix": "pi"})).await,
        ["piano"]
    );
    // Filling again adds nothing, and other strings of the dictionary stay.
    ok(
        &lab,
        "add",
        json!({"dict": "tags", "text": "own", "score": 1}),
    )
    .await;
    assert_eq!(
        ok(&lab, "fill", body).await,
        json!({"values": 3, "size": 4})
    );

    // What TagValues refuses is refused here too.
    for (index, field) in [("docs", "title"), ("nope", "tags")] {
        let body = json!({"dict": "other", "index": index, "field": field});
        let (status, out) = post(&lab, "fill", body).await;
        assert!(status.is_client_error(), "{index} {field}: {status} {out}");
        assert!(out["error"].is_string(), "{out}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn fill_takes_at_most_5000_values() {
    let lab = Lab::start().await;
    create_index(&lab).await;
    let tags = |count: usize| {
        (0..count)
            .map(|i| format!("tag{i}"))
            .collect::<Vec<_>>()
            .join(",")
    };
    let body = json!({"dict": "tags", "index": "docs", "field": "tags"});

    lab.hset("doc:1", &[("tags", &tags(5001))]).await;
    let (status, out) = post(&lab, "fill", body.clone()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    assert!(out["error"].as_str().unwrap().contains("5000"), "{out}");
    // Nothing was added.
    assert_eq!(
        ok(&lab, "len", json!({"dict": "tags"})).await,
        json!({"len": 0})
    );

    lab.hset("doc:1", &[("tags", &tags(5000))]).await;
    assert_eq!(
        ok(&lab, "fill", body).await,
        json!({"values": 5000, "size": 5000})
    );
    lab.stop().await;
}

#[tokio::test]
async fn a_hash_is_not_a_dictionary() {
    let lab = Lab::start().await;
    create_index(&lab).await;
    lab.hset("doc:1", &[("tags", "guide")]).await;
    let expected = lab
        .client()
        .await
        .suggest_len(rations_server::pb::SuggestLenRequest {
            dict: "doc:1".into(),
        })
        .await
        .unwrap_err();
    let expected = format!("{:?}: {}", expected.code(), expected.message());
    assert!(expected.starts_with("FailedPrecondition: "), "{expected}");
    for (call, body) in [
        ("add", json!({"dict": "doc:1", "text": "hello", "score": 1})),
        ("get", json!({"dict": "doc:1", "prefix": "he"})),
        ("delete", json!({"dict": "doc:1", "text": "hello"})),
        ("len", json!({"dict": "doc:1"})),
        (
            "fill",
            json!({"dict": "doc:1", "index": "docs", "field": "tags"}),
        ),
    ] {
        let (status, out) = post(&lab, call, body).await;
        assert!(!status.is_success(), "{call}: {status}");
        assert_eq!(out["error"], expected.as_str(), "{call}");
    }
    assert!(lab.hash_exists("doc:1").await);
    lab.stop().await;
}

#[tokio::test]
async fn wrong_bodies_are_400s_before_any_call() {
    let lab = Lab::start().await;
    for (call, body, text) in [
        ("add", json!({"text": "a", "score": 1}), "a dictionary name"),
        ("add", json!({"dict": "d", "score": 1}), "a text"),
        ("add", json!({"dict": "d", "text": "a"}), "a score"),
        (
            "get",
            json!({"dict": "", "prefix": "he"}),
            "a dictionary name",
        ),
        ("get", json!({"dict": "d"}), "a prefix"),
        ("delete", json!({"dict": "d"}), "a text"),
        ("len", json!({}), "a dictionary name"),
        ("fill", json!({"dict": "d", "field": "f"}), "an index name"),
        ("fill", json!({"dict": "d", "index": "i"}), "a field"),
        ("len", json!({"dict": "d", "dikt": 1}), "dikt"),
        ("len", json!(["d"]), "expected a JSON object"),
    ] {
        let (status, out) = post(&lab, call, body.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{call} {body}: {out}");
        assert!(
            out["error"].as_str().unwrap().contains(text),
            "{call} {body}: {out}"
        );
    }
    lab.stop().await;
}

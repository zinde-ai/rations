//! Edge cases of the dataset routes: a drop never deletes a key outside the prefixes, whatever
//! the prefixes look like, and never less than every key under them.

use crate::lab_support::Lab;
use axum::http::StatusCode;
use rations_server::pb;
use serde_json::{json, Value};

const PREVIEW: &str = "/api/datasets/preview-drop";
const DROP: &str = "/api/datasets/drop";

/// Creates an index with one text field `title`, with the typed client.
async fn index(lab: &Lab, name: &str, prefixes: &[&str]) {
    lab.client()
        .await
        .create_index(pb::CreateIndexRequest {
            name: name.into(),
            prefixes: prefixes.iter().map(|p| (*p).to_owned()).collect(),
            fields: vec![pb::IndexField {
                name: "title".into(),
                r#type: pb::IndexFieldType::Text.into(),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .unwrap();
}

async fn write(lab: &Lab, keys: &[&str]) {
    for key in keys {
        lab.hset(key, &[("title", "x")]).await;
    }
}

async fn suggestion(lab: &Lab, dict: &str) {
    lab.client()
        .await
        .suggest_add(pb::SuggestAddRequest {
            dict: dict.into(),
            text: "alien".into(),
            score: 1.0,
            ..Default::default()
        })
        .await
        .unwrap();
}

/// Calls a drop route that must answer 200.
async fn ok(lab: &Lab, route: &str, prefixes: &[&str]) -> Value {
    let body = json!({ "prefixes": prefixes });
    let (status, out) = lab.call("POST", route, Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{route} {prefixes:?}: {out}");
    out
}

/// `[prefixes, [[index name, num_docs]]]` of every dataset.
async fn datasets(lab: &Lab) -> Value {
    let (status, out) = lab.call("GET", "/api/datasets", None).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    out["datasets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| {
            let indexes: Vec<Value> = d["indexes"]
                .as_array()
                .unwrap()
                .iter()
                .map(|i| json!([i["name"], i["num_docs"]]))
                .collect();
            json!([d["prefixes"], indexes])
        })
        .collect()
}

/// Every key of the server, sorted.
async fn keys(lab: &Lab) -> Vec<String> {
    let mut keys = lab
        .client()
        .await
        .list_keys(pb::ListKeysRequest {
            pattern: "*".into(),
        })
        .await
        .unwrap()
        .into_inner()
        .keys;
    keys.sort();
    keys
}

#[tokio::test]
async fn an_alias_is_no_dataset_and_a_drop_kills_only_aliases_of_its_indexes() {
    let lab = Lab::start().await;
    index(&lab, "movies", &["movies:"]).await;
    index(&lab, "songs", &["songs:"]).await;
    write(&lab, &["movies:1", "songs:1"]).await;
    for (alias, target) in [("films", "movies"), ("music", "songs")] {
        let body = json!({ "index": target });
        let (status, out) = lab
            .call("POST", &format!("/api/lab/aliases/{alias}"), Some(body))
            .await;
        assert!(status.is_success(), "{status} {out}");
    }
    assert_eq!(
        datasets(&lab).await,
        json!([[["movies:"], [["movies", 1]]], [["songs:"], [["songs", 1]]]])
    );
    let out = ok(&lab, DROP, &["movies:"]).await;
    assert_eq!(out["indexes"], json!(["movies"]));

    // The dangling alias neither breaks the list nor resolves; the other one still works.
    assert_eq!(datasets(&lab).await, json!([[["songs:"], [["songs", 1]]]]));
    let (status, _) = lab.call("GET", "/api/lab/indexes/films", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, out) = lab.call("GET", "/api/lab/indexes/music", None).await;
    assert_eq!((status, &out["num_docs"]), (StatusCode::OK, &json!(1)));
    assert_eq!(keys(&lab).await, ["songs:1"]);
    lab.stop().await;
}

#[tokio::test]
async fn repeated_reordered_and_nested_prefixes_count_each_key_once() {
    let lab = Lab::start().await;
    index(&lab, "one", &["a:", "a:b:", "c:"]).await;
    index(&lab, "two", &["c:", "a:b:", "a:", "c:"]).await;
    write(&lab, &["a:1", "a:b:1", "a:b:2", "c:1", "a", "b:1"]).await;
    assert_eq!(
        datasets(&lab).await,
        json!([[["a:", "a:b:", "c:"], [["one", 4], ["two", 4]]]])
    );
    let body = ["c:", "a:", "c:", "a:b:", "a:"];
    let out = ok(&lab, PREVIEW, &body).await;
    assert_eq!(out["keys"], 4, "{out}");
    assert_eq!(out["prefixes"], json!(["a:", "a:b:", "c:"]));
    assert_eq!(out["overlapping"], json!([]));
    assert_eq!(
        ok(&lab, DROP, &body).await,
        json!({"prefixes": ["a:", "a:b:", "c:"], "indexes": ["one", "two"], "deleted_keys": 4})
    );
    assert_eq!(keys(&lab).await, ["a", "b:1"]);
    lab.stop().await;
}

#[tokio::test]
async fn a_drop_beside_wider_and_narrower_datasets_keeps_their_indexes_and_other_keys() {
    let lab = Lab::start().await;
    index(&lab, "every", &["", "m:"]).await;
    index(&lab, "wide", &["m"]).await;
    index(&lab, "mid", &["m:"]).await;
    index(&lab, "deep", &["m:old:"]).await;
    write(&lab, &["m", "m1", "m:", "m:1", "m:old", "m:old:1", "z"]).await;

    // The narrow one first: only its own key goes.
    assert_eq!(ok(&lab, DROP, &["m:old:"]).await["deleted_keys"], 1);
    assert_eq!(keys(&lab).await, ["m", "m1", "m:", "m:1", "m:old", "z"]);

    // Then the middle one, with a narrower dataset inside it: that index stays, empty.
    index(&lab, "deep", &["m:old:"]).await;
    write(&lab, &["m:old:2"]).await;
    let out = ok(&lab, DROP, &["m:"]).await;
    assert_eq!(
        (&out["indexes"], &out["deleted_keys"]),
        (&json!(["mid"]), &json!(4))
    );
    assert_eq!(keys(&lab).await, ["m", "m1", "z"]);
    assert_eq!(
        datasets(&lab).await,
        json!([
            [[], [["every", 3]]],
            [["m"], [["wide", 2]]],
            [["m:old:"], [["deep", 0]]],
        ])
    );
    lab.stop().await;
}

#[tokio::test]
async fn unicode_and_odd_prefixes_match_only_themselves() {
    let lab = Lab::start().await;
    // Composed and decomposed e-acute, letters sharing their first UTF-8 byte, glob closers and
    // negation, a trailing backslash, control characters, letter case.
    let prefixes = [
        "\u{e9}", "e\u{301}", "\u{e8}", "日本:", "🎬*", "[^a]", "^]-", "p\\", "\n\t", "q?*[\\",
        "Up:",
    ];
    let mut left: Vec<String> = [
        "e", "\u{ea}1", "日", "日木:1", "🎬1", "🎭*1", "b", "p", "p1", "\n", "up:1", "qxyz\\1", "a",
    ]
    .map(str::to_owned)
    .to_vec();
    for (n, prefix) in prefixes.iter().enumerate() {
        index(&lab, &format!("i{n}"), &[prefix]).await;
        left.push(format!("{prefix}1"));
        left.push(format!("{prefix}*日"));
    }
    left.sort();
    for key in &left {
        lab.hset(key, &[("title", "x")]).await;
    }
    for prefix in prefixes {
        assert_eq!(ok(&lab, PREVIEW, &[prefix]).await["keys"], 2, "{prefix:?}");
        assert_eq!(
            ok(&lab, DROP, &[prefix]).await["deleted_keys"],
            2,
            "{prefix:?}"
        );
        left.retain(|key| !key.starts_with(prefix));
        assert_eq!(keys(&lab).await, left, "{prefix:?}");
    }
    assert_eq!(left.len(), 13);
    lab.stop().await;
}

#[tokio::test]
async fn malformed_bodies_are_json_400s_and_drop_nothing() {
    let lab = Lab::start().await;
    index(&lab, "movies", &["movies:"]).await;
    write(&lab, &["movies:1", "null"]).await;
    let bodies: [&[u8]; 12] = [
        b"",
        b"null",
        b"[]",
        b"{",
        br#"{"prefixes": null}"#,
        br#"{"prefixes": ["movies:", null]}"#,
        br#"{"prefixes": ["movies:", 1]}"#,
        br#"{"prefixes": [["movies:"]]}"#,
        br#"{"prefixes": ["movies:"], "prefixes": ["movies:"]}"#,
        br#"{"prefixes": ["movies:"], "force": true}"#,
        br#"{"prefixes": ["movies:"]} x"#,
        b"{\"prefixes\": [\"movies:\xff\"]}",
    ];
    let headers = [("x-playground", "1"), ("content-type", "application/json")];
    for route in [PREVIEW, DROP] {
        for body in bodies {
            let shown = String::from_utf8_lossy(body);
            let (status, out) = lab
                .request_bytes("POST", route, &headers, body.to_vec())
                .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{route} {shown}: {out}");
            assert!(out["error"].is_string(), "{route} {shown}: {out}");
        }
    }
    assert_eq!(keys(&lab).await, ["movies:1", "null"]);
    assert_eq!(
        datasets(&lab).await,
        json!([[["movies:"], [["movies", 1]]]])
    );
    lab.stop().await;
}

#[tokio::test]
async fn an_empty_dataset_and_one_with_only_suggestions_can_be_dropped() {
    let lab = Lab::start().await;
    index(&lab, "empty", &["empty:"]).await;
    index(&lab, "words", &["words:"]).await;
    for dict in ["words:titles", "words", "other:titles"] {
        suggestion(&lab, dict).await;
    }
    assert_eq!(ok(&lab, PREVIEW, &["empty:"]).await["keys"], 0);
    assert_eq!(
        ok(&lab, DROP, &["empty:"]).await,
        json!({"prefixes": ["empty:"], "indexes": ["empty"], "deleted_keys": 0})
    );
    // No document, but the dictionary under the prefix counts and goes.
    assert_eq!(datasets(&lab).await, json!([[["words:"], [["words", 0]]]]));
    assert_eq!(ok(&lab, PREVIEW, &["words:"]).await["keys"], 1);
    assert_eq!(ok(&lab, DROP, &["words:"]).await["deleted_keys"], 1);
    assert_eq!(keys(&lab).await, ["other:titles", "words"]);
    assert_eq!(datasets(&lab).await, json!([]));
    lab.stop().await;
}

#[tokio::test]
async fn long_keys_are_all_deleted() {
    let lab = Lab::start().await;
    index(&lab, "long", &["long:"]).await;
    // 500 of these keys are more than the 4 MiB a gRPC server takes in one message by default.
    let tail = "k".repeat(10_000);
    let mut client = lab.client().await;
    for n in 0..500 {
        client
            .hash_set(pb::HashSetRequest {
                key: format!("long:{n}:{tail}"),
                fields: vec![pb::Field {
                    name: "title".into(),
                    value: b"x".to_vec(),
                }],
            })
            .await
            .unwrap();
    }
    write(&lab, &["other"]).await;
    assert_eq!(ok(&lab, PREVIEW, &["long:"]).await["keys"], 500);
    assert_eq!(ok(&lab, DROP, &["long:"]).await["deleted_keys"], 500);
    assert_eq!(keys(&lab).await, ["other"]);
    lab.stop().await;
}

#[tokio::test]
async fn concurrent_drops_of_one_dataset_leave_nothing_of_it_and_all_of_the_other() {
    let lab = Lab::start().await;
    for name in ["a", "b", "c"] {
        index(&lab, name, &["m:"]).await;
    }
    index(&lab, "other", &["n:"]).await;
    for n in 0..200 {
        write(&lab, &[&format!("m:{n}")]).await;
    }
    write(&lab, &["n:1", "m"]).await;
    let body = Some(json!({"prefixes": ["m:"]}));
    let answers = tokio::join!(
        lab.call("POST", DROP, body.clone()),
        lab.call("POST", DROP, body.clone()),
        lab.call("POST", DROP, body.clone()),
        lab.call("GET", "/api/datasets", None),
    );
    let mut deleted = 0;
    for (status, out) in [answers.0, answers.1, answers.2] {
        if status == StatusCode::NOT_FOUND {
            continue;
        }
        assert_eq!(status, StatusCode::OK, "{out}");
        deleted += out["deleted_keys"].as_u64().unwrap();
    }
    assert_eq!(answers.3 .0, StatusCode::OK, "{}", answers.3 .1);
    assert_eq!(keys(&lab).await, ["m", "n:1"]);
    assert_eq!(datasets(&lab).await, json!([[["n:"], [["other", 1]]]]));
    // Together they report every key exactly once. An index may be named by more than one: the
    // server answers OK to a drop that finds the index just gone.
    assert_eq!(deleted, 200);
    lab.stop().await;
}

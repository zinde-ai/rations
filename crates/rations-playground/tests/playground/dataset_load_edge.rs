//! Edge cases of `POST /api/datasets/import/load`: odd ids and prefixes, rows that differ, repeated
//! loads, long lists of skipped rows, and jobs that meet.

use std::collections::{BTreeMap, BTreeSet};

use crate::lab_support::Lab;
use axum::http::StatusCode;
use rations_server::pb;
use serde_json::{json, Value};

const LOAD: &str = "/api/datasets/import/load";

/// A load that must answer 200 with a finished job.
async fn load(lab: &Lab, body: Value) -> Value {
    let (status, job) = lab.call("POST", LOAD, Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{job}");
    assert_eq!(job["state"], "done", "{job}");
    job
}

/// `total`, `done`, `rejected` and `skipped_count` of a job.
fn counts(job: &Value) -> [u64; 4] {
    ["total", "done", "rejected", "skipped_count"].map(|name| job[name].as_u64().unwrap())
}

/// The line and key of every skipped row a job lists.
fn skipped(job: &Value) -> Vec<(u64, Option<&str>)> {
    let rows = job["skipped"].as_array().unwrap().iter();
    rows.map(|row| (row["line"].as_u64().unwrap(), row["key"].as_str()))
        .collect()
}

/// Every key on the server, read behind the playground's back.
async fn keys(lab: &Lab) -> BTreeSet<String> {
    let request = pb::ListKeysRequest {
        pattern: "*".into(),
    };
    let reply = lab.client().await.list_keys(request).await.unwrap();
    reply.into_inner().keys.into_iter().collect()
}

async fn hash(lab: &Lab, key: &str) -> BTreeMap<String, String> {
    let request = pb::HashKeyRequest { key: key.into() };
    let reply = lab.client().await.hash_get_all(request).await.unwrap();
    let fields = reply.into_inner().fields.into_iter();
    fields
        .map(|f| (f.name, String::from_utf8(f.value).unwrap()))
        .collect()
}

fn fields(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    let pairs = pairs.iter();
    pairs
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect()
}

#[tokio::test]
async fn ids_and_prefixes_are_text_as_written() {
    let lab = Lab::start().await;
    let long = "k".repeat(100_000);
    let ids = [
        "a/b/../c",
        " a b ",
        " ",
        "*",
        "a?[b-c]\\",
        "ключ 🗝",
        // The same letter, composed and not: two ids.
        "\u{e9}",
        "e\u{301}",
        "A",
        "a",
        "line\nbreak\t\u{0}",
        "{tag}:\"%2F\"",
        &long,
    ];
    let text: String = ids
        .iter()
        .map(|id| json!({"id": id, "t": format!("<{id}>")}).to_string() + "\n")
        .collect();
    let mut want = BTreeSet::new();
    for prefix in ["m:", " ", "*", "a[^x]?/\\", "данные 🗂:", "{x}\n"] {
        let body = json!({"text": text, "prefix": prefix, "id_column": "id"});
        let job = load(&lab, body).await;
        let all = ids.len() as u64;
        assert_eq!(counts(&job), [all, all, 0, 0], "{prefix:?}");
        want.extend(ids.map(|id| format!("{prefix}{id}")));
        for id in ids {
            let key = format!("{prefix}{id}");
            let title = format!("<{id}>");
            assert!(hash(&lab, &key).await == fields(&[("id", id), ("t", &title)]));
        }
    }
    assert!(keys(&lab).await == want);
    lab.stop().await;
}

#[tokio::test]
async fn an_id_that_is_no_string_is_its_text() {
    let lab = Lab::start().await;
    let text = r#"[
{"id": 1, "n": "a"},
{"id": 1.0, "n": "b"},
{"id": 1e0, "n": "c"},
{"id": "01", "n": "d"},
{"id": "1", "n": "the text of line 2"},
{"id": 12345678901234567890123, "n": "e"},
{"id": true, "n": "f"},
{"id": ["x", null, "y"], "n": "g"},
{"id": "x,y", "n": "the text of line 9"},
{"id": {"b": 1, "a": [2]}, "n": "h"},
{"id": null, "n": "null"},
{"id": [], "n": "empty list"},
{"id": [""], "n": "list of an empty text"},
{"id": 5, "n": "x", "id": 6}
]"#;
    let job = load(
        &lab,
        json!({"text": text, "prefix": "i:", "id_column": "id"}),
    )
    .await;
    assert_eq!(counts(&job), [9, 9, 0, 5]);
    assert_eq!(
        skipped(&job),
        [
            (6, Some("i:1")),
            (10, Some("i:x,y")),
            (12, None),
            (13, None),
            (14, None)
        ]
    );
    assert_eq!(
        job["skipped"][1]["reason"],
        "the id is already used on line 9"
    );
    let ids = [
        "1",
        "1.0",
        "1e0",
        "01",
        "12345678901234567890123",
        "true",
        "x,y",
        "{\"b\":1,\"a\":[2]}",
        "6",
    ];
    assert_eq!(keys(&lab).await, ids.map(|id| format!("i:{id}")).into());
    assert_eq!(hash(&lab, "i:1").await["n"], "a");
    lab.stop().await;
}

#[tokio::test]
async fn rows_keep_only_the_columns_they_have() {
    let lab = Lab::start().await;
    // A CSV row with nothing but its id is a hash; one with nothing at all is not.
    let text = "id,a,b\n1,,\n,,\n,x,\n";
    let body = json!({"text": text, "prefix": "c:", "id_column": "id"});
    let job = load(&lab, body).await;
    assert_eq!(counts(&job), [1, 1, 0, 2]);
    assert_eq!(skipped(&job), [(3, None), (4, None)]);
    assert_eq!(hash(&lab, "c:1").await, fields(&[("id", "1")]));

    // JSON rows need not have the same fields, and an empty text is a value.
    let text = "{\"a\": 1, \"id\": \"x\"}\n{\"id\": \"y\", \"ü b\": {\"c\": [ ]}}\n\
                {\"z\": \"\", \"a\": null, \"id\": \"z\"}\n";
    let body = json!({"text": text, "prefix": "j:", "id_column": "id"});
    let job = load(&lab, body).await;
    assert_eq!(counts(&job), [3, 3, 0, 0]);
    assert_eq!(hash(&lab, "j:x").await, fields(&[("a", "1"), ("id", "x")]));
    assert_eq!(
        hash(&lab, "j:y").await,
        fields(&[("id", "y"), ("ü b", "{\"c\":[]}")])
    );
    assert_eq!(hash(&lab, "j:z").await, fields(&[("id", "z"), ("z", "")]));

    // A text without rows is a job without work.
    for text in ["id,a\n", "[]"] {
        let job = load(&lab, json!({"text": text, "prefix": "e:"})).await;
        assert_eq!(counts(&job), [0, 0, 0, 0], "{text:?}");
    }
    assert_eq!(keys(&lab).await.len(), 4);
    lab.stop().await;
}

#[tokio::test]
async fn a_second_load_updates_the_same_hashes() {
    let lab = Lab::start().await;
    let index = json!({
        "name": "m", "prefixes": ["m:"], "fields": [{"name": "t", "type": "text"}],
    });
    let (status, out) = lab.call("POST", "/api/lab/indexes", Some(index)).await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    let body = |text: &str| json!({"text": text, "prefix": "m:", "id_column": "id"});
    let text = "id,t,u\n1,alien,x\n2,heat,y\n";
    for _ in 0..2 {
        assert_eq!(counts(&load(&lab, body(text)).await), [2, 2, 0, 0]);
    }
    assert_eq!(keys(&lab).await.len(), 2);
    // An empty cell does not clear what is there, and a field of someone else stays.
    lab.hset("m:1", &[("mine", "1")]).await;
    load(&lab, body("id,t,u\n1,arrival,\n")).await;
    assert_eq!(
        hash(&lab, "m:1").await,
        fields(&[("id", "1"), ("t", "arrival"), ("u", "x"), ("mine", "1")])
    );
    let (_, index) = lab.call("GET", "/api/lab/indexes/m", None).await;
    assert_eq!(index["num_docs"], 2, "{index}");
    for (query, total) in [("alien", 0), ("arrival", 1), ("heat", 1)] {
        let search = json!({"index": "m", "query": query});
        let (_, found) = lab.call("POST", "/api/lab/search", Some(search)).await;
        assert_eq!(found["total"], total, "{query}: {found}");
    }
    lab.stop().await;
}

/// Refused rows come back in any order and mix with the rows skipped before the first call.
#[tokio::test]
async fn the_first_hundred_skipped_rows_are_by_line_whoever_refused_them() {
    let lab = Lab::start().await;
    let index = json!({
        "name": "s", "prefixes": ["s:"], "fields": [{"name": "n", "type": "numeric"}],
    });
    let (status, out) = lab.call("POST", "/api/lab/indexes", Some(index)).await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    // Of every four lines: written, refused by the server, broken, a used id.
    let mut text = String::from("id,n\n");
    for i in 0..200 {
        text += &format!("{i},1\nr{i},many\nbad\n{i},2\n");
    }
    let body = json!({"text": text, "prefix": "s:", "id_column": "id"});
    let job = load(&lab, body).await;
    assert_eq!(counts(&job), [400, 200, 200, 600]);
    let want: Vec<_> = (0..200)
        .flat_map(|i| {
            [
                (4 * i + 3, Some(format!("s:r{i}"))),
                (4 * i + 4, None),
                (4 * i + 5, Some(format!("s:{i}"))),
            ]
        })
        .take(100)
        .collect();
    let want: Vec<_> = want.iter().map(|(l, k)| (*l, k.as_deref())).collect();
    assert_eq!(skipped(&job), want);
    // The job says the same when it is asked again.
    let uri = format!("/api/data/jobs/{}", job["id"]);
    let (_, again) = lab.call("GET", &uri, None).await;
    assert_eq!(again["skipped"], job["skipped"]);
    assert_eq!(keys(&lab).await.len(), 200);
    assert_eq!(hash(&lab, "s:7").await["n"], "1");
    lab.stop().await;
}

#[tokio::test]
async fn of_loads_and_other_jobs_started_together_one_runs() {
    let lab = Lab::start().await;
    let text = format!("a\n{}", "x\n".repeat(500));
    let body = |prefix: &str| Some(json!({"text": text, "prefix": prefix}));
    let index =
        json!({"name": "logs", "prefixes": ["logs:"], "fields": [{"name": "a", "type": "text"}]});
    let (status, out) = lab.call("POST", "/api/lab/indexes", Some(index)).await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    let generate = "/api/datasets/generate/load";
    let (a, b, c, d) = tokio::join!(
        lab.call("POST", LOAD, body("a:")),
        lab.call("POST", LOAD, body("b:")),
        lab.call(
            "POST",
            generate,
            Some(json!({"index": "logs", "count": 500}))
        ),
        lab.call("POST", "/api/data/seed", Some(json!({"count": 500}))),
    );
    let answers = [a, b, c, d];
    // Reading a text takes a moment, so a job may be over before the next one asks: what counts
    // is that each call either ran as a whole or was refused as a whole.
    let ran = |i: usize| answers[i].0 == StatusCode::OK;
    for (status, out) in &answers {
        assert!([StatusCode::OK, StatusCode::CONFLICT].contains(status));
        assert_eq!(out["error"].is_string(), *status == StatusCode::CONFLICT);
    }
    assert!((0..4).any(ran));
    let keys = keys(&lab).await;
    for (i, prefix) in ["a:", "b:", "logs:"].into_iter().enumerate() {
        let count = keys.iter().filter(|key| key.starts_with(prefix)).count();
        assert_eq!(count, if ran(i) { 500 } else { 0 }, "{prefix}");
    }
    // A refused text or a finished job does not hold up the next load.
    let bad = json!({"text": "a\n1\n", "prefix": "x:", "id_column": "b"});
    let (status, _) = lab.call("POST", LOAD, Some(bad)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    load(&lab, body("after:").unwrap()).await;
    lab.stop().await;
}

/// A refused row is skipped whatever its id says: the server's reason quotes the key, and the
/// words in it must not change what kind of error it is.
#[tokio::test]
async fn a_refused_row_whose_id_reads_like_another_error_is_skipped() {
    let lab = Lab::start().await;
    let index = json!({
        "name": "n", "prefixes": ["n:"], "fields": [{"name": "n", "type": "numeric"}],
    });
    let (status, out) = lab.call("POST", "/api/lab/indexes", Some(index)).await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    let text = "id,n\n1,1\nfile already exists,many\n3,3\n";
    let body = json!({"text": text, "prefix": "n:", "id_column": "id"});
    let job = load(&lab, body).await;
    assert_eq!(counts(&job), [3, 2, 1, 1]);
    assert_eq!(skipped(&job), [(3, Some("n:file already exists"))]);
    lab.stop().await;
}

#[tokio::test]
async fn a_row_too_large_for_a_message_is_skipped() {
    let lab = Lab::start().await;
    let large = "x".repeat(4 * 1024 * 1024);
    let text = format!("id,t\n1,a\n2,{large}\n3,c\n");
    let body = json!({"text": text, "prefix": "b:", "id_column": "id"});
    let job = load(&lab, body).await;
    assert_eq!(counts(&job), [3, 2, 1, 1]);
    assert_eq!(skipped(&job), [(3, Some("b:2"))]);
    let reason = job["skipped"][0]["reason"].as_str().unwrap();
    assert!(reason.contains("4 MiB"), "{reason}");
    assert_eq!(keys(&lab).await, ["b:1", "b:3"].map(String::from).into());
    lab.stop().await;
}

#[tokio::test]
async fn a_row_over_a_key_of_another_type_is_skipped() {
    let lab = Lab::start().await;
    let request = pb::SuggestAddRequest {
        dict: "d:2".into(),
        text: "hello".into(),
        score: 1.0,
        ..Default::default()
    };
    lab.client().await.suggest_add(request).await.unwrap();
    let body = json!({"text": "id,t\n1,a\n2,b\n3,c\n", "prefix": "d:", "id_column": "id"});
    let job = load(&lab, body).await;
    assert_eq!(counts(&job), [3, 2, 1, 1]);
    assert_eq!(skipped(&job), [(3, Some("d:2"))]);
    let reason = job["skipped"][0]["reason"].as_str().unwrap();
    assert!(!reason.is_empty());
    for key in ["d:1", "d:3"] {
        assert!(lab.hash_exists(key).await, "{key}");
    }
    let request = pb::SuggestLenRequest { dict: "d:2".into() };
    let left = lab.client().await.suggest_len(request).await.unwrap();
    assert_eq!(left.into_inner().len, 1);
    lab.stop().await;
}

/// Thousands of refused rows, over many calls: each is matched to its own line.
#[tokio::test]
async fn thousands_of_refused_rows_are_counted_and_matched() {
    let lab = Lab::start().await;
    let index = json!({
        "name": "t", "prefixes": ["t:"], "fields": [{"name": "n", "type": "numeric"}],
    });
    let (status, out) = lab.call("POST", "/api/lab/indexes", Some(index)).await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    let rows = (0..5_000).map(|i| format!("{i},{}\n", if i % 5 == 0 { "1" } else { "many" }));
    let text = format!("id,n\n{}", rows.collect::<String>());
    let body = json!({"text": text, "prefix": "t:", "id_column": "id"});
    let job = load(&lab, body).await;
    assert_eq!(counts(&job), [5_000, 1_000, 4_000, 4_000]);
    let want: Vec<_> = (0..5_000)
        .filter(|i| i % 5 != 0)
        .map(|i| (i + 2, format!("t:{i}")))
        .take(100)
        .collect();
    let want: Vec<_> = want.iter().map(|(l, k)| (*l, Some(k.as_str()))).collect();
    assert_eq!(skipped(&job), want);
    assert_eq!(keys(&lab).await.len(), 1_000);
    lab.stop().await;
}

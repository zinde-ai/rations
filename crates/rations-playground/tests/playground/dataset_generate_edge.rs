//! Edge cases of the routes that write, change and delete sample rows: they touch only the keys
//! `<prefix><number>`, whatever the prefix looks like and whatever else is on the server.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use crate::lab_support::Lab;
use axum::http::StatusCode;
use rations_playground::dataset::example::EXAMPLES;
use rations_playground::dataset::generate::Rows;
use rations_playground::lab::index::FieldJson;
use rations_server::pb;
use serde_json::{json, Value};

/// Calls `/api/datasets/generate/{path}`.
async fn call(lab: &Lab, path: &str, body: Value) -> (StatusCode, Value) {
    let uri = format!("/api/datasets/generate/{path}");
    lab.call("POST", &uri, Some(body)).await
}

/// Like [`call`], for a job that must finish; gives how many operations it did.
async fn done(lab: &Lab, path: &str, body: Value) -> u64 {
    let (status, job) = call(lab, path, body).await;
    assert_eq!(status, StatusCode::OK, "{path}: {job}");
    assert_eq!(
        (&job["state"], &job["rejected"]),
        (&json!("done"), &json!(0)),
        "{path}: {job}"
    );
    assert_eq!(job["done"], job["total"], "{path}: {job}");
    job["done"].as_u64().unwrap()
}

/// Makes an index over `prefixes` (none means every key) with one text field.
async fn make(lab: &Lab, name: &str, prefixes: Value, field: &str) {
    let fields = json!([{"name": field, "type": "text"}]);
    let body = json!({"name": name, "prefixes": prefixes, "fields": fields});
    let (status, out) = lab.call("POST", "/api/lab/indexes", Some(body)).await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
}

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

fn numbered(prefix: &str, numbers: std::ops::Range<u64>) -> BTreeSet<String> {
    numbers.map(|n| format!("{prefix}{n}")).collect()
}

#[tokio::test]
async fn a_load_of_none_leaves_nothing_to_churn() {
    let lab = Lab::start().await;
    make(&lab, "logs", json!(["logs:"]), "message").await;
    let none = json!({"index": "logs", "count": 0});
    assert_eq!(done(&lab, "load", none).await, 0);
    let (status, out) = call(&lab, "churn", json!({"index": "logs"})).await;
    assert_eq!(status, StatusCode::CONFLICT, "{out}");
    assert!(keys(&lab).await.is_empty());
    lab.stop().await;
}

#[tokio::test]
async fn a_churn_adds_after_the_highest_number() {
    let lab = Lab::start().await;
    make(&lab, "logs", json!(["logs:"]), "message").await;
    done(&lab, "load", json!({"index": "logs", "count": 30})).await;
    let body = json!({"index": "logs", "update_share": 0, "add": 5, "delete": 0});
    assert_eq!(done(&lab, "churn", body).await, 5);
    assert_eq!(keys(&lab).await, numbered("logs:", 0..35));
    lab.stop().await;
}

#[tokio::test]
async fn churn_leaves_keys_that_are_not_plain_numbers() {
    let lab = Lab::start().await;
    make(&lab, "logs", json!(["logs:"]), "message").await;
    let odd = [
        "logs:",
        "logs:00",
        "logs:05",
        "logs:+5",
        "logs:-5",
        "logs:5 ",
        "logs:5.0",
        "logs:1e3",
        "logs:0x5",
        "logs:5:5",
        "logs:\u{665}",
        "logs:\u{ff15}",
        "logs:18446744073709551616",
        "logs5",
        "LOGS:5",
        "xlogs:5",
    ];
    for key in odd {
        lab.hset(key, &[("message", "mine")]).await;
    }
    // Odd keys alone are nothing to churn.
    let (status, _) = call(&lab, "churn", json!({"index": "logs"})).await;
    assert_eq!(status, StatusCode::CONFLICT);

    done(&lab, "load", json!({"index": "logs", "count": 20})).await;
    let body = json!({"index": "logs", "update_share": 1, "add": 0, "delete": 5});
    assert_eq!(done(&lab, "churn", body).await, 20);
    assert_eq!(keys(&lab).await.len(), odd.len() + 15);
    let body = json!({"index": "logs", "update_share": 1, "add": 0, "delete": u64::MAX});
    assert_eq!(done(&lab, "churn", body).await, 15);
    assert_eq!(keys(&lab).await, odd.map(str::to_owned).into());
    for key in odd {
        assert_eq!(hash(&lab, key).await["message"], "mine", "{key}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn churn_at_the_highest_number_is_refused_and_changes_nothing() {
    let lab = Lab::start().await;
    make(&lab, "all", json!([]), "message").await;
    let highest = format!("logs:{}", u64::MAX);
    lab.hset(&highest, &[("message", "mine")]).await;
    lab.hset("logs:1", &[("message", "mine")]).await;
    let body = json!({"index": "all", "prefix": "logs:", "update_share": 1, "add": 1, "delete": 1});
    let (status, out) = call(&lab, "churn", body).await;
    assert_eq!(status, StatusCode::CONFLICT, "{out}");
    assert!(out["error"].as_str().unwrap().contains("no numbers"));
    assert_eq!(keys(&lab).await.len(), 2);
    assert_eq!(hash(&lab, "logs:1").await["message"], "mine");
    // The refusal does not hold up the next job.
    let body = json!({"index": "all", "prefix": "free:", "count": 1});
    done(&lab, "load", body).await;
    lab.stop().await;
}

#[tokio::test]
async fn a_prefix_is_text_and_not_a_pattern() {
    let lab = Lab::start().await;
    make(&lab, "all", json!([]), "name").await;
    // Each prefix read as a pattern would match the keys of its neighbour.
    for (prefix, neighbour) in [
        ("*", "any:"),
        ("a?c:", "abc:"),
        ("a[bc]:", "ab:"),
        ("a[^x]:", "ac:"),
        ("a\\*:", "a*:"),
        ("a]-[:", "a-:"),
        ("ключ 🗝:", "ключ ?:"),
    ] {
        let theirs: BTreeSet<String> = numbered(neighbour, 0..12);
        for key in &theirs {
            lab.hset(key, &[("name", "theirs")]).await;
        }
        let body = json!({"index": "all", "prefix": prefix, "count": 12});
        done(&lab, "load", body).await;
        let body = json!({
            "index": "all", "prefix": prefix, "update_share": 1, "add": 3, "delete": 12
        });
        assert_eq!(done(&lab, "churn", body).await, 15, "{prefix}");
        let mut want = theirs.clone();
        want.extend(numbered(prefix, 12..15));
        assert_eq!(keys(&lab).await, want, "{prefix}");
        for key in &theirs {
            assert_eq!(hash(&lab, key).await["name"], "theirs", "{prefix} {key}");
        }
        let all = want.into_iter().collect();
        let request = pb::KeysRequest { keys: all };
        lab.client().await.delete_keys(request).await.unwrap();
    }
    lab.stop().await;
}

#[tokio::test]
async fn a_prefix_inside_another_prefix_stays_apart() {
    let lab = Lab::start().await;
    make(&lab, "logs", json!(["logs:"]), "message").await;
    make(&lab, "people", json!(["logs:2:"]), "name").await;
    done(&lab, "load", json!({"index": "logs", "count": 30})).await;
    done(&lab, "load", json!({"index": "people", "count": 30})).await;
    let person = hash(&lab, "logs:2:7").await;

    let body = json!({"index": "logs", "update_share": 0.5, "add": 2, "delete": 100});
    assert_eq!(done(&lab, "churn", body).await, 32);
    let mut want = numbered("logs:2:", 0..30);
    want.extend(numbered("logs:", 30..32));
    assert_eq!(keys(&lab).await, want);
    assert_eq!(hash(&lab, "logs:2:7").await, person);

    let body = json!({"index": "people", "update_share": 0, "add": 0, "delete": 30});
    assert_eq!(done(&lab, "churn", body).await, 30);
    assert_eq!(keys(&lab).await, numbered("logs:", 30..32));
    lab.stop().await;
}

#[tokio::test]
async fn of_jobs_started_together_one_runs() {
    let lab = Lab::start().await;
    make(&lab, "logs", json!(["logs:"]), "message").await;
    make(&lab, "people", json!(["people:"]), "name").await;
    done(&lab, "load", json!({"index": "logs", "count": 5_000})).await;
    // A churn reads the index before it claims its turn, so each job is long enough to still run.
    let churn = json!({"index": "logs", "update_share": 1, "add": 100, "delete": 0});
    let (a, b, c, d) = tokio::join!(
        call(&lab, "churn", churn.clone()),
        call(&lab, "churn", churn),
        call(&lab, "load", json!({"index": "people", "count": 10_000})),
        lab.call("POST", "/api/data/seed", Some(json!({"count": 10_000}))),
    );
    let mut statuses = [a.0, b.0, c.0, d.0];
    statuses.sort();
    let busy = StatusCode::CONFLICT;
    assert_eq!(statuses, [StatusCode::OK, busy, busy, busy]);
    // The next one can start as soon as the answer is there.
    done(&lab, "load", json!({"index": "logs", "count": 1})).await;
    lab.stop().await;
}

/// The keys of one `DeleteKeys` call must fit into a gRPC message (4 MiB), not only be 500.
#[tokio::test]
async fn churn_deletes_keys_with_a_long_prefix() {
    let lab = Lab::start().await;
    make(&lab, "all", json!([]), "message").await;
    let prefix = format!("{}:", "p".repeat(10_000));
    let body = json!({"index": "all", "prefix": prefix, "count": 500});
    done(&lab, "load", body).await;
    let body = json!({
        "index": "all", "prefix": prefix, "update_share": 0, "add": 0, "delete": 500
    });
    assert_eq!(done(&lab, "churn", body).await, 500);
    assert!(keys(&lab).await.is_empty());
    lab.stop().await;
}

const LOAD: &str = "/api/datasets/generate/load";

/// Calls the load route with a raw body.
async fn load_raw(lab: &Lab, body: &str) -> (StatusCode, Value) {
    let headers = [("x-playground", "1"), ("content-type", "application/json")];
    lab.request("POST", LOAD, &headers, Some(body.to_owned()))
        .await
}

#[tokio::test]
async fn a_big_load_runs_as_a_job() {
    let lab = Lab::start().await;
    make(&lab, "logs", json!(["logs:"]), "message").await;
    let (status, job) = call(&lab, "load", json!({"index": "logs", "count": 10_001})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{job}");
    assert_eq!(
        (&job["kind"], &job["total"]),
        (&json!("seed"), &json!(10_001))
    );
    // One job at a time.
    let (status, out) = call(&lab, "load", json!({"index": "logs", "count": 1})).await;
    assert_eq!(status, StatusCode::CONFLICT, "{out}");

    let uri = format!("/api/data/jobs/{}", job["id"]);
    let deadline = Instant::now() + Duration::from_secs(120);
    let job = loop {
        let (status, job) = lab.call("GET", &uri, None).await;
        assert_eq!(status, StatusCode::OK, "{job}");
        if job["state"] != "running" {
            break job;
        }
        assert!(Instant::now() < deadline, "{job}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(
        (&job["state"], &job["done"]),
        (&json!("done"), &json!(10_001))
    );
    assert_eq!(keys(&lab).await.len(), 10_001);
    lab.stop().await;
}

#[tokio::test]
async fn bad_load_bodies_write_nothing() {
    let lab = Lab::start().await;
    make(&lab, "logs", json!(["logs:"]), "message").await;
    for count in [5_000_001, i64::MAX as u64, u64::MAX] {
        let (status, out) = call(&lab, "load", json!({"index": "logs", "count": count})).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{count}: {out}");
        assert!(out["error"].as_str().unwrap().contains("5000000"), "{out}");
    }
    for rest in [
        r#""count": 18446744073709551616"#,
        r#""count": 1e400"#,
        r#""count": -1"#,
        r#""count": 2.5"#,
        r#""count": 3.0"#,
        r#""count": 1e2"#,
        r#""count": "5""#,
        r#""count": true"#,
        r#""count": []"#,
        r#""seed": -1"#,
        r#""seed": 1.5"#,
        r#""seed": "7""#,
        r#""seed": 18446744073709551616"#,
        r#""prefix": 5"#,
        r#""prefix": ["logs:"]"#,
        r#""count": 1, "count": 2"#,
        r#""cuont": 1"#,
    ] {
        let body = format!(r#"{{"index": "logs", {rest}}}"#);
        let (status, out) = load_raw(&lab, &body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {out}");
        assert!(out["error"].is_string(), "{body}: {out}");
    }
    for body in ["", " \n\t ", "not json", "{", "null", "[]", "[1,2,3]"] {
        let (status, out) = load_raw(&lab, body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}: {out}");
        assert!(out["error"].is_string(), "{body:?}: {out}");
    }
    for method in ["GET", "PUT", "DELETE", "PATCH"] {
        let (status, _) = lab.call(method, LOAD, None).await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{method}");
    }
    // Without the marker or a JSON type the guard refuses it, also when nothing would be written.
    for count in [0, 1] {
        let body = json!({"index": "logs", "count": count}).to_string();
        let (status, _) = lab.request("POST", LOAD, &[], Some(body)).await;
        assert!(status.is_client_error(), "{status}");
    }
    assert!(keys(&lab).await.is_empty());
    // A `null` is the same as a name that is left out.
    let body = json!({"index": "logs", "prefix": null, "count": null, "seed": null});
    assert_eq!(done(&lab, "load", body).await, 1_000);
    assert_eq!(keys(&lab).await, numbered("logs:", 0..1_000));
    lab.stop().await;
}

#[tokio::test]
async fn the_same_seed_writes_the_same_rows() {
    let (a, b) = (Lab::start().await, Lab::start().await);
    for lab in [&a, &b] {
        make(lab, "all", json!([]), "description").await;
    }
    let body = |prefix: &str, seed: Value| json!({"index": "all", "prefix": prefix, "count": 30, "seed": seed});
    done(&a, "load", body("x:", json!(77))).await;
    done(&a, "load", body("again:", json!(77))).await;
    done(&b, "load", body("x:", json!(77))).await;
    done(&a, "load", body("default:", Value::Null)).await;
    done(&a, "load", body("one:", json!(1))).await;
    done(&a, "load", body("last:", json!(u64::MAX))).await;
    let mut differing = 0;
    for n in 0..30 {
        let row = hash(&a, &format!("x:{n}")).await;
        assert_eq!(row.len(), 1);
        assert_eq!(row, hash(&a, &format!("again:{n}")).await, "{n}");
        assert_eq!(row, hash(&b, &format!("x:{n}")).await, "{n}");
        let one = hash(&a, &format!("one:{n}")).await;
        assert_eq!(one, hash(&a, &format!("default:{n}")).await, "{n}");
        differing += usize::from(one != row && one != hash(&a, &format!("last:{n}")).await);
    }
    assert!(differing >= 25, "only {differing} of 30 differ");
    a.stop().await;
    b.stop().await;
}

#[tokio::test]
async fn odd_prefixes_make_exact_keys() {
    let lab = Lab::start().await;
    make(&lab, "all", json!([]), "message").await;
    let long = "p".repeat(10_000);
    for prefix in [
        "日本語:",
        "😀:",
        "ключ ",
        "a b/c?d#e&f=g%20:",
        "q\"uote'\\back:",
        "{tag}:",
        "*?[]:",
        "line\nbreak:",
        "nul\u{0}byte:",
        "<script>:",
        "é:",
        &long,
    ] {
        let before = keys(&lab).await;
        let body = json!({"index": "all", "prefix": prefix, "count": 3});
        assert_eq!(done(&lab, "load", body).await, 3, "{prefix:?}");
        let new: BTreeSet<String> = keys(&lab).await.difference(&before).cloned().collect();
        assert_eq!(new, numbered(prefix, 0..3), "{prefix:?}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn a_dictionary_under_the_prefix_stays() {
    let lab = Lab::start().await;
    make(&lab, "logs", json!(["logs:"]), "message").await;
    // `logs:3` is a suggestion dictionary, not a hash.
    let entry = pb::SuggestAddRequest {
        dict: "logs:3".into(),
        text: "hello".into(),
        score: 1.0,
        ..Default::default()
    };
    let mut client = lab.client().await;
    client.suggest_add(entry).await.unwrap();
    let (status, job) = call(&lab, "load", json!({"index": "logs", "count": 10})).await;
    assert_eq!(status, StatusCode::OK, "{job}");
    assert_eq!(
        job["done"].as_u64().unwrap() + job["rejected"].as_u64().unwrap(),
        10
    );
    let request = pb::SuggestLenRequest {
        dict: "logs:3".into(),
    };
    let len = client.suggest_len(request).await.unwrap().into_inner().len;
    assert_eq!(len, 1);
    lab.stop().await;
}

#[tokio::test]
async fn loads_at_the_same_time_run_whole_or_not_at_all() {
    let lab = Lab::start().await;
    make(&lab, "logs", json!(["logs:"]), "message").await;
    let calls = (0..8).map(|seed| {
        let body = json!({"index": "logs", "count": 150, "seed": seed});
        call(&lab, "load", body)
    });
    let mut ran = 0;
    for (status, out) in futures::future::join_all(calls).await {
        if status == StatusCode::OK {
            assert_eq!(out["done"], 150, "{out}");
            ran += 1;
        } else {
            assert_eq!(status, StatusCode::CONFLICT, "{out}");
        }
    }
    assert!(ran > 0);
    assert_eq!(keys(&lab).await, numbered("logs:", 0..150 * ran));
    lab.stop().await;
}

#[tokio::test]
async fn a_load_goes_on_when_its_index_is_dropped() {
    let lab = Lab::start().await;
    make(&lab, "logs", json!(["logs:"]), "message").await;
    let writer = call(&lab, "load", json!({"index": "logs", "count": 400}));
    let churn = async {
        tokio::task::yield_now().await;
        for _ in 0..3 {
            let _ = lab.call("DELETE", "/api/lab/indexes/logs", None).await;
            let body = json!({"name": "logs", "prefixes": ["logs:"], "fields": [{"name": "message", "type": "text"}]});
            let _ = lab.call("POST", "/api/lab/indexes", Some(body)).await;
        }
    };
    let ((status, out), ()) = tokio::join!(writer, churn);
    // The drop can come before the load has read the index: then nothing is written.
    let written = if status == StatusCode::OK { 400 } else { 0 };
    if written == 0 {
        assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    }
    assert_eq!(keys(&lab).await, numbered("logs:", 0..written));
    let (status, out) = lab.call("GET", "/api/lab/indexes/logs", None).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(
        out["num_docs"], written,
        "the index made again holds every row"
    );
    lab.stop().await;
}

#[test]
fn rows_stay_small_for_any_seed() {
    let fields: Vec<FieldJson> =
        serde_json::from_value(EXAMPLES[0].index()["fields"].take()).unwrap();
    let rows = Rows::new(&fields);
    for seed in [0, 1, 2, 99, 123_456_789, u64::MAX] {
        for n in 0..2_000 {
            let row = rows.row(seed, n, 0);
            assert_eq!(row.len(), 5, "seed {seed} n {n}");
            for (name, value) in &row {
                assert!(!value.contains(['\n', '\0']), "{name}: {value:?}");
                let words = value.split_whitespace().count();
                match name.as_str() {
                    "title" => assert!((3..=6).contains(&words), "{value}"),
                    "description" => assert!((6..=20).contains(&words), "{value}"),
                    "tags" => assert_eq!(words, 1, "{value}"),
                    _ => {
                        let number: f64 = value.parse().unwrap();
                        assert!(number.is_finite() && number >= 0.0, "{name}: {value}");
                        assert!(!value.contains(['e', 'E']), "{name}: {value}");
                        let decimals = value.split('.').nth(1).map_or(0, str::len);
                        assert!(decimals <= 2, "{name}: {value}");
                    }
                }
            }
            let bytes: usize = row.iter().map(|(_, value)| value.len()).sum();
            assert!(bytes < 600, "seed {seed} n {n}: {bytes} bytes");
        }
    }
}

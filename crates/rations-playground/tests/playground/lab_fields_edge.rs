//! Edge cases of the Search lab's field routes: odd keys, names and globs, malformed bodies,
//! limits of `random`, numbers at the ends of their ranges, binary values, expiry, and a key that
//! is a suggestion dictionary.

use crate::lab_support::Lab;
use axum::http::StatusCode;
use rations_server::pb;
use serde_json::{json, Value};

const OPS: [&str; 13] = [
    "get",
    "get-many",
    "has",
    "count",
    "names",
    "values",
    "length",
    "random",
    "matching",
    "set-if-absent",
    "remove",
    "increment",
    "increment-float",
];

/// Runs `/api/lab/fields/<op>` with a raw body.
async fn raw(lab: &Lab, op: &str, body: String) -> (StatusCode, Value) {
    let headers = [("x-playground", "1"), ("content-type", "application/json")];
    let uri = format!("/api/lab/fields/{op}");
    lab.request("POST", &uri, &headers, Some(body)).await
}

/// Runs `/api/lab/fields/<op>` and gives the answer of a 200.
async fn run(lab: &Lab, op: &str, body: Value) -> Value {
    let (status, out) = raw(lab, op, body.to_string()).await;
    assert_eq!(status, StatusCode::OK, "{op} {body}: {out}");
    out
}

/// Runs `/api/lab/fields/<op>` with a raw body and gives the error text of a 400.
async fn refused(lab: &Lab, op: &str, body: &str) -> String {
    let (status, out) = raw(lab, op, body.to_owned()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{op} {body}: {out}");
    out["error"].as_str().unwrap().to_owned()
}

/// A valid body of `op` on `key`.
fn body_of(op: &str, key: &str) -> Value {
    match op {
        "get" | "has" | "length" => json!({"key": key, "field": "f"}),
        "get-many" | "remove" => json!({"key": key, "fields": ["f"]}),
        "set-if-absent" => json!({"key": key, "field": "f", "value": "v"}),
        "increment" => json!({"key": key, "field": "f", "by": "1"}),
        "increment-float" => json!({"key": key, "field": "f", "by": 1}),
        _ => json!({ "key": key }),
    }
}

fn names_of(out: &Value) -> Vec<&str> {
    let fields = out["fields"].as_array().unwrap();
    let mut names: Vec<&str> = fields.iter().map(|f| f["name"].as_str().unwrap()).collect();
    names.sort_unstable();
    names
}

#[tokio::test]
async fn odd_keys_and_field_names_are_taken_as_they_are() {
    let lab = Lab::start().await;
    for key in ["", "\0", "a/b c%2F", "é日😀\n", "*", "[x]"] {
        for field in ["", "\0\r\n", "é", "*", "WITHVALUES"] {
            let one = json!({"key": key, "field": field});
            let set = json!({"key": key, "field": field, "value": "a\0é"});
            assert_eq!(run(&lab, "set-if-absent", set).await, json!({"set": true}));
            let want = json!({"found": true, "value": "a\0é"});
            assert_eq!(run(&lab, "get", one.clone()).await, want);
            assert_eq!(run(&lab, "has", one.clone()).await["exists"], true);
            assert_eq!(run(&lab, "length", one).await["len"], 4);
        }
        assert_eq!(run(&lab, "count", json!({ "key": key })).await["len"], 5);
        // A repeated name counts once, and `*` is not a glob here.
        let remove = json!({"key": key, "fields": ["*", "*", "nope"]});
        assert_eq!(run(&lab, "remove", remove).await, json!({"removed": 1}));
        assert_eq!(run(&lab, "count", json!({ "key": key })).await["len"], 4);
        let many = json!({"key": key, "fields": ["é", "*", "é"]});
        let hit = json!({"found": true, "value": "a\0é"});
        let miss = json!({"found": false, "value": ""});
        assert_eq!(
            run(&lab, "get-many", many).await["values"],
            json!([hit, miss, hit])
        );
    }
    lab.stop().await;
}

#[tokio::test]
async fn malformed_bodies_are_400s_on_every_route() {
    let lab = Lab::start().await;
    for op in OPS {
        for body in ["", "null", "[]", "[\"k\"]", "{", "\"k\"", "{}"] {
            refused(&lab, op, body).await;
        }
        let good = body_of(op, "k").to_string();
        let rest = &good[1..];
        // A name written twice, an unknown name, a key that is no string, something behind it.
        let twice = refused(&lab, op, &format!(r#"{{"key": "x", {rest}"#)).await;
        assert!(twice.contains("duplicate"), "{op}: {twice}");
        let unknown = refused(&lab, op, &format!(r#"{{"kye": "x", {rest}"#)).await;
        assert!(unknown.contains("kye"), "{op}: {unknown}");
        refused(&lab, op, &good.replace(r#""k""#, "7")).await;
        refused(&lab, op, &format!("{good} x")).await;
        let (status, _) = lab
            .call("GET", &format!("/api/lab/fields/{op}"), None)
            .await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{op}");
    }
    assert!(!lab.hash_exists("k").await && !lab.hash_exists("x").await);
    lab.stop().await;
}

#[tokio::test]
async fn random_counts_at_the_limits() {
    let lab = Lab::start().await;
    lab.hset("h", &[("a", "1"), ("b", "2"), ("c", "3")]).await;
    let zero = run(&lab, "random", json!({"key": "h", "count": 0})).await;
    assert_eq!(zero, json!({"fields": []}));
    let all = json!({"key": "h", "count": 1_000_000, "with_values": true});
    let all = run(&lab, "random", all).await;
    assert_eq!(names_of(&all), ["a", "b", "c"]);
    let two = run(&lab, "random", json!({"key": "h", "count": 2})).await;
    let names = names_of(&two);
    assert!(names.len() == 2 && names[0] != names[1], "{two}");
    // Values of a repeated draw belong to their names.
    let many = json!({"key": "h", "count": -20, "with_values": true});
    let many = run(&lab, "random", many).await;
    assert_eq!(names_of(&many).len(), 20);
    for f in many["fields"].as_array().unwrap() {
        let want = match f["name"].as_str().unwrap() {
            "a" => "1",
            "b" => "2",
            _ => "3",
        };
        assert_eq!(f["value"], want);
    }
    for count in [
        "-1000001",
        "-9223372036854775808",
        "9223372036854775808",
        "1.5",
        "\"2\"",
    ] {
        let body = format!(r#"{{"key": "h", "count": {count}}}"#);
        refused(&lab, "random", &body).await;
    }
    lab.stop().await;
}

#[tokio::test]
async fn matching_reads_the_pattern_as_a_glob() {
    let lab = Lab::start().await;
    lab.hset(
        "h",
        &[
            ("a*", "1"),
            ("ab", "2"),
            ("[x]", "3"),
            ("é1", "4"),
            ("NOVALUES", "5"),
        ],
    )
    .await;
    for (pattern, want) in [
        ("a*", vec!["a*", "ab"]),
        ("a\\*", vec!["a*"]),
        ("a[a-c]", vec!["ab"]),
        ("[^a]*", vec!["NOVALUES", "[x]", "é1"]),
        ("\\[x]", vec!["[x]"]),
        ("[", vec![]),
        ("é*", vec!["é1"]),
        ("NOVALUES", vec!["NOVALUES"]),
        ("A*", vec![]),
    ] {
        let body = json!({"key": "h", "pattern": pattern});
        let out = run(&lab, "matching", body).await;
        assert_eq!(names_of(&out), want, "{pattern}");
    }
    let out = run(&lab, "matching", json!({"key": "h", "no_values": true})).await;
    assert_eq!(names_of(&out).len(), 5);
    let fields = out["fields"].as_array().unwrap();
    assert!(fields.iter().all(|f| f["value"] == ""), "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn increments_at_the_ends_of_the_range_change_nothing_when_refused() {
    let lab = Lab::start().await;
    lab.hset(
        "h",
        &[
            ("max", "9223372036854775807"),
            ("big", "1.7e308"),
            ("pad", " 1"),
            ("", ""),
        ],
    )
    .await;
    let by = |field: &str, by: Value| json!({"key": "h", "field": field, "by": by}).to_string();
    let error = refused(&lab, "increment", &by("max", json!("1"))).await;
    assert!(error.contains("overflow"), "{error}");
    refused(&lab, "increment", &by("pad", json!("1"))).await;
    refused(&lab, "increment", &by("", json!("1"))).await;
    refused(&lab, "increment", &by("big", json!("1"))).await;
    for text in ["", " 1", "1 ", "0x10", "١", "1_000", "-9223372036854775809"] {
        refused(&lab, "increment", &by("new", json!(text))).await;
    }
    refused(&lab, "increment-float", &by("big", json!(1.7e308))).await;
    for number in ["1e999", "NaN", "\"1.5\"", "null"] {
        let body = format!(r#"{{"key": "h", "field": "new", "by": {number}}}"#);
        refused(&lab, "increment-float", &body).await;
    }
    let get = json!({"key": "h", "fields": ["max", "big", "pad", "", "new"]});
    let out = run(&lab, "get-many", get).await;
    let values: Vec<&Value> = out["values"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| &v["value"])
        .collect();
    assert_eq!(values, ["9223372036854775807", "1.7e308", " 1", "", ""]);
    assert_eq!(out["values"][4]["found"], false);

    // The smallest and the biggest double are taken, and the answer is what the field holds.
    for (field, number) in [("tiny", 5e-324), ("huge", f64::MAX), ("whole", 3.0)] {
        let body = json!({"key": "h", "field": field, "by": number});
        let out = run(&lab, "increment-float", body).await;
        let text = out["value"].as_str().unwrap();
        assert_eq!(text.parse::<f64>().unwrap(), number, "{text}");
        let get = json!({"key": "h", "field": field});
        assert_eq!(run(&lab, "get", get).await["value"], text);
    }
    lab.stop().await;
}

#[tokio::test]
async fn binary_values_are_lossy_but_keep_their_length() {
    let lab = Lab::start().await;
    let fields = vec![pb::Field {
        name: "f".into(),
        value: vec![b'a', 0xff, 0xfe],
    }];
    let request = pb::HashSetRequest {
        key: "h".into(),
        fields,
    };
    lab.client().await.hash_set(request).await.unwrap();
    let lossy = "a\u{fffd}\u{fffd}";
    let one = body_of("get", "h");
    assert_eq!(run(&lab, "get", one.clone()).await["value"], lossy);
    assert_eq!(run(&lab, "length", one).await["len"], 3);
    assert_eq!(
        run(&lab, "values", json!({"key": "h"})).await["values"],
        json!([lossy])
    );
    let out = run(&lab, "matching", json!({"key": "h"})).await;
    assert_eq!(out["fields"][0]["value"], lossy);
    lab.stop().await;
}

#[tokio::test]
async fn field_writes_keep_the_expiry_and_an_expired_hash_reads_as_missing() {
    let lab = Lab::start().await;
    let mut client = lab.client().await;
    let expire = |seconds| pb::ExpireKeyRequest {
        key: "h".into(),
        seconds,
    };
    lab.hset("h", &[("f", "1"), ("g", "x")]).await;
    client.expire_key(expire(1000)).await.unwrap();
    run(&lab, "increment", body_of("increment", "h")).await;
    run(&lab, "increment-float", body_of("increment-float", "h")).await;
    run(&lab, "remove", json!({"key": "h", "fields": ["g"]})).await;
    run(
        &lab,
        "set-if-absent",
        json!({"key": "h", "field": "n", "value": ""}),
    )
    .await;
    let ttl = client
        .key_ttl(pb::HashKeyRequest { key: "h".into() })
        .await
        .unwrap()
        .into_inner();
    assert!(ttl.found && ttl.has_expiry, "{ttl:?}");

    client.expire_key(expire(1)).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    assert_eq!(run(&lab, "count", json!({"key": "h"})).await["len"], 0);
    // An increment starts a new hash from 0, not from the expired value.
    let out = run(&lab, "increment", body_of("increment", "h")).await;
    assert_eq!(out, json!({"value": "1"}));
    assert_eq!(
        run(&lab, "names", json!({"key": "h"})).await["names"],
        json!(["f"])
    );
    lab.stop().await;
}

#[tokio::test]
async fn a_suggestion_dictionary_gives_the_servers_error_on_every_route() {
    let lab = Lab::start().await;
    let request = pb::SuggestAddRequest {
        dict: "d".into(),
        text: "hello".into(),
        score: 1.0,
        ..Default::default()
    };
    lab.client().await.suggest_add(request).await.unwrap();
    for op in OPS {
        let (status, out) = raw(&lab, op, body_of(op, "d").to_string()).await;
        assert!(!status.is_success(), "{op}: {out}");
        let error = out["error"].as_str().unwrap();
        assert!(
            error.starts_with("FailedPrecondition: WRONGTYPE"),
            "{op}: {error}"
        );
    }
    lab.stop().await;
}

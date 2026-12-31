//! Edge cases of the Search lab's index routes: names and prefixes with unicode or special
//! characters, every field option, duplicate fields, missing indexes, defaults of the drop query,
//! huge and malformed input, and concurrent creators.

use crate::lab_support::Lab;
use axum::http::StatusCode;
use serde_json::{json, Value};

fn error_text(out: &Value) -> &str {
    out["error"]
        .as_str()
        .unwrap_or_else(|| panic!("no error in {out}"))
}

/// Percent-encodes every byte that is not unreserved, for a path segment.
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

async fn create(lab: &Lab, body: Value) -> (StatusCode, Value) {
    lab.call("POST", "/api/lab/indexes", Some(body)).await
}

async fn get(lab: &Lab, name: &str) -> (StatusCode, Value) {
    lab.call("GET", &format!("/api/lab/indexes/{}", enc(name)), None)
        .await
}

// ---------------------------------------------------------------- names and prefixes

#[tokio::test]
async fn unicode_names_prefixes_and_fields_round_trip() {
    let lab = Lab::start().await;
    let name = "índice-日本語-😀";
    let (status, out) = create(
        &lab,
        json!({
            "name": name,
            "prefixes": ["ключ:", "日本:"],
            "filter": "@price > 0",
            "fields": [
                {"name": "заголовок", "type": "text", "alias": "title"},
                {"name": "price", "type": "numeric"},
                {"name": "🏷", "type": "tag"},
            ],
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    assert_eq!(out, json!({"name": name}));

    let (_, list) = lab.call("GET", "/api/lab/indexes", None).await;
    assert_eq!(list, json!({"names": [name]}));
    let (status, def) = get(&lab, name).await;
    assert_eq!(status, StatusCode::OK, "{def}");
    assert_eq!(def["name"], name);
    assert_eq!(def["prefixes"], json!(["ключ:", "日本:"]));
    assert_eq!(def["filter"], "@price > 0");
    assert_eq!(def["fields"][0]["name"], "заголовок");
    assert_eq!(def["fields"][0]["alias"], "title");
    assert_eq!(def["fields"][2]["name"], "🏷");

    lab.hset("ключ:1", &[("заголовок", "привет"), ("price", "5")])
        .await;
    lab.hset("日本:1", &[("заголовок", "こんにちは"), ("price", "7")])
        .await;
    lab.hset("日本:2", &[("заголовок", "ゼロ"), ("price", "0")])
        .await; // filtered out
    let (_, def) = get(&lab, name).await;
    assert_eq!(def["num_docs"], 2, "{def}");

    let (status, out) = lab
        .call(
            "POST",
            &format!("/api/lab/indexes/{}/fields", enc(name)),
            Some(json!({"fields": [{"name": "заметка", "type": "text"}]})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out, json!({"name": name, "added": 1}));

    let (status, out) = lab
        .call("DELETE", &format!("/api/lab/indexes/{}", enc(name)), None)
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out["name"], name);
    let (_, list) = lab.call("GET", "/api/lab/indexes", None).await;
    assert_eq!(list, json!({"names": []}));
    lab.stop().await;
}

#[tokio::test]
async fn prefixes_with_special_characters_match_literally() {
    let lab = Lab::start().await;
    let prefixes = [
        "a*", "b?", "c[0-9]", "d d:", "e\"q'", "f{x}%", "g\\", "h/i/", "j:k:",
    ];
    for (n, prefix) in prefixes.iter().enumerate() {
        let name = format!("ix{n}");
        let (status, out) = create(
            &lab,
            json!({"name": name, "prefixes": [prefix], "fields": [{"name": "t", "type": "text"}]}),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{prefix:?}: {out}");
        let (_, def) = get(&lab, &name).await;
        assert_eq!(def["prefixes"], json!([prefix]), "{prefix:?}");
    }
    // One matching hash per prefix, plus near misses a glob or regex would take.
    for prefix in prefixes {
        lab.hset(&format!("{prefix}1"), &[("t", "x")]).await;
    }
    lab.hset("aaa1", &[("t", "x")]).await; // "a*" as a glob
    lab.hset("bX1", &[("t", "x")]).await; // "b?" as a glob
    lab.hset("c51", &[("t", "x")]).await; // "c[0-9]" as a glob
    lab.hset("dd:1", &[("t", "x")]).await;
    for (n, prefix) in prefixes.iter().enumerate() {
        let (_, def) = get(&lab, &format!("ix{n}")).await;
        assert_eq!(def["num_docs"], 1, "prefix {prefix:?}: {def}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn an_empty_prefix_list_indexes_every_hash_and_a_missing_one_too() {
    let lab = Lab::start().await;
    lab.hset("one", &[("t", "x")]).await;
    lab.hset("two:2", &[("t", "x")]).await;
    let (status, out) = create(
        &lab,
        json!({"name": "all", "fields": [{"name": "t", "type": "text"}]}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    let (_, def) = get(&lab, "all").await;
    assert_eq!(def["prefixes"], json!([]), "{def}");
    assert_eq!(def["num_docs"], 2);
    lab.stop().await;
}

#[tokio::test]
async fn an_empty_name_is_refused_and_creates_nothing() {
    let lab = Lab::start().await;
    for body in [
        json!({"name": "", "fields": [{"name": "t", "type": "text"}]}),
        json!({"fields": [{"name": "t", "type": "text"}]}),
    ] {
        let (status, out) = create(&lab, body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
        assert!(error_text(&out).starts_with("InvalidArgument: "), "{out}");
    }
    let (_, list) = lab.call("GET", "/api/lab/indexes", None).await;
    assert_eq!(list, json!({"names": []}));
    lab.stop().await;
}

#[tokio::test]
async fn a_huge_name_does_not_crash_the_route() {
    let lab = Lab::start().await;
    let name = "n".repeat(100_000);
    let (status, out) = create(
        &lab,
        json!({"name": name, "fields": [{"name": "t", "type": "text"}]}),
    )
    .await;
    assert!(
        status == StatusCode::CREATED || status == StatusCode::BAD_REQUEST,
        "{status}: {}",
        out.to_string().chars().take(200).collect::<String>()
    );
    // The listing still works whatever happened.
    let (status, _) = lab.call("GET", "/api/lab/indexes", None).await;
    assert_eq!(status, StatusCode::OK);
    lab.stop().await;
}

#[tokio::test]
async fn a_name_with_an_encoded_slash_or_space_round_trips() {
    let lab = Lab::start().await;
    for name in [
        "a/b",
        "with space",
        "q?x=1",
        "100%",
        "dot.dot",
        "...",
        "a#b",
    ] {
        let (status, out) = create(
            &lab,
            json!({"name": name, "fields": [{"name": "t", "type": "text"}]}),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{name:?}: {out}");
        let (status, def) = get(&lab, name).await;
        assert_eq!(status, StatusCode::OK, "{name:?}: {def}");
        assert_eq!(def["name"], name);
        let (status, out) = lab
            .call("DELETE", &format!("/api/lab/indexes/{}", enc(name)), None)
            .await;
        assert_eq!(status, StatusCode::OK, "{name:?}: {out}");
        assert_eq!(out["name"], name);
    }
    lab.stop().await;
}

#[tokio::test]
async fn the_names_dot_and_dot_dot_are_refused() {
    // A browser resolves these path segments away, so the index could not be read back from the page.
    let lab = Lab::start().await;
    for name in [".", ".."] {
        let (status, out) = create(
            &lab,
            json!({"name": name, "fields": [{"name": "t", "type": "text"}]}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{name:?}: {out}");
        assert_eq!(
            error_text(&out),
            "InvalidArgument: an index name cannot be . or ..",
            "{name:?}"
        );
    }
    let (status, out) = lab.call("GET", "/api/lab/indexes", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(out["names"], json!([]), "nothing was created");
    lab.stop().await;
}

#[tokio::test]
async fn the_listing_is_sorted() {
    let lab = Lab::start().await;
    for name in ["zeta", "alpha", "Mid", "beta"] {
        create(
            &lab,
            json!({"name": name, "fields": [{"name": "t", "type": "text"}]}),
        )
        .await;
    }
    let (_, list) = lab.call("GET", "/api/lab/indexes", None).await;
    let names: Vec<&str> = list["names"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n.as_str().unwrap())
        .collect();
    let mut sorted = names.clone();
    sorted.sort_unstable();
    assert_eq!(names, sorted);
    assert_eq!(names.len(), 4);
    lab.stop().await;
}

// ---------------------------------------------------------------- field options

#[tokio::test]
async fn every_field_option_round_trips() {
    let lab = Lab::start().await;
    let fields = json!([
        {"name": "t", "type": "text", "alias": "title", "sortable": true, "no_stem": true,
         "weight": 3.5, "with_suffix_trie": true, "index_empty": true, "index_missing": true},
        {"name": "u", "type": "text", "sortable": true, "unf": true},
        {"name": "n", "type": "text", "no_index": true, "sortable": true},
        {"name": "g", "type": "tag", "separator": "|", "case_sensitive": true,
         "index_empty": true, "index_missing": true},
        {"name": "p", "type": "numeric", "alias": "price", "sortable": true, "index_missing": true},
    ]);
    let (status, out) = create(&lab, json!({"name": "opts", "fields": fields})).await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    let (_, def) = get(&lab, "opts").await;
    let got = def["fields"].as_array().unwrap();
    assert_eq!(got.len(), 5, "{def}");
    let t = &got[0];
    assert_eq!(t["alias"], "title");
    assert_eq!(t["type"], "text");
    assert_eq!(t["sortable"], true);
    assert_eq!(t["no_stem"], true);
    assert_eq!(t["weight"], 3.5);
    assert_eq!(t["with_suffix_trie"], true);
    assert_eq!(t["index_empty"], true);
    assert_eq!(t["index_missing"], true);
    assert_eq!(t["unf"], false);
    assert_eq!(t["no_index"], false);
    assert_eq!(got[1]["unf"], true);
    assert_eq!(got[2]["no_index"], true);
    let g = &got[3];
    assert_eq!(g["type"], "tag");
    assert_eq!(g["separator"], "|");
    assert_eq!(g["case_sensitive"], true);
    assert_eq!(g["index_empty"], true);
    assert_eq!(g["index_missing"], true);
    assert_eq!(got[4]["alias"], "price");
    assert_eq!(got[4]["type"], "numeric");
    // Every documented key is present on every field.
    for field in got {
        for key in [
            "name",
            "alias",
            "type",
            "sortable",
            "unf",
            "no_index",
            "separator",
            "case_sensitive",
            "index_empty",
            "index_missing",
            "no_stem",
            "weight",
            "with_suffix_trie",
            "analyzer",
            "languages",
            "language",
        ] {
            assert!(field.get(key).is_some(), "{key} missing in {field}");
        }
    }
    lab.stop().await;
}

#[tokio::test]
async fn the_options_given_by_alter_are_kept_too() {
    let lab = Lab::start().await;
    create(
        &lab,
        json!({"name": "ix", "fields": [{"name": "t", "type": "text"}]}),
    )
    .await;
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/indexes/ix/fields",
            Some(json!({"fields": [
                {"name": "g", "type": "tag", "separator": ";", "case_sensitive": true},
                {"name": "w", "type": "text", "weight": 0.25, "alias": "words"},
            ]})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out["added"], 2);
    let (_, def) = get(&lab, "ix").await;
    assert_eq!(def["fields"][1]["separator"], ";");
    assert_eq!(def["fields"][1]["case_sensitive"], true);
    assert_eq!(def["fields"][2]["weight"], 0.25);
    assert_eq!(def["fields"][2]["alias"], "words");
    lab.stop().await;
}

#[tokio::test]
async fn defaults_apply_when_options_are_absent() {
    let lab = Lab::start().await;
    let (status, out) = create(
        &lab,
        json!({"name": "d", "fields": [
            {"name": "t", "type": "text"}, {"name": "g", "type": "tag"}]}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    let (_, def) = get(&lab, "d").await;
    assert_eq!(def["default_score"], 1.0, "{def}");
    assert_eq!(def["filter"], "");
    assert_eq!(def["fields"][0]["weight"], 1.0, "{def}");
    assert_eq!(def["fields"][0]["sortable"], false);
    assert_eq!(def["fields"][0]["alias"], "");
    // A tag's empty separator reads back as the default "," or as empty, never as junk.
    let sep = def["fields"][1]["separator"].as_str().unwrap();
    assert!(sep.is_empty() || sep == ",", "{sep:?}");
    lab.stop().await;
}

#[tokio::test]
async fn bad_option_values_are_the_servers_400_not_a_5xx() {
    let lab = Lab::start().await;
    let cases = [
        // a multi-byte tag separator
        json!({"name": "a", "fields": [{"name": "g", "type": "tag", "separator": "ab"}]}),
        // a score outside 0..=1
        json!({"name": "b", "default_score": 2.0, "fields": [{"name": "t", "type": "text"}]}),
        json!({"name": "c", "default_score": -0.5, "fields": [{"name": "t", "type": "text"}]}),
        // a negative weight
        json!({"name": "d", "fields": [{"name": "t", "type": "text", "weight": -1.0}]}),
    ];
    for body in cases {
        let (status, out) = create(&lab, body.clone()).await;
        assert!(
            status.is_client_error(),
            "{body} was accepted or crashed: {status} {out}"
        );
    }
    let (_, list) = lab.call("GET", "/api/lab/indexes", None).await;
    assert_eq!(
        list,
        json!({"names": []}),
        "a refused create leaves nothing"
    );
    lab.stop().await;
}

#[tokio::test]
async fn field_options_of_the_wrong_shape_are_a_400() {
    let lab = Lab::start().await;
    for field in [
        json!({"name": "t", "type": "text", "weight": "heavy"}),
        json!({"name": "t", "type": "text", "sortable": "yes"}),
        json!({"name": "t", "type": 7}),
        json!({"name": 5, "type": "text"}),
        json!({"name": "t", "type": "text", "bogus": 1}),
        json!("just a string"),
        json!(null),
    ] {
        let (status, out) = create(&lab, json!({"name": "w", "fields": [field.clone()]})).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{field}: {out}");
        assert!(out["error"].is_string(), "{field}: {out}");
    }
    let (_, list) = lab.call("GET", "/api/lab/indexes", None).await;
    assert_eq!(list, json!({"names": []}));
    lab.stop().await;
}

#[tokio::test]
async fn a_null_type_is_the_same_400_as_a_missing_one() {
    let lab = Lab::start().await;
    let (status, out) = create(
        &lab,
        json!({"name": "n", "fields": [{"name": "a", "type": null}]}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    assert!(error_text(&out).contains("type is required"), "{out}");
    lab.stop().await;
}

// ---------------------------------------------------------------- duplicate fields

#[tokio::test]
async fn a_duplicate_field_in_create_is_refused() {
    let lab = Lab::start().await;
    let (status, out) = create(
        &lab,
        json!({"name": "dup", "fields": [
            {"name": "t", "type": "text"}, {"name": "t", "type": "tag"}]}),
    )
    .await;
    assert!(status.is_client_error(), "{status} {out}");
    assert!(out["error"].is_string(), "{out}");
    let (_, list) = lab.call("GET", "/api/lab/indexes", None).await;
    assert_eq!(list, json!({"names": []}));
    lab.stop().await;
}

#[tokio::test]
async fn adding_an_existing_field_is_refused_and_changes_nothing() {
    let lab = Lab::start().await;
    create(
        &lab,
        json!({"name": "ix", "fields": [{"name": "t", "type": "text"}]}),
    )
    .await;
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/indexes/ix/fields",
            Some(json!({"fields": [{"name": "t", "type": "numeric"}]})),
        )
        .await;
    assert!(status.is_client_error(), "{status} {out}");
    assert!(out["error"].is_string(), "{out}");
    // Duplicates inside one alter body.
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/indexes/ix/fields",
            Some(json!({"fields": [
                {"name": "x", "type": "text"}, {"name": "x", "type": "text"}]})),
        )
        .await;
    assert!(status.is_client_error(), "{status} {out}");
    let (_, def) = get(&lab, "ix").await;
    assert_eq!(def["fields"].as_array().unwrap().len(), 1, "{def}");
    assert_eq!(def["fields"][0]["type"], "text");
    lab.stop().await;
}

#[tokio::test]
async fn a_bad_field_in_alter_adds_none_of_the_batch() {
    let lab = Lab::start().await;
    create(
        &lab,
        json!({"name": "ix", "fields": [{"name": "t", "type": "text"}]}),
    )
    .await;
    // The second field has no type: refused by the playground before any call.
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/indexes/ix/fields",
            Some(json!({"fields": [{"name": "ok", "type": "text"}, {"name": "bad"}]})),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    let (_, def) = get(&lab, "ix").await;
    assert_eq!(def["fields"].as_array().unwrap().len(), 1, "{def}");
    lab.stop().await;
}

// ---------------------------------------------------------------- alter edge cases

#[tokio::test]
async fn alter_on_a_missing_index_is_404_even_after_a_drop() {
    let lab = Lab::start().await;
    create(
        &lab,
        json!({"name": "ix", "fields": [{"name": "t", "type": "text"}]}),
    )
    .await;
    lab.call("DELETE", "/api/lab/indexes/ix", None).await;
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/indexes/ix/fields",
            Some(json!({"fields": [{"name": "a", "type": "text"}]})),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    assert!(error_text(&out).starts_with("NotFound: "), "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn alter_on_a_missing_index_with_a_bad_field_is_the_playgrounds_400() {
    let lab = Lab::start().await;
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/indexes/nope/fields",
            Some(json!({"fields": [{"name": "a"}]})),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn alter_with_an_empty_field_list_is_not_a_server_error() {
    let lab = Lab::start().await;
    create(
        &lab,
        json!({"name": "ix", "fields": [{"name": "t", "type": "text"}]}),
    )
    .await;
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/indexes/ix/fields",
            Some(json!({"fields": []})),
        )
        .await;
    assert!(
        status == StatusCode::OK || status == StatusCode::BAD_REQUEST,
        "{status} {out}"
    );
    if status == StatusCode::OK {
        assert_eq!(out, json!({"name": "ix", "added": 0}));
    }
    let (_, def) = get(&lab, "ix").await;
    assert_eq!(def["fields"].as_array().unwrap().len(), 1);
    lab.stop().await;
}

#[tokio::test]
async fn alter_bodies_that_are_malformed_are_400() {
    let lab = Lab::start().await;
    create(
        &lab,
        json!({"name": "ix", "fields": [{"name": "t", "type": "text"}]}),
    )
    .await;
    for body in [
        Some(json!({})),                         // fields is required
        Some(json!({"fields": "x"})),            // wrong shape
        Some(json!({"fields": [], "extra": 1})), // unknown key
        Some(json!([1, 2])),
        None, // no body
    ] {
        let (status, out) = lab
            .call("POST", "/api/lab/indexes/ix/fields", body.clone())
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}: {out}");
        assert!(out["error"].is_string(), "{out}");
    }
    // Raw non-JSON and truncated JSON.
    for raw in ["not json", "{\"fields\": [", "\u{0}\u{1}", "null"] {
        let (status, out) = lab
            .request(
                "POST",
                "/api/lab/indexes/ix/fields",
                &[("x-playground", "1"), ("content-type", "application/json")],
                Some(raw.to_owned()),
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{raw:?}: {out}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn alter_indexes_the_existing_hashes_under_the_new_field() {
    let lab = Lab::start().await;
    create(
        &lab,
        json!({"name": "ix", "prefixes": ["p:"], "fields": [{"name": "t", "type": "text"}]}),
    )
    .await;
    for n in 0..20 {
        lab.hset(&format!("p:{n}"), &[("t", "x"), ("n", &n.to_string())])
            .await;
    }
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/indexes/ix/fields",
            Some(json!({"fields": [{"name": "n", "type": "numeric", "sortable": true}]})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    let (_, def) = get(&lab, "ix").await;
    assert_eq!(def["num_docs"], 20);
    lab.stop().await;
}

// ---------------------------------------------------------------- drop

#[tokio::test]
async fn delete_documents_defaults_to_false_in_every_spelling_of_absent() {
    let lab = Lab::start().await;
    let ix = json!({"name": "ix", "prefixes": ["k:"], "fields": [{"name": "t", "type": "text"}]});
    lab.hset("k:1", &[("t", "x")]).await;
    for uri in [
        "/api/lab/indexes/ix",
        "/api/lab/indexes/ix?",
        "/api/lab/indexes/ix?delete_documents=false",
        "/api/lab/indexes/ix?other=1",
    ] {
        let (status, out) = create(&lab, ix.clone()).await;
        assert_eq!(status, StatusCode::CREATED, "{uri}: {out}");
        let (status, out) = lab.call("DELETE", uri, None).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {out}");
        assert_eq!(out["deleted_documents"], false, "{uri}");
        assert!(lab.hash_exists("k:1").await, "{uri} removed the hash");
    }
    lab.stop().await;
}

#[tokio::test]
async fn delete_documents_true_only_removes_hashes_under_the_prefixes() {
    let lab = Lab::start().await;
    create(
        &lab,
        json!({"name": "ix", "prefixes": ["mine:", "also:"], "fields": [{"name": "t", "type": "text"}]}),
    )
    .await;
    for key in ["mine:1", "also:1", "other:1", "mine", "min:1"] {
        lab.hset(key, &[("t", "x")]).await;
    }
    let (status, out) = lab
        .call("DELETE", "/api/lab/indexes/ix?delete_documents=true", None)
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert!(!lab.hash_exists("mine:1").await);
    assert!(!lab.hash_exists("also:1").await);
    assert!(lab.hash_exists("other:1").await);
    assert!(lab.hash_exists("mine").await);
    assert!(lab.hash_exists("min:1").await);
    lab.stop().await;
}

#[tokio::test]
async fn delete_documents_respects_a_filter() {
    let lab = Lab::start().await;
    create(
        &lab,
        json!({"name": "ix", "prefixes": ["f:"], "filter": "@price > 10",
               "fields": [{"name": "price", "type": "numeric"}]}),
    )
    .await;
    lab.hset("f:cheap", &[("price", "1")]).await;
    lab.hset("f:dear", &[("price", "50")]).await;
    let (_, def) = get(&lab, "ix").await;
    assert_eq!(def["num_docs"], 1, "{def}");
    let (status, _) = lab
        .call("DELETE", "/api/lab/indexes/ix?delete_documents=true", None)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert!(!lab.hash_exists("f:dear").await);
    // Documents the index never held are not its to delete.
    assert!(lab.hash_exists("f:cheap").await);
    lab.stop().await;
}

#[tokio::test]
async fn a_bad_delete_documents_value_is_a_400_and_drops_nothing() {
    let lab = Lab::start().await;
    create(
        &lab,
        json!({"name": "ix", "fields": [{"name": "t", "type": "text"}]}),
    )
    .await;
    for value in ["maybe", "1", "TRUE", ""] {
        let (status, out) = lab
            .call(
                "DELETE",
                &format!("/api/lab/indexes/ix?delete_documents={value}"),
                None,
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{value:?}");
        assert!(
            out["error"]
                .as_str()
                .is_some_and(|e| e.starts_with("InvalidArgument: ") && e.len() > 17),
            "{value:?}: the body is not a JSON error: {out}"
        );
    }
    let (status, _) = get(&lab, "ix").await;
    assert_eq!(status, StatusCode::OK, "the index is still there");
    lab.stop().await;
}

#[tokio::test]
async fn dropping_twice_is_404_the_second_time_and_the_name_is_reusable() {
    let lab = Lab::start().await;
    let ix = json!({"name": "ix", "fields": [{"name": "t", "type": "text"}]});
    create(&lab, ix.clone()).await;
    let (status, _) = lab.call("DELETE", "/api/lab/indexes/ix", None).await;
    assert_eq!(status, StatusCode::OK);
    let (status, out) = lab.call("DELETE", "/api/lab/indexes/ix", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    let (status, out) = create(&lab, ix).await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    lab.stop().await;
}

// ---------------------------------------------------------------- huge input

#[tokio::test]
async fn many_fields_and_many_prefixes_round_trip() {
    let lab = Lab::start().await;
    let fields: Vec<Value> = (0..300)
        .map(|n| {
            let kind = ["text", "tag", "numeric"][n % 3];
            json!({"name": format!("f{n}"), "type": kind})
        })
        .collect();
    let prefixes: Vec<String> = (0..300).map(|n| format!("p{n}:")).collect();
    let (status, out) = create(
        &lab,
        json!({"name": "big", "prefixes": prefixes, "fields": fields}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    let (_, def) = get(&lab, "big").await;
    assert_eq!(def["fields"].as_array().unwrap().len(), 300);
    assert_eq!(def["prefixes"].as_array().unwrap().len(), 300);
    assert_eq!(def["fields"][299]["name"], "f299");
    assert_eq!(def["fields"][299]["type"], "numeric");
    assert_eq!(def["prefixes"][299], "p299:");

    let more: Vec<Value> = (300..600)
        .map(|n| json!({"name": format!("f{n}"), "type": "text"}))
        .collect();
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/indexes/big/fields",
            Some(json!({"fields": more})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out["added"], 300);
    lab.stop().await;
}

#[tokio::test]
async fn a_long_filter_is_answered_not_crashed() {
    let lab = Lab::start().await;
    let filter = (0..500).map(|_| "@n > 0").collect::<Vec<_>>().join(" && ");
    let (status, out) = create(
        &lab,
        json!({"name": "ix", "filter": filter, "fields": [{"name": "n", "type": "numeric"}]}),
    )
    .await;
    assert!(
        status == StatusCode::CREATED || status == StatusCode::BAD_REQUEST,
        "{status}: {}",
        out.to_string().chars().take(200).collect::<String>()
    );
    lab.stop().await;
}

#[tokio::test]
async fn a_body_over_the_size_limit_is_a_client_error() {
    let lab = Lab::start().await;
    let name = "x".repeat(5 * 1024 * 1024);
    let body = json!({"name": name, "fields": [{"name": "t", "type": "text"}]});
    let (status, _) = create(&lab, body).await;
    assert!(status.is_client_error(), "{status}");
    lab.stop().await;
}

// ---------------------------------------------------------------- filters

#[tokio::test]
async fn filters_are_validated_by_the_server_and_nothing_is_created() {
    let lab = Lab::start().await;
    for filter in ["@price >", "(((", "price > 1 &&", "@@@", "\u{0}"] {
        let (status, out) = create(
            &lab,
            json!({"name": "f", "filter": filter, "fields": [{"name": "price", "type": "numeric"}]}),
        )
        .await;
        assert!(status.is_client_error(), "{filter:?}: {status} {out}");
        assert!(out["error"].is_string(), "{filter:?}: {out}");
    }
    let (_, list) = lab.call("GET", "/api/lab/indexes", None).await;
    assert_eq!(list, json!({"names": []}));
    lab.stop().await;
}

#[tokio::test]
async fn a_filter_reads_back_exactly_as_given() {
    let lab = Lab::start().await;
    let filter = "@price > 10 && @title == \"a b\"";
    let (status, out) = create(
        &lab,
        json!({"name": "f", "filter": filter, "default_score": 0.0, "fields": [
            {"name": "price", "type": "numeric"}, {"name": "title", "type": "tag"}]}),
    )
    .await;
    if status == StatusCode::CREATED {
        let (_, def) = get(&lab, "f").await;
        assert_eq!(def["filter"], filter);
        assert_eq!(def["default_score"], 0.0);
    } else {
        // The filter grammar may refuse it; then it must be the server's text.
        assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
        assert!(error_text(&out).starts_with("InvalidArgument: "), "{out}");
    }
    lab.stop().await;
}

// ---------------------------------------------------------------- routing and guard

#[tokio::test]
async fn unknown_lab_routes_and_wrong_methods_are_refused() {
    let lab = Lab::start().await;
    let (status, _) = lab.call("GET", "/api/lab/nothing", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    // Marker present: a method the route does not have is 405, never a write.
    let (status, _) = lab.call("PUT", "/api/lab/indexes", Some(json!({}))).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    let (status, _) = lab.call("DELETE", "/api/lab/indexes", None).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    let (status, _) = lab.call("GET", "/api/lab/indexes/x/fields", None).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    let (status, _) = lab
        .call("POST", "/api/lab/indexes/x", Some(json!({})))
        .await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    lab.stop().await;
}

#[tokio::test]
async fn a_blind_call_without_the_marker_is_refused_for_every_write_even_with_bad_input() {
    let lab = Lab::start().await;
    create(
        &lab,
        json!({"name": "ix", "prefixes": ["g:"], "fields": [{"name": "t", "type": "text"}]}),
    )
    .await;
    lab.hset("g:1", &[("t", "x")]).await;
    // Same-origin Origin header but no marker: still refused.
    for (method, uri, body) in [
        ("DELETE", "/api/lab/indexes/ix?delete_documents=true", None),
        (
            "POST",
            "/api/lab/indexes/ix/fields",
            Some(json!({"fields": [{"name": "z", "type": "text"}]}).to_string()),
        ),
    ] {
        let (status, out) = lab
            .request(
                method,
                uri,
                &[
                    ("origin", "http://localhost:8080"),
                    ("host", "localhost:8080"),
                ],
                body,
            )
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {uri}: {out}");
    }
    assert!(lab.hash_exists("g:1").await);
    let (_, def) = get(&lab, "ix").await;
    assert_eq!(def["fields"].as_array().unwrap().len(), 1);
    lab.stop().await;
}

// ---------------------------------------------------------------- concurrency

#[tokio::test]
async fn concurrent_creators_of_one_name_get_one_201_and_the_rest_409() {
    let lab = std::sync::Arc::new(Lab::start().await);
    let mut tasks = Vec::new();
    for _ in 0..12 {
        let lab = std::sync::Arc::clone(&lab);
        tasks.push(tokio::spawn(async move {
            create(
                &lab,
                json!({"name": "race", "fields": [{"name": "t", "type": "text"}]}),
            )
            .await
            .0
        }));
    }
    let mut created = 0;
    let mut conflicts = 0;
    for task in tasks {
        match task.await.unwrap() {
            StatusCode::CREATED => created += 1,
            StatusCode::CONFLICT => conflicts += 1,
            other => panic!("unexpected {other}"),
        }
    }
    assert_eq!((created, conflicts), (1, 11));
    let (_, list) = lab.call("GET", "/api/lab/indexes", None).await;
    assert_eq!(list, json!({"names": ["race"]}));
}

#[tokio::test]
async fn concurrent_alters_of_distinct_fields_all_land() {
    let lab = std::sync::Arc::new(Lab::start().await);
    create(
        &lab,
        json!({"name": "ix", "fields": [{"name": "t", "type": "text"}]}),
    )
    .await;
    let mut tasks = Vec::new();
    for n in 0..10 {
        let lab = std::sync::Arc::clone(&lab);
        tasks.push(tokio::spawn(async move {
            lab.call(
                "POST",
                "/api/lab/indexes/ix/fields",
                Some(json!({"fields": [{"name": format!("c{n}"), "type": "numeric"}]})),
            )
            .await
            .0
        }));
    }
    for task in tasks {
        assert_eq!(task.await.unwrap(), StatusCode::OK);
    }
    let (_, def) = get(&lab, "ix").await;
    assert_eq!(def["fields"].as_array().unwrap().len(), 11, "{def}");
}

#[tokio::test]
async fn num_docs_follows_deletes_and_overwrites_of_hashes() {
    let lab = Lab::start().await;
    create(
        &lab,
        json!({"name": "ix", "prefixes": ["d:"], "fields": [{"name": "t", "type": "text"}]}),
    )
    .await;
    for n in 0..5 {
        lab.hset(&format!("d:{n}"), &[("t", "x")]).await;
    }
    lab.hset("d:0", &[("t", "again")]).await; // overwrite, not a new doc
    let (_, def) = get(&lab, "ix").await;
    assert_eq!(def["num_docs"], 5);
    let mut client = lab.client().await;
    client
        .delete_keys(rations_server::pb::KeysRequest {
            keys: vec!["d:1".to_owned()],
        })
        .await
        .unwrap();
    let (_, def) = get(&lab, "ix").await;
    assert_eq!(def["num_docs"], 4);
    lab.stop().await;
}

#[tokio::test]
async fn an_empty_field_name_and_a_filter_on_an_unwritten_field_are_allowed() {
    let lab = Lab::start().await;
    // SPEC: a field name may be any string, including the empty one.
    let (status, out) = create(
        &lab,
        json!({"name": "e", "prefixes": ["e:"], "filter": "@absent > 1",
               "fields": [{"name": "", "type": "text"}, {"name": "n", "type": "numeric"}]}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    lab.hset("e:1", &[("n", "5")]).await;
    let (_, def) = get(&lab, "e").await;
    assert_eq!(def["fields"][0]["name"], "");
    assert_eq!(
        def["num_docs"], 0,
        "a hash without the filtered field does not pass: {def}"
    );
    lab.stop().await;
}

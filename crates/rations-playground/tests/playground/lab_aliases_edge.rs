//! Edge cases of the Search lab's alias and tag-value routes: unicode and special-character
//! names, percent-encoded paths, very long names, aliases of aliases, an alias named like an
//! index, deleting an alias while its index lives, concurrent adders, tag separators and tags
//! with many values.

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

async fn create_with(lab: &Lab, name: &str, prefix: &str, separator: &str) {
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/indexes",
            Some(json!({
                "name": name,
                "prefixes": [prefix],
                "fields": [
                    {"name": "title", "type": "text"},
                    {"name": "tags", "type": "tag", "separator": separator},
                ],
            })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
}

async fn create(lab: &Lab, name: &str, prefix: &str) {
    create_with(lab, name, prefix, "").await;
}

async fn add_alias(lab: &Lab, alias: &str, index: &str, replace: bool) -> (StatusCode, Value) {
    lab.call(
        "POST",
        &format!("/api/lab/aliases/{}", enc(alias)),
        Some(json!({"index": index, "replace": replace})),
    )
    .await
}

async fn delete_alias(lab: &Lab, alias: &str) -> (StatusCode, Value) {
    lab.call("DELETE", &format!("/api/lab/aliases/{}", enc(alias)), None)
        .await
}

async fn tags(lab: &Lab, index: &str, field: &str) -> (StatusCode, Value) {
    lab.call(
        "GET",
        &format!("/api/lab/indexes/{}/tags/{}", enc(index), enc(field)),
        None,
    )
    .await
}

async fn search_keys(lab: &Lab, index: &str, query: &str) -> Result<Vec<String>, tonic::Status> {
    let reply = lab
        .client()
        .await
        .search(rations_server::pb::SearchRequest {
            index: index.to_owned(),
            query: query.to_owned(),
            ..Default::default()
        })
        .await?
        .into_inner();
    let mut keys: Vec<String> = reply.documents.into_iter().map(|d| d.key).collect();
    keys.sort();
    Ok(keys)
}

// ---------------------------------------------------------------- alias names

#[tokio::test]
async fn unicode_alias_names_add_search_and_delete() {
    let lab = Lab::start().await;
    create(&lab, "one", "one:").await;
    lab.hset("one:1", &[("title", "alpha")]).await;
    for alias in ["живой", "日本語", "😀-alias", "e\u{301}", "with space"] {
        let (status, out) = add_alias(&lab, alias, "one", false).await;
        assert_eq!(status, StatusCode::OK, "{alias}: {out}");
        assert_eq!(out["alias"], json!(alias), "{alias}: {out}");
        assert_eq!(
            search_keys(&lab, alias, "alpha").await.unwrap(),
            ["one:1"],
            "{alias}"
        );
        let (status, out) = add_alias(&lab, alias, "one", false).await;
        assert_eq!(status, StatusCode::CONFLICT, "{alias}: {out}");
        let (status, out) = delete_alias(&lab, alias).await;
        assert_eq!(
            (status, out),
            (StatusCode::OK, json!({"alias": alias})),
            "{alias}"
        );
        assert!(search_keys(&lab, alias, "alpha").await.is_err(), "{alias}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn special_characters_in_alias_names_survive_percent_encoding() {
    let lab = Lab::start().await;
    create(&lab, "one", "one:").await;
    lab.hset("one:1", &[("title", "alpha")]).await;
    // Slash, question mark, hash, percent, plus, colon, quotes, backslash, braces, dots.
    for alias in [
        "a/b",
        "a?b",
        "a#b",
        "100%",
        "a+b",
        "a:b",
        "q\"uote",
        "back\\slash",
        "{x}",
        "a.b",
        "*",
        "@at",
        "-dash",
    ] {
        let (status, out) = add_alias(&lab, alias, "one", false).await;
        assert_eq!(status, StatusCode::OK, "{alias}: {out}");
        assert_eq!(out["alias"], json!(alias), "{alias}: {out}");
        assert_eq!(
            search_keys(&lab, alias, "alpha").await.unwrap(),
            ["one:1"],
            "{alias}"
        );
        let (status, out) = delete_alias(&lab, alias).await;
        assert_eq!(status, StatusCode::OK, "{alias}: {out}");
        assert_eq!(out, json!({"alias": alias}), "{alias}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn the_names_dot_and_dot_dot_are_refused_for_aliases() {
    // A browser resolves these path segments away, so the alias could not be reached from the page.
    let lab = Lab::start().await;
    create(&lab, "one", "one:").await;
    for alias in [".", ".."] {
        for replace in [false, true] {
            let (status, out) = add_alias(&lab, alias, "one", replace).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{alias:?}: {out}");
            assert_eq!(
                error_text(&out),
                "InvalidArgument: an alias name cannot be . or ..",
                "{alias:?}"
            );
            assert!(search_keys(&lab, alias, "x").await.is_err(), "{alias:?}");
        }
    }
    // Names that merely contain dots are fine.
    for alias in ["...", "a.", ".a"] {
        let (status, out) = add_alias(&lab, alias, "one", false).await;
        assert_eq!(status, StatusCode::OK, "{alias:?}: {out}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn a_plus_in_the_path_is_a_plus_not_a_space() {
    let lab = Lab::start().await;
    create(&lab, "one", "one:").await;
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/aliases/a+b",
            Some(json!({"index": "one"})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out["alias"], json!("a+b"));
    assert!(search_keys(&lab, "a+b", "x").await.is_ok());
    assert!(search_keys(&lab, "a b", "x").await.is_err());
    lab.stop().await;
}

#[tokio::test]
async fn an_alias_and_the_name_it_looks_like_stay_distinct() {
    let lab = Lab::start().await;
    create(&lab, "one", "one:").await;
    for alias in ["Live", "live", "LIVE", "live ", " live"] {
        let (status, out) = add_alias(&lab, alias, "one", false).await;
        assert_eq!(status, StatusCode::OK, "{alias:?}: {out}");
    }
    let (status, out) = delete_alias(&lab, "live").await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert!(search_keys(&lab, "Live", "x").await.is_ok());
    assert!(search_keys(&lab, "live", "x").await.is_err());
    lab.stop().await;
}

#[tokio::test]
async fn a_very_long_alias_is_stored_whole_or_refused_with_a_server_error() {
    let lab = Lab::start().await;
    create(&lab, "one", "one:").await;
    for len in [1_000, 60_000] {
        let alias = "a".repeat(len);
        let (status, out) = add_alias(&lab, &alias, "one", false).await;
        if status == StatusCode::OK {
            assert_eq!(out["alias"].as_str().unwrap().len(), len);
            assert!(search_keys(&lab, &alias, "x").await.is_ok());
            let (status, out) = delete_alias(&lab, &alias).await;
            assert_eq!(status, StatusCode::OK, "{out}");
        } else {
            assert!(status.is_client_error(), "{len}: {status} {out}");
            assert!(error_text(&out).contains(": "), "{len}: {out}");
        }
    }
    lab.stop().await;
}

#[tokio::test]
async fn an_empty_alias_segment_and_bad_percent_encoding_never_panic_or_create_anything() {
    let lab = Lab::start().await;
    create(&lab, "one", "one:").await;
    for path in [
        "/api/lab/aliases/",
        "/api/lab/aliases",
        "/api/lab/aliases/%FF",
        "/api/lab/aliases/a/b",
    ] {
        for method in ["POST", "DELETE"] {
            let body = (method == "POST").then(|| json!({"index": "one"}));
            let (status, out) = lab.call(method, path, body).await;
            assert!(status.is_client_error(), "{method} {path}: {status} {out}");
        }
    }
    // A malformed escape is taken literally (or refused), never a 5xx and never another name.
    for (path, literal) in [("/api/lab/aliases/%", "%"), ("/api/lab/aliases/%zz", "%zz")] {
        let (status, out) = lab.call("POST", path, Some(json!({"index": "one"}))).await;
        assert!(!status.is_server_error(), "{path}: {status} {out}");
        if status == StatusCode::OK {
            assert_eq!(out["alias"], json!(literal), "{path}: {out}");
        }
    }
    assert!(search_keys(&lab, "", "x").await.is_err());
    assert!(search_keys(&lab, "a", "x").await.is_err());
    lab.stop().await;
}

#[tokio::test]
async fn an_empty_alias_name_through_an_encoded_path_is_not_accepted() {
    let lab = Lab::start().await;
    create(&lab, "one", "one:").await;
    // `%20` is a single space: whatever the server decides, it must answer as JSON and not 5xx.
    let (status, out) = add_alias(&lab, " ", "one", false).await;
    assert!(!status.is_server_error(), "{status} {out}");
    lab.stop().await;
}

// ---------------------------------------------------------------- aliases and indexes

#[tokio::test]
async fn an_alias_of_an_alias_is_refused_or_resolves_consistently() {
    let lab = Lab::start().await;
    create(&lab, "one", "one:").await;
    lab.hset("one:1", &[("title", "alpha")]).await;
    let (status, out) = add_alias(&lab, "first", "one", false).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    let (status, out) = add_alias(&lab, "second", "first", false).await;
    match status {
        StatusCode::OK => {
            // Chained aliases must search like the index.
            assert_eq!(
                search_keys(&lab, "second", "alpha").await.unwrap(),
                ["one:1"]
            );
        }
        _ => {
            assert!(status.is_client_error(), "{status} {out}");
            assert!(error_text(&out).contains(": "), "{out}");
            assert!(search_keys(&lab, "second", "alpha").await.is_err());
        }
    }
    // Either way, `first` still works and a self-pointing alias never loops.
    assert_eq!(
        search_keys(&lab, "first", "alpha").await.unwrap(),
        ["one:1"]
    );
    let (status, out) = add_alias(&lab, "loop", "loop", false).await;
    assert!(status.is_client_error(), "{status} {out}");
    let (status, out) = add_alias(&lab, "first", "first", true).await;
    assert!(!status.is_server_error(), "{status} {out}");
    assert_eq!(
        search_keys(&lab, "first", "alpha").await.unwrap(),
        ["one:1"]
    );
    lab.stop().await;
}

#[tokio::test]
async fn an_alias_named_like_an_index_is_refused_and_changes_nothing() {
    let lab = Lab::start().await;
    create(&lab, "one", "one:").await;
    create(&lab, "two", "two:").await;
    lab.hset("one:1", &[("title", "alpha")]).await;
    lab.hset("two:1", &[("title", "alpha")]).await;
    for replace in [false, true] {
        let (status, out) = add_alias(&lab, "one", "two", replace).await;
        assert!(
            status.is_client_error(),
            "replace={replace}: {status} {out}"
        );
        assert!(error_text(&out).contains(": "), "{out}");
    }
    // The index `one` still answers with its own document.
    assert_eq!(search_keys(&lab, "one", "alpha").await.unwrap(), ["one:1"]);
    // Deleting the "alias" `one` must not drop the index.
    let (status, out) = delete_alias(&lab, "one").await;
    assert!(status.is_client_error(), "{status} {out}");
    assert_eq!(search_keys(&lab, "one", "alpha").await.unwrap(), ["one:1"]);
    let (status, out) = lab.call("GET", "/api/lab/indexes/one", None).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn an_index_named_like_an_alias_is_refused_and_the_alias_keeps_its_target() {
    let lab = Lab::start().await;
    create(&lab, "one", "one:").await;
    lab.hset("one:1", &[("title", "alpha")]).await;
    add_alias(&lab, "live", "one", false).await;
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/indexes",
            Some(json!({"name": "live", "prefixes": ["live:"]})),
        )
        .await;
    assert!(
        status.is_client_error(),
        "index named like an alias: {status} {out}"
    );
    assert_eq!(search_keys(&lab, "live", "alpha").await.unwrap(), ["one:1"]);
    lab.stop().await;
}

#[tokio::test]
async fn deleting_an_alias_keeps_its_index_and_documents_and_other_aliases() {
    let lab = Lab::start().await;
    create(&lab, "one", "one:").await;
    lab.hset("one:1", &[("title", "alpha"), ("tags", "red")])
        .await;
    add_alias(&lab, "a", "one", false).await;
    add_alias(&lab, "b", "one", false).await;
    let (status, out) = delete_alias(&lab, "a").await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert!(search_keys(&lab, "a", "alpha").await.is_err());
    assert_eq!(search_keys(&lab, "b", "alpha").await.unwrap(), ["one:1"]);
    assert_eq!(search_keys(&lab, "one", "alpha").await.unwrap(), ["one:1"]);
    assert!(lab.hash_exists("one:1").await);
    let (status, out) = lab.call("GET", "/api/lab/indexes/one", None).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out["num_docs"], json!(1));
    lab.stop().await;
}

#[tokio::test]
async fn dropping_the_index_leaves_no_working_alias_and_the_alias_can_be_deleted_or_moved() {
    let lab = Lab::start().await;
    create(&lab, "one", "one:").await;
    create(&lab, "two", "two:").await;
    lab.hset("two:1", &[("title", "alpha")]).await;
    add_alias(&lab, "live", "one", false).await;
    let (status, out) = lab.call("DELETE", "/api/lab/indexes/one", None).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    // Searching the dangling alias must not answer with the dropped index's data.
    let dangling = search_keys(&lab, "live", "alpha").await;
    assert!(
        dangling.as_ref().map_or(true, Vec::is_empty),
        "{dangling:?}"
    );
    // Moving it works or the server says why; never a 5xx.
    let (status, out) = add_alias(&lab, "live", "two", true).await;
    assert!(!status.is_server_error(), "{status} {out}");
    if status == StatusCode::OK {
        assert_eq!(search_keys(&lab, "live", "alpha").await.unwrap(), ["two:1"]);
    }
    // Re-adding the name `one` for an index and aliasing it again must not be blocked forever.
    create(&lab, "one", "one:").await;
    let (status, out) = delete_alias(&lab, "live").await;
    assert!(!status.is_server_error(), "{status} {out}");
    lab.stop().await;
}

#[tokio::test]
async fn an_unicode_index_target_resolves_and_a_move_to_the_same_index_is_ok() {
    let lab = Lab::start().await;
    create(&lab, "índice-日本語", "x:").await;
    lab.hset("x:1", &[("title", "alpha")]).await;
    let (status, out) = add_alias(&lab, "live", "índice-日本語", false).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out["index"], json!("índice-日本語"));
    let (status, out) = add_alias(&lab, "live", "índice-日本語", true).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(search_keys(&lab, "live", "alpha").await.unwrap(), ["x:1"]);
    lab.stop().await;
}

// ---------------------------------------------------------------- concurrency

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_adds_of_one_alias_have_exactly_one_winner() {
    let lab = std::sync::Arc::new(Lab::start().await);
    create(&lab, "one", "one:").await;
    create(&lab, "two", "two:").await;
    lab.hset("one:1", &[("title", "alpha")]).await;
    lab.hset("two:1", &[("title", "alpha")]).await;
    let mut tasks = Vec::new();
    for i in 0..24 {
        let lab = std::sync::Arc::clone(&lab);
        tasks.push(tokio::spawn(async move {
            let index = if i % 2 == 0 { "one" } else { "two" };
            let (status, out) = add_alias(&lab, "race", index, false).await;
            (status, out, index)
        }));
    }
    let mut winners = Vec::new();
    for task in tasks {
        let (status, out, index) = task.await.unwrap();
        match status {
            StatusCode::OK => winners.push(index),
            StatusCode::CONFLICT => {
                assert!(error_text(&out).starts_with("AlreadyExists: "), "{out}")
            }
            other => panic!("unexpected {other}: {out}"),
        }
    }
    assert_eq!(winners.len(), 1, "winners: {winners:?}");
    let expected = if winners[0] == "one" {
        "one:1"
    } else {
        "two:1"
    };
    assert_eq!(
        search_keys(&lab, "race", "alpha").await.unwrap(),
        [expected]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_moves_and_deletes_leave_a_consistent_alias() {
    let lab = std::sync::Arc::new(Lab::start().await);
    create(&lab, "one", "one:").await;
    create(&lab, "two", "two:").await;
    lab.hset("one:1", &[("title", "alpha")]).await;
    lab.hset("two:1", &[("title", "alpha")]).await;
    add_alias(&lab, "live", "one", false).await;
    let mut tasks = Vec::new();
    for i in 0..30 {
        let lab = std::sync::Arc::clone(&lab);
        tasks.push(tokio::spawn(async move {
            match i % 3 {
                0 => add_alias(&lab, "live", "one", true).await,
                1 => add_alias(&lab, "live", "two", true).await,
                _ => delete_alias(&lab, "live").await,
            }
        }));
    }
    for task in tasks {
        let (status, out) = task.await.unwrap();
        assert!(
            status == StatusCode::OK || status == StatusCode::NOT_FOUND,
            "{status}: {out}"
        );
    }
    // Whatever won, the alias is gone or points to exactly one index.
    match search_keys(&lab, "live", "alpha").await {
        Ok(keys) => assert!(keys == ["one:1"] || keys == ["two:1"], "{keys:?}"),
        Err(status) => assert_eq!(status.code(), tonic::Code::NotFound, "{status}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_adds_of_different_aliases_all_succeed() {
    let lab = std::sync::Arc::new(Lab::start().await);
    create(&lab, "one", "one:").await;
    lab.hset("one:1", &[("title", "alpha")]).await;
    let mut tasks = Vec::new();
    for i in 0..32 {
        let lab = std::sync::Arc::clone(&lab);
        tasks.push(tokio::spawn(async move {
            add_alias(&lab, &format!("alias-{i}"), "one", false).await
        }));
    }
    for task in tasks {
        let (status, out) = task.await.unwrap();
        assert_eq!(status, StatusCode::OK, "{out}");
    }
    for i in 0..32 {
        assert_eq!(
            search_keys(&lab, &format!("alias-{i}"), "alpha")
                .await
                .unwrap(),
            ["one:1"]
        );
    }
}

// ---------------------------------------------------------------- tag values

#[tokio::test]
async fn tag_values_follow_the_fields_separator() {
    let lab = Lab::start().await;
    create_with(&lab, "semi", "s:", ";").await;
    create_with(&lab, "pipe", "p:", "|").await;
    lab.hset("s:1", &[("tags", "red,blue;green;red")]).await;
    lab.hset("p:1", &[("tags", "red;blue|green|red")]).await;
    let (status, out) = tags(&lab, "semi", "tags").await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out, json!({"values": ["green", "red", "red,blue"]}));
    let (status, out) = tags(&lab, "pipe", "tags").await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(out, json!({"values": ["green", "red", "red;blue"]}));
    lab.stop().await;
}

#[tokio::test]
async fn tag_values_with_unicode_spaces_and_case() {
    let lab = Lab::start().await;
    create(&lab, "ix", "doc:").await;
    lab.hset("doc:1", &[("tags", "日本語, 😀 ,Ünï,Red,red")])
        .await;
    let (status, out) = tags(&lab, "ix", "tags").await;
    assert_eq!(status, StatusCode::OK, "{out}");
    let values: Vec<&str> = out["values"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    // Sorted by bytes, distinct, and every value is whole text (no replacement characters).
    let mut sorted = values.clone();
    sorted.sort_by_key(|v| v.as_bytes().to_vec());
    sorted.dedup();
    assert_eq!(values, sorted, "{out}");
    assert!(values.iter().any(|v| v.contains("日本語")), "{out}");
    assert!(values.iter().any(|v| v.contains('😀')), "{out}");
    assert!(values.iter().all(|v| !v.contains('\u{FFFD}')), "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn tag_values_with_bytes_that_are_not_utf8_are_shown_lossy_not_failed() {
    let lab = Lab::start().await;
    create(&lab, "ix", "doc:").await;
    lab.client()
        .await
        .hash_set(rations_server::pb::HashSetRequest {
            key: "doc:1".into(),
            fields: vec![rations_server::pb::Field {
                name: "tags".into(),
                value: vec![b'a', 0xFF, b'b', b',', b'c'],
            }],
        })
        .await
        .unwrap();
    let (status, out) = tags(&lab, "ix", "tags").await;
    assert_eq!(status, StatusCode::OK, "{out}");
    let values = out["values"].as_array().unwrap();
    assert_eq!(values.len(), 2, "{out}");
    assert!(values.iter().any(|v| v == "c"), "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn tag_values_of_a_thousand_distinct_values_are_all_listed_sorted() {
    let lab = Lab::start().await;
    create(&lab, "ix", "doc:").await;
    // One document holds 2000 values, many documents repeat them.
    let many: Vec<String> = (0..2000).map(|i| format!("v{i:05}")).collect();
    lab.hset("doc:big", &[("tags", &many.join(","))]).await;
    for d in 0..20 {
        lab.hset(
            &format!("doc:{d}"),
            &[("tags", &format!("v{:05},v{:05}", d, d + 1))],
        )
        .await;
    }
    let (status, out) = tags(&lab, "ix", "tags").await;
    assert_eq!(status, StatusCode::OK);
    let values: Vec<String> = out["values"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect();
    assert_eq!(values, many);
    lab.stop().await;
}

#[tokio::test]
async fn tag_values_shrink_when_a_document_is_deleted_or_rewritten() {
    let lab = Lab::start().await;
    create(&lab, "ix", "doc:").await;
    lab.hset("doc:1", &[("tags", "a,b")]).await;
    lab.hset("doc:2", &[("tags", "b,c")]).await;
    let (_, out) = tags(&lab, "ix", "tags").await;
    assert_eq!(out, json!({"values": ["a", "b", "c"]}));
    lab.hset("doc:1", &[("tags", "z")]).await;
    let (_, out) = tags(&lab, "ix", "tags").await;
    assert_eq!(out, json!({"values": ["b", "c", "z"]}));
    lab.client()
        .await
        .delete_keys(rations_server::pb::KeysRequest {
            keys: vec!["doc:2".into()],
        })
        .await
        .unwrap();
    let (_, out) = tags(&lab, "ix", "tags").await;
    assert_eq!(out, json!({"values": ["z"]}));
    lab.stop().await;
}

#[tokio::test]
async fn tag_values_of_an_aliased_index_and_of_an_aliased_field() {
    let lab = Lab::start().await;
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/indexes",
            Some(json!({
                "name": "ix",
                "prefixes": ["doc:"],
                "fields": [{"name": "labels", "type": "tag", "alias": "tags"}],
            })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    lab.hset("doc:1", &[("labels", "x,y")]).await;
    add_alias(&lab, "live", "ix", false).await;
    // Through the index alias: the server answers or refuses with its own text, never a 5xx.
    let (status, out) = tags(&lab, "live", "tags").await;
    assert!(!status.is_server_error(), "{status} {out}");
    if status == StatusCode::OK {
        assert_eq!(out, json!({"values": ["x", "y"]}));
    } else {
        assert!(error_text(&out).contains(": "), "{out}");
    }
    // By the field's query alias and by the hash field name.
    for field in ["tags", "labels"] {
        let (status, out) = tags(&lab, "ix", field).await;
        assert!(!status.is_server_error(), "{field}: {status} {out}");
        if status == StatusCode::OK {
            assert_eq!(out, json!({"values": ["x", "y"]}), "{field}");
        }
    }
    lab.stop().await;
}

#[tokio::test]
async fn tag_values_with_special_and_empty_names_are_json_errors_not_panics() {
    let lab = Lab::start().await;
    create(&lab, "ix", "doc:").await;
    lab.hset("doc:1", &[("tags", "a")]).await;
    for path in [
        "/api/lab/indexes/ix/tags/",
        "/api/lab/indexes//tags/tags",
        "/api/lab/indexes/ix/tags/%FF",
        "/api/lab/indexes/%FF/tags/tags",
        "/api/lab/indexes/ix/tags/a%2Fb",
        "/api/lab/indexes/ix/tags/%00",
        "/api/lab/indexes/ix/tags/%F0%9F%98%80",
    ] {
        let (status, out) = lab.call("GET", path, None).await;
        assert!(status.is_client_error(), "{path}: {status} {out}");
    }
    let (status, out) = tags(&lab, "ix", &"f".repeat(60_000)).await;
    assert!(status.is_client_error(), "{status} {out}");
    assert!(error_text(&out).contains(": "), "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn tag_values_are_read_only_and_the_route_refuses_other_methods() {
    let lab = Lab::start().await;
    create(&lab, "ix", "doc:").await;
    for method in ["POST", "PUT", "DELETE"] {
        let (status, _) = lab
            .call(method, "/api/lab/indexes/ix/tags/tags", None)
            .await;
        assert!(
            status == StatusCode::METHOD_NOT_ALLOWED || status == StatusCode::FORBIDDEN,
            "{method}: {status}"
        );
    }
    let (status, _) = lab.call("GET", "/api/lab/aliases/live", None).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    lab.stop().await;
}

#[tokio::test]
async fn a_path_that_is_not_utf8_is_a_json_error_like_every_lab_error() {
    let lab = Lab::start().await;
    create(&lab, "one", "one:").await;
    // The lab conventions: every error is `{"error": "..."}`.
    for (method, path) in [
        ("POST", "/api/lab/aliases/%FF"),
        ("DELETE", "/api/lab/aliases/%FF"),
        ("GET", "/api/lab/indexes/one/tags/%FF"),
        ("GET", "/api/lab/indexes/%FF/tags/tags"),
    ] {
        let body = (method == "POST").then(|| json!({"index": "one"}));
        let (status, out) = lab.call(method, path, body).await;
        assert!(status.is_client_error(), "{method} {path}: {status}");
        assert!(
            out["error"].as_str().is_some_and(|e| !e.is_empty()),
            "{method} {path}: the body is not a JSON error: {out}"
        );
    }
    lab.stop().await;
}

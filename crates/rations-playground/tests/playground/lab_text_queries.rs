//! What the engine answers over the fixed documents of the test support, asked through the typed
//! calls: stemming, phrase, prefix, fuzzy, tag and numeric queries, sorting, prefixes with other
//! scripts, and markup that is stored and returned as it is.

use std::collections::BTreeMap;

use crate::lab_support::sample::{document, index_definition, MARKUP_TEXT};
use crate::lab_support::Lab;
use axum::http::StatusCode;
use rations_server::pb;
use serde_json::json;

type Fields = BTreeMap<String, String>;

/// The fields of the hash `key` (empty if it does not exist).
async fn fields_of(lab: &Lab, key: &str) -> Fields {
    canon(
        lab.client()
            .await
            .hash_get_all(pb::HashKeyRequest {
                key: key.to_owned(),
            })
            .await
            .unwrap()
            .into_inner()
            .fields
            .into_iter()
            .map(|f| (f.name, String::from_utf8(f.value).unwrap()))
            .collect(),
    )
}

/// Fields with the numeric ones in their canonical form: an index over NUMERIC fields stores
/// `255.50` as `255.5` and `118.00` as `118`, so the text is compared as a number.
fn canon(fields: Fields) -> Fields {
    fields
        .into_iter()
        .map(|(k, v)| {
            if k == "price" || k == "rating" {
                let n: f64 = v.parse().unwrap_or(f64::NAN);
                (k, format!("{n}"))
            } else {
                (k, v)
            }
        })
        .collect()
}

/// The fields the generator gives document `n` of `seed`.
fn expected(seed: u64, n: u64) -> Fields {
    canon(
        document(seed, n)
            .fields
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v))
            .collect(),
    )
}

async fn num_docs(lab: &Lab, index: &str) -> u64 {
    let (status, out) = lab
        .call("GET", &format!("/api/lab/indexes/{index}"), None)
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    out["num_docs"].as_u64().unwrap()
}

/// The keys a search of the index `docs` finds (up to 1000), sorted.
async fn found(lab: &Lab, query: &str) -> Vec<String> {
    found_in(lab, "docs", query).await
}

async fn found_in(lab: &Lab, index: &str, query: &str) -> Vec<String> {
    let reply = lab
        .client()
        .await
        .search(pb::SearchRequest {
            index: index.to_owned(),
            query: query.to_owned(),
            limit: Some(pb::SearchLimit {
                offset: 0,
                count: 1000,
            }),
            no_content: true,
            ..Default::default()
        })
        .await
        .unwrap_or_else(|e| panic!("search {query:?}: {e}"))
        .into_inner();
    let mut keys: Vec<String> = reply.documents.into_iter().map(|d| d.key).collect();
    keys.sort();
    keys
}

#[tokio::test]
async fn an_empty_prefix_writes_keys_that_are_plain_numbers() {
    let lab = Lab::start().await;
    lab.write_documents("", 1, 4).await;
    assert!(lab.hash_exists("0").await && lab.hash_exists("3").await);
    assert!(!lab.hash_exists("doc:0").await);
    // An index over every hash holds them.
    lab.create_index(
        json!({"name": "all", "prefixes": [""], "fields": [{"name": "description", "type": "text"}]}),
    )
    .await;
    assert_eq!(num_docs(&lab, "all").await, 4);
    assert_eq!(found_in(&lab, "all", "escaping").await, ["0"]);
    lab.stop().await;
}

#[tokio::test]
async fn an_index_on_a_unicode_prefix_finds_the_documents() {
    let lab = Lab::start().await;
    let prefix = "文書:🙂:";
    lab.create_index(json!({
        "name": "u",
        "prefixes": [prefix],
        "fields": index_definition()["fields"].clone(),
    }))
    .await;
    lab.write_documents(prefix, 1, 30).await;
    assert_eq!(num_docs(&lab, "u").await, 30);
    assert_eq!(
        found_in(&lab, "u", "escaping").await,
        [format!("{prefix}0")]
    );
    lab.stop().await;
}

#[tokio::test]
async fn existing_hashes_get_the_sample_fields() {
    let lab = Lab::start().await;
    lab.create_index(index_definition()).await;
    lab.hset(
        "doc:3",
        &[
            ("title", "Old title"),
            ("description", "old words"),
            ("price", "5"),
            ("extra", "left over"),
        ],
    )
    .await;
    lab.hset(
        "doc:0",
        &[("description", "no markup here"), ("title", "zzz")],
    )
    .await;
    lab.write_documents("doc:", 1, 10).await;
    for n in [0u64, 3] {
        let stored = fields_of(&lab, &format!("doc:{n}")).await;
        for (name, value) in expected(1, n) {
            assert_eq!(
                stored.get(&name),
                Some(&value),
                "doc:{n} field {name}: {stored:?}"
            );
        }
    }
    assert_eq!(num_docs(&lab, "docs").await, 10);
    assert_eq!(found(&lab, "escaping").await, ["doc:0"]);
    assert!(found(&lab, "old").await.is_empty());
    lab.stop().await;
}

#[tokio::test]
async fn all_stored_documents_are_indexed_none_fail_on_a_field() {
    let lab = Lab::start().await;
    lab.create_index(index_definition()).await;
    for seed in [1u64, 2, 3] {
        lab.write_documents("doc:", seed, 600).await;
        assert_eq!(num_docs(&lab, "docs").await, 600, "seed {seed}");
    }
    let (status, out) = lab.call("GET", "/api/lab/indexes/docs", None).await;
    assert_eq!(status, StatusCode::OK);
    // A document the index could not take would show as a failure; none may.
    for key in ["hash_indexing_failures", "indexing_failures"] {
        if let Some(n) = out.get(key) {
            assert_eq!(n, &json!(0), "{out}");
        }
    }
    // A numeric filter over all documents counts every one.
    assert_eq!(found(&lab, "@price:[-inf +inf]").await.len(), 600);
    assert_eq!(found(&lab, "@rating:[-inf +inf]").await.len(), 600);
    assert_eq!(
        found(&lab, "@tags:{news|guide|howto|api|release|design|ops|faq}")
            .await
            .len(),
        600
    );
    lab.stop().await;
}

#[tokio::test]
async fn the_index_answers_text_queries() {
    let lab = Lab::start().await;
    let (status, out) = lab
        .call("POST", "/api/lab/indexes", Some(index_definition()))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{out}");
    assert_eq!(out["name"], "docs");
    // The same body a second time is a conflict, not a second index.
    let (status, _) = lab
        .call("POST", "/api/lab/indexes", Some(index_definition()))
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    lab.write_documents("doc:", 1, 400).await;
    assert_eq!(num_docs(&lab, "docs").await, 400);

    // Stemming: the base form finds the inflected ones, in both directions.
    let index = found(&lab, "index").await;
    let indexes = found(&lab, "indexes").await;
    let indexing = found(&lab, "indexing").await;
    assert!(index.len() > 20, "index: {}", index.len());
    assert_eq!(index, indexes, "stems of index and indexes differ");
    assert_eq!(index, indexing, "stems of index and indexing differ");
    let query = found(&lab, "query").await;
    assert_eq!(query, found(&lab, "queries").await);
    assert!(!query.is_empty());

    // Phrase: the fixed document has the words side by side.
    assert!(found(&lab, "\"search index\"")
        .await
        .contains(&"doc:0".to_owned()));
    let phrase = found(&lab, "\"search index\"").await;
    assert!(phrase.len() < found(&lab, "search index").await.len() + 1);
    assert!(
        found(&lab, "\"index search\"").await.len()
            <= phrase.len() + found(&lab, "index search").await.len()
    );

    // Prefix, suffix and fuzzy.
    let prefix = found(&lab, "engin*").await;
    assert!(prefix.len() > 20, "{}", prefix.len());
    assert!(!found(&lab, "*ocument*").await.is_empty());
    let fuzzy = found(&lab, "%serch%").await;
    assert!(fuzzy.contains(&"doc:0".to_owned()), "fuzzy: {fuzzy:?}");

    // Field scopes, tags and numbers.
    let titled = found(&lab, "@title:search").await;
    assert!(!titled.is_empty());
    assert!(titled.contains(&"doc:0".to_owned()));
    assert!(!found(&lab, "@tags:{faq}").await.is_empty());
    assert!(found(&lab, "@tags:{guide} @price:[9 10]")
        .await
        .contains(&"doc:0".to_owned()));
    assert!(found(&lab, "@tags:{nosuchtag}").await.is_empty());
    let cheap = found(&lab, "@price:[1 50]").await;
    let rest = found(&lab, "@price:[(50 +inf]").await;
    assert_eq!(cheap.len() + rest.len(), 400);
    lab.stop().await;
}

#[tokio::test]
async fn sorting_by_the_sortable_fields_orders_the_documents() {
    let lab = Lab::start().await;
    lab.create_index(index_definition()).await;
    lab.write_documents("doc:", 1, 300).await;
    for (field, desc) in [
        ("price", false),
        ("price", true),
        ("rating", false),
        ("title", false),
    ] {
        let reply = lab
            .client()
            .await
            .search(pb::SearchRequest {
                index: "docs".to_owned(),
                query: "*".to_owned(),
                limit: Some(pb::SearchLimit {
                    offset: 0,
                    count: 300,
                }),
                sort_by: Some(pb::SortField {
                    field: field.to_owned(),
                    order: if desc {
                        pb::Order::Desc as i32
                    } else {
                        pb::Order::Asc as i32
                    },
                }),
                ..Default::default()
            })
            .await
            .unwrap_or_else(|e| panic!("sort by {field}: {e}"))
            .into_inner();
        assert_eq!(reply.documents.len(), 300, "{field}");
        let values: Vec<String> = reply
            .documents
            .iter()
            .map(|d| {
                let f = d.fields.iter().find(|f| f.name == field).unwrap();
                String::from_utf8(f.value.clone()).unwrap()
            })
            .collect();
        if field == "title" {
            let lower: Vec<String> = values.iter().map(|v| v.to_lowercase()).collect();
            let mut sorted = lower.clone();
            sorted.sort();
            assert_eq!(lower, sorted, "title order");
        } else {
            let numbers: Vec<f64> = values.iter().map(|v| v.parse().unwrap()).collect();
            let ordered = numbers
                .windows(2)
                .all(|w| if desc { w[0] >= w[1] } else { w[0] <= w[1] });
            assert!(ordered, "{field} desc={desc}: {numbers:?}");
        }
    }
    lab.stop().await;
}

#[tokio::test]
async fn markup_text_is_stored_and_returned_byte_for_byte() {
    let lab = Lab::start().await;
    lab.create_index(index_definition()).await;
    lab.write_documents("doc:", 1, 5).await;
    let stored = fields_of(&lab, "doc:0").await;
    let description = stored.get("description").unwrap();
    assert!(description.starts_with(MARKUP_TEXT), "{description}");
    assert_eq!(description.matches('<').count(), 4);
    assert_eq!(description.matches('&').count(), 1);
    assert!(!description.contains("&amp;") && !description.contains("&lt;"));
    // A search that returns fields gives the same bytes.
    let reply = lab
        .client()
        .await
        .search(pb::SearchRequest {
            index: "docs".to_owned(),
            query: "escaping".to_owned(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.documents.len(), 1);
    let from_search = reply.documents[0]
        .fields
        .iter()
        .find(|f| f.name == "description")
        .map(|f| String::from_utf8(f.value.clone()).unwrap())
        .unwrap();
    assert_eq!(&from_search, description);
    // The markup words are searchable text, the markup itself does not break the query.
    assert_eq!(found(&lab, "bold").await, ["doc:0"]);
    assert_eq!(found(&lab, "script").await, ["doc:0"]);
    // Ordinary documents never carry markup.
    for n in 1..5 {
        let d = fields_of(&lab, &format!("doc:{n}")).await;
        assert!(
            d.values().all(|v| !v.contains('<') && !v.contains('&')),
            "{d:?}"
        );
    }
    lab.stop().await;
}

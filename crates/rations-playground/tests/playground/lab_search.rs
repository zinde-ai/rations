//! The Search lab's search route against an in-process rations server, on the sample documents.

use std::collections::BTreeSet;

use crate::lab_support::sample::document;
use crate::lab_support::Lab;
use axum::http::StatusCode;
use rations_server::pb;
use serde_json::{json, Value};

/// The seed and count of the sample documents these tests write.
const SEED: u64 = 1;
const COUNT: u64 = 200;

/// A lab with the sample index `docs` and the 200 sample documents.
async fn sample_lab() -> Lab {
    Lab::with_documents(COUNT).await
}

/// Runs a search of the index `docs`; `extra` holds the other names of the body.
async fn search(lab: &Lab, query: &str, extra: Value) -> Value {
    let mut body = json!({"index": "docs", "query": query, "limit": 1000});
    if let Value::Object(extra) = extra {
        for (name, value) in extra {
            body[name] = value;
        }
    }
    let (status, out) = lab.call("POST", "/api/lab/search", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{query}: {out}");
    out
}

fn keys(out: &Value) -> Vec<String> {
    out["documents"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["key"].as_str().unwrap().to_owned())
        .collect()
}

fn key_set(out: &Value) -> BTreeSet<String> {
    keys(out).into_iter().collect()
}

/// The value of the field `name` of a document of the answer.
fn field<'a>(document: &'a Value, name: &str) -> Option<&'a str> {
    document["fields"]
        .as_array()?
        .iter()
        .find(|f| f["name"] == name)
        .and_then(|f| f["value"].as_str())
}

/// The keys of the sample documents `keep` accepts (the field values as written).
fn expected(keep: impl Fn(&dyn Fn(&str) -> String) -> bool) -> BTreeSet<String> {
    (0..COUNT)
        .filter(|&n| {
            let doc = document(SEED, n);
            keep(&|name: &str| {
                doc.fields
                    .iter()
                    .find(|(k, _)| *k == name)
                    .map(|(_, v)| v.clone())
                    .unwrap_or_default()
            })
        })
        .map(|n| format!("doc:{n}"))
        .collect()
}

fn set(keys: &[&str]) -> BTreeSet<String> {
    keys.iter().map(|k| (*k).to_owned()).collect()
}

#[tokio::test]
async fn query_language_forms_find_the_right_keys() {
    let lab = sample_lab().await;

    // Document 0 is the only one with the word `escaping` (it is not in the word list).
    for query in [
        "escaping",
        "ESCAPING",
        "escaping check",
        "@title:escaping",
        "escap*",
        "*aping",
        "*scap*",
        "%escapin%",
        "\"escaping check\"",
        "@description:\"escaping check\"",
    ] {
        let out = search(&lab, query, json!({})).await;
        assert_eq!(key_set(&out), set(&["doc:0"]), "query {query}: {out}");
        assert_eq!(out["total"], 1, "{query}");
    }
    // The words must be next to each other, in this order.
    let out = search(&lab, "\"check escaping\"", json!({})).await;
    assert_eq!(out["total"], 0, "{out}");
    assert!(keys(&out).is_empty());

    // Two words of the sample: a document needs a word of each stem in its text fields.
    let words = expected(|f| {
        let text = format!("{} {}", f("title"), f("description")).to_ascii_lowercase();
        let has = |stem: &str| {
            text.split(|c: char| !c.is_alphanumeric())
                .any(|w| w.starts_with(stem))
        };
        has("search") && has("index")
    });
    assert!(words.len() > 3, "the sample has documents with both words");
    let out = search(&lab, "search index", json!({})).await;
    assert_eq!(key_set(&out), words, "{out}");
    assert_eq!(out["total"], words.len());

    // A phrase: the first two words of a title, found next to each other.
    let doc = document(SEED, 7);
    let title = &doc.fields[0].1;
    let phrase: Vec<&str> = title.split(' ').take(2).collect();
    let out = search(&lab, &format!("@title:\"{}\"", phrase.join(" ")), json!({})).await;
    assert!(key_set(&out).contains("doc:7"), "{phrase:?}: {out}");

    // A tag filter and a numeric range read the values as written.
    let tagged = expected(|f| f("tags").split(',').any(|t| t == "news"));
    let out = search(&lab, "@tags:{news}", json!({})).await;
    assert_eq!(key_set(&out), tagged);
    assert!(tagged.len() > 5);
    let ranged = expected(|f| {
        let price: f64 = f("price").parse().unwrap();
        (10.0..=20.0).contains(&price)
    });
    let out = search(&lab, "@price:[10 20]", json!({})).await;
    assert_eq!(key_set(&out), ranged);
    assert!(ranged.len() > 3);
    // And together.
    let both = expected(|f| {
        let price: f64 = f("price").parse().unwrap();
        f("tags").split(',').any(|t| t == "news") && (10.0..=20.0).contains(&price)
    });
    let out = search(&lab, "@tags:{news} @price:[10 20]", json!({})).await;
    assert_eq!(key_set(&out), both);
    // Everything.
    let out = search(&lab, "*", json!({})).await;
    assert_eq!(out["total"], COUNT);
    assert_eq!(keys(&out).len() as u64, COUNT);
    lab.stop().await;
}

#[tokio::test]
async fn scores_and_explanations_appear_only_when_asked() {
    let lab = sample_lab().await;
    let out = search(&lab, "search", json!({"limit": 5})).await;
    assert_eq!(out["documents"].as_array().unwrap().len(), 5);
    for document in out["documents"].as_array().unwrap() {
        assert!(document["score"].is_null(), "{document}");
        assert!(document["explanation"].is_null(), "{document}");
    }

    let out = search(&lab, "search", json!({"limit": 5, "with_scores": true})).await;
    let scores: Vec<f64> = out["documents"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| {
            assert!(d["explanation"].is_null(), "{d}");
            d["score"].as_f64().unwrap()
        })
        .collect();
    assert!(scores.iter().all(|s| *s > 0.0), "{scores:?}");
    // Documents come in score order.
    assert!(scores.windows(2).all(|w| w[0] >= w[1]), "{scores:?}");

    // `explain_score` alone gives the score as well.
    let out = search(&lab, "search", json!({"limit": 5, "explain_score": true})).await;
    for document in out["documents"].as_array().unwrap() {
        assert!(document["score"].as_f64().unwrap() > 0.0, "{document}");
        let explanation = &document["explanation"];
        assert!(
            !explanation["text"].as_str().unwrap().is_empty(),
            "{explanation}"
        );
        assert!(explanation["children"].is_array(), "{explanation}");
    }
    // The parts have the same shape all the way down.
    fn check(node: &Value) {
        assert!(
            node["text"].is_string() && node["children"].is_array(),
            "{node}"
        );
        for child in node["children"].as_array().unwrap() {
            check(child);
        }
    }
    check(&out["documents"][0]["explanation"]);
    let nested = out["documents"][0]["explanation"]["children"]
        .as_array()
        .unwrap();
    assert!(!nested.is_empty(), "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn highlight_and_summarize_change_field_text() {
    let lab = sample_lab().await;
    let plain = search(&lab, "escaping", json!({})).await;
    let original = field(&plain["documents"][0], "description")
        .unwrap()
        .to_owned();
    assert!(original.contains("Escaping check"), "{original}");
    assert!(!original.contains("<mark>"));

    let out = search(
        &lab,
        "escaping",
        json!({"highlight": {"fields": ["description"], "open": "<mark>", "close": "</mark>"}}),
    )
    .await;
    let text = field(&out["documents"][0], "description").unwrap();
    assert!(text.contains("<mark>Escaping</mark>"), "{text}");
    assert!(!text.contains("<b>Escaping"), "{text}");
    // A field that was not named stays as it was.
    assert_eq!(
        field(&out["documents"][0], "title"),
        field(&plain["documents"][0], "title")
    );

    // Empty `highlight` takes the engine's tags.
    let out = search(&lab, "escaping", json!({"highlight": {}})).await;
    let text = field(&out["documents"][0], "description").unwrap();
    assert!(text.contains("<b>Escaping</b>"), "{text}");

    let out = search(
        &lab,
        "escaping",
        json!({"summarize": {"fields": ["description"], "frags": 1, "len": 3, "separator": "~~"}}),
    )
    .await;
    let text = field(&out["documents"][0], "description").unwrap();
    assert!(text.len() < original.len(), "{text} vs {original}");
    assert!(text.contains("Escaping"), "{text}");
    assert!(!text.contains("ordinary"), "{text}");

    // Both together: the shortened text carries the tags.
    let out = search(
        &lab,
        "escaping",
        json!({"summarize": {"fields": ["description"], "frags": 1, "len": 3},
               "highlight": {"fields": ["description"], "open": "[[", "close": "]]"}}),
    )
    .await;
    let text = field(&out["documents"][0], "description").unwrap();
    assert!(
        text.contains("[[Escaping]]") && text.len() < original.len() + 4,
        "{text}"
    );
    lab.stop().await;
}

#[tokio::test]
async fn each_option_reaches_the_engine() {
    let lab = sample_lab().await;

    // sort_by, with limit and offset.
    let sorted = |order: Option<&str>, offset: u64, limit: u64| {
        let mut sort = json!({"field": "price"});
        if let Some(order) = order {
            sort["order"] = json!(order);
        }
        json!({"sort_by": sort, "offset": offset, "limit": limit,
               "return_fields": [{"name": "price"}]})
    };
    let prices = |out: &Value| -> Vec<f64> {
        out["documents"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| field(d, "price").unwrap().parse().unwrap())
            .collect()
    };
    let all_asc = search(&lab, "*", sorted(None, 0, 1000)).await;
    let asc = prices(&all_asc);
    let mut expected_asc: Vec<f64> = (0..COUNT)
        .map(|n| document(SEED, n).fields[3].1.parse().unwrap())
        .collect();
    expected_asc.sort_by(f64::total_cmp);
    assert_eq!(asc, expected_asc);
    let desc = search(&lab, "*", sorted(Some("DESC"), 0, 1000)).await;
    let mut reversed = prices(&desc);
    reversed.reverse();
    assert_eq!(reversed, expected_asc);
    let explicit = search(&lab, "*", sorted(Some("asc"), 0, 1000)).await;
    assert_eq!(keys(&explicit), keys(&all_asc));

    let page = search(&lab, "*", sorted(None, 3, 4)).await;
    assert_eq!(page["total"], COUNT);
    assert_eq!(keys(&page), keys(&all_asc)[3..7].to_vec());
    let out = search(&lab, "*", json!({"limit": 0})).await;
    assert_eq!((out["total"].as_u64(), keys(&out).len()), (Some(COUNT), 0));
    // No `limit` at all: the engine's first 10.
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/search",
            Some(json!({"index": "docs", "query": "*"})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!((out["total"].as_u64(), keys(&out).len()), (Some(COUNT), 10));
    // An offset alone pages by the same 10.
    let (_, out) = lab
        .call(
            "POST",
            "/api/lab/search",
            Some(json!({"index": "docs", "query": "*", "offset": 195})),
        )
        .await;
    assert_eq!(keys(&out).len(), 5, "{out}");

    // return_fields with an alias keep the order they were asked in; no_content drops them.
    let out = search(
        &lab,
        "*",
        json!({"in_keys": ["doc:0"],
               "return_fields": [{"name": "price"}, {"name": "title", "alias": "t"}]}),
    )
    .await;
    assert_eq!(
        out["documents"][0]["fields"],
        json!([{"name": "price", "value": "9.99"},
               {"name": "t", "value": "Escaping check for search"}])
    );
    let out = search(&lab, "*", json!({"in_keys": ["doc:0"]})).await;
    let names: BTreeSet<&str> = out["documents"][0]["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        BTreeSet::from(["title", "description", "tags", "price", "rating"])
    );
    let out = search(&lab, "@tags:{news}", json!({"no_content": true})).await;
    assert!(out["total"].as_u64().unwrap() > 5);
    for document in out["documents"].as_array().unwrap() {
        assert_eq!(document["fields"], json!([]), "{document}");
        assert!(document["key"].is_string());
    }

    // in_keys restricts the documents.
    let out = search(&lab, "*", json!({"in_keys": ["doc:3", "doc:7"]})).await;
    assert_eq!(key_set(&out), set(&["doc:3", "doc:7"]));
    assert_eq!(out["total"], 2);

    // in_fields: `ordinary` is a word of document 0's description only.
    let out = search(&lab, "ordinary", json!({"in_fields": ["description"]})).await;
    assert_eq!(key_set(&out), set(&["doc:0"]), "{out}");
    let out = search(&lab, "ordinary", json!({"in_fields": ["title"]})).await;
    assert_eq!(out["total"], 0, "{out}");
    let out = search(&lab, "ordinary", json!({})).await;
    assert_eq!(out["total"], 1);

    // slop and in_order, on two documents of our own in the sample index.
    lab.hset("doc:1000", &[("description", "zephyr one quartz")])
        .await;
    lab.hset("doc:1001", &[("description", "quartz one zephyr")])
        .await;
    let near = |extra: Value| {
        let lab = &lab;
        async move { key_set(&search(lab, "zephyr quartz", extra).await) }
    };
    assert_eq!(near(json!({"slop": 0})).await, set(&[]));
    assert_eq!(
        near(json!({"slop": 1})).await,
        set(&["doc:1000", "doc:1001"])
    );
    assert_eq!(
        near(json!({"slop": 1, "in_order": true})).await,
        set(&["doc:1000"])
    );
    assert_eq!(
        near(json!({"slop": 5, "in_order": true})).await,
        set(&["doc:1000"])
    );
    lab.stop().await;
}

/// What the server itself says for a search that fails.
async fn servers_text(lab: &Lab, request: pb::SearchRequest) -> String {
    let status = lab.client().await.search(request).await.unwrap_err();
    format!("{:?}: {}", status.code(), status.message())
}

#[tokio::test]
async fn wrong_queries_return_the_servers_text() {
    let lab = sample_lab().await;
    let call = |body: Value| {
        let lab = &lab;
        async move { lab.call("POST", "/api/lab/search", Some(body)).await }
    };

    // A syntax error: the server's text, as it is.
    let (status, out) = call(json!({"index": "docs", "query": "@price:[10"})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    let text = servers_text(
        &lab,
        pb::SearchRequest {
            index: "docs".into(),
            query: "@price:[10".into(),
            ..Default::default()
        },
    )
    .await;
    assert!(text.starts_with("InvalidArgument: "), "{text}");
    assert_eq!(out["error"], text);

    // An unclosed bracket, and an option the query cannot take.
    let (status, out) = call(json!({"index": "docs", "query": "(search"})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    assert!(out["error"]
        .as_str()
        .unwrap()
        .starts_with("InvalidArgument: "));
    let (status, out) =
        call(json!({"index": "docs", "query": "@tags:{news} @price:[10 20]", "slop": 1})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    assert!(out["error"]
        .as_str()
        .unwrap()
        .starts_with("InvalidArgument: "));

    // An index that does not exist.
    let (status, out) = call(json!({"index": "nope", "query": "*"})).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    let text = servers_text(
        &lab,
        pb::SearchRequest {
            index: "nope".into(),
            query: "*".into(),
            ..Default::default()
        },
    )
    .await;
    assert!(text.starts_with("NotFound: "), "{text}");
    assert_eq!(out["error"], text);

    // The playground's own limit: 1000 is allowed, 1001 is not, and nothing is called.
    let (status, out) = call(json!({"index": "docs", "query": "*", "limit": 1000})).await;
    assert_eq!(status, StatusCode::OK, "{out}");
    let (status, out) = call(json!({"index": "docs", "query": "*", "limit": 1001})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    assert!(out["error"].as_str().unwrap().contains("1000"), "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn a_request_that_is_wrong_by_itself_is_a_400_with_json() {
    let lab = Lab::start().await;
    for body in [
        json!({"query": "*"}),
        json!({"index": "", "query": "*"}),
        json!({"index": "docs"}),
        json!({"index": "docs", "query": "*", "scorer": "tfidf"}),
        json!({"index": "docs", "query": "*", "timeout_ms": "5"}),
        json!({"index": "docs", "query": "*", "limt": 5}),
        json!({"index": "docs", "query": "*", "sort_by": {"field": "price", "order": "up"}}),
        json!({"index": "docs", "query": "*", "sort_by": {"feild": "price"}}),
        json!({"index": "docs", "query": "*", "return_fields": [{"nam": "x"}]}),
        json!({"index": "docs", "query": "*", "limit": -1}),
        json!({"index": "docs", "query": "*", "limit": "5"}),
    ] {
        let (status, out) = lab
            .call("POST", "/api/lab/search", Some(body.clone()))
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {out}");
        assert!(out["error"].is_string(), "{body}: {out}");
    }
    let (status, out) = lab.call("POST", "/api/lab/search", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    assert!(out["error"].is_string());
    // The guard of the lab routes applies here too.
    let (status, _) = lab
        .request(
            "POST",
            "/api/lab/search",
            &[("content-type", "application/json")],
            Some(r#"{"index": "docs", "query": "*"}"#.to_owned()),
        )
        .await;
    assert!(status.is_client_error(), "{status}");
    lab.stop().await;
}

#[tokio::test]
async fn an_alias_and_odd_bytes_search_like_the_index() {
    let lab = sample_lab().await;
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/aliases/sample",
            Some(json!({"index": "docs"})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    let (status, out) = lab
        .call(
            "POST",
            "/api/lab/search",
            Some(json!({"index": "sample", "query": "escaping"})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{out}");
    assert_eq!(key_set(&out), set(&["doc:0"]));
    // The markup of document 0 comes back as text, byte for byte.
    let description = field(&out["documents"][0], "description").unwrap();
    assert!(
        description.contains("<b>bold</b> & <script>x</script>"),
        "{description}"
    );
    // A value that is not UTF-8 is shown lossily.
    let mut client = lab.client().await;
    client
        .hash_set(pb::HashSetRequest {
            key: "doc:2000".into(),
            fields: vec![pb::Field {
                name: "description".into(),
                value: b"caf\xff quartz".to_vec(),
            }],
        })
        .await
        .unwrap();
    let out = search(&lab, "quartz", json!({})).await;
    assert_eq!(
        field(&out["documents"][0], "description"),
        Some("caf\u{fffd} quartz")
    );
    lab.stop().await;
}

#[tokio::test]
async fn params_dialect_verbatim_filters_and_sort_keys_reach_the_engine() {
    let lab = sample_lab().await;

    // The `$name`s of the query take their texts from `params`, from dialect 2 on.
    let plain = search(&lab, "@tags:{guide} @price:[10 300]", json!({})).await;
    let params = json!({"dialect": 2, "params": {"tag": "guide", "low": "10", "high": "300"}});
    let by_name = search(&lab, "@tags:{$tag} @price:[$low $high]", params).await;
    assert!(!keys(&plain).is_empty());
    assert_eq!(key_set(&by_name), key_set(&plain));
    let body = json!({"index": "docs", "query": "@tags:{$tag}", "dialect": 2});
    let (status, out) = lab.call("POST", "/api/lab/search", Some(body)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    // The dialects read this query differently: `|` binds the words around it in 2, all in 1.
    let query = "@title:search|zzzz index";
    let one = search(&lab, query, json!({"dialect": 1})).await;
    let two = search(&lab, query, json!({"dialect": 2})).await;
    assert_eq!(
        key_set(&one),
        key_set(&search(&lab, query, json!({})).await)
    );
    assert_ne!(key_set(&one), key_set(&two));
    let body = json!({"index": "docs", "query": "*", "dialect": 9});
    let (status, out) = lab.call("POST", "/api/lab/search", Some(body)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
    assert!(out["error"].as_str().unwrap().contains("dialect"), "{out}");

    // The word as typed, without its other forms.
    let forms = key_set(&search(&lab, "indexing", json!({})).await);
    let typed = key_set(&search(&lab, "indexing", json!({"verbatim": true})).await);
    assert!(
        !typed.is_empty() && typed.is_subset(&forms) && typed != forms,
        "{} of {}",
        typed.len(),
        forms.len()
    );

    // Ranges, each bound inclusive or not; an absent one does not limit.
    let price = |get: &dyn Fn(&str) -> String| get("price").parse::<f64>().unwrap();
    let mut prices: Vec<f64> = search(&lab, "*", json!({})).await["documents"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| field(d, "price").unwrap().parse().unwrap())
        .collect();
    prices.sort_by(f64::total_cmp);
    let (low, high) = (prices[50], prices[150]);
    let filter =
        |min: Value, max: Value| json!({"filters": [{"field": "price", "min": min, "max": max}]});
    let out = search(
        &lab,
        "*",
        filter(json!({"inclusive": low}), json!({"exclusive": high})),
    )
    .await;
    let wanted = expected(|get| (low..high).contains(&price(get)));
    assert_eq!(key_set(&out), wanted);
    let out = search(
        &lab,
        "*",
        filter(json!({"exclusive": low}), json!({"inclusive": high})),
    )
    .await;
    let wanted = expected(|get| price(get) > low && price(get) <= high);
    assert_eq!(key_set(&out), wanted);
    let out = search(&lab, "*", filter(json!({"inclusive": high}), Value::Null)).await;
    assert_eq!(key_set(&out), expected(|get| price(get) >= high));

    // The value each document was sorted by, only when asked for.
    let sort = json!({"sort_by": {"field": "price", "order": "desc"}});
    let out = search(&lab, "*", sort.clone()).await;
    assert_eq!(out["documents"][0]["sort_key"], Value::Null);
    let mut asked = sort;
    asked["with_sort_keys"] = json!(true);
    let out = search(&lab, "*", asked).await;
    for document in out["documents"].as_array().unwrap() {
        let price: f64 = field(document, "price").unwrap().parse().unwrap();
        assert_eq!(document["sort_key"].as_f64(), Some(price), "{document}");
    }
    let asked = json!({"sort_by": {"field": "title"}, "with_sort_keys": true, "limit": 1});
    let out = search(&lab, "*", asked).await;
    assert!(out["documents"][0]["sort_key"].is_string(), "{out}");
    lab.stop().await;
}

#[tokio::test]
async fn page_tokens_visit_every_match_once() {
    let lab = sample_lab().await;
    // A page that nobody asked a token for has none, also when it is full.
    let out = search(&lab, "*", json!({"limit": 5})).await;
    assert_eq!(out["page_token"], Value::Null, "{out}");

    let sort = json!({"field": "price", "order": "desc"});
    for (query, sort_by) in [("*", Value::Null), ("search", Value::Null), ("*", sort)] {
        let whole = search(&lab, query, json!({"sort_by": sort_by})).await;
        let whole = keys(&whole);
        assert!(whole.len() > 14, "{query}: {}", whole.len());
        let mut seen = Vec::new();
        let mut after = Value::Null;
        // The size and what is shown may change between the pages.
        for limit in [3, 7].into_iter().cycle() {
            let page = json!({"sort_by": sort_by, "limit": limit, "no_content": limit == 7,
                "with_page_token": true, "after": after});
            let out = search(&lab, query, page).await;
            assert_eq!(out["total"], whole.len(), "{query}");
            seen.extend(keys(&out));
            after = out["page_token"].clone();
            if after.is_null() {
                break;
            }
            assert!(seen.len() <= whole.len(), "{query}: a row came twice");
        }
        assert_eq!(seen, whole, "{query}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn a_bad_page_token_is_a_400() {
    let lab = sample_lab().await;
    let first = search(&lab, "*", json!({"limit": 5, "with_page_token": true})).await;
    let token = first["page_token"].as_str().unwrap();
    let refused = |query: &'static str, after: String, offset: u64| {
        let lab = &lab;
        async move {
            let body = json!({"index": "docs", "query": query, "limit": 5, "offset": offset,
                "after": after});
            let (status, out) = lab.call("POST", "/api/lab/search", Some(body)).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{after}: {out}");
            out["error"].as_str().unwrap().to_owned()
        }
    };

    // Not base64: the playground's own text.
    let text = refused("*", "not a token".into(), 0).await;
    assert!(text.contains("`after` is not base64 text"), "{text}");
    // Bytes that are no token, a token cut short, one of another query, one with an offset.
    let cut = token[..token.len() / 8 * 4].to_owned();
    for (query, after, offset) in [
        ("*", "AQID".to_owned(), 0),
        ("*", cut, 0),
        ("search", token.to_owned(), 0),
        ("*", token.to_owned(), 5),
    ] {
        let text = refused(query, after, offset).await;
        assert!(text.starts_with("InvalidArgument: "), "{text}");
        assert!(!text.contains("base64"), "{text}");
    }
    // The token itself is good.
    let next = search(&lab, "*", json!({"limit": 5, "after": token})).await;
    assert!(key_set(&next).is_disjoint(&key_set(&first)), "{next}");
    assert_eq!(keys(&next).len(), 5);
    lab.stop().await;
}

#[tokio::test]
async fn a_large_page_token_reaches_the_server() {
    let lab = sample_lab().await;
    // "AAAA" is three zero bytes. The server takes a request of at most 4 MiB: a token just below
    // that is read, and one above it is refused by the server too, not by the playground.
    for (bytes, code) in [
        (4 * 1024 * 1024 - 1024, "InvalidArgument: "),
        (4 * 1024 * 1024 + 1024, "OutOfRange: "),
    ] {
        let body = json!({"index": "docs", "query": "*", "after": "AAAA".repeat(bytes / 3)});
        let (status, out) = lab.call("POST", "/api/lab/search", Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bytes}: {out}");
        let text = out["error"].as_str().unwrap();
        assert!(text.starts_with(code), "{bytes}: {text}");
    }
    lab.stop().await;
}

#[tokio::test]
async fn a_query_with_should_words_runs() {
    let lab = sample_lab().await;
    let scores = json!({"with_scores": true});
    let must = search(&lab, "search", scores.clone()).await;
    let both = key_set(&search(&lab, "search index", json!({})).await);
    let found = search(&lab, "search ~index", scores).await;
    assert_eq!(found["total"], must["total"]);
    assert_eq!(key_set(&found), key_set(&must));
    assert!(!both.is_empty() && both.len() < keys(&must).len());
    let score = |out: &Value, key: &str| {
        let documents = out["documents"].as_array().unwrap();
        let document = documents.iter().find(|d| d["key"] == key).unwrap();
        document["score"].as_f64().unwrap()
    };
    for key in keys(&must) {
        let raised = score(&found, &key) > score(&must, &key);
        assert_eq!(raised, both.contains(&key), "{key}");
    }
}

#[tokio::test]
async fn should_words_reach_the_engine() {
    let lab = sample_lab().await;
    let run = async |body: Value| {
        let (status, out) = lab.call("POST", "/api/lab/search", Some(body)).await;
        assert_eq!(status, StatusCode::OK, "{out}");
        out
    };
    let equal = run(json!({"index": "docs", "query": "search ~index", "with_scores": true})).await;
    let found = run(json!({"index": "docs", "text": {"words": "search"},
        "should": {"words": "index"}, "with_scores": true}))
    .await;
    assert_eq!(found["documents"], equal["documents"]);
    assert_eq!(found["total"], equal["total"]);
    // Alone it needs no query, and finds every document.
    let every = run(json!({"index": "docs", "query": "*"})).await;
    let alone = run(json!({"index": "docs", "should": {"words": "index",
        "fields": ["title"], "analyzer": {"builtin": "standard"}}}))
    .await;
    assert_eq!(alone["total"], every["total"]);
    let bad = json!({"index": "docs", "should": {"words": "index", "fields": ["nope"]}});
    let (status, out) = lab.call("POST", "/api/lab/search", Some(bad)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(out["error"].as_str().unwrap().contains("`should`"), "{out}");
}

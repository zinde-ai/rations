//! Analyzers and languages through the lab routes: the analyze call, an index that declares them,
//! a search with field filters, a text and a language, and sample rows for each language.

use crate::lab_support::Lab;
use axum::http::StatusCode;
use serde_json::{json, Value};

/// Posts a body and wants success.
async fn post(lab: &Lab, route: &str, body: Value) -> Value {
    let (status, out) = lab.call("POST", route, Some(body)).await;
    assert!(status.is_success(), "{route}: {status} {out}");
    out
}

/// An index with a custom analyzer and a field in two languages.
async fn create_shop(lab: &Lab) {
    let shop = json!({
        "name": "shop", "prefixes": ["p:"],
        "fields": [
            {"name": "brand", "type": "tag"},
            {"name": "color", "type": "tag"},
            {"name": "price", "type": "numeric"},
            {"name": "category", "type": "text", "analyzer": "prefixes"},
            {"name": "description", "type": "text", "languages": [
                {"code": "en", "analyzer": "english"}, {"code": "es", "analyzer": "standard"}]},
        ],
        "analyzers": [{"name": "prefixes", "definition": {
            "tokenizer": {"edge_ngram": {"min": 2, "max": 4}}, "filters": ["lowercase"]}}],
    });
    post(lab, "/api/lab/indexes", shop).await;
}

/// The keys a search finds, sorted.
async fn found(lab: &Lab, body: Value) -> Vec<String> {
    let out = post(lab, "/api/lab/search", body).await;
    let documents = out["documents"].as_array().unwrap().iter();
    let mut keys: Vec<String> = documents
        .map(|document| document["key"].as_str().unwrap().to_owned())
        .collect();
    keys.sort();
    keys
}

/// The texts of the terms an analyzer makes.
async fn terms(lab: &Lab, analyzer: Value, text: &str) -> Vec<String> {
    let body = json!({"analyzer": analyzer, "text": text});
    let out = post(lab, "/api/lab/analyze", body).await;
    let terms = out["terms"].as_array().unwrap().iter();
    terms
        .map(|term| term["text"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn analyze_and_language_search_through_the_lab_routes() {
    let lab = Lab::start().await;
    create_shop(&lab).await;

    let body = json!({"analyzer": {"builtin": "english"}, "text": "The shoes"});
    let out = post(&lab, "/api/lab/analyze", body).await;
    let term = |text: &str| json!({"text": text, "position": 0, "start": 4, "end": 9});
    assert_eq!(out, json!({"terms": [term("shoes"), term("+shoe")]}));
    let of_index = json!({"index": {"index": "shop", "name": "prefixes"}});
    assert_eq!(terms(&lab, of_index, "Shoes").await, ["sh", "sho", "shoe"]);
    let inline = json!({"inline": {"tokenizer": {"regex_split": {"pattern": "[-/]"}}}});
    assert_eq!(terms(&lab, inline, "a-B/c").await, ["a", "B", "c"]);

    let spanish = json!({"builtin": "spanish"});
    assert_eq!(
        terms(&lab, spanish, "¿Los zapatos?").await,
        ["zapatos", "+zapat"]
    );
    let chinese = json!({"builtin": "chinese"});
    assert_eq!(
        terms(&lab, chinese, "清华大学的书").await,
        ["清华", "华大", "大学", "清华大学", "书"]
    );
    let turkish = json!({"builtin": "turkish"});
    assert_eq!(
        terms(&lab, turkish, "ISPARTA'da kitaplar").await[0],
        "ısparta"
    );
    // The picker offers every built-in analyzer, in one line each.
    let script = include_str!("../../ui/analyzer.js");
    for name in rations::analyzer::BUILTIN_NAMES {
        assert!(script.contains(&format!("\n  \"{name}\",\n")), "{name}");
    }

    // The definition comes back: one field for each language, and the analyzers.
    let (_, index) = lab.call("GET", "/api/lab/indexes/shop", None).await;
    let fields = index["fields"].as_array().unwrap();
    let names: Vec<&Value> = fields.iter().map(|field| &field["name"]).collect();
    let wanted = [
        "brand",
        "color",
        "price",
        "category",
        "description.en",
        "description.es",
    ];
    assert_eq!(names, wanted);
    assert_eq!(fields[3]["analyzer"], "prefixes");
    assert_eq!(fields[5]["language"], "es");
    assert_eq!(index["analyzers"][0]["name"], "prefixes");
    let tokenizer = &index["analyzers"][0]["definition"]["tokenizer"];
    assert_eq!(*tokenizer, json!({"edge_ngram": {"min": 2, "max": 4}}));

    let x = [("brand", "x"), ("color", "y"), ("price", "10")];
    let with = |more: &[(&'static str, &'static str)]| [&x[..], more].concat();
    lab.hset("p:en", &with(&[("description.en", "a red shoe")]))
        .await;
    lab.hset("p:es", &with(&[("description.es", "shoes rojos")]))
        .await;
    lab.hset("p:cat", &with(&[("category", "shoes")])).await;
    lab.hset(
        "p:other",
        &[("brand", "z"), ("price", "90"), ("description.en", "shoes")],
    )
    .await;

    let brand = json!({"tag": {"field": "brand", "values": ["x"]}});
    let color = json!({"tag": {"field": "color", "values": ["y", "w"]}});
    let both = json!([brand, color]);
    let text = |fields: Value, language: Value| {
        json!({"index": "shop", "field_filters": both,
               "text": {"words": "shoes", "fields": fields, "language": language}})
    };
    let description = json!(["description"]);
    assert_eq!(
        found(&lab, text(description.clone(), json!("en"))).await,
        ["p:en"]
    );
    assert_eq!(
        found(&lab, text(description.clone(), json!("es"))).await,
        ["p:es"]
    );
    let every = found(&lab, text(description, Value::Null)).await;
    assert_eq!(every, ["p:en", "p:es"]);

    // The query has its own analyzer: `sho` is looked for as one term among the stored prefixes.
    let ask = |analyzer: Value| {
        json!({"index": "shop", "query": "",
               "text": {"words": "sho", "fields": ["category"], "analyzer": analyzer}})
    };
    assert_eq!(
        found(&lab, ask(json!({"builtin": "standard"}))).await,
        ["p:cat"]
    );

    // A range, next to a query.
    let range = json!({"range": {"field": "price", "min": {"exclusive": 10}}});
    let body = json!({"index": "shop", "query": "*", "field_filters": [range]});
    assert_eq!(found(&lab, body).await, ["p:other"]);
    lab.stop().await;
}

#[tokio::test]
async fn a_wrong_analyzer_filter_or_language_is_the_servers_error() {
    let lab = Lab::start().await;
    create_shop(&lab).await;
    let inline =
        |tokenizer: Value| json!({"analyzer": {"inline": {"tokenizer": tokenizer}}, "text": "a"});
    let split = json!({"regex_split": {"pattern": "("}});
    let custom = json!([{"name": "bad", "definition": {"tokenizer": split}}]);
    let search = |name: &str, value: Value| json!({"index": "shop", "query": "", name: value});
    let french = json!({"words": "a", "fields": ["description"], "language": "fr"});
    let text_filter = json!([{"range": {"field": "brand"}}]);
    for (route, body, text) in [
        ("analyze", json!({"text": "a"}), "analyze needs an analyzer"),
        (
            "analyze",
            json!({"analyzer": {"builtin": "klingon"}, "text": "a"}),
            "klingon",
        ),
        (
            "analyze",
            json!({"analyzer": {"builtin": "english"}}),
            "a text is required",
        ),
        // This server was given no directory with dictionaries.
        (
            "analyze",
            json!({"analyzer": {"builtin": "japanese"}, "text": "本"}),
            "lindera-ipadic",
        ),
        (
            "indexes",
            json!({"name": "ko", "fields": [{"name": "a", "type": "text", "analyzer": "korean"}]}),
            "lindera-ko-dic",
        ),
        ("analyze", inline(Value::Null), "needs a tokenizer"),
        (
            "analyze",
            inline(json!({"ngram": {"min": 3, "max": 2}})),
            "min",
        ),
        ("analyze", inline(split.clone()), "pattern"),
        (
            "indexes",
            json!({"name": "i", "fields": [{"name": "a", "type": "text"}], "analyzers": custom}),
            "bad",
        ),
        ("search", search("text", french), "`fr`"),
        ("search", search("field_filters", text_filter), "brand"),
    ] {
        let route = format!("/api/lab/{route}");
        let (status, out) = lab.call("POST", &route, Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{route}: {out}");
        let error = out["error"].as_str().unwrap();
        assert!(
            error.starts_with("InvalidArgument: ") && error.contains(text),
            "{route}: {error} (wanted {text})"
        );
    }
    let nowhere = json!({"analyzer": {"index": {"index": "none", "name": "english"}}, "text": "a"});
    let (status, out) = lab.call("POST", "/api/lab/analyze", Some(nowhere)).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{out}");
    assert!(
        out["error"].as_str().unwrap().starts_with("NotFound: "),
        "{out}"
    );
    lab.stop().await;
}

#[tokio::test]
async fn sample_rows_have_a_value_for_each_language() {
    let lab = Lab::start().await;
    create_shop(&lab).await;
    let languages =
        json!([{"code": "en", "analyzer": "english"}, {"code": "es", "analyzer": "spanish"}]);
    let fields = json!([{"name": "description", "type": "text", "languages": languages}]);
    let out = post(
        &lab,
        "/api/datasets/generate/preview",
        json!({"fields": fields}),
    )
    .await;
    let first = out["rows"][0]["description.es"].as_str().unwrap();
    let stems = terms(&lab, json!({"builtin": "spanish"}), first).await;
    assert!(stems.iter().any(|term| term.starts_with('+')), "{first}");
    // From the fields of an index that is not made yet, and from an index.
    for source in [json!({"fields": fields}), json!({"index": "shop"})] {
        let out = post(&lab, "/api/datasets/generate/preview", source).await;
        for row in out["rows"].as_array().unwrap() {
            assert!(row.get("description").is_none(), "{row}");
            for name in ["description.en", "description.es"] {
                assert!(!row[name].as_str().unwrap().is_empty(), "{row}");
            }
        }
    }
    let load = json!({"index": "shop", "count": 5});
    post(&lab, "/api/datasets/generate/load", load).await;
    let (_, index) = lab.call("GET", "/api/lab/indexes/shop", None).await;
    assert_eq!(index["num_docs"], 5, "{index}");
    lab.stop().await;
}

/// The filters that the analyzer picker offers, in the order it runs the ticked ones.
fn picker_filters() -> Vec<&'static str> {
    let script = include_str!("../../ui/analyzer.js");
    let list = script.split_once("const ANALYZER_FILTERS = [").unwrap().1;
    let list = list.split_once("\n];").unwrap().0;
    let names = list.split("[\"").skip(1);
    names
        .map(|entry| entry.split('"').next().unwrap())
        .collect()
}

#[tokio::test]
async fn fold_accents_in_a_custom_analyzer() {
    let lab = Lab::start().await;
    // All the English filters ticked, as the picker sends them.
    let filters = picker_filters();
    assert_eq!(
        filters,
        [
            "lowercase",
            "english_stopwords",
            "fold_accents",
            "english_stem"
        ]
    );
    let coffee = json!({
        "name": "coffee", "prefixes": ["coffee:"],
        "fields": [{"name": "title", "type": "text", "analyzer": "folded"}],
        "analyzers": [{"name": "folded", "definition": {
            "tokenizer": "standard", "filters": filters}}],
    });
    post(&lab, "/api/lab/indexes", coffee).await;
    for (key, title) in [("accented", "café résumés"), ("plain", "cafe")] {
        let route = format!("/api/lab/documents/coffee:{key}");
        let body = json!({"fields": {"title": title}});
        let (status, out) = lab.call("PATCH", &route, Some(body)).await;
        assert!(status.is_success(), "{route}: {status} {out}");
    }
    let search = |query: &str| json!({"index": "coffee", "query": query});
    for query in ["cafe", "café"] {
        let keys = found(&lab, search(query)).await;
        assert_eq!(keys, ["coffee:accented", "coffee:plain"], "{query}");
    }
    assert_eq!(found(&lab, search("resume")).await, ["coffee:accented"]);
}

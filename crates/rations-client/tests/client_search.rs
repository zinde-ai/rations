//! The search, aggregation, cursor and suggestion calls of the client against a
//! three-partition cluster (T218): the rows of `docs/GUIDE.md`, over the network.

mod support;

use std::time::Duration;

use rations_client::analyzer::AnalyzerRef;
use rations_client::{
    pb, AggregateOptions, Client, ClientConfig, IndexDefinition, IndexField, Order, PageToken,
    Reduce, SearchOptions, SortKey, SuggestOptions, TextQuery, Value,
};
use support::cluster;

async fn client() -> Client {
    let pods = cluster(3).await;
    Client::connect(
        ClientConfig::new(pods.iter().map(ToString::to_string)).timeout(Duration::from_secs(10)),
    )
    .await
    .unwrap()
}

/// The shop of the guide: three documents with text, tag and number fields.
async fn shop(client: &Client) {
    client
        .create_index(
            &IndexDefinition::new("shop")
                .prefix("item:")
                .field(IndexField::text("title"))
                .field(IndexField::tag("cat"))
                .field(IndexField::numeric("price").sortable()),
        )
        .await
        .unwrap();
    for (i, (title, cat, price)) in [
        ("red shoes", "shoes", "30"),
        ("blue shoes", "shoes", "20"),
        ("red hat", "hats", "10"),
    ]
    .iter()
    .enumerate()
    {
        client
            .hash_set(
                &format!("item:{i}"),
                &[
                    ("title", title.as_bytes()),
                    ("cat", cat.as_bytes()),
                    ("price", price.as_bytes()),
                ],
            )
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_queries_of_the_guide_count_the_same_documents() {
    let client = client().await;
    shop(&client).await;
    let total = |query: &'static str, options: SearchOptions| {
        let client = client.clone();
        async move { client.search("shop", query, &options).await.unwrap().total }
    };
    let none = SearchOptions::new;
    assert_eq!(total("red", none()).await, 2);
    assert_eq!(total("red shoes", none()).await, 1);
    assert_eq!(total("red | blue", none()).await, 3);
    assert_eq!(total("-red", none()).await, 1);
    assert_eq!(total("sho*", none()).await, 2);
    assert_eq!(total("\"red shoes\"", none()).await, 1);
    assert_eq!(total("@cat:{hats | shoes}", none()).await, 3);
    assert_eq!(total("@price:[10 20]", none()).await, 2);
    assert_eq!(total("@price:[(10 +inf]", none()).await, 2);
    let by_param = SearchOptions::new()
        .params(&[("lo", "15"), ("hi", "35")])
        .dialect(2);
    assert_eq!(total("@price:[$lo $hi]", by_param).await, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn search_options_shape_the_page() {
    let client = client().await;
    shop(&client).await;
    // The quick start and "Search options" of the guide.
    let options = SearchOptions::new()
        .sort_by("price", Order::Asc)
        .limit(0, 10);
    let found = client
        .search("shop", "@cat:{shoes}", &options)
        .await
        .unwrap();
    assert_eq!(
        (found.total, found.documents[0].key.as_str()),
        (2, "item:1")
    );

    let options = SearchOptions::new()
        .sort_by("price", Order::Desc)
        .return_fields(&["price"])
        .with_scores()
        .with_sort_keys()
        .limit(0, 1);
    let found = client.search("shop", "red", &options).await.unwrap();
    assert_eq!(
        found.total, 2,
        "the page holds one document, the total counts both"
    );
    let doc = &found.documents[0];
    assert_eq!(doc.key, "item:0");
    assert!(doc.score.is_some());
    assert_eq!(doc.sort_key, Some(SortKey::Number(30.0)));
    assert_eq!(doc.fields, vec![("price".to_owned(), b"30".to_vec())]);

    // NOCONTENT, RETURN AS, INKEYS, FILTER, EXPLAINSCORE, SCORER.
    let keys = client
        .search(
            "shop",
            "*",
            &SearchOptions::new().no_content().in_keys(&["item:2"]),
        )
        .await
        .unwrap();
    assert!(keys.documents[0].fields.is_empty());
    let renamed = client
        .search(
            "shop",
            "*",
            &SearchOptions::new()
                .return_as("price", "cost")
                .in_keys(&["item:2"]),
        )
        .await
        .unwrap();
    assert_eq!(renamed.documents[0].field("cost"), Some(&b"10"[..]));
    let filtered = client
        .search(
            "shop",
            "*",
            &SearchOptions::new()
                .filter("price", "(10", "+inf")
                .no_content(),
        )
        .await
        .unwrap();
    assert_eq!(filtered.total, 2);
    let explained = client
        .search(
            "shop",
            "red",
            &SearchOptions::new()
                .explain_score()
                .scorer("BM25STD")
                .no_content(),
        )
        .await
        .unwrap();
    assert!(explained
        .documents
        .iter()
        .all(|d| d.score.is_some() && d.explanation.is_some()));
    // INFIELDS, SLOP, INORDER, VERBATIM, LANGUAGE, TIMEOUT.
    let in_fields = client
        .search(
            "shop",
            "red",
            &SearchOptions::new().in_fields(&["cat"]).no_content(),
        )
        .await
        .unwrap();
    assert_eq!(in_fields.total, 0);
    let near = |slop, in_order: bool| {
        let options = SearchOptions::new().slop(slop).no_content();
        let options = if in_order {
            options.in_order()
        } else {
            options
        };
        let client = client.clone();
        async move {
            client
                .search("shop", "shoes red", &options)
                .await
                .unwrap()
                .total
        }
    };
    assert_eq!(near(0, false).await, 1);
    assert_eq!(near(0, true).await, 0);
    let more = SearchOptions::new()
        .verbatim()
        .language("english")
        .timeout_ms(1000)
        .no_content();
    assert_eq!(client.search("shop", "red", &more).await.unwrap().total, 2);
    // HIGHLIGHT and SUMMARIZE.
    let marked = SearchOptions::new().highlight_with(pb::Highlight {
        fields: vec!["title".into()],
        open: "<b>".into(),
        close: "</b>".into(),
    });
    let found = client.search("shop", "hat", &marked).await.unwrap();
    assert_eq!(
        found.documents[0].field("title"),
        Some(&b"red <b>hat</b>"[..])
    );
    let found = client
        .search("shop", "hat", &SearchOptions::new().summarize().highlight())
        .await
        .unwrap();
    assert_eq!(found.total, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn search_errors_have_codes() {
    let client = client().await;
    shop(&client).await;
    let missing = client
        .search("nope", "*", &SearchOptions::new())
        .await
        .unwrap_err();
    assert!(missing.is_not_found(), "{missing}");
    let wrong = client
        .search("shop", "@cat:{", &SearchOptions::new())
        .await
        .unwrap_err();
    assert!(wrong.is_invalid_argument(), "{wrong}");
    let bound = client
        .search("shop", "*", &SearchOptions::new().filter("price", "x", "5"))
        .await
        .unwrap_err();
    assert!(bound.is_invalid_argument(), "{bound}");
    let scorer = client
        .search("shop", "red", &SearchOptions::new().scorer("TFIDF"))
        .await
        .unwrap_err();
    assert!(scorer.is_invalid_argument(), "{scorer}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aggregations_group_apply_sort_and_filter() {
    let client = client().await;
    client
        .create_index(
            &IndexDefinition::new("agg")
                .prefix("item:")
                .field(IndexField::tag("cat"))
                .field(IndexField::numeric("price")),
        )
        .await
        .unwrap();
    for (i, (cat, price)) in [("a", "1"), ("a", "2"), ("b", "5")].iter().enumerate() {
        client
            .hash_set(
                &format!("item:{i}"),
                &[("cat", cat.as_bytes()), ("price", price.as_bytes())],
            )
            .await
            .unwrap();
    }
    let pipeline = AggregateOptions::new()
        .group_by(
            &["cat"],
            &[
                Reduce::count().alias("n"),
                Reduce::new("SUM", &["@price"]).alias("total"),
            ],
        )
        .apply("@total * 2", "double")
        .sort_by(&[("double", Order::Desc)], None);
    let result = client.aggregate("agg", "*", &pipeline).await.unwrap();
    assert_eq!(result.total, 2);
    assert_eq!(
        result.rows[0][0],
        ("cat".to_owned(), Value::Text(b"b".to_vec()))
    );
    assert_eq!(result.rows[0][3].1.as_f64(), Some(10.0));
    assert_eq!(result.rows[1][1].1.as_str(), Some("2"));
    // LOAD, FILTER, LIMIT, PARAMS, ADDSCORES and a list reducer.
    let rows = client
        .aggregate(
            "agg",
            "@cat:{$c}",
            &AggregateOptions::new()
                .params(&[("c", "a")])
                .dialect(2)
                .load(&["price"])
                .filter("@price > 1")
                .limit(0, 5),
        )
        .await
        .unwrap();
    assert_eq!(
        rows.rows,
        vec![vec![("price".to_owned(), Value::Text(b"2".to_vec()))]]
    );
    let listed = client
        .aggregate(
            "agg",
            "*",
            &AggregateOptions::new()
                .group_by(&[], &[Reduce::new("TOLIST", &["@cat"]).alias("cats")]),
        )
        .await
        .unwrap();
    assert!(
        matches!(&listed.rows[0][0].1, Value::List(items) if items.len() == 2),
        "TOLIST lists the distinct values: {listed:?}"
    );
    let scored = client
        .aggregate(
            "agg",
            "*",
            &AggregateOptions::new().add_scores().load_all().limit(0, 1),
        )
        .await
        .unwrap();
    assert!(scored.rows[0].iter().any(|(name, _)| name == "__score"));
    let bad = client
        .aggregate("agg", "*", &AggregateOptions::new().filter("@price >"))
        .await
        .unwrap_err();
    assert!(bad.is_invalid_argument(), "{bad}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_fields_of_an_aggregation_finds_the_words_a_search_finds() {
    let client = client().await;
    shop(&client).await;
    let rows = |calls: &'static [&'static [&'static str]]| {
        let client = client.clone();
        async move {
            let options = calls
                .iter()
                .fold(AggregateOptions::new(), |o, fields| o.in_fields(fields))
                .load(&["title"]);
            let result = client.aggregate("shop", "red", &options).await.unwrap();
            result.rows.len()
        }
    };
    let options = SearchOptions::new().in_fields(&["title"]).no_content();
    let found = client.search("shop", "red", &options).await.unwrap();
    assert_eq!(found.total, 2);
    assert_eq!(rows(&[&["title"]]).await as u64, found.total);
    assert_eq!(rows(&[&["cat"]]).await, 0, "a tag holds no words");
    // Calls add up, in either order.
    assert_eq!(rows(&[&["cat"], &["title"]]).await, 2);
    assert_eq!(rows(&[&["title"], &["cat"]]).await, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cursor_reads_the_rows_in_batches_and_ends_with_the_last() {
    let client = client().await;
    client
        .create_index(
            &IndexDefinition::new("rows")
                .prefix("r:")
                .field(IndexField::numeric("n").sortable()),
        )
        .await
        .unwrap();
    for i in 0..25 {
        client
            .hash_set(&format!("r:{i}"), &[("n", i.to_string().as_bytes())])
            .await
            .unwrap();
    }
    let options = AggregateOptions::new()
        .load(&["n"])
        .sort_by(&[("n", Order::Asc)], Some(100));
    let mut cursor = client
        .aggregate_cursor(
            "rows",
            "*",
            &options,
            Some(10),
            Some(Duration::from_secs(60)),
        )
        .await
        .unwrap();
    let mut sizes = Vec::new();
    let mut seen = Vec::new();
    while let Some(batch) = cursor.next().await.unwrap() {
        sizes.push(batch.rows.len());
        seen.extend(batch.rows.iter().map(|r| r[0].1.as_f64().unwrap() as i64));
    }
    assert_eq!(sizes, [10, 10, 5]);
    assert_eq!(seen, (0..25).collect::<Vec<_>>());
    assert!(
        cursor.next().await.unwrap().is_none(),
        "the cursor ended with the last batch"
    );

    // Close deletes an open cursor; a read of it fails.
    let mut open = client
        .aggregate_cursor("rows", "*", &options, Some(5), None)
        .await
        .unwrap();
    let first = open.next().await.unwrap().unwrap();
    assert!(first.id != 0);
    let id = first.id;
    open.close().await.unwrap();
    assert!(client
        .cursor_read("rows", id, None)
        .await
        .unwrap_err()
        .is_not_found());
    // A read with its own count, then GC.
    let mut again = client
        .aggregate_cursor("rows", "*", &options, Some(5), None)
        .await
        .unwrap();
    let id = again.next().await.unwrap().unwrap().id;
    assert_eq!(
        client
            .cursor_read("rows", id, Some(20))
            .await
            .unwrap()
            .rows
            .len(),
        20
    );
    client.cursor_delete("rows", id).await.unwrap();
    assert_eq!(client.cursor_sweep("rows").await.unwrap(), 0);
    // Everything fits in the first batch: no cursor stays open.
    let mut small = client
        .aggregate_cursor("rows", "*", &options, Some(100), None)
        .await
        .unwrap();
    let batch = small.next().await.unwrap().unwrap();
    assert_eq!((batch.rows.len(), batch.id), (25, 0));
    assert!(small.next().await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn suggestions_are_added_found_and_deleted() {
    let client = client().await;
    assert_eq!(
        client
            .suggest_add("names", "hello", 1.0, false, None)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        client
            .suggest_add("names", "help", 3.0, false, None)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        client
            .suggest_add("names", "helmet", 2.0, false, Some(b"p1"))
            .await
            .unwrap(),
        3
    );
    assert_eq!(
        client
            .suggest_add("names", "hello", 5.0, true, None)
            .await
            .unwrap(),
        3
    );
    let plain = client
        .suggest_get("names", "hel", &SuggestOptions::default())
        .await
        .unwrap();
    let texts: Vec<&str> = plain.iter().map(|s| s.text.as_str()).collect();
    assert_eq!(texts, ["hello", "help", "helmet"]);
    let full = client
        .suggest_get(
            "names",
            "hel",
            &SuggestOptions {
                with_scores: true,
                with_payloads: true,
                max: Some(3),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(full.iter().all(|s| s.score.is_some()));
    assert_eq!(
        full.iter()
            .find(|s| s.text == "helmet")
            .unwrap()
            .payload
            .as_deref(),
        Some(&b"p1"[..])
    );
    let fuzzy = client
        .suggest_get(
            "names",
            "hxl",
            &SuggestOptions {
                fuzzy: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!fuzzy.is_empty());
    assert_eq!(client.suggest_len("names").await.unwrap(), 3);
    assert!(
        client.suggest_delete("names", "help").await.unwrap()
            && !client.suggest_delete("names", "help").await.unwrap()
    );
    assert_eq!(client.suggest_len("names").await.unwrap(), 2);
    let short = client
        .suggest_get("names", "h", &SuggestOptions::default())
        .await
        .unwrap_err();
    assert!(short.is_invalid_argument(), "{short}");
}

/// The keys of every page of `search`, each token sent as bytes that left the program.
async fn keys_by_token(client: &Client, query: &str, search: &SearchOptions) -> Vec<String> {
    let mut keys = Vec::new();
    let mut options = search.clone().with_page_token();
    loop {
        let page = client.search("pages", query, &options).await.unwrap();
        assert_eq!(page.total, 23, "a page counts every match");
        keys.extend(page.documents.into_iter().map(|d| d.key));
        assert!(keys.len() <= 23, "a page came again: {keys:?}");
        let Some(token) = page.page_token else {
            return keys;
        };
        let token = PageToken::from_bytes(token.as_bytes()).unwrap();
        options = search.clone().after(&token);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn search_pages_by_token() {
    let client = client().await;
    let index = IndexDefinition::new("pages")
        .prefix("page:")
        .field(IndexField::text("title"))
        .field(IndexField::numeric("price").sortable());
    client.create_index(&index).await.unwrap();
    for i in 0..23 {
        // Prices and scores repeat, so that pages end between equal ones.
        let title = format!("red{}", " hat".repeat(i % 4));
        let price = (i % 5).to_string();
        let fields = [("title", title.as_bytes()), ("price", price.as_bytes())];
        client
            .hash_set(&format!("page:{i:02}"), &fields)
            .await
            .unwrap();
    }

    let by_price = SearchOptions::new().sort_by("price", Order::Desc);
    let by_score = SearchOptions::new();
    for (query, search) in [("*", &by_price), ("red", &by_score)] {
        let all = client
            .search("pages", query, &search.clone().limit(0, 100))
            .await
            .unwrap();
        assert_eq!(all.page_token, None, "no token without asking");
        let all: Vec<String> = all.documents.into_iter().map(|d| d.key).collect();
        assert_eq!(all.len(), 23);
        for size in [1, 4, 23, 24] {
            let paged = keys_by_token(&client, query, &search.clone().limit(0, size)).await;
            assert_eq!(paged, all, "{query} by {size}");
        }
    }

    let first = client
        .search("pages", "red", &by_score.clone().with_page_token())
        .await
        .unwrap();
    let token = first.page_token.unwrap();
    let damaged = PageToken::from_bytes(b"not a token").unwrap();
    for (query, options, what) in [
        ("red", by_score.clone().after(&damaged), "damaged"),
        ("hat", by_score.clone().after(&token), "another query"),
        ("red", by_score.clone().limit(5, 5).after(&token), "offset"),
    ] {
        let error = client.search("pages", query, &options).await.unwrap_err();
        assert!(error.is_invalid_argument(), "{what}: {error}");
    }
}

/// Each call by key prefix answers like the call on the index it names.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_by_prefix_answer_like_the_index() {
    let client = client().await;
    shop(&client).await;
    let cats = IndexDefinition::new("cats")
        .prefix("item:")
        .field(IndexField::tag("cat"))
        .priority(3);
    client.create_index(&cats).await.unwrap();
    client.add_alias("other", "shop").await.unwrap();
    for (name, priority) in [("cats", 3), ("shop", 0)] {
        let info = client.index_info(name).await.unwrap();
        assert_eq!(info.priority, priority, "{name}");
    }

    let options = SearchOptions::new()
        .sort_by("cat", Order::Asc)
        .with_scores();
    for (query, index) in [
        ("@cat:{hats}", "cats"),
        ("blue", "shop"),
        ("@price:[5 15]", "shop"),
    ] {
        let picked = client.search_prefix("item:", query, &options).await;
        let picked = picked.unwrap();
        assert_eq!((picked.index.as_str(), picked.total), (index, 1), "{query}");
        let named = client.search(index, query, &options).await.unwrap();
        assert_eq!(picked, named, "{query}");
    }
    let by_alias = client.search("other", "red", &options).await.unwrap();
    assert_eq!(by_alias.index, "shop");

    for (field, index) in [("cat", "cats"), ("price", "shop")] {
        let options = AggregateOptions::new()
            .group_by(&[field], &[Reduce::count().alias("n")])
            .sort_by(&[(field, Order::Asc)], None);
        let picked = client.aggregate_prefix("item:", "*", &options).await;
        let picked = picked.unwrap();
        assert_eq!(picked.index, index);
        assert!(picked.rows.len() > 1);
        let named = client.aggregate(index, "*", &options).await.unwrap();
        assert_eq!(picked, named);

        let cursor = client.aggregate_prefix_cursor("item:", "*", &options, Some(1), None);
        let mut cursor = cursor.await.unwrap();
        let mut rows = Vec::new();
        while let Some(batch) = cursor.next().await.unwrap() {
            assert_eq!(batch.index, index);
            rows.extend(batch.rows);
        }
        assert_eq!(rows, named.rows);
    }

    let none = SearchOptions::new();
    let uncovered = client.search_prefix("item:", "@size:{9}", &none).await;
    assert!(uncovered.unwrap_err().is_invalid_argument());
    let missing = client.search_prefix("shoe:", "*", &none).await;
    assert!(missing.unwrap_err().is_not_found());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn should_words_raise_the_score() {
    let client = client().await;
    shop(&client).await;
    let words = |words: &str| TextQuery {
        words: words.to_owned(),
        fields: vec!["title".to_owned()],
        ..TextQuery::default()
    };
    let keys = async |options: SearchOptions| {
        let found = client.search("shop", "", &options).await.unwrap();
        let documents = found.documents.into_iter();
        (found.total, documents.map(|d| d.key).collect::<Vec<_>>())
    };
    let shoes = || SearchOptions::new().text(words("shoes"));
    // `item:0` is red and `item:1` blue: the word moves its document up and finds nothing more.
    for (word, first, last) in [("red", "item:0", "item:1"), ("blue", "item:1", "item:0")] {
        let (total, order) = keys(shoes().should(words(word))).await;
        assert_eq!((total, order), (2, vec![first.to_owned(), last.to_owned()]));
    }
    let (total, order) = keys(SearchOptions::new().should(words("hat"))).await;
    assert_eq!((total, order[0].as_str()), (3, "item:2"));
    // It has an analyzer of its own: `keyword` keeps the case.
    for (name, first) in [("english", "item:1"), ("keyword", "item:0")] {
        let should = TextQuery {
            analyzer: Some(AnalyzerRef::Builtin(name.to_owned())),
            ..words("Blue")
        };
        assert_eq!(keys(shoes().should(should)).await.1[0], first, "{name}");
    }
    let bad = shoes().should(TextQuery {
        fields: vec!["nope".to_owned()],
        ..words("red")
    });
    let error = client.search("shop", "", &bad).await.unwrap_err();
    assert!(error.to_string().contains("`should`"), "{error}");
}

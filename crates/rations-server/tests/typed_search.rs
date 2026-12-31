//! The typed `Search` call over a three-partition cluster (T214): every option, through any
//! pod.

mod support;

use rations_server::pb::{self, bound::Kind as B, sort_key::Kind as K};
use support::error_words::Refused;
use support::typed_seed::{create_index, hash_set, numeric_sortable, tag, text, IndexSpec};
use support::{cluster, typed, Pod};
use tonic::Code;

/// 30 hashes `d:0 … d:29` over every partition: `cat` is `c0 c1 c2`, `price` the number (none
/// for every fifth), `title` text.
async fn seeded() -> Vec<Pod> {
    let pods = cluster(3).await;
    create_index(
        &pods[0],
        &IndexSpec {
            name: "ix",
            prefixes: &["d:"],
            fields: vec![tag("cat"), numeric_sortable("price"), text("title")],
        },
    )
    .await;
    for i in 0..30 {
        let cat = format!("c{}", i % 3);
        let title = if i == 0 {
            "green hat with a feather".to_owned()
        } else {
            format!("red shoe t{i:02}")
        };
        let price = i.to_string();
        let mut pairs = vec![("cat", cat.as_str()), ("title", title.as_str())];
        if i % 5 != 0 {
            pairs.push(("price", price.as_str()));
        }
        hash_set(&pods[i % 3], &format!("d:{i}"), &pairs).await;
    }
    pods
}

fn request(query: &str) -> pb::SearchRequest {
    pb::SearchRequest {
        index: "ix".into(),
        query: query.into(),
        ..Default::default()
    }
}

fn keys(r: &pb::SearchResponse) -> Vec<&str> {
    r.documents.iter().map(|d| d.key.as_str()).collect()
}

fn sort(field: &str, order: pb::Order) -> Option<pb::SortField> {
    Some(pb::SortField {
        field: field.into(),
        order: order as i32,
    })
}

fn field<'a>(d: &'a pb::SearchDocument, name: &str) -> Option<&'a [u8]> {
    d.fields
        .iter()
        .find(|f| f.name == name)
        .map(|f| f.value.as_slice())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn paging_sorting_and_fields() {
    let pods = seeded().await;
    let mut c = typed(&pods[1]).await;
    // The default page holds 10 of the 30 matches.
    let r = c.search(request("*")).await.unwrap().into_inner();
    assert_eq!((r.total, r.documents.len()), (30, 10));
    assert!(r
        .documents
        .iter()
        .all(|d| field(d, "cat").is_some() && d.score.is_none() && d.sort_key.is_none()));
    // A sorted page.
    let r = c
        .search(pb::SearchRequest {
            limit: Some(pb::SearchLimit {
                offset: 2,
                count: 3,
            }),
            sort_by: sort("price", pb::Order::Asc),
            query: "@price:[1 +inf]".into(),
            ..request("")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(keys(&r), ["d:3", "d:4", "d:6"]);
    assert_eq!(r.total, 24);
    let r = c
        .search(pb::SearchRequest {
            limit: Some(pb::SearchLimit {
                offset: 0,
                count: 2,
            }),
            sort_by: sort("price", pb::Order::Desc),
            ..request("*")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(keys(&r), ["d:29", "d:28"]);
    // The keys only; and RETURN with an alias.
    let r = c
        .search(pb::SearchRequest {
            no_content: true,
            ..request("@cat:{c1}")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(r.total, 10);
    assert!(r.documents.iter().all(|d| d.fields.is_empty()));
    let r = c
        .search(pb::SearchRequest {
            return_fields: vec![
                pb::ReturnField {
                    name: "price".into(),
                    alias: "cost".into(),
                },
                pb::ReturnField {
                    name: "cat".into(),
                    alias: String::new(),
                },
            ],
            in_keys: vec!["d:7".into()],
            ..request("*")
        })
        .await
        .unwrap()
        .into_inner();
    let d = &r.documents[0];
    assert_eq!(
        (field(d, "cost"), field(d, "cat"), field(d, "title")),
        (Some(&b"7"[..]), Some(&b"c1"[..]), None)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_returned_field_may_be_named_as() {
    let pods = seeded().await;
    // One document for each of several partitions.
    let documents = ["d:100", "d:101", "d:102", "d:103", "d:104", "d:105"];
    for key in documents {
        let pairs = [("title", key), ("as", "small"), ("AS", "big"), ("cat", "z")];
        hash_set(&pods[0], key, &pairs).await;
    }
    for pod in &pods {
        let mut c = typed(pod).await;
        for (name, value) in [("as", "small"), ("AS", "big")] {
            // The fields asked for with their new names, and the fields shown (`title` is the key).
            let cases = [
                (vec![(name, "")], vec![(name, value)]),
                (
                    vec![(name, ""), ("cat", "")],
                    vec![(name, value), ("cat", "z")],
                ),
                (
                    vec![("title", ""), (name, ""), ("cat", "")],
                    vec![("title", ""), (name, value), ("cat", "z")],
                ),
                (
                    vec![("title", ""), (name, "")],
                    vec![("title", ""), (name, value)],
                ),
                (
                    vec![("cat", name), ("title", "t"), (name, "x")],
                    vec![(name, "z"), ("t", ""), ("x", value)],
                ),
            ];
            for (asked, wanted) in cases {
                let field = |(name, alias): &(&str, &str)| pb::ReturnField {
                    name: (*name).into(),
                    alias: (*alias).into(),
                };
                let search = pb::SearchRequest {
                    return_fields: asked.iter().map(field).collect(),
                    ..request("@cat:{z}")
                };
                let r = c.search(search).await.unwrap().into_inner();
                assert_eq!(keys(&r), documents);
                for d in &r.documents {
                    let shown: Vec<(&str, &[u8])> = d
                        .fields
                        .iter()
                        .map(|f| (f.name.as_str(), f.value.as_slice()))
                        .collect();
                    let wanted: Vec<(&str, &[u8])> = wanted
                        .iter()
                        .map(|(n, v)| {
                            (*n, if v.is_empty() { d.key.as_str() } else { v }.as_bytes())
                        })
                        .collect();
                    assert_eq!(shown, wanted, "{asked:?}");
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scores_explanations_and_sort_keys() {
    let pods = seeded().await;
    let mut c = typed(&pods[2]).await;
    let r = c
        .search(pb::SearchRequest {
            with_scores: true,
            scorer: "BM25STD".into(),
            no_content: true,
            ..request("shoe")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(r.total, 29);
    assert!(r
        .documents
        .iter()
        .all(|d| d.score.is_some_and(|s| s > 0.0) && d.explanation.is_none()));
    let r = c
        .search(pb::SearchRequest {
            explain_score: true,
            no_content: true,
            ..request("shoe")
        })
        .await
        .unwrap()
        .into_inner();
    let explained = r.documents[0].explanation.as_ref().unwrap();
    assert!(
        explained.text.starts_with("Final BM25") && !explained.children.is_empty(),
        "{explained:?}"
    );
    assert!(r.documents[0].score.is_some());
    // Sort keys of a numeric sort.
    let r = c
        .search(pb::SearchRequest {
            with_sort_keys: true,
            sort_by: sort("price", pb::Order::Asc),
            no_content: true,
            limit: Some(pb::SearchLimit {
                offset: 0,
                count: 3,
            }),
            ..request("@price:[1 5]")
        })
        .await
        .unwrap()
        .into_inner();
    let numbers: Vec<_> = r
        .documents
        .iter()
        .map(|d| d.sort_key.clone().unwrap().kind)
        .collect();
    assert_eq!(
        numbers,
        [
            Some(K::Number(1.0)),
            Some(K::Number(2.0)),
            Some(K::Number(3.0))
        ]
    );
    // A document without a value has a sort key with no kind.
    let r = c
        .search(pb::SearchRequest {
            with_sort_keys: true,
            no_content: true,
            in_keys: vec!["d:5".into()],
            sort_by: sort("price", pb::Order::Asc),
            ..request("*")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(r.documents[0].sort_key, Some(pb::SortKey { kind: None }));
    let code = c
        .search(pb::SearchRequest {
            scorer: "TFIDF".into(),
            ..request("shoe")
        })
        .await
        .unwrap_err()
        .code();
    assert_eq!(code, Code::InvalidArgument);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn filters_params_and_query_options() {
    let pods = seeded().await;
    let mut c = typed(&pods[0]).await;
    let bound = |kind| Some(pb::Bound { kind: Some(kind) });
    let range = pb::NumericFilter {
        field: "price".into(),
        min: bound(B::Exclusive(10.0)),
        max: bound(B::Inclusive(14.0)),
    };
    let r = c
        .search(pb::SearchRequest {
            filters: vec![range],
            no_content: true,
            sort_by: sort("price", pb::Order::Asc),
            ..request("*")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(keys(&r), ["d:11", "d:12", "d:13", "d:14"]);
    let open = pb::NumericFilter {
        field: "price".into(),
        min: bound(B::Inclusive(27.0)),
        max: None,
    };
    let r = c
        .search(pb::SearchRequest {
            filters: vec![open],
            no_content: true,
            ..request("*")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(r.total, 3);
    // PARAMS and DIALECT.
    let r = c
        .search(pb::SearchRequest {
            params: [("c".to_owned(), b"c2".to_vec())].into(),
            dialect: Some(2),
            no_content: true,
            ..request("@cat:{$c}")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(r.total, 10);
    // VERBATIM, LANGUAGE and TIMEOUT are accepted; another language is refused.
    let r = c
        .search(pb::SearchRequest {
            verbatim: true,
            language: "english".into(),
            timeout_ms: Some(1000),
            no_content: true,
            ..request("shoe")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(r.total, 29);
    let code = c
        .search(pb::SearchRequest {
            language: "german".into(),
            ..request("shoe")
        })
        .await
        .unwrap_err()
        .code();
    assert_eq!(code, Code::InvalidArgument);
    // INFIELDS: words only in the named fields.
    let infields = |f: &str| pb::SearchRequest {
        in_fields: vec![f.into()],
        no_content: true,
        ..request("feather")
    };
    assert_eq!(
        c.search(infields("cat")).await.unwrap().into_inner().total,
        0
    );
    assert_eq!(
        c.search(infields("title"))
            .await
            .unwrap()
            .into_inner()
            .total,
        1
    );
    // SLOP and INORDER.
    let near = |query: &str, slop, in_order| pb::SearchRequest {
        slop: Some(slop),
        in_order,
        no_content: true,
        ..request(query)
    };
    assert_eq!(
        c.search(near("green feather", 0, false))
            .await
            .unwrap()
            .into_inner()
            .total,
        0
    );
    assert_eq!(
        c.search(near("green feather", 1, false))
            .await
            .unwrap()
            .into_inner()
            .total,
        1
    );
    assert_eq!(
        c.search(near("feather green", 5, false))
            .await
            .unwrap()
            .into_inner()
            .total,
        1
    );
    assert_eq!(
        c.search(near("feather green", 5, true))
            .await
            .unwrap()
            .into_inner()
            .total,
        0
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn summarize_and_highlight_rewrite_text_fields() {
    let pods = seeded().await;
    let mut c = typed(&pods[1]).await;
    let r = c
        .search(pb::SearchRequest {
            highlight: Some(pb::Highlight {
                fields: vec!["title".into()],
                open: "<b>".into(),
                close: "</b>".into(),
            }),
            ..request("feather")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        field(&r.documents[0], "title"),
        Some(&b"green hat with a <b>feather</b>"[..])
    );
    let r = c
        .search(pb::SearchRequest {
            summarize: Some(pb::Summarize {
                fields: vec!["title".into()],
                len: Some(3),
                frags: Some(1),
                separator: Some("...".into()),
            }),
            ..request("feather")
        })
        .await
        .unwrap()
        .into_inner();
    assert!(field(&r.documents[0], "title").is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sorted_limited_search_spans_every_partition() {
    let pods = seeded().await;
    let mut c = typed(&pods[0]).await;
    let typed_keys: Vec<String> = c
        .search(pb::SearchRequest {
            sort_by: sort("price", pb::Order::Desc),
            limit: Some(pb::SearchLimit {
                offset: 0,
                count: 7,
            }),
            no_content: true,
            ..request("@cat:{c0 | c1}")
        })
        .await
        .unwrap()
        .into_inner()
        .documents
        .into_iter()
        .map(|d| d.key)
        .collect();
    // Documents with a price whose tag is `c0` or `c1`, by price, highest first.
    assert_eq!(
        typed_keys,
        ["d:28", "d:27", "d:24", "d:22", "d:21", "d:19", "d:18"]
    );
    // An unknown index and a syntax error.
    let code = c
        .search(pb::SearchRequest {
            index: "nope".into(),
            ..request("*")
        })
        .await
        .unwrap_err()
        .code();
    assert_eq!(code, Code::NotFound);
    let code = c.search(request("@cat:{")).await.unwrap_err().code();
    assert_eq!(code, Code::InvalidArgument);
}

/// Every call goes to each pod, so an error comes from the pod asked and from the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn error_texts_name_no_command_words() {
    const BAD: Code = Code::InvalidArgument;
    let pods = seeded().await;
    create_index(
        &pods[0],
        &IndexSpec {
            name: "tags",
            prefixes: &["t:"],
            fields: vec![tag("cat")],
        },
    )
    .await;
    typed(&pods[0])
        .await
        .create_index(pb::CreateIndexRequest {
            storage_options: vec![pb::IndexStorageOption::NoOffsets as i32],
            ..IndexSpec {
                name: "bare",
                prefixes: &["b:"],
                fields: vec![text("title")],
            }
            .request()
        })
        .await
        .unwrap();
    let limit = |offset, count| Some(pb::SearchLimit { offset, count });
    let returned = |names: &[(&str, &str)]| -> Vec<pb::ReturnField> {
        names
            .iter()
            .map(|(name, alias)| pb::ReturnField {
                name: (*name).into(),
                alias: (*alias).into(),
            })
            .collect()
    };
    let range = |min: f64, max: f64| {
        vec![pb::NumericFilter {
            field: "price".into(),
            min: Some(pb::Bound {
                kind: Some(B::Inclusive(min)),
            }),
            max: Some(pb::Bound {
                kind: Some(B::Inclusive(max)),
            }),
        }]
    };
    let all = || request("*");
    let requests: Vec<(&str, Code, pb::SearchRequest)> = vec![
        (
            "no index",
            Code::NotFound,
            pb::SearchRequest {
                index: "none".into(),
                ..all()
            },
        ),
        (
            "a large count",
            BAD,
            pb::SearchRequest {
                limit: limit(0, 1_000_001),
                ..all()
            },
        ),
        (
            "an offset past 2^63",
            BAD,
            pb::SearchRequest {
                limit: limit(u64::MAX, 1),
                ..all()
            },
        ),
        (
            "an unknown sort field",
            BAD,
            pb::SearchRequest {
                sort_by: sort("none", pb::Order::Asc),
                ..all()
            },
        ),
        (
            "one name for two fields",
            BAD,
            pb::SearchRequest {
                return_fields: returned(&[("cat", "x"), ("price", "x")]),
                ..all()
            },
        ),
        (
            "an unknown scorer",
            BAD,
            pb::SearchRequest {
                scorer: "none".into(),
                ..all()
            },
        ),
        (
            "another scorer",
            BAD,
            pb::SearchRequest {
                scorer: "TFIDF".into(),
                ..all()
            },
        ),
        (
            "a reversed filter",
            BAD,
            pb::SearchRequest {
                filters: range(2.0, 1.0),
                ..all()
            },
        ),
        (
            "a filter bound that is no number",
            BAD,
            pb::SearchRequest {
                filters: range(f64::NAN, 1.0),
                ..all()
            },
        ),
        (
            "dialect 0",
            BAD,
            pb::SearchRequest {
                dialect: Some(0),
                ..all()
            },
        ),
        (
            "dialect 300",
            BAD,
            pb::SearchRequest {
                dialect: Some(300),
                ..all()
            },
        ),
        (
            "a language",
            BAD,
            pb::SearchRequest {
                language: "klingon".into(),
                ..all()
            },
        ),
        (
            "a timeout past 2^63",
            BAD,
            pb::SearchRequest {
                timeout_ms: Some(u64::MAX),
                ..all()
            },
        ),
        (
            "slop with a field",
            BAD,
            pb::SearchRequest {
                slop: Some(1),
                ..request("@title:red shoe")
            },
        ),
        (
            "slop without offsets",
            BAD,
            pb::SearchRequest {
                index: "bare".into(),
                slop: Some(1),
                ..request("red shoe")
            },
        ),
        (
            "in_order without offsets",
            BAD,
            pb::SearchRequest {
                index: "bare".into(),
                in_order: true,
                ..request("red shoe")
            },
        ),
        (
            "a phrase without offsets",
            BAD,
            pb::SearchRequest {
                index: "bare".into(),
                ..request("\"red shoe\"")
            },
        ),
        (
            "words without a text field",
            BAD,
            pb::SearchRequest {
                index: "tags".into(),
                ..request("red")
            },
        ),
    ];
    let queries = [
        "@cat:{",
        "@none:{a}",
        "@price:{a}",
        "@cat:[1 2]",
        "@price:[2 1]",
        "@price:[$x 2]",
        "@price:a",
        "@price:[1 2 3 km]",
        "@price:[vector_range 1 $x]",
        "@cat:{\"\"}",
        "@title:\"\"",
        "ismissing(@cat)",
        "h*",
        "%the%",
        "~@cat:{a}",
        "red=>[knn 2 @v $b]",
    ];
    let mut refused = Refused::default();
    for pod in &pods {
        let mut c = typed(pod).await;
        for (what, code, request) in &requests {
            refused.add(what, *code, c.search(request.clone()).await);
        }
        for query in queries {
            let request = pb::SearchRequest {
                dialect: Some(2),
                ..request(query)
            };
            refused.add(query, BAD, c.search(request).await);
        }
    }
    refused.check();
}

/// A token that is damaged, or of another search or index, is the caller's mistake, on any pod.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bad_page_token_is_an_invalid_argument() {
    let pods = seeded().await;
    create_index(
        &pods[0],
        &IndexSpec {
            name: "twin",
            prefixes: &["d:"],
            fields: vec![tag("cat"), numeric_sortable("price"), text("title")],
        },
    )
    .await;
    let limit = |offset, count| Some(pb::SearchLimit { offset, count });
    let paged = |query: &str| pb::SearchRequest {
        limit: limit(0, 4),
        ..request(query)
    };
    let first = pb::SearchRequest {
        with_page_token: true,
        ..paged("red")
    };
    let mut c = typed(&pods[0]).await;
    let token = c.search(first).await.unwrap().into_inner().page_token;
    assert!(!token.is_empty());
    let after = |after: &[u8]| pb::SearchRequest {
        after: after.to_vec(),
        ..paged("red")
    };
    let mut flipped = token.clone();
    flipped[token.len() / 2] ^= 1;
    let requests = [
        ("no token at all", after(b"x")),
        ("a cut token", after(&token[..token.len() - 1])),
        ("a flipped bit", after(&flipped)),
        ("a longer token", after(&[&token[..], b"x"].concat())),
        (
            "another index",
            pb::SearchRequest {
                index: "twin".into(),
                ..after(&token)
            },
        ),
        (
            "another query",
            pb::SearchRequest {
                query: "shoe".into(),
                ..after(&token)
            },
        ),
        (
            "another sort",
            pb::SearchRequest {
                sort_by: sort("price", pb::Order::Asc),
                ..after(&token)
            },
        ),
        (
            "another filter",
            pb::SearchRequest {
                in_keys: vec!["d:1".into()],
                ..after(&token)
            },
        ),
        (
            "an offset",
            pb::SearchRequest {
                limit: limit(1, 4),
                ..after(&token)
            },
        ),
    ];
    let mut refused = Refused::default();
    for pod in &pods {
        let mut c = typed(pod).await;
        for (what, request) in &requests {
            let reply = c.search(request.clone()).await;
            refused.add(what, Code::InvalidArgument, reply);
        }
        // The page size and what is shown may change.
        let next = pb::SearchRequest {
            limit: limit(0, 7),
            no_content: true,
            ..after(&token)
        };
        let page = c.search(next).await.unwrap().into_inner();
        assert_eq!(page.documents.len(), 7);
    }
    // Every score can change with the definition of the index.
    c.alter_index(pb::AlterIndexRequest {
        name: "ix".into(),
        add_fields: vec![tag("more")],
    })
    .await
    .unwrap();
    let reply = c.search(after(&token)).await;
    refused.add("another definition", Code::InvalidArgument, reply);
    refused.check();
}

/// A name or a value may be the word that stands before the score statistics between pods, also in
/// front of bytes that read as statistics: a search answers as with another word in its place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_value_named_like_the_statistics_marker_is_a_value() {
    const MARKER: &str = "__STATS";
    const OTHER: &str = "__OTHER";
    let statistics = rations::score::ScoreStats::new().encode();
    let blob = String::from_utf8(statistics.clone()).unwrap();
    let pods = cluster(3).await;
    let words = vec![
        numeric_sortable("price"),
        text(MARKER),
        text(OTHER),
        text(&blob),
    ];
    let plain = || vec![numeric_sortable("price"), tag("cat")];
    for (name, fields) in [("words", words), (MARKER, plain()), (OTHER, plain())] {
        let spec = IndexSpec {
            name,
            prefixes: &["d:"],
            fields,
        };
        create_index(&pods[0], &spec).await;
    }
    for i in 0..9 {
        let price = i.to_string();
        let pairs = [
            ("price", price.as_str()),
            ("cat", "red"),
            (MARKER, "red"),
            (OTHER, "red"),
            (&blob, "red"),
        ];
        hash_set(&pods[i % 3], &format!("d:{i}"), &pairs).await;
    }
    // None of these is scored, so the partitions get no statistics: those on the index with text
    // fields sort and highlight nothing, the others are on an index without a text field. In "the
    // index" the marker stands where statistics have it, but `*` does not read as statistics.
    let searches = |word: &str| {
        let sorted = |query: &str| pb::SearchRequest {
            index: "words".into(),
            sort_by: sort("price", pb::Order::Asc),
            ..request(query)
        };
        let names = || vec![word.to_owned(), blob.clone()];
        let returned = |name: String| pb::ReturnField {
            name,
            ..Default::default()
        };
        let highlighted = |highlight| pb::SearchRequest {
            index: OTHER.into(),
            highlight: Some(highlight),
            ..request("*")
        };
        let in_keys = |keys: &[&str]| pb::SearchRequest {
            in_keys: keys.iter().map(|k| (*k).to_owned()).collect(),
            ..sorted("*")
        };
        [
            ("a key", 1, in_keys(&[word, "d:1"])),
            ("a key and bytes", 1, in_keys(&["d:1", word, &blob])),
            ("a key twice", 1, in_keys(&["d:1", word, word])),
            (
                "a parameter",
                9,
                pb::SearchRequest {
                    params: [(word.to_owned(), statistics.clone())].into(),
                    ..sorted("*")
                },
            ),
            (
                "fields to return",
                9,
                pb::SearchRequest {
                    return_fields: names().into_iter().map(returned).collect(),
                    ..sorted("*")
                },
            ),
            (
                "fields to search in",
                9,
                pb::SearchRequest {
                    in_fields: names(),
                    ..sorted("red")
                },
            ),
            (
                "fields to highlight",
                9,
                highlighted(pb::Highlight {
                    fields: names(),
                    ..Default::default()
                }),
            ),
            (
                "tags",
                9,
                highlighted(pb::Highlight {
                    open: word.to_owned(),
                    close: blob.clone(),
                    ..Default::default()
                }),
            ),
            (
                "the index",
                9,
                pb::SearchRequest {
                    index: word.to_owned(),
                    ..request("*")
                },
            ),
            (
                "the index and bytes",
                0,
                pb::SearchRequest {
                    index: word.to_owned(),
                    ..request(&blob)
                },
            ),
        ]
    };
    let mut wrong = Vec::new();
    for (at, pod) in pods.iter().enumerate() {
        let mut client = typed(pod).await;
        for ((what, total, marked), (_, _, plain)) in
            searches(MARKER).into_iter().zip(searches(OTHER))
        {
            let mut answers = Vec::new();
            for (request, is_marked) in [(marked, true), (plain, false)] {
                let is_sorted = request.sort_by.is_some();
                let answer = client.search(request).await;
                let mut answer = answer.map(tonic::Response::into_inner).map_err(|error| {
                    let message = error.message().replace(MARKER, OTHER);
                    (error.code(), message)
                });
                // The index that answered may be the one with that name.
                if let Ok(answer) = &mut answer {
                    answer.index = answer.index.replace(MARKER, OTHER);
                }
                for document in answer.iter_mut().flat_map(|a| &mut a.documents) {
                    for field in &mut document.fields {
                        // The two words change places, in names and in tags.
                        if is_marked {
                            field.name = match field.name.as_str() {
                                MARKER => OTHER.to_owned(),
                                OTHER => MARKER.to_owned(),
                                name => name.to_owned(),
                            };
                            let value = String::from_utf8(field.value.clone()).unwrap();
                            field.value = value.replace(MARKER, OTHER).into_bytes();
                        }
                    }
                    document.fields.sort_by(|a, b| a.name.cmp(&b.name));
                }
                // Without a sort and a text field the order is unspecified.
                if let (false, Ok(answer)) = (is_sorted, &mut answer) {
                    answer.documents.sort_by(|a, b| a.key.cmp(&b.key));
                }
                answers.push(answer);
            }
            let found = answers[1].as_ref().map(|answer| answer.total);
            if answers[0] != answers[1] || found != Ok(total) {
                wrong.push(format!("{what}, pod {at}: {answers:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// `request` over the keys under `prefix` in place of an index.
fn by_prefix(prefix: &str, query: &str) -> pb::SearchRequest {
    pb::SearchRequest {
        index: String::new(),
        key_prefix: Some(prefix.into()),
        ..request(query)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_by_prefix_names_its_index() {
    let pods = seeded().await;
    let all = IndexSpec {
        name: "all",
        prefixes: &[],
        fields: vec![tag("cat")],
    };
    create_index(&pods[0], &all).await;
    let mut client = typed(&pods[1]).await;
    client
        .add_alias(pb::AliasRequest {
            alias: "other".into(),
            index: "ix".into(),
        })
        .await
        .unwrap();
    // Options that name fields, and a text that an analyzer reads.
    let options = pb::SearchRequest {
        sort_by: sort("price", pb::Order::Desc),
        with_scores: true,
        field_filters: vec![pb::FieldFilter {
            kind: Some(pb::field_filter::Kind::Tag(pb::TagFilter {
                field: "cat".into(),
                values: vec!["c1".into(), "c2".into()],
            })),
        }],
        text: Some(pb::TextQuery {
            words: "Shoes".into(),
            fields: vec!["title".into()],
            ..Default::default()
        }),
        ..by_prefix("d:", "")
    };
    for picked in [by_prefix("d:", "red"), options] {
        let picked = pb::SearchRequest {
            limit: Some(pb::SearchLimit {
                offset: 0,
                count: 30,
            }),
            ..picked
        };
        let by_key = |mut answer: pb::SearchResponse| {
            answer.documents.sort_by(|a, b| a.key.cmp(&b.key));
            answer
        };
        let answer = by_key(client.search(picked.clone()).await.unwrap().into_inner());
        assert!(answer.total > 0);
        assert_eq!(answer.index, "ix");
        // By its name or an alias it is the same answer, which names the index too.
        for name in ["ix", "other"] {
            let named = pb::SearchRequest {
                index: name.into(),
                key_prefix: None,
                ..picked.clone()
            };
            let named = client.search(named).await.unwrap().into_inner();
            assert_eq!(by_key(named), answer, "{name}");
        }
    }
    // The empty prefix is all keys.
    let everything = client.search(by_prefix("", "@cat:{c0}")).await.unwrap();
    let everything = everything.into_inner();
    assert_eq!((everything.index.as_str(), everything.total), ("all", 10));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bad_targets_are_refused() {
    let pods = seeded().await;
    let mut client = typed(&pods[2]).await;
    let targets = [
        ("ix", Some("d:"), "*", Code::InvalidArgument, "both"),
        ("ix", Some(""), "*", Code::InvalidArgument, "both"),
        ("", None, "*", Code::InvalidArgument, "needs an `index`"),
        ("", Some("d:"), "@size:{9}", Code::InvalidArgument, "`size`"),
        ("", Some("d:"), "@cat:{", Code::InvalidArgument, ""),
        ("", Some("e:"), "*", Code::NotFound, "`e:`"),
        ("", Some(""), "*", Code::NotFound, "one key prefix"),
        // A name of the request does not say what kind of error it is.
        (
            "",
            Some("d:"),
            "@no\\ such\\ index:{9}",
            Code::InvalidArgument,
            "no such index",
        ),
    ];
    for (index, key_prefix, query, code, says) in targets {
        let search = pb::SearchRequest {
            index: index.into(),
            key_prefix: key_prefix.map(Into::into),
            ..request(query)
        };
        let aggregate = pb::AggregateRequest {
            index: index.into(),
            key_prefix: key_prefix.map(Into::into),
            query: query.into(),
            ..Default::default()
        };
        let cursor = pb::AggregateCursorRequest {
            aggregate: Some(aggregate.clone()),
            count: Some(1),
            max_idle_ms: None,
        };
        for refused in [
            client.search(search).await.unwrap_err(),
            client.aggregate(aggregate).await.unwrap_err(),
            client.aggregate_cursor(cursor).await.unwrap_err(),
        ] {
            assert_eq!(refused.code(), code, "{query} {key_prefix:?}: {refused:?}");
            assert!(refused.message().contains(says), "{refused:?}");
        }
    }
}

/// The answer of every call that reads the index `name`, and of the calls that take a key prefix
/// for the prefix `name`.
async fn answers_for(pod: &Pod, name: &str) -> Vec<(&'static str, Result<(), tonic::Status>)> {
    let mut c = typed(pod).await;
    let mut answers = Vec::new();
    for (index, key_prefix) in [(name, None), ("", Some(name.to_owned()))] {
        let search = pb::SearchRequest {
            index: index.into(),
            key_prefix: key_prefix.clone(),
            ..request("*")
        };
        let aggregate = pb::AggregateRequest {
            index: index.into(),
            key_prefix,
            query: "*".into(),
            ..Default::default()
        };
        let cursor = pb::AggregateCursorRequest {
            aggregate: Some(aggregate.clone()),
            count: Some(1),
            max_idle_ms: None,
        };
        answers.push(("search", c.search(search).await.map(drop)));
        answers.push(("aggregate", c.aggregate(aggregate).await.map(drop)));
        answers.push((
            "aggregate_cursor",
            c.aggregate_cursor(cursor).await.map(drop),
        ));
    }
    let get = pb::GetIndexRequest { name: name.into() };
    answers.push(("get_index", c.get_index(get).await.map(drop)));
    let tags = pb::TagValuesRequest {
        index: name.into(),
        field: "cat".into(),
    };
    answers.push(("tag_values", c.tag_values(tags).await.map(drop)));
    let read = pb::CursorReadRequest {
        index: name.into(),
        id: 7,
        ..Default::default()
    };
    answers.push(("cursor_read", c.cursor_read(read).await.map(drop)));
    let delete = pb::CursorRequest {
        index: name.into(),
        id: 7,
    };
    answers.push(("cursor_delete", c.cursor_delete(delete).await.map(drop)));
    let sweep = pb::CursorSweepRequest { index: name.into() };
    answers.push(("cursor_sweep", c.cursor_sweep(sweep).await.map(drop)));
    let analyze = pb::AnalyzeRequest {
        analyzer: Some(pb::AnalyzerRef {
            kind: Some(pb::analyzer_ref::Kind::Index(pb::IndexAnalyzer {
                index: name.into(),
                name: "a".into(),
            })),
        }),
        text: "text".into(),
    };
    answers.push(("analyze", c.analyze(analyze).await.map(drop)));
    answers
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_very_long_name_gets_its_proper_error() {
    let pods = seeded().await;
    let short = answers_for(&pods[1], "nope").await;
    // The second name is three times as long in the header, where each of its bytes is encoded (`%C3`).
    for name in ["n".repeat(100_000), "é".repeat(50_000)] {
        let long = answers_for(&pods[1], &name).await;
        for ((call, long), (_, short)) in long.into_iter().zip(&short) {
            let (long, short) = (long.unwrap_err(), short.as_ref().unwrap_err());
            assert_eq!(short.code(), Code::NotFound, "{call}: {short:?}");
            assert_eq!(long.code(), Code::NotFound, "{call}: {long:?}");
            // The text is that of a short name, apart from the name.
            let (before, after) = short.message().split_once("nope").unwrap();
            let text = long.message();
            assert!(text.starts_with(before), "{call}: {text}");
            assert!(text.ends_with(after), "{call}: {text}");
            assert!(text.contains(" [... cut ...] "), "{call}: {text}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn should_words_over_grpc() {
    use pb::analyzer_ref::Kind;
    let pods = seeded().await;
    let words = |words: &str, analyzer: Option<Kind>| {
        Some(pb::TextQuery {
            words: words.into(),
            fields: vec!["title".into()],
            analyzer: analyzer.map(|kind| pb::AnalyzerRef { kind: Some(kind) }),
            ..Default::default()
        })
    };
    let builtin = |name: &str| Some(Kind::Builtin(name.into()));
    let ask = |query: &str, text, should| pb::SearchRequest {
        text,
        should,
        with_scores: true,
        limit: Some(pb::SearchLimit {
            offset: 0,
            count: 100,
        }),
        ..request(query)
    };
    for pod in &pods {
        let mut client = typed(pod).await;
        let mut find = async |request| client.search(request).await.unwrap().into_inner();
        let plain = find(ask("shoes", None, None)).await;
        let equal = find(ask("shoes ~t07 ~t08", None, None)).await;
        let found = find(ask("", words("shoes", None), words("t07 t08", None))).await;
        assert_eq!(found, equal);
        assert_eq!((found.total, plain.total), (29, 29));
        assert_eq!(keys(&found)[..2], ["d:7", "d:8"]);
        // Alone it finds every document.
        let alone = find(ask("", None, words("feather", None))).await;
        assert_eq!((alone.total, keys(&alone)[0]), (30, "d:0"));
        // Each of the two is read by the analyzer it names: `keyword` keeps the case.
        let english = || words("Shoes", builtin("english"));
        let standard = find(ask("", english(), words("T07", builtin("standard")))).await;
        assert_eq!((standard.total, keys(&standard)[0]), (29, "d:7"));
        let keyword = find(ask("", english(), words("T07", builtin("keyword")))).await;
        assert_eq!(keyword, plain);
        let by_index = Kind::Index(pb::IndexAnalyzer {
            index: "ix".into(),
            name: "standard".into(),
        });
        let by_index = find(ask("", english(), words("T07", Some(by_index)))).await;
        assert_eq!(by_index, standard);
        // By a key prefix too.
        let by_prefix = pb::SearchRequest {
            index: String::new(),
            key_prefix: Some("d:".into()),
            ..ask("", words("shoes", None), words("t07 t08", None))
        };
        assert_eq!(find(by_prefix).await, equal);
    }

    let mut client = typed(&pods[1]).await;
    let missing = Kind::Index(pb::IndexAnalyzer {
        index: "missing".into(),
        name: "standard".into(),
    });
    let mut nowhere = words("red", None).unwrap();
    nowhere.fields = vec!["nope".into()];
    for (should, code) in [
        (words(&"a".repeat(4097), None), Code::InvalidArgument),
        (words("red", builtin("klingon")), Code::InvalidArgument),
        (words("red", Some(missing)), Code::NotFound),
        (Some(nowhere), Code::InvalidArgument),
    ] {
        let refused = ask("", words("shoes", None), should);
        let error = client.search(refused).await.unwrap_err();
        assert_eq!(error.code(), code, "{error:?}");
        assert!(error.message().contains("`should`"), "{error:?}");
    }
}

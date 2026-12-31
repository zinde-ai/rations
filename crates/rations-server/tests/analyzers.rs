//! Analyzers, languages, typed filters and a text over chosen fields through the typed calls, and
//! the call `Analyze`, on clusters of one and three partitions. A cluster must answer as one
//! library engine with the same documents does.

mod support;

use rations::analyzer::{AnalyzerDef, AnalyzerRef, Filter, Tokenizer};
use rations::db::Config;
use rations::engine::{
    FieldFilter, Highlight, IndexDefinition, IndexField, Rations, SearchOptions, TextQuery,
};
use rations_server::pb::rations_client::RationsClient;
use rations_server::pb::{
    self, analyzer_ref::Kind as Ref, analyzer_tokenizer::Kind as Cut, bound::Kind as Edge,
    field_filter::Kind as On, AnalyzerFilter as Step,
};
use rations_server::{partition_of, serve, Node, Router, RouterConfig};
use support::error_words::Refused;
use support::typed_seed::{create_index_request, hash_set, numeric_sortable, tag, text};
use support::{cluster, typed, Pod};
use tonic::transport::Channel;
use tonic::{Code, Status};

type Client = RationsClient<Channel>;

const BAD: Code = Code::InvalidArgument;

// ---- messages ----

fn analyzer(kind: Cut, filters: &[Step]) -> pb::AnalyzerDefinition {
    pb::AnalyzerDefinition {
        tokenizer: Some(pb::AnalyzerTokenizer { kind: Some(kind) }),
        filters: filters.iter().map(|f| *f as i32).collect(),
    }
}

fn named(name: &str, definition: pb::AnalyzerDefinition) -> pb::NamedAnalyzer {
    pb::NamedAnalyzer {
        name: name.to_owned(),
        definition: Some(definition),
    }
}

fn sizes(min: u32, max: u32) -> pb::GramSizes {
    pb::GramSizes { min, max }
}

fn split(pattern: &str) -> Cut {
    Cut::RegexSplit(pb::RegexSplit {
        pattern: pattern.to_owned(),
    })
}

fn capture(pattern: &str, group: u32) -> Cut {
    Cut::RegexCapture(pb::RegexCapture {
        pattern: pattern.to_owned(),
        group,
    })
}

/// A text field with a named analyzer.
fn analyzed(name: &str, analyzer: &str) -> pb::IndexField {
    pb::IndexField {
        analyzer: Some(analyzer.to_owned()),
        ..text(name)
    }
}

/// A text field with languages, each a code and its analyzer.
fn versions(name: &str, languages: &[(&str, &str)]) -> pb::IndexField {
    pb::IndexField {
        languages: languages
            .iter()
            .map(|(code, analyzer)| pb::FieldLanguage {
                code: (*code).to_owned(),
                analyzer: (*analyzer).to_owned(),
            })
            .collect(),
        ..text(name)
    }
}

fn one_of(field: &str, values: &[&str]) -> pb::FieldFilter {
    pb::FieldFilter {
        kind: Some(On::Tag(pb::TagFilter {
            field: field.to_owned(),
            values: values.iter().map(|v| (*v).to_owned()).collect(),
        })),
    }
}

fn range(field: &str, min: Option<Edge>, max: Option<Edge>) -> pb::FieldFilter {
    let bound = |kind: Option<Edge>| kind.map(|kind| pb::Bound { kind: Some(kind) });
    pb::FieldFilter {
        kind: Some(On::Range(pb::NumericFilter {
            field: field.to_owned(),
            min: bound(min),
            max: bound(max),
        })),
    }
}

fn words(words: &str, fields: &[&str]) -> pb::TextQuery {
    pb::TextQuery {
        words: words.to_owned(),
        fields: fields.iter().map(|f| (*f).to_owned()).collect(),
        ..Default::default()
    }
}

fn reference(kind: Ref) -> Option<pb::AnalyzerRef> {
    Some(pb::AnalyzerRef { kind: Some(kind) })
}

fn builtin(name: &str) -> Option<pb::AnalyzerRef> {
    reference(Ref::Builtin(name.to_owned()))
}

fn of_index(index: &str, name: &str) -> Option<pb::AnalyzerRef> {
    reference(Ref::Index(pb::IndexAnalyzer {
        index: index.to_owned(),
        name: name.to_owned(),
    }))
}

fn inline(definition: pb::AnalyzerDefinition) -> Option<pb::AnalyzerRef> {
    reference(Ref::Inline(definition))
}

// ---- the seed ----

/// The index `goods` over `g:`, with analyzers of its own and a field with two languages.
fn goods() -> pb::CreateIndexRequest {
    pb::CreateIndexRequest {
        name: "goods".to_owned(),
        prefixes: vec!["g:".to_owned()],
        fields: vec![
            tag("brand"),
            tag("color"),
            numeric_sortable("price"),
            text("category"),
            versions("description", &[("en", "english"), ("es", "standard")]),
            analyzed("title", "prefixes"),
            analyzed("code", "codes"),
        ],
        analyzers: vec![
            named(
                "prefixes",
                analyzer(Cut::EdgeNgram(sizes(2, 6)), &[Step::Lowercase]),
            ),
            named("codes", analyzer(split("[-_/]+"), &[Step::Lowercase])),
        ],
        ..Default::default()
    }
}

/// [`goods`] in the library.
fn goods_definition() -> IndexDefinition {
    let lower = |tokenizer| AnalyzerDef {
        tokenizer,
        filters: vec![Filter::Lowercase],
    };
    IndexDefinition::new("goods")
        .prefix("g:")
        .field(IndexField::tag("brand"))
        .field(IndexField::tag("color"))
        .field(IndexField::numeric("price").sortable())
        .field(IndexField::text("category"))
        .field(IndexField::text("description").languages(&[("en", "english"), ("es", "standard")]))
        .field(IndexField::text("title").analyzer("prefixes"))
        .field(IndexField::text("code").analyzer("codes"))
        .analyzer("prefixes", lower(Tokenizer::EdgeNgram { min: 2, max: 6 }))
        .analyzer(
            "codes",
            lower(Tokenizer::RegexSplit {
                pattern: "[-_/]+".to_owned(),
            }),
        )
}

/// The hashes of `goods`: enough for every partition to hold some.
fn documents() -> Vec<(String, Vec<(&'static str, String)>)> {
    let english = [
        "running shoes",
        "a red shoe to run in",
        "warm hats and shoes",
        "the lamp",
    ];
    let spanish = ["zapatillas para correr", "shoes para correr", "", "lampara"];
    (0..24usize)
        .map(|i| {
            let mut fields = vec![
                ("brand", ["x", "x|z", "w"][i % 3].to_owned()),
                ("color", ["y", "dark blue"][i % 2].to_owned()),
                ("price", (i * 5).to_string()),
                (
                    "category",
                    ["shoes", "abc things", "hats"][i % 3].to_owned(),
                ),
                (
                    "title",
                    ["Search engine", "Seaside lamp", "Red hat"][i % 3].to_owned(),
                ),
                ("code", format!("AB-{i:02}_X/{}", i % 4)),
                ("description.es", spanish[i % 4].to_owned()),
            ];
            // Every fifth has no text in English.
            if i % 5 != 4 {
                fields.push(("description.en", english[i % 4].to_owned()));
            }
            (format!("g:{i}"), fields)
        })
        .collect()
}

/// A cluster and a library engine with the same index and hashes.
async fn seeded(partitions: u32) -> (Vec<Pod>, Rations) {
    let pods = cluster(partitions).await;
    let engine = Rations::new(Config::default());
    create_index_request(&pods[0], goods()).await;
    engine.create_index(&goods_definition()).unwrap();
    for (i, (key, fields)) in documents().iter().enumerate() {
        let pairs: Vec<(&str, &str)> = fields.iter().map(|(n, v)| (*n, v.as_str())).collect();
        hash_set(&pods[i % pods.len()], key, &pairs).await;
        let pairs: Vec<(&str, &[u8])> = pairs.iter().map(|(n, v)| (*n, v.as_bytes())).collect();
        engine.hash_set(key, &pairs).unwrap();
    }
    (pods, engine)
}

// ---- what a search finds ----

/// A page: the total, and of each document the key, the score and the fields by name.
type Page = (u64, Vec<(String, Option<f64>, Vec<(String, Vec<u8>)>)>);

fn page_of(response: pb::SearchResponse) -> Page {
    let documents = response.documents.into_iter().map(|d| {
        let mut fields: Vec<_> = d.fields.into_iter().map(|f| (f.name, f.value)).collect();
        fields.sort();
        (d.key, d.score, fields)
    });
    (response.total, documents.collect())
}

fn page_of_engine(engine: &Rations, query: &str, options: &SearchOptions) -> Page {
    let found = engine.search("goods", query, options).unwrap();
    let documents = found.documents.into_iter().map(|d| {
        let mut fields: Vec<_> = d
            .fields
            .into_iter()
            .map(|(name, value)| (String::from_utf8(name).unwrap(), value))
            .collect();
        fields.sort();
        (d.key, d.score, fields)
    });
    (found.total, documents.collect())
}

/// The keys that `request` finds, sorted.
async fn find(client: &mut Client, request: pb::SearchRequest) -> Vec<String> {
    let request = pb::SearchRequest {
        no_content: true,
        limit: Some(pb::SearchLimit {
            offset: 0,
            count: 100,
        }),
        ..request
    };
    let found = client.search(request).await.unwrap().into_inner();
    let mut keys: Vec<String> = found.documents.into_iter().map(|d| d.key).collect();
    assert_eq!(found.total, keys.len() as u64);
    keys.sort();
    keys
}

fn search(index: &str, text: Option<pb::TextQuery>) -> pb::SearchRequest {
    pb::SearchRequest {
        index: index.to_owned(),
        text,
        ..Default::default()
    }
}

// ---- searches ----

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn search_with_filters_text_and_language_over_grpc() {
    let pods = cluster(3).await;
    let mut first = typed(&pods[0]).await;
    // The acceptance case: two tags, and a text in two of the fields, read as English.
    first
        .create_index(pb::CreateIndexRequest {
            name: "goods".to_owned(),
            prefixes: vec!["g:".to_owned()],
            fields: vec![
                tag("brand"),
                tag("color"),
                numeric_sortable("price"),
                text("category"),
                text("description"),
                analyzed("title", "prefixes"),
            ],
            analyzers: vec![named(
                "prefixes",
                analyzer(Cut::EdgeNgram(sizes(2, 6)), &[Step::Lowercase]),
            )],
            ..Default::default()
        })
        .await
        .unwrap();
    for (i, (brand, color, category, description)) in [
        ("x", "y", "shoe", "of leather"),
        ("x", "y", "sport", "red shoes"),
        ("x", "z", "shoes", "blue"),
        ("w", "y", "shoes", "green"),
        ("x", "y", "hats", "warm"),
        ("a|b", "y", "shoes", "white"),
    ]
    .into_iter()
    .enumerate()
    {
        let price = i.to_string();
        let pairs = [
            ("brand", brand),
            ("color", color),
            ("category", category),
            ("description", description),
            ("title", "Search"),
            ("price", &price),
        ];
        hash_set(&pods[i % 3], &format!("g:{i}"), &pairs).await;
    }
    // The language case.
    first
        .create_index(pb::CreateIndexRequest {
            name: "texts".to_owned(),
            prefixes: vec!["t:".to_owned()],
            fields: vec![versions(
                "description",
                &[("en", "english"), ("es", "standard")],
            )],
            ..Default::default()
        })
        .await
        .unwrap();
    let both = [
        ("description.en", "running shoes"),
        ("description.es", "zapatillas para correr"),
    ];
    hash_set(&pods[1], "t:1", &both).await;
    hash_set(&pods[2], "t:2", &[("description.es", "shoes para correr")]).await;

    for pod in &pods {
        let mut client = typed(pod).await;
        let filters = vec![one_of("brand", &["x"]), one_of("color", &["y"])];
        let asked = pb::TextQuery {
            analyzer: builtin("english"),
            ..words("shoes", &["category", "description"])
        };
        let request = pb::SearchRequest {
            field_filters: filters.clone(),
            ..search("goods", Some(asked.clone()))
        };
        assert_eq!(find(&mut client, request.clone()).await, ["g:0", "g:1"]);
        let equal = pb::SearchRequest {
            query: "@brand:{x} @color:{y} @category|description:(shoes)".to_owned(),
            ..search("goods", None)
        };
        assert_eq!(find(&mut client, equal).await, ["g:0", "g:1"]);
        // Read by `standard`, the word is looked for as it is written.
        let exact = pb::TextQuery {
            analyzer: builtin("standard"),
            ..asked
        };
        let exact = pb::SearchRequest {
            text: Some(exact),
            ..request.clone()
        };
        assert_eq!(find(&mut client, exact).await, ["g:1"]);
        // With a query string and a range as well.
        let narrowed = pb::SearchRequest {
            query: "@description:leather".to_owned(),
            field_filters: vec![range("price", None, Some(Edge::Exclusive(1.0)))],
            ..request
        };
        assert_eq!(find(&mut client, narrowed).await, ["g:0"]);
        // A value is data: `a|b` is one tag.
        let literal = pb::SearchRequest {
            field_filters: vec![one_of("brand", &["a|b"])],
            ..search("goods", None)
        };
        assert_eq!(find(&mut client, literal).await, ["g:5"]);
        // The custom analyzer: a prefix of the word finds it, another part of it does not.
        let sea = search("goods", Some(words("sea", &["title"])));
        assert_eq!(find(&mut client, sea).await.len(), 6);
        let arc = search("goods", Some(words("arc", &["title"])));
        assert!(find(&mut client, arc).await.is_empty());

        for (language, expected) in [
            (Some("en"), &["t:1"][..]),
            (Some("es"), &["t:2"]),
            (None, &["t:1", "t:2"]),
        ] {
            let asked = pb::TextQuery {
                language: language.map(str::to_owned),
                ..words("shoes", &["description"])
            };
            let found = find(&mut client, search("texts", Some(asked))).await;
            assert_eq!(found, expected, "{language:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn any_pod_answers_as_one_library_engine() {
    let bold = || pb::Highlight {
        open: "<em>".to_owned(),
        close: "</em>".to_owned(),
        ..Default::default()
    };
    let bold_of = || Highlight {
        open: "<em>".to_owned(),
        close: "</em>".to_owned(),
        ..Default::default()
    };
    let asked = |words: &str, fields: &[&str]| TextQuery {
        words: words.to_owned(),
        fields: fields.iter().map(|f| (*f).to_owned()).collect(),
        ..Default::default()
    };
    let tag_of = |field: &str, values: &[&str]| FieldFilter::Tag {
        field: field.to_owned(),
        values: values.iter().map(|v| (*v).to_owned()).collect(),
    };
    let range_of = |min: &str, max: &str| FieldFilter::Range {
        field: "price".to_owned(),
        min: min.to_owned(),
        max: max.to_owned(),
    };
    let new = SearchOptions::new;
    let grams = AnalyzerDef {
        tokenizer: Tokenizer::RegexCapture {
            pattern: r"(\w+)!".to_owned(),
            group: 1,
        },
        filters: vec![Filter::Lowercase, Filter::EnglishStem],
    };
    // The same search as a request and as the options of the library.
    let cases: Vec<(&str, pb::SearchRequest, SearchOptions)> = vec![
        (
            "filters alone",
            pb::SearchRequest {
                field_filters: vec![
                    one_of("brand", &["x", "Z"]),
                    one_of("color", &["dark blue"]),
                ],
                ..Default::default()
            },
            new().filters(vec![
                tag_of("brand", &["x", "Z"]),
                tag_of("color", &["dark blue"]),
            ]),
        ),
        (
            "a range that leaves out its lower bound",
            pb::SearchRequest {
                field_filters: vec![range(
                    "price",
                    Some(Edge::Exclusive(5.0)),
                    Some(Edge::Inclusive(62.5)),
                )],
                ..Default::default()
            },
            new().filters(vec![range_of("(5", "62.5")]),
        ),
        (
            "a range without its lower bound",
            pb::SearchRequest {
                field_filters: vec![range("price", None, Some(Edge::Inclusive(62.5)))],
                ..Default::default()
            },
            new().filters(vec![range_of("-inf", "62.5")]),
        ),
        (
            "a range without bounds, and a word of a text field",
            pb::SearchRequest {
                field_filters: vec![range("price", None, None), one_of("category", &["things"])],
                ..Default::default()
            },
            new().filters(vec![
                range_of("-inf", "+inf"),
                tag_of("category", &["things"]),
            ]),
        ),
        (
            "a text in two fields",
            search("", Some(words("red shoe", &["category", "description"]))),
            new().text(asked("red shoe", &["category", "description"])),
        ),
        (
            "a text in every field, next to a query string",
            pb::SearchRequest {
                query: "@brand:{x}".to_owned(),
                ..search("", Some(words("lamp", &[])))
            },
            new().text(asked("lamp", &[])),
        ),
        (
            "a text in one language, next to a filter",
            pb::SearchRequest {
                field_filters: vec![one_of("color", &["y"])],
                ..search(
                    "",
                    Some(pb::TextQuery {
                        language: Some("en".to_owned()),
                        ..words("shoes", &["description"])
                    }),
                )
            },
            new()
                .filters(vec![tag_of("color", &["y"])])
                .text(TextQuery {
                    language: Some("en".to_owned()),
                    ..asked("shoes", &["description"])
                }),
        ),
        (
            "a text on fields with custom analyzers",
            search("", Some(words("SEA ab", &["title", "code"]))),
            new().text(asked("SEA ab", &["title", "code"])),
        ),
        (
            "an analyzer of the index",
            search(
                "",
                Some(pb::TextQuery {
                    analyzer: of_index("goods", "codes"),
                    ..words("ABC/Things", &["category"])
                }),
            ),
            new().text(TextQuery {
                analyzer: Some(AnalyzerRef::Index {
                    index: "goods".to_owned(),
                    name: "codes".to_owned(),
                }),
                ..asked("ABC/Things", &["category"])
            }),
        ),
        (
            "a definition in place",
            search(
                "",
                Some(pb::TextQuery {
                    analyzer: inline(analyzer(
                        capture(r"(\w+)!", 1),
                        &[Step::Lowercase, Step::EnglishStem],
                    )),
                    ..words("Running!", &["description"])
                }),
            ),
            new().text(TextQuery {
                analyzer: Some(AnalyzerRef::Inline(grams)),
                ..asked("Running!", &["description"])
            }),
        ),
        (
            "stopwords only, next to a filter",
            pb::SearchRequest {
                field_filters: vec![one_of("brand", &["w"])],
                ..search(
                    "",
                    Some(pb::TextQuery {
                        language: Some("en".to_owned()),
                        ..words("the", &["description"])
                    }),
                )
            },
            new()
                .filters(vec![tag_of("brand", &["w"])])
                .text(TextQuery {
                    language: Some("en".to_owned()),
                    ..asked("the", &["description"])
                }),
        ),
    ];
    for partitions in [1, 3] {
        let (pods, engine) = seeded(partitions).await;
        // Every partition holds a part of what is found.
        let used: std::collections::HashSet<u32> = documents()
            .iter()
            .map(|(key, _)| partition_of(key, partitions))
            .collect();
        assert_eq!(used.len(), partitions as usize);
        for (what, request, options) in &cases {
            for highlighted in [false, true] {
                let mut request = pb::SearchRequest {
                    index: "goods".to_owned(),
                    with_scores: true,
                    limit: Some(pb::SearchLimit {
                        offset: 0,
                        count: 7,
                    }),
                    ..request.clone()
                };
                let mut options = options.clone().with_scores().limit(0, 7);
                if highlighted {
                    request.highlight = Some(bold());
                    options = options.highlight_with(bold_of());
                }
                let expected = page_of_engine(&engine, &request.query, &options);
                assert!(expected.0 > 0, "{what} finds nothing");
                for pod in &pods {
                    let found = typed(pod).await.search(request.clone()).await.unwrap();
                    assert_eq!(page_of(found.into_inner()), expected, "{what}");
                }
            }
        }
    }
}

/// The pages of a scored text with filters are the one long page, from any pod; a token is of its
/// text, so another text is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_text_with_filters_is_paged_with_tokens() {
    let (pods, _) = seeded(3).await;
    let request = |text: &str, count: u64, after: Vec<u8>| pb::SearchRequest {
        field_filters: vec![one_of("brand", &["x", "w"])],
        with_scores: true,
        with_page_token: true,
        after,
        limit: Some(pb::SearchLimit { offset: 0, count }),
        ..search(
            "goods",
            Some(pb::TextQuery {
                analyzer: builtin("english"),
                language: Some("en".to_owned()),
                ..words(text, &["description"])
            }),
        )
    };
    let whole = typed(&pods[0])
        .await
        .search(request("shoes", 100, Vec::new()))
        .await
        .unwrap()
        .into_inner()
        .documents;
    assert!(whole.len() > 6, "{}", whole.len());

    let (mut paged, mut token) = (Vec::new(), Vec::new());
    for turn in 0..=whole.len() {
        let mut client = typed(&pods[turn % pods.len()]).await;
        let page = client.search(request("shoes", 3, token.clone())).await;
        let page = page.unwrap().into_inner();
        if page.documents.is_empty() {
            break;
        }
        paged.extend(page.documents);
        token = page.page_token;
        if token.is_empty() {
            break;
        }
        let other = client.search(request("hats", 3, token.clone())).await;
        assert_eq!(other.unwrap_err().code(), BAD);
    }
    assert_eq!(paged, whole);
}

/// The pages of a scored text next to a pattern, which stands for other words on every partition,
/// have the documents, order and scores of one library engine, whichever pod answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pages_of_a_text_and_a_pattern_score_as_one_library_engine() {
    let (pods, engine) = seeded(3).await;
    for (query, fields) in [
        ("(sho* | red | lam*)", &["description"][..]),
        ("@title:(sea*)", &[]),
    ] {
        let options = SearchOptions::new()
            .with_scores()
            .limit(0, 100)
            .text(TextQuery {
                words: "shoes".to_owned(),
                fields: fields.iter().map(|f| (*f).to_owned()).collect(),
                ..Default::default()
            });
        let expected = page_of_engine(&engine, query, &options);
        assert!(expected.0 > 3, "{query}: {}", expected.0);
        for size in [1, 2, 5] {
            let (mut paged, mut token) = (Vec::new(), Vec::new());
            for turn in 0.. {
                let request = pb::SearchRequest {
                    query: query.to_owned(),
                    with_scores: true,
                    with_page_token: true,
                    after: token,
                    limit: Some(pb::SearchLimit {
                        offset: 0,
                        count: size,
                    }),
                    ..search("goods", Some(words("shoes", fields)))
                };
                let mut client = typed(&pods[turn % pods.len()]).await;
                let page = client.search(request).await.unwrap().into_inner();
                token = page.page_token.clone();
                let (total, documents) = page_of(page);
                assert_eq!(total, expected.0, "{query} by {size}");
                paged.extend(documents);
                if token.is_empty() {
                    break;
                }
                assert!(turn < 100, "{query} by {size} does not end");
            }
            assert_eq!(paged, expected.1, "{query} by {size}");
        }
    }
}

/// A token is of the terms its words were read as: the analyzer of another index may be written
/// another way, and one that was made anew with other terms ends the token.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_token_ends_when_the_analyzer_of_another_index_changes() {
    let (pods, _) = seeded(3).await;
    let mut client = typed(&pods[1]).await;
    let other = |filters: &[Step]| pb::CreateIndexRequest {
        name: "other".to_owned(),
        prefixes: vec!["o:".to_owned()],
        fields: vec![analyzed("a", "own")],
        analyzers: vec![named("own", analyzer(Cut::Standard(true), filters))],
        ..Default::default()
    };
    let page = |analyzer, after: Vec<u8>| pb::SearchRequest {
        with_page_token: true,
        after,
        limit: Some(pb::SearchLimit {
            offset: 0,
            count: 2,
        }),
        ..search(
            "goods",
            Some(pb::TextQuery {
                analyzer,
                ..words("shoes", &["category"])
            }),
        )
    };
    let own = || of_index("other", "own");
    create_index_request(&pods[0], other(&[Step::Lowercase])).await;
    let first = client.search(page(own(), Vec::new())).await.unwrap();
    let token = first.into_inner().page_token;
    assert!(!token.is_empty());
    let next = client.search(page(own(), token.clone())).await.unwrap();
    // The same definition, given in place.
    let same = inline(analyzer(Cut::Standard(true), &[Step::Lowercase]));
    let in_place = client.search(page(same, token.clone())).await.unwrap();
    assert_eq!(next.into_inner(), in_place.into_inner());

    let drop = pb::DropIndexRequest {
        name: "other".to_owned(),
        ..Default::default()
    };
    client.drop_index(drop).await.unwrap();
    let gone = client.search(page(own(), token.clone())).await;
    assert_eq!(gone.unwrap_err().code(), Code::NotFound);
    create_index_request(&pods[0], other(&[Step::Lowercase, Step::EnglishStem])).await;
    let changed = client.search(page(own(), token)).await;
    assert_eq!(changed.unwrap_err().code(), BAD);
}

/// The values of a filter are data, also those that read like what the pods add to a search.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn filter_values_that_read_like_the_words_between_pods_are_data() {
    let pods = cluster(3).await;
    let index = pb::CreateIndexRequest {
        name: "tags".to_owned(),
        prefixes: vec!["t:".to_owned()],
        fields: vec![tag("brand"), numeric_sortable("price")],
        ..Default::default()
    };
    create_index_request(&pods[0], index).await;
    for i in 0..9 {
        let brand = ["x", "__STATS", "__DEFINITION"][i % 3];
        hash_set(&pods[0], &format!("t:{i}"), &[("brand", brand)]).await;
    }
    let zeros = "\0".repeat(24);
    for (values, total) in [
        (&["__STATS", "x"][..], 6),
        (&["__STATS", "nothing"], 3),
        (&["__DEFINITION", "TEXTQUERY"], 3),
        (&["__STATS", &zeros], 3),
    ] {
        for pod in &pods {
            let request = pb::SearchRequest {
                field_filters: vec![one_of("brand", values)],
                ..search("tags", None)
            };
            let found = typed(pod).await.search(request).await;
            let found = found.unwrap_or_else(|error| panic!("{values:?}: {error}"));
            assert_eq!(found.into_inner().total, total, "{values:?}");
        }
    }
}

/// Every pod reads the definition of an index with a built-in analyzer of another language.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_spanish_version_is_searched_from_any_pod() {
    let (pods, _) = seeded(3).await;
    let index = pb::CreateIndexRequest {
        name: "textos".to_owned(),
        prefixes: vec!["t:".to_owned()],
        fields: vec![versions(
            "description",
            &[("en", "english"), ("es", "spanish")],
        )],
        ..Default::default()
    };
    create_index_request(&pods[0], index).await;
    for (key, field, text) in [
        ("t:1", "description.es", "¿Zapatos rojos?"),
        ("t:2", "description.en", "zapatos"),
    ] {
        hash_set(&pods[1], key, &[(field, text)]).await;
    }
    for pod in &pods {
        let mut client = typed(pod).await;
        let text = pb::TextQuery {
            language: Some("es".to_owned()),
            ..words("el zapato", &["description"])
        };
        let found = find(&mut client, search("textos", Some(text))).await;
        assert_eq!(found, ["t:1"]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_analyzer_of_another_index_works_from_any_pod() {
    let pods = cluster(3).await;
    let mut first = typed(&pods[0]).await;
    // `names` has the analyzer and not one hash; the hash of `goods` is on one partition.
    first
        .create_index(pb::CreateIndexRequest {
            name: "names".to_owned(),
            prefixes: vec!["n:".to_owned()],
            fields: vec![analyzed("a", "codes")],
            analyzers: vec![named("codes", analyzer(split("-"), &[Step::Lowercase]))],
            ..Default::default()
        })
        .await
        .unwrap();
    first
        .add_alias(pb::AliasRequest {
            alias: "other".to_owned(),
            index: "names".to_owned(),
        })
        .await
        .unwrap();
    first
        .create_index(pb::CreateIndexRequest {
            name: "goods".to_owned(),
            prefixes: vec!["g:".to_owned()],
            fields: vec![text("title")],
            ..Default::default()
        })
        .await
        .unwrap();
    hash_set(&pods[0], "g:1", &[("title", "red hat")]).await;
    for pod in &pods {
        let mut client = typed(pod).await;
        for index in ["names", "other"] {
            let asked = pb::TextQuery {
                analyzer: of_index(index, "codes"),
                ..words("RED-HAT", &["title"])
            };
            let found = find(&mut client, search("goods", Some(asked))).await;
            assert_eq!(found, ["g:1"]);
            let terms = client
                .analyze(pb::AnalyzeRequest {
                    analyzer: of_index(index, "codes"),
                    text: b"RED-HAT".to_vec(),
                })
                .await
                .unwrap()
                .into_inner()
                .terms;
            assert_eq!(terms.len(), 2);
        }
    }
}

// ---- the definition ----

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn get_index_shows_analyzers_and_languages() {
    let pods = cluster(3).await;
    let mut first = typed(&pods[0]).await;
    let analyzers = vec![
        named("plain", analyzer(Cut::Standard(true), &[])),
        named("whole", analyzer(Cut::Keyword(true), &[Step::Lowercase])),
        named("grams", analyzer(Cut::Ngram(sizes(2, 3)), &[])),
        named("starts", analyzer(Cut::EdgeNgram(sizes(1, 15)), &[])),
        named("split", analyzer(split("[ -_]+ é"), &[])),
        named(
            "mail",
            analyzer(
                capture(r"(\w+)@(\w+)", 2),
                &[Step::Lowercase, Step::EnglishStopwords, Step::EnglishStem],
            ),
        ),
    ];
    first
        .create_index(pb::CreateIndexRequest {
            name: "i".to_owned(),
            fields: vec![
                text("a"),
                analyzed("b", "mail"),
                analyzed("c", "standard"),
                pb::IndexField {
                    alias: "body".to_owned(),
                    weight: Some(2.0),
                    ..versions("d", &[("en", "english"), ("pt-br", "grams")])
                },
            ],
            analyzers: analyzers.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    // A field added later names an analyzer of the index too.
    first
        .alter_index(pb::AlterIndexRequest {
            name: "i".to_owned(),
            add_fields: vec![analyzed("e", "whole"), versions("f", &[("es", "plain")])],
        })
        .await
        .unwrap();
    for pod in &pods {
        let info = typed(pod)
            .await
            .get_index(pb::GetIndexRequest {
                name: "i".to_owned(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(info.analyzers, analyzers);
        let shown: Vec<_> = info
            .fields
            .iter()
            .map(|f| {
                assert!(f.languages.is_empty());
                (
                    f.name.as_str(),
                    f.alias.as_str(),
                    f.analyzer.as_deref(),
                    f.language.as_deref(),
                )
            })
            .collect();
        assert_eq!(
            shown,
            [
                ("a", "", None, None),
                ("b", "", Some("mail"), None),
                ("c", "", Some("standard"), None),
                ("d.en", "body.en", Some("english"), Some("en")),
                ("d.pt-br", "body.pt-br", Some("grams"), Some("pt-br")),
                ("e", "", Some("whole"), None),
                ("f.es", "", Some("plain"), Some("es")),
            ]
        );
        assert_eq!(info.fields[4].weight, Some(2.0));
    }
}

/// A language added to a field is searched on every partition, for records from before and after.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_language_is_added_to_a_field_on_every_partition() {
    let pods = cluster(3).await;
    let index = pb::CreateIndexRequest {
        name: "texts".to_owned(),
        prefixes: vec!["t:".to_owned()],
        fields: vec![versions("description", &[("en", "english")])],
        ..Default::default()
    };
    create_index_request(&pods[0], index).await;
    let write = async |keys: std::ops::Range<usize>| {
        let used: std::collections::HashSet<u32> = keys
            .clone()
            .map(|i| partition_of(&format!("t:{i}"), 3))
            .collect();
        assert_eq!(used.len(), 3, "every partition gets some of {keys:?}");
        for i in keys {
            // Every third has no text in French.
            let field = ["description.fr", "description.fr", "description.en"][i % 3];
            hash_set(&pods[i % 3], &format!("t:{i}"), &[(field, "chaussures")]).await;
        }
    };
    let add = |languages: &[(&str, &str)]| pb::AlterIndexRequest {
        name: "texts".to_owned(),
        add_fields: vec![versions("description", languages)],
    };

    write(0..18).await;
    let mut client = typed(&pods[1]).await;
    client
        .alter_index(add(&[("fr", "standard")]))
        .await
        .unwrap();
    write(18..36).await;

    // A code the field has is refused, also next to a new one, which is then not added.
    for languages in [
        &[("fr", "standard")][..],
        &[("en", "english")],
        &[("es", "standard"), ("fr", "standard")],
    ] {
        let error = client.alter_index(add(languages)).await.unwrap_err();
        assert_eq!(error.code(), BAD, "{error}");
        assert!(
            error.message().contains("already has the language"),
            "{error}"
        );
    }

    let mut expected: Vec<String> = (0..36)
        .filter(|i| i % 3 != 2)
        .map(|i| format!("t:{i}"))
        .collect();
    expected.sort();
    let asked = |language: &str| {
        let text = pb::TextQuery {
            language: Some(language.to_owned()),
            ..words("chaussures", &["description"])
        };
        search("texts", Some(text))
    };
    for pod in &pods {
        let mut client = typed(pod).await;
        assert_eq!(find(&mut client, asked("fr")).await, expected);
        let error = client.search(asked("es")).await.unwrap_err();
        assert_eq!(error.code(), BAD, "{error}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bad_definitions_and_searches_are_refused() {
    let (pods, _) = seeded(3).await;
    let mut client = typed(&pods[1]).await;
    let mut refused = Refused::default();
    let index = |analyzers: Vec<pb::NamedAnalyzer>, field: pb::IndexField| {
        // The index is taken: a definition is refused before the name is looked at.
        pb::CreateIndexRequest {
            name: "goods".to_owned(),
            fields: vec![field],
            analyzers,
            ..Default::default()
        }
    };
    let with = |definition: pb::AnalyzerDefinition| {
        index(vec![named("own", definition)], analyzed("a", "own"))
    };
    let whole = || analyzer(Cut::Keyword(true), &[]);
    let languages: Vec<String> = (0..65u8)
        .map(|i| {
            format!(
                "a{}{}",
                char::from(b'a' + i / 26),
                char::from(b'a' + i % 26)
            )
        })
        .collect();
    let many: Vec<(&str, &str)> = languages.iter().map(|l| (l.as_str(), "english")).collect();
    for (what, request) in [
        ("no tokenizer", with(pb::AnalyzerDefinition::default())),
        (
            "a tokenizer of no kind",
            with(pb::AnalyzerDefinition {
                tokenizer: Some(pb::AnalyzerTokenizer { kind: None }),
                filters: vec![],
            }),
        ),
        (
            "no definition",
            index(
                vec![pb::NamedAnalyzer {
                    name: "own".to_owned(),
                    definition: None,
                }],
                text("a"),
            ),
        ),
        (
            "a filter without a kind",
            with(analyzer(Cut::Keyword(true), &[Step::Unspecified])),
        ),
        (
            "an unknown filter",
            with(pb::AnalyzerDefinition {
                filters: vec![99],
                ..whole()
            }),
        ),
        (
            "17 filters",
            with(analyzer(Cut::Keyword(true), &[Step::Lowercase; 17])),
        ),
        (
            "65 analyzers",
            index(
                (0..65).map(|i| named(&format!("a{i}"), whole())).collect(),
                text("a"),
            ),
        ),
        ("grams of 0", with(analyzer(Cut::Ngram(sizes(0, 3)), &[]))),
        (
            "grams of 16",
            with(analyzer(Cut::EdgeNgram(sizes(1, 16)), &[])),
        ),
        ("a broken pattern", with(analyzer(split("("), &[]))),
        ("an empty match", with(analyzer(split("a*"), &[]))),
        ("no such group", with(analyzer(capture("(a)", 2), &[]))),
        (
            "a name twice",
            index(
                vec![named("own", whole()), named("own", whole())],
                text("a"),
            ),
        ),
        (
            "the name of a built-in",
            index(vec![named("english", whole())], text("a")),
        ),
        ("an unknown analyzer", index(vec![], analyzed("a", "none"))),
        ("an empty name", index(vec![], analyzed("a", ""))),
        (
            "an unknown analyzer whose name reads like another failure",
            index(vec![], analyzed("a", "no such index")),
        ),
        (
            "an analyzer and no_stem",
            index(
                vec![],
                pb::IndexField {
                    no_stem: true,
                    ..analyzed("a", "english")
                },
            ),
        ),
        (
            "an analyzer on a tag",
            index(
                vec![],
                pb::IndexField {
                    analyzer: Some("english".to_owned()),
                    ..tag("a")
                },
            ),
        ),
        (
            "languages on a number",
            index(
                vec![],
                pb::IndexField {
                    languages: versions("a", &[("en", "english")]).languages,
                    ..numeric_sortable("a")
                },
            ),
        ),
        ("65 languages", index(vec![], versions("a", &many))),
        (
            "a language in full",
            index(vec![], versions("a", &[("english", "english")])),
        ),
        (
            "what only shows a version",
            index(
                vec![],
                pb::IndexField {
                    language: Some("en".to_owned()),
                    ..analyzed("a.en", "english")
                },
            ),
        ),
    ] {
        refused.add(what, BAD, client.create_index(request).await);
    }
    // At the limits an index is made.
    client
        .create_index(pb::CreateIndexRequest {
            name: "full".to_owned(),
            prefixes: vec!["full:".to_owned()],
            fields: vec![versions("a", &many[..64])],
            analyzers: (0..64)
                .map(|i| {
                    let filters = [Step::Lowercase; 16];
                    named(&format!("a{i}"), analyzer(Cut::Keyword(true), &filters))
                })
                .collect(),
            ..Default::default()
        })
        .await
        .unwrap();

    let own = |analyzer| {
        search(
            "goods",
            Some(pb::TextQuery {
                analyzer,
                ..words("shoes", &["category"])
            }),
        )
    };
    let filter = |filter| pb::SearchRequest {
        field_filters: vec![filter],
        ..search("goods", None)
    };
    let language = |language: &str| pb::TextQuery {
        language: Some(language.to_owned()),
        ..words("shoes", &["description"])
    };
    for (what, code, request) in [
        (
            "a filter of no kind",
            BAD,
            filter(pb::FieldFilter { kind: None }),
        ),
        ("a filter on no field", BAD, filter(one_of("none", &["a"]))),
        ("a filter without values", BAD, filter(one_of("brand", &[]))),
        (
            "a tag filter on a number",
            BAD,
            filter(one_of("price", &["1"])),
        ),
        ("a range on a tag", BAD, filter(range("brand", None, None))),
        (
            "a range that is not a number",
            BAD,
            filter(range("price", Some(Edge::Inclusive(f64::NAN)), None)),
        ),
        (
            "a range the wrong way",
            BAD,
            filter(range(
                "price",
                Some(Edge::Inclusive(2.0)),
                Some(Edge::Inclusive(1.0)),
            )),
        ),
        (
            "a text in a tag",
            BAD,
            search("goods", Some(words("x", &["brand"]))),
        ),
        (
            "no such language",
            BAD,
            search("goods", Some(language("de"))),
        ),
        (
            "an empty language",
            BAD,
            search("goods", Some(language(""))),
        ),
        (
            "an analyzer of no kind",
            BAD,
            own(Some(pb::AnalyzerRef { kind: None })),
        ),
        ("an unknown built-in", BAD, own(builtin("klingon"))),
        (
            "an unknown one of an index",
            BAD,
            own(of_index("goods", "none")),
        ),
        (
            "one of no index",
            Code::NotFound,
            own(of_index("none", "codes")),
        ),
        ("a broken one", BAD, own(inline(analyzer(split("("), &[])))),
        (
            "one with 17 filters",
            BAD,
            own(inline(analyzer(Cut::Keyword(true), &[Step::Lowercase; 17]))),
        ),
        (
            "no index",
            Code::NotFound,
            search("none", Some(words("x", &[]))),
        ),
    ] {
        refused.add(what, code, client.search(request).await);
    }
    refused.check();
}

/// Texts that an error of the server has, as names in a request.
const LIKE_FAILURES: [&str; 5] = [
    "no such index",
    "already exists",
    "server task failed",
    "cursor not found",
    "is damaged",
];

/// An error repeats names of the request: what they read like does not change its status.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn names_that_read_like_another_failure_are_wrong_arguments() {
    let (pods, _) = seeded(3).await;
    let mut client = typed(&pods[1]).await;
    let mut refused = Refused::default();
    let alter = |index: &str, add_fields| pb::AlterIndexRequest {
        name: index.to_owned(),
        add_fields,
    };
    for name in LIKE_FAILURES {
        let twice = vec![text(name), text(name)];
        for (what, fields) in [
            ("an unknown analyzer", vec![analyzed("a", name)]),
            ("a field twice", twice),
            (
                "an unknown analyzer of a language",
                vec![versions("a", &[("en", name)])],
            ),
        ] {
            let what = format!("{what}: {name}");
            let result = client.alter_index(alter("goods", fields)).await;
            refused.add(&what, BAD, result);
        }
        // The index that is not there is still what is wrong.
        let result = client
            .alter_index(alter("none", vec![analyzed("a", name)]))
            .await;
        refused.add(name, Code::NotFound, result);

        let filter = |filter| pb::SearchRequest {
            field_filters: vec![filter],
            ..search("goods", None)
        };
        let language = pb::TextQuery {
            language: Some(name.to_owned()),
            ..words("shoes", &["description"])
        };
        let pattern = pb::TextQuery {
            analyzer: inline(analyzer(split(&format!("({name}")), &[])),
            ..words("shoes", &["category"])
        };
        let sorted = pb::SearchRequest {
            sort_by: Some(pb::SortField {
                field: name.to_owned(),
                ..Default::default()
            }),
            ..search("goods", None)
        };
        for (what, request) in [
            ("a language", search("goods", Some(language))),
            ("a pattern", search("goods", Some(pattern))),
            (
                "a field of the text",
                search("goods", Some(words("x", &[name]))),
            ),
            ("a tag filter", filter(one_of(name, &["x"]))),
            ("a range", filter(range(name, None, None))),
            (
                "a scorer",
                pb::SearchRequest {
                    scorer: name.to_owned(),
                    ..search("goods", None)
                },
            ),
            ("a sort", sorted),
        ] {
            let what = format!("{what}: {name}");
            refused.add(&what, BAD, client.search(request).await);
        }
        let result = client.search(search(&format!("{name}?"), None)).await;
        refused.add(name, Code::NotFound, result);

        // A hash that a new index cannot hold: its key is in the error.
        let key = format!("bad:{name}");
        hash_set(&pods[2], &key, &[("price", "x")]).await;
        let index = pb::CreateIndexRequest {
            name: "prices".to_owned(),
            prefixes: vec![key.clone()],
            fields: vec![pb::IndexField {
                name: "price".to_owned(),
                r#type: pb::IndexFieldType::Numeric.into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        refused.add(&key, BAD, client.create_index(index).await);
    }
    // The name of an index that is not there may read like the word for a kind of error.
    for name in ["none", "TRYAGAIN x", "TIMEOUT x", "REFUSED x"] {
        let of = of_index(name, "english");
        let text = pb::TextQuery {
            analyzer: of.clone(),
            ..words("shoes", &["category"])
        };
        let result = client.search(search("goods", Some(text))).await;
        let error = result.unwrap_err();
        assert_eq!(error.code(), Code::NotFound, "{error}");
        assert!(error.message().ends_with(name), "{error}");
        let error = analyze(&mut client, of, b"a").await.unwrap_err();
        assert_eq!(error.code(), Code::NotFound, "{error}");
        assert!(error.message().ends_with(name), "{error}");
    }
    refused.check();
}

/// The words of a text have at most 4 KiB.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_text_over_the_limit_is_refused() {
    let (pods, _) = seeded(3).await;
    let mut client = typed(&pods[2]).await;
    let of = |bytes: usize| search("goods", Some(words(&"a".repeat(bytes), &["category"])));
    client.search(of(4_096)).await.unwrap();
    let error = client.search(of(4_097)).await.unwrap_err();
    assert_eq!(error.code(), BAD, "{error}");
    assert!(error.message().contains("4096 (4 KiB)"), "{error}");
}

// ---- analyze ----

async fn analyze(
    client: &mut Client,
    analyzer: Option<pb::AnalyzerRef>,
    text: &[u8],
) -> Result<Vec<pb::AnalyzerTerm>, Status> {
    let request = pb::AnalyzeRequest {
        analyzer,
        text: text.to_vec(),
    };
    Ok(client.analyze(request).await?.into_inner().terms)
}

fn term(text: &str, position: u32, start: u64, end: u64) -> pb::AnalyzerTerm {
    pb::AnalyzerTerm {
        text: text.as_bytes().to_vec(),
        position,
        start,
        end,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn analyze_over_grpc() {
    let (pods, engine) = seeded(3).await;
    for pod in &pods {
        let mut client = typed(pod).await;
        let terms = analyze(&mut client, builtin("english"), b"The running shoes")
            .await
            .unwrap();
        assert_eq!(
            terms,
            [
                term("running", 0, 4, 11),
                term("+run", 0, 4, 11),
                term("shoes", 1, 12, 17),
                term("+shoe", 1, 12, 17),
            ]
        );
        let terms = analyze(&mut client, of_index("goods", "prefixes"), b"Red hat")
            .await
            .unwrap();
        assert_eq!(
            terms,
            [
                term("re", 0, 0, 3),
                term("red", 0, 0, 3),
                term("ha", 1, 4, 7),
                term("hat", 1, 4, 7),
            ]
        );
        let shape = analyzer(split("[,;]"), &[Step::Lowercase]);
        let terms = analyze(&mut client, inline(shape), b"A,b;;C")
            .await
            .unwrap();
        assert_eq!(
            terms,
            [term("a", 0, 0, 1), term("b", 1, 2, 3), term("c", 2, 5, 6)]
        );
        // A built-in one by the name of an index; no text; bytes that are no text.
        let terms = analyze(&mut client, of_index("goods", "keyword"), b"\xff a")
            .await
            .unwrap();
        assert_eq!(terms[0].text, b"\xff a");
        let none = analyze(&mut client, builtin("standard"), b"")
            .await
            .unwrap();
        assert!(none.is_empty());
    }

    let mut client = typed(&pods[2]).await;
    let mut refused = Refused::default();
    let ask = |analyzer, text: &[u8]| pb::AnalyzeRequest {
        analyzer,
        text: text.to_vec(),
    };
    let long = vec![b'a'; 65_537];
    for (what, code, request) in [
        ("no analyzer", BAD, ask(None, b"a")),
        (
            "no kind",
            BAD,
            ask(Some(pb::AnalyzerRef { kind: None }), b"a"),
        ),
        ("an unknown name", BAD, ask(builtin("klingon"), b"a")),
        (
            "an unknown name that reads like another failure",
            BAD,
            ask(builtin("no such index"), b"a"),
        ),
        (
            "no such index",
            Code::NotFound,
            ask(of_index("none", "codes"), b"a"),
        ),
        (
            "an unknown name of an index",
            BAD,
            ask(of_index("goods", "none"), b"a"),
        ),
        (
            "a definition without a tokenizer",
            BAD,
            ask(inline(pb::AnalyzerDefinition::default()), b"a"),
        ),
        (
            "grams of 16",
            BAD,
            ask(inline(analyzer(Cut::Ngram(sizes(1, 16)), &[])), b"a"),
        ),
        (
            "17 filters",
            BAD,
            ask(
                inline(analyzer(Cut::Standard(true), &[Step::EnglishStem; 17])),
                b"a",
            ),
        ),
        ("a long text", BAD, ask(builtin("keyword"), &long)),
    ] {
        refused.add(what, code, client.analyze(request).await);
    }
    refused.check();

    // The words are those of the library.
    let known = |error: Status| error.message().to_owned();
    let of_library =
        |analyzer, text: &[u8]| engine.analyze(analyzer, text).unwrap_err().to_string();
    assert_eq!(
        known(
            analyze(&mut client, builtin("klingon"), b"a")
                .await
                .unwrap_err()
        ),
        of_library(AnalyzerRef::Builtin("klingon".to_owned()), b"a")
    );
    assert_eq!(
        known(
            analyze(&mut client, builtin("keyword"), &long)
                .await
                .unwrap_err()
        ),
        of_library(AnalyzerRef::Builtin("keyword".to_owned()), &long)
    );
    assert_eq!(
        known(
            analyze(&mut client, of_index("goods", "none"), b"a")
                .await
                .unwrap_err()
        ),
        of_library(
            AnalyzerRef::Index {
                index: "goods".to_owned(),
                name: "none".to_owned()
            },
            b"a"
        )
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_no_client_would_take_is_refused() {
    let pods = cluster(1).await;
    // A client with the limits every client has unless it raises them.
    let channel = Channel::from_shared(format!("http://{}", pods[0].grpc))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = RationsClient::new(channel);
    let grams = |max| inline(analyzer(Cut::Ngram(sizes(1, max)), &[Step::Lowercase]));
    // The longest text: words that are cut into grams to their end, and spaces.
    let mut text = format!("{} ", "a".repeat(255)).repeat(200).into_bytes();
    text.resize(64 * 1024, b' ');
    let error = analyze(&mut client, grams(15), &text).await.unwrap_err();
    assert_eq!(error.code(), BAD, "{error}");
    assert!(
        error.message().contains("744000 terms") && error.message().contains("4 MiB"),
        "{error}"
    );
    // The longest text is answered as long as its terms fit, and they arrive.
    let terms = analyze(&mut client, grams(4), &text).await.unwrap();
    assert_eq!(terms.len(), 200 * (4 * 255 - 6));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn analyze_needs_the_other_partitions_only_for_the_analyzer_of_an_index() {
    // Partition 0, which knows the definitions, has no pod that answers.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc = listener.local_addr().unwrap();
    // Bound and not listening: it refuses, and no other test gets the port meanwhile.
    let gone = tokio::net::TcpSocket::new_v4().unwrap();
    gone.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let peers = vec![
        vec![gone.local_addr().unwrap().to_string()],
        vec![grpc.to_string()],
    ];
    let router = Router::new(RouterConfig::new(1, peers)).unwrap();
    let db = rations::db::Database::new(Config::default());
    let node = Node::new(db, "p1".to_owned()).with_router(std::sync::Arc::new(router));
    let node = std::sync::Arc::new(node);
    tokio::spawn(serve(node.clone(), listener, std::future::pending()));
    let mut client = typed(&Pod { node, grpc }).await;
    let terms = analyze(&mut client, builtin("standard"), b"red hat").await;
    assert_eq!(terms.unwrap().len(), 2);
    let error = analyze(&mut client, of_index("goods", "codes"), b"a").await;
    assert_eq!(error.unwrap_err().code(), Code::Unavailable);
    // A client tries both reads again on another pod.
    let asked = pb::TextQuery {
        analyzer: of_index("goods", "codes"),
        ..words("a", &[])
    };
    for text in [None, Some(asked)] {
        let error = client.search(search("goods", text)).await.unwrap_err();
        assert_eq!(error.code(), Code::Unavailable, "{error}");
    }
    drop(gone);
}

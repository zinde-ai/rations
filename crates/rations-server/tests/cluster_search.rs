//! Search and aggregation across partitions, over the typed calls of the `Rations` service: the
//! pod a client talks to merges the parts of every partition (totals, sorted pages, groups,
//! scores, fragments, suggestion dictionaries).

mod support;

use rations_server::partition_of;
use rations_server::pb::data_client::DataClient;
use rations_server::pb::rations_client::RationsClient;
use rations_server::pb::{
    self, admin_client::AdminClient, aggregate_step::Kind as Step, aggregate_value::Kind as Val,
    IndexFieldType as Type, IndexStorageOption as Storage,
};
use rations_server::reserved::HASHES;
use support::one_pod::{alter_on, create_on, drop_on};
use support::typed_seed::{
    create_index, create_index_request, hash_set, index_field, numeric, numeric_sortable, tag,
    text, IndexSpec,
};
use support::{cluster, cluster_recorded, cluster_with, typed, Pod};
use tonic::transport::Channel;
use tonic::Code;

const PARTITIONS: u32 = 3;

type Client = RationsClient<Channel>;

fn owner(key: &str) -> usize {
    partition_of(key, PARTITIONS) as usize
}

// ---- search helpers ----

/// A search of `index` for `query`, every option at its default.
fn request(index: &str, query: &str) -> pb::SearchRequest {
    pb::SearchRequest {
        index: index.to_owned(),
        query: query.to_owned(),
        ..Default::default()
    }
}

/// As [`request`], asking for the keys only.
fn keys_request(index: &str, query: &str) -> pb::SearchRequest {
    pb::SearchRequest {
        no_content: true,
        ..request(index, query)
    }
}

async fn search(client: &mut Client, request: pb::SearchRequest) -> pb::SearchResponse {
    client.search(request).await.unwrap().into_inner()
}

fn limit(offset: u64, count: u64) -> Option<pb::SearchLimit> {
    Some(pb::SearchLimit { offset, count })
}

fn sort(field: &str, order: pb::Order) -> Option<pb::SortField> {
    Some(pb::SortField {
        field: field.to_owned(),
        order: order as i32,
    })
}

/// A `RETURN` list: each field with the name it is shown under (empty for its own).
fn returns(fields: &[(&str, &str)]) -> Vec<pb::ReturnField> {
    fields
        .iter()
        .map(|(name, alias)| pb::ReturnField {
            name: (*name).to_owned(),
            alias: (*alias).to_owned(),
        })
        .collect()
}

/// The keys of a page, in the order of the page.
fn keys(response: &pb::SearchResponse) -> Vec<String> {
    response.documents.iter().map(|d| d.key.clone()).collect()
}

/// The keys of a page, sorted.
fn sorted_keys(response: &pb::SearchResponse) -> Vec<String> {
    let mut keys = keys(response);
    keys.sort();
    keys
}

/// A page as words: each document's key, then its fields' names and values.
fn flat(response: &pb::SearchResponse) -> Vec<String> {
    let mut out = Vec::new();
    for document in &response.documents {
        out.push(document.key.clone());
        for field in &document.fields {
            out.push(field.name.clone());
            out.push(String::from_utf8_lossy(&field.value).into_owned());
        }
    }
    out
}

/// The keys a search finds, sorted: `request` with the keys only.
async fn find(client: &mut Client, request: pb::SearchRequest) -> Vec<String> {
    let request = pb::SearchRequest {
        no_content: true,
        ..request
    };
    sorted_keys(&search(client, request).await)
}

/// A search that must be refused: its status.
async fn refused(client: &mut Client, request: pb::SearchRequest) -> tonic::Status {
    client.search(request).await.unwrap_err()
}

// ---- aggregation helpers ----

fn step(kind: Step) -> pb::AggregateStep {
    pb::AggregateStep { kind: Some(kind) }
}

fn load(names: &[&str]) -> pb::AggregateStep {
    step(Step::Load(pb::AggregateLoad {
        fields: returns(&names.iter().map(|n| (*n, "")).collect::<Vec<_>>()),
        all: false,
    }))
}

fn reducer(function: &str, args: &[&str], alias: &str) -> pb::AggregateReducer {
    pb::AggregateReducer {
        function: function.to_owned(),
        args: args.iter().map(|a| (*a).to_owned()).collect(),
        alias: alias.to_owned(),
    }
}

fn group_by(fields: &[&str], reducers: Vec<pb::AggregateReducer>) -> pb::AggregateStep {
    step(Step::GroupBy(pb::AggregateGroupBy {
        fields: fields.iter().map(|f| (*f).to_owned()).collect(),
        reducers,
    }))
}

fn sort_by(field: &str, order: pb::Order) -> pb::AggregateStep {
    step(Step::SortBy(pb::AggregateSort {
        keys: vec![pb::AggregateSortKey {
            field: field.to_owned(),
            order: order as i32,
        }],
        max: None,
    }))
}

fn aggregation(index: &str, query: &str, steps: Vec<pb::AggregateStep>) -> pb::AggregateRequest {
    pb::AggregateRequest {
        index: index.to_owned(),
        query: query.to_owned(),
        steps,
        ..Default::default()
    }
}

async fn aggregate(client: &mut Client, request: pb::AggregateRequest) -> pb::AggregateResponse {
    client.aggregate(request).await.unwrap().into_inner()
}

/// A row as `name=value` words: a list as `[a,b]`, null as `nil`.
fn shown(row: &pb::AggregateRow) -> Vec<String> {
    row.fields
        .iter()
        .map(|f| {
            let value = match f.value.as_ref().and_then(|v| v.kind.as_ref()) {
                Some(Val::Text(t)) => String::from_utf8_lossy(t).into_owned(),
                Some(Val::List(l)) => format!(
                    "[{}]",
                    l.items
                        .iter()
                        .map(|i| String::from_utf8_lossy(i).into_owned())
                        .collect::<Vec<_>>()
                        .join(",")
                ),
                _ => "nil".to_owned(),
            };
            format!("{}={value}", f.name)
        })
        .collect()
}

fn rows(response: &pb::AggregateResponse) -> Vec<Vec<String>> {
    response.rows.iter().map(shown).collect()
}

/// The value of the field `name` of a row, as text.
fn cell(row: &pb::AggregateRow, name: &str) -> String {
    let field = row.fields.iter().find(|f| f.name == name).unwrap();
    match field.value.as_ref().and_then(|v| v.kind.as_ref()) {
        Some(Val::Text(t)) => String::from_utf8_lossy(t).into_owned(),
        other => panic!("{name} is not text: {other:?}"),
    }
}

// ---- the data ----

/// 30 hashes `d:0 … d:29` spread over every partition: `price` is the number, `cat` one of
/// `c0 c1 c2`, and every fifth one has no `price`.
async fn seeded() -> Vec<Pod> {
    let pods = cluster(PARTITIONS).await;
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
        let title = format!("t{i:02}");
        let price = i.to_string();
        let mut pairs = vec![("cat", cat.as_str()), ("title", title.as_str())];
        if i % 5 != 0 {
            pairs.push(("price", price.as_str()));
        }
        hash_set(&pods[i % pods.len()], &format!("d:{i}"), &pairs).await;
    }
    for p in 0..PARTITIONS as usize {
        assert!(
            (0..30).any(|i| owner(&format!("d:{i}")) == p),
            "partition {p} holds no document"
        );
    }
    pods
}

/// Sets `key` with the fields `pairs`, through the pod at position `i` (wrapping).
async fn set_through(pods: &[Pod], i: usize, key: &str, pairs: &[(&str, &str)]) {
    hash_set(&pods[i % pods.len()], key, pairs).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn totals_and_sorted_pages_merge_every_partition_from_any_pod() {
    let pods = seeded().await;
    for pod in &pods {
        let mut c = typed(pod).await;
        // Every match counts, whichever partition holds it, and the page is global.
        let all = search(
            &mut c,
            pb::SearchRequest {
                limit: limit(0, 0),
                ..keys_request("ix", "*")
            },
        )
        .await;
        assert_eq!(all.total, 30);
        assert!(all.documents.is_empty());
        let c1 = search(
            &mut c,
            pb::SearchRequest {
                limit: limit(0, 100),
                ..keys_request("ix", "@cat:{c1}")
            },
        )
        .await;
        assert_eq!(c1.total, 10);
        let mut expected: Vec<String> = (0..30)
            .filter(|i| i % 3 == 1)
            .map(|i| format!("d:{i}"))
            .collect();
        expected.sort();
        assert_eq!(sorted_keys(&c1), expected);
        // Sorted, paged across partitions: prices 29, 28, … (those with a price), the
        // documents without one last.
        let page = search(
            &mut c,
            pb::SearchRequest {
                sort_by: sort("price", pb::Order::Desc),
                limit: limit(3, 4),
                return_fields: returns(&[("price", "")]),
                ..request("ix", "*")
            },
        )
        .await;
        assert_eq!(page.total, 30);
        assert_eq!(
            flat(&page),
            [
                "d:26", "price", "26", "d:24", "price", "24", "d:23", "price", "23", "d:22",
                "price", "22"
            ]
        );
        // A field answered under another name, from any pod; a field the document does not
        // have is left out.
        let aliased = search(
            &mut c,
            pb::SearchRequest {
                sort_by: sort("price", pb::Order::Desc),
                limit: limit(3, 2),
                return_fields: returns(&[("price", "cost"), ("d", "gone"), ("price", "again")]),
                ..request("ix", "*")
            },
        )
        .await;
        assert_eq!(aliased.total, 30);
        assert_eq!(
            flat(&aliased),
            ["d:26", "cost", "26", "again", "26", "d:24", "cost", "24", "again", "24"]
        );
        let ranged = search(
            &mut c,
            pb::SearchRequest {
                dialect: Some(2),
                sort_by: sort("price", pb::Order::Asc),
                ..keys_request("ix", "@price:[(10 13] | @cat:{c2} @price:[0 5]")
            },
        )
        .await;
        assert_eq!(ranged.total, 4);
        assert_eq!(keys(&ranged), ["d:2", "d:11", "d:12", "d:13"]);
        // Documents without the sort field come last, in key order.
        let tail = search(
            &mut c,
            pb::SearchRequest {
                sort_by: sort("price", pb::Order::Asc),
                limit: limit(24, 10),
                ..keys_request("ix", "*")
            },
        )
        .await;
        assert_eq!(tail.total, 30);
        assert_eq!(keys(&tail), ["d:0", "d:10", "d:15", "d:20", "d:25", "d:5"]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn errors_and_missing_indexes_read_as_specified_from_any_pod() {
    let pods = seeded().await;
    let mut c = typed(&pods[1]).await;
    let missing = refused(&mut c, request("nope", "*")).await;
    assert_eq!(missing.code(), Code::NotFound, "{missing:?}");
    assert!(missing.message().contains("nope"), "{missing:?}");
    let bad = refused(&mut c, request("ix", "~@cat:{c0}")).await;
    assert_eq!(bad.code(), Code::InvalidArgument, "{bad:?}");
}

/// Words of a `TEXT` field, matched as written (no stems): found by word and by prefix, in one
/// field or all, through every partition, whichever pod is asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn words_are_found_in_every_partition_from_any_pod() {
    let pods = cluster(PARTITIONS).await;
    create_index(
        &pods[0],
        &IndexSpec {
            name: "wx",
            prefixes: &["w:"],
            fields: vec![
                index_field("title", Type::Text, true),
                text("body"),
                tag("tag"),
            ],
        },
    )
    .await;
    let docs = [
        ("w:1", "The Quick Brown Fox", "jumps over the lazy dog", "x"),
        ("w:2", "quick-witted, brown-eyed", "a slow turtle", "y"),
        ("w:3", "A lazy dog", "quick as lightning", "x"),
        ("w:4", "Foxes", "nothing here", "y"),
        ("w:5", "Brownies", "the end", "x"),
        ("w:6", "Fox trot", "quickly", "y"),
    ];
    for (i, &(key, title, body, tag)) in docs.iter().enumerate() {
        set_through(
            &pods,
            i,
            key,
            &[("title", title), ("body", body), ("tag", tag)],
        )
        .await;
    }
    for pod in &pods {
        let mut c = typed(pod).await;
        let mut words = async |query: &str| -> Vec<String> {
            let request = pb::SearchRequest {
                dialect: Some(2),
                verbatim: true,
                ..request("wx", query)
            };
            find(&mut c, request).await
        };
        // A bare word is looked for in every text field, in any case.
        assert_eq!(words("QUICK").await, ["w:1", "w:2", "w:3"]);
        assert_eq!(words("lazy dog").await, ["w:1", "w:3"]);
        assert_eq!(words("fox | turtle").await, ["w:1", "w:2", "w:6"]);
        assert_eq!(words("quick -lazy").await, ["w:2"]);
        assert_eq!(words("(quick | slow) brown*").await, ["w:1", "w:2"]);
        // A field names where; a list of fields, and parentheses, name several words.
        assert_eq!(words("@title:quick").await, ["w:1", "w:2"]);
        assert_eq!(words("@body:quick").await, ["w:3"]);
        assert_eq!(words("@title|body:quick").await, ["w:1", "w:2", "w:3"]);
        assert_eq!(words("@title:(brown fox)").await, ["w:1"]);
        // A stopword is no node, in a field's scope as bare.
        assert_eq!(
            words("@title:(fox | dog) @body:the").await,
            ["w:1", "w:3", "w:6"]
        );
        assert_eq!(
            words("@title:(fox | dog) @body:(jumps | quickly)").await,
            ["w:1", "w:6"]
        );
        // A prefix, a stopword (no node) and a word nobody has.
        assert_eq!(words("fo*").await, ["w:1", "w:4", "w:6"]);
        assert_eq!(words("the quick").await, ["w:1", "w:2", "w:3"]);
        assert!(words("zebra").await.is_empty());
        // An update moves the words.
        assert_eq!(words("@tag:{x} quick").await, ["w:1", "w:3"]);
    }
    let mut c = typed(&pods[0]).await;
    hash_set(&pods[0], "w:2", &[("title", "slow turtle")]).await;
    let after = find(&mut c, request("wx", "@title:quick")).await;
    assert_eq!(after, ["w:1"]);
    let deleted = c
        .delete_keys(pb::KeysRequest {
            keys: vec!["w:1".to_owned()],
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(deleted.count, 1);
    let after = search(&mut c, keys_request("wx", "@title:quick")).await;
    assert_eq!(after.total, 0);
    assert!(after.documents.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aggregations_combine_the_groups_of_every_partition_from_any_pod() {
    let pods = seeded().await;
    // What the data says: documents d:i have cat c(i % 3) and, unless i % 5 == 0, price i.
    let priced = |k: usize| (0..30).filter(move |i| i % 3 == k && i % 5 != 0);
    let mut expected: Vec<Vec<String>> = Vec::new();
    for k in 0..3 {
        let sum: usize = priced(k).sum();
        let max = priced(k).max().unwrap();
        expected.push(vec![
            format!("cat=c{k}"),
            "n=10".to_owned(),
            format!("s={sum}"),
            format!("hi={max}"),
        ]);
    }
    for pod in &pods {
        let mut c = typed(pod).await;
        let grouped = aggregate(
            &mut c,
            aggregation(
                "ix",
                "*",
                vec![
                    group_by(
                        &["cat"],
                        vec![
                            reducer("COUNT", &[], "n"),
                            reducer("SUM", &["@price"], "s"),
                            reducer("MAX", &["@price"], "hi"),
                        ],
                    ),
                    sort_by("cat", pb::Order::Asc),
                ],
            ),
        )
        .await;
        assert_eq!(grouped.total, 3);
        assert_eq!(rows(&grouped), expected);
        // One group of everything, and a page of the groups.
        let all = aggregate(
            &mut c,
            aggregation(
                "ix",
                "*",
                vec![group_by(&[], vec![reducer("COUNT", &[], "n")])],
            ),
        )
        .await;
        assert_eq!(all.total, 1);
        assert_eq!(rows(&all), [["n=30"]]);
        let page = aggregate(
            &mut c,
            aggregation(
                "ix",
                "*",
                vec![
                    group_by(&["cat"], vec![reducer("COUNT", &[], "n")]),
                    sort_by("cat", pb::Order::Desc),
                    step(Step::Limit(pb::SearchLimit {
                        offset: 1,
                        count: 1,
                    })),
                ],
            ),
        )
        .await;
        assert_eq!(page.total, 3);
        assert_eq!(rows(&page), [["cat=c1", "n=10"]]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replies_between_pods_may_pass_four_mib() {
    // 900 hashes of 20 KiB: about 6 MiB on each partition, past tonic's default 4 MiB
    // message limit, which the pods' replies to each other do not have.
    let pods = cluster(PARTITIONS).await;
    create_index(
        &pods[0],
        &IndexSpec {
            name: "big",
            prefixes: &["b:"],
            fields: vec![tag("cat"), numeric("n")],
        },
    )
    .await;
    let blob = "x".repeat(20 * 1024);
    for i in 0..900 {
        let cat = if i % 2 == 0 { "even" } else { "odd" };
        let n = i.to_string();
        hash_set(
            &pods[0],
            &format!("b:{i}"),
            &[("cat", cat), ("n", &n), ("blob", &blob)],
        )
        .await;
    }
    for pod in &pods {
        let mut c = typed(pod).await;
        // Every document's fields come to this pod in one reply per partition.
        let page = search(
            &mut c,
            pb::SearchRequest {
                limit: limit(0, 1000),
                ..request("big", "*")
            },
        )
        .await;
        assert_eq!(page.total, 900);
        let blobs = page
            .documents
            .iter()
            .flat_map(|d| &d.fields)
            .filter(|f| f.name == "blob" && f.value == blob.as_bytes())
            .count();
        assert_eq!(blobs, 900);
        // A document stage fetches every matching document, whole, from each partition.
        let grouped = aggregate(
            &mut c,
            aggregation(
                "big",
                "*",
                vec![
                    load(&["blob"]),
                    step(Step::Apply(pb::AggregateApply {
                        expression: "strlen(@blob)".to_owned(),
                        alias: "len".to_owned(),
                    })),
                    group_by(
                        &["cat"],
                        vec![reducer("COUNT", &[], "c"), reducer("SUM", &["@len"], "s")],
                    ),
                    sort_by("cat", pb::Order::Asc),
                ],
            ),
        )
        .await;
        let total = 450 * 20 * 1024;
        assert_eq!(grouped.total, 2);
        assert_eq!(
            rows(&grouped),
            [
                vec![
                    "cat=even".to_owned(),
                    "c=450".to_owned(),
                    format!("s={total}")
                ],
                vec![
                    "cat=odd".to_owned(),
                    "c=450".to_owned(),
                    format!("s={total}")
                ],
            ]
        );
    }
}

/// An empty `TEXT` value is found when the field indexes empty values, also when the field is
/// matched by words; a value of stopwords is not empty and holds no word.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_text_value_is_found_with_index_empty_in_a_word_field() {
    let pods = cluster(PARTITIONS).await;
    create_index(
        &pods[0],
        &IndexSpec {
            name: "ex",
            prefixes: &["e:"],
            fields: vec![pb::IndexField {
                index_empty: true,
                ..text("t")
            }],
        },
    )
    .await;
    for (key, value) in [("e:1", ""), ("e:2", "the"), ("e:3", "Hello there")] {
        hash_set(&pods[0], key, &[("t", value)]).await;
    }
    let mut c = typed(&pods[0]).await;
    let empty = search(
        &mut c,
        pb::SearchRequest {
            dialect: Some(2),
            ..keys_request("ex", "@t:\"\"")
        },
    )
    .await;
    assert_eq!(
        (empty.total, keys(&empty)),
        (1, ["e:1"].map(String::from).to_vec())
    );
    let hello = search(&mut c, keys_request("ex", "@t:hello")).await;
    assert_eq!(
        (hello.total, keys(&hello)),
        (1, ["e:3"].map(String::from).to_vec())
    );
    // The stopwords of a value are not indexed, a prefix of one finds nothing.
    let stop = search(&mut c, keys_request("ex", "@t:the*")).await;
    assert_eq!(stop.total, 0);
    assert!(stop.documents.is_empty());
    let prefix = search(&mut c, keys_request("ex", "@t:HEL*")).await;
    assert_eq!(
        (prefix.total, keys(&prefix)),
        (1, ["e:3"].map(String::from).to_vec())
    );
}

/// Stemming: a word finds the words that share its English stem, unless the query is
/// verbatim or the field does not stem; through every partition, in search and aggregation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn words_find_their_stems_unless_verbatim_or_without_stems() {
    let pods = cluster(PARTITIONS).await;
    create_index_request(
        &pods[0],
        pb::CreateIndexRequest {
            language: "english".to_owned(),
            ..IndexSpec {
                name: "sx",
                prefixes: &["s:"],
                fields: vec![
                    text("t"),
                    pb::IndexField {
                        no_stem: true,
                        ..text("u")
                    },
                ],
            }
            .request()
        },
    )
    .await;
    let docs = [
        ("s:1", "she is running home", "running home"),
        ("s:2", "he runs daily", "runs daily"),
        ("s:3", "a run", "a run"),
        ("s:4", "walking", "walks"),
        ("s:5", "Walked", "walker"),
    ];
    for (i, &(key, t, u)) in docs.iter().enumerate() {
        set_through(&pods, i, key, &[("t", t), ("u", u)]).await;
    }
    for pod in &pods {
        let mut c = typed(pod).await;
        let mut words = async |query: &str, tweak: &dyn Fn(&mut pb::SearchRequest)| {
            let mut request = pb::SearchRequest {
                dialect: Some(2),
                ..request("sx", query)
            };
            tweak(&mut request);
            find(&mut c, request).await
        };
        let plain = |_: &mut pb::SearchRequest| {};
        // The stem is shared by `running` and `runs`; `run` (3 bytes) has none and is itself.
        assert_eq!(words("@t:running", &plain).await, ["s:1", "s:2"]);
        assert_eq!(words("@t:runs", &plain).await, ["s:1", "s:2"]);
        assert_eq!(words("@t:run", &plain).await, ["s:3"]);
        assert_eq!(words("@t:walks", &plain).await, ["s:4", "s:5"]);
        // Verbatim and the language english: the first looks as written, the second changes
        // nothing.
        assert_eq!(words("@t:running", &|r| r.verbatim = true).await, ["s:1"]);
        assert_eq!(
            words("@t:running", &|r| r.language = "english".to_owned()).await,
            ["s:1", "s:2"]
        );
        // A field without stems: only the word as written; a prefix is never stemmed.
        assert_eq!(words("@u:running", &plain).await, ["s:1"]);
        assert_eq!(words("@t:runn*", &plain).await, ["s:1"]);
        // A bare word looks in the field that stems and in the one that does not.
        assert_eq!(words("runs", &plain).await, ["s:1", "s:2"]);
        assert_eq!(words("-running daily", &plain).await, Vec::<String>::new());
    }
    // The aggregation takes the verbatim option too, and fetches the same documents.
    let mut c = typed(&pods[0]).await;
    let stemmed = count_matching(&mut c, "@t:running", false).await;
    let verbatim = count_matching(&mut c, "@t:running", true).await;
    assert_eq!((stemmed, verbatim), (2, 1));
    // A language Rations has no stemmer for is refused, in the search.
    let error = refused(
        &mut c,
        pb::SearchRequest {
            language: "german".to_owned(),
            ..request("sx", "running")
        },
    )
    .await;
    assert_eq!(error.code(), Code::InvalidArgument, "{error:?}");
    assert!(error.message().contains("german"), "{error:?}");
}

/// The number of documents an aggregation of `sx` counts for `query`.
async fn count_matching(client: &mut Client, query: &str, verbatim: bool) -> i64 {
    let response = aggregate(
        client,
        pb::AggregateRequest {
            verbatim,
            dialect: Some(2),
            ..aggregation(
                "sx",
                query,
                vec![group_by(&[], vec![reducer("COUNT", &[], "n")])],
            )
        },
    )
    .await;
    cell(&response.rows[0], "n").parse().unwrap()
}

#[tokio::test]
async fn phrases_slop_and_inorder_work_from_any_pod_and_a_phrase_needs_offsets() {
    let pods = cluster(PARTITIONS).await;
    create_index(
        &pods[0],
        &IndexSpec {
            name: "ph",
            prefixes: &["q:"],
            fields: vec![text("t")],
        },
    )
    .await;
    create_index_request(
        &pods[0],
        pb::CreateIndexRequest {
            storage_options: vec![Storage::NoOffsets as i32],
            ..IndexSpec {
                name: "nooff",
                prefixes: &["n:"],
                fields: vec![text("t")],
            }
            .request()
        },
    )
    .await;
    let docs = [
        ("1", "The quick brown fox"),
        ("2", "brown quick fox"),
        ("3", "quick, very very brown"),
        ("4", "quick and brown"),
        ("5", "quick brown quick brown fox"),
    ];
    for (i, &(key, words)) in docs.iter().enumerate() {
        for prefix in ["q:", "n:"] {
            set_through(&pods, i, &format!("{prefix}{key}"), &[("t", words)]).await;
        }
    }
    for pod in &pods {
        let mut c = typed(pod).await;
        let mut words = async |query: &str, tweak: &dyn Fn(&mut pb::SearchRequest)| {
            let mut request = pb::SearchRequest {
                dialect: Some(2),
                verbatim: true,
                ..request("ph", query)
            };
            tweak(&mut request);
            find(&mut c, request).await
        };
        let plain = |_: &mut pb::SearchRequest| {};
        assert_eq!(
            words("\"quick brown\"", &plain).await,
            ["q:1", "q:4", "q:5"]
        );
        assert_eq!(words("@t:\"Brown Fox\"", &plain).await, ["q:1", "q:5"]);
        assert_eq!(
            words("\"quick brown\" -\"brown fox\"", &plain).await,
            ["q:4"]
        );
        assert_eq!(
            words("quick brown", &|r| r.slop = Some(0)).await,
            ["q:1", "q:2", "q:4", "q:5"]
        );
        assert_eq!(
            words("quick brown", &|r| {
                r.slop = Some(0);
                r.in_order = true;
            })
            .await,
            ["q:1", "q:4", "q:5"]
        );
        assert_eq!(
            words("quick brown", &|r| r.in_order = true).await,
            ["q:1", "q:3", "q:4", "q:5"]
        );
        assert_eq!(words("quick brown", &|r| r.slop = Some(2)).await.len(), 5);
        // Another query with two terms cannot take a slop.
        let no_slop = refused(
            &mut c,
            pb::SearchRequest {
                slop: Some(1),
                ..request("ph", "quick | brown")
            },
        )
        .await;
        assert_eq!(no_slop.code(), Code::InvalidArgument, "{no_slop:?}");
        // The phrase `ph` finds is refused by the index that keeps no offsets.
        let no_offsets = refused(&mut c, request("nooff", "\"quick brown\"")).await;
        assert_eq!(no_offsets.code(), Code::InvalidArgument, "{no_offsets:?}");
    }
}

#[tokio::test]
async fn suffix_infix_and_fuzzy_terms_find_words_from_any_pod() {
    let pods = cluster(PARTITIONS).await;
    create_index(
        &pods[0],
        &IndexSpec {
            name: "fz",
            prefixes: &["z:"],
            fields: vec![pb::IndexField {
                with_suffix_trie: true,
                ..text("t")
            }],
        },
    )
    .await;
    let docs = [
        ("1", "Hello world"),
        ("2", "hallo there"),
        ("3", "yellow submarine"),
        ("4", "running dog"),
        ("5", "helium"),
    ];
    for (i, &(key, words)) in docs.iter().enumerate() {
        set_through(&pods, i, &format!("z:{key}"), &[("t", words)]).await;
    }
    for pod in &pods {
        let mut c = typed(pod).await;
        let mut words = async |query: &str| -> Vec<String> {
            let request = pb::SearchRequest {
                dialect: Some(2),
                ..request("fz", query)
            };
            find(&mut c, request).await
        };
        assert_eq!(words("%hello%").await, ["z:1", "z:2"]);
        assert_eq!(words("%%hellos%%").await, ["z:1", "z:2", "z:3"]);
        assert_eq!(words("@t:%%%helo%%%").await, ["z:1", "z:2", "z:3", "z:5"]);
        assert_eq!(words("*llo").await, ["z:1", "z:2"]);
        assert_eq!(words("@t:*ing").await, ["z:4"]);
        assert_eq!(words("*ell*").await, ["z:1", "z:3"]);
        assert_eq!(words("*ell* -hello").await, ["z:3"]);
        // A stem is no word: `+run` is not found by `*run` or `%%run%%`.
        assert_eq!(words("*run").await, Vec::<String>::new());
        assert_eq!(words("%run%").await, Vec::<String>::new());
    }
    let mut c = typed(&pods[0]).await;
    let info = c
        .get_index(pb::GetIndexRequest {
            name: "fz".to_owned(),
        })
        .await
        .unwrap()
        .into_inner();
    let field = info.fields.iter().find(|f| f.name == "t").unwrap();
    assert!(field.with_suffix_trie, "{info:?}");
}

/// The texts of an explanation and of every part under it.
fn explained(explanation: &pb::ScoreExplanation, out: &mut Vec<String>) {
    out.push(explanation.text.clone());
    for child in &explanation.children {
        explained(child, out);
    }
}

/// Scores: an index with `TEXT` fields scores by BM25STD from the statistics of every
/// partition, so any pod answers with the same scores and order, the ones the formula gives for
/// one index holding every document; the weight counts in them, and the other scorers are
/// refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scores_are_bm25_over_every_partition_from_any_pod() {
    use rations::schema::TagOptions;
    use rations::score::{score, DocTerms, ScoreNode, ScoreStats};

    let pods = cluster(PARTITIONS).await;
    create_index(
        &pods[0],
        &IndexSpec {
            name: "sc",
            prefixes: &["s:"],
            fields: vec![
                pb::IndexField {
                    weight: Some(2.0),
                    ..text("title")
                },
                text("body"),
            ],
        },
    )
    .await;
    let docs = [
        ("1", "fox", "fox"),
        ("2", "dog", "a quick fox jumps over the lazy dog"),
        // `fox` in both fields, with another word for the prefix in one of them.
        ("3", "fox fox", "fox forest hunt"),
        ("4", "cat", "foxes and dogs"),
        ("5", "bird", "nothing here"),
    ];
    for (i, &(key, title, body)) in docs.iter().enumerate() {
        set_through(
            &pods,
            i,
            &format!("s:{key}"),
            &[("title", title), ("body", body)],
        )
        .await;
    }
    // What the formula gives for one index holding all five documents (title weight 2).
    let options = TagOptions {
        words: true,
        stem: true,
        ..TagOptions::default()
    };
    let mut stats = ScoreStats::new();
    let mut found = Vec::new();
    for &(key, title, body) in &docs {
        let mut doc = DocTerms::new();
        doc.add_field(&options, title.as_bytes(), 2.0);
        doc.add_field(&options, body.as_bytes(), 1.0);
        stats.add_document(doc.length());
        if doc.freq(b"fox") > 0 {
            stats.add_term(b"fox", 1);
            found.push((key, doc));
        }
    }
    let mut want: Vec<(String, f64)> = found
        .iter()
        .map(|(key, doc)| {
            let scored = score(&ScoreNode::term("fox"), doc, &stats, 1.0).expect("matches");
            (format!("s:{key}"), scored.score)
        })
        .collect();
    want.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    assert_eq!(want.len(), 3);
    // A prefix over both fields is an OR of the words of a document that start with it, each
    // counted once, whichever words the partitions hold.
    let words_of = |title: &str, body: &str| {
        let words = title.split(' ').chain(body.split(' '));
        let found: std::collections::BTreeSet<String> = words
            .filter(|word| word.starts_with("fo"))
            .map(str::to_owned)
            .collect();
        found
    };
    let mut prefix_stats = ScoreStats::new();
    let mut prefixed = Vec::new();
    for &(key, title, body) in &docs {
        let mut doc = DocTerms::new();
        doc.add_field(&options, title.as_bytes(), 2.0);
        doc.add_field(&options, body.as_bytes(), 1.0);
        prefix_stats.add_document(doc.length());
        let words = words_of(title, body);
        for word in &words {
            prefix_stats.add_term(word.as_bytes(), 1);
        }
        if !words.is_empty() {
            prefixed.push((key, doc, words));
        }
    }
    let mut want_prefixed: Vec<(String, f64)> = prefixed
        .iter()
        .map(|(key, doc, words)| {
            let node = ScoreNode::any(words.iter().map(ScoreNode::term).collect());
            let scored = score(&node, doc, &prefix_stats, 1.0).expect("matches");
            (format!("s:{key}"), scored.score)
        })
        .collect();
    want_prefixed.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    assert_eq!(want_prefixed.len(), 4);

    for pod in &pods {
        let mut c = typed(pod).await;
        let reply = search(
            &mut c,
            pb::SearchRequest {
                with_scores: true,
                ..keys_request("sc", "fo*")
            },
        )
        .await;
        assert_eq!(reply.total, 4);
        assert_eq!(reply.documents.len(), 4);
        for (document, (want_key, want_score)) in reply.documents.iter().zip(&want_prefixed) {
            let got = document.score.expect("a score");
            assert_eq!(
                &document.key, want_key,
                "{reply:?} against {want_prefixed:?}"
            );
            assert!(
                (got - want_score).abs() < 1e-12,
                "{reply:?} against {want_prefixed:?}"
            );
        }
        let scored = pb::SearchRequest {
            verbatim: true,
            ..keys_request("sc", "fox")
        };
        let reply = search(
            &mut c,
            pb::SearchRequest {
                with_scores: true,
                ..scored.clone()
            },
        )
        .await;
        assert_eq!(reply.total, 3);
        assert_eq!(reply.documents.len(), 3);
        for (document, (want_key, want_score)) in reply.documents.iter().zip(&want) {
            let got = document.score.expect("a score");
            assert_eq!(&document.key, want_key, "{reply:?} against {want:?}");
            assert!(
                (got - want_score).abs() < 1e-12,
                "{reply:?} against {want:?}"
            );
        }
        // The page is of the ranking, with the total unchanged.
        let page = search(
            &mut c,
            pb::SearchRequest {
                limit: limit(1, 1),
                ..scored.clone()
            },
        )
        .await;
        assert_eq!(page.total, 3);
        assert_eq!(keys(&page), [want[1].0.clone()]);
        // The account of a score comes with the score.
        let account = search(
            &mut c,
            pb::SearchRequest {
                with_scores: true,
                explain_score: true,
                limit: limit(0, 1),
                ..scored.clone()
            },
        )
        .await;
        let mut texts = Vec::new();
        explained(
            account.documents[0]
                .explanation
                .as_ref()
                .expect("an account"),
            &mut texts,
        );
        assert!(
            texts
                .iter()
                .any(|s| s.starts_with("Final BM25 : words BM25 ")),
            "{texts:?}"
        );
        assert!(texts.iter().any(|s| s.starts_with("fox: (")), "{texts:?}");
        // A sort keeps its order and the scores still show.
        let sorted = search(
            &mut c,
            pb::SearchRequest {
                with_scores: true,
                sort_by: sort("title", pb::Order::Asc),
                ..scored.clone()
            },
        )
        .await;
        assert_eq!(sorted.total, 3);
        assert_eq!(keys(&sorted), ["s:2", "s:1", "s:3"]);
        assert!(sorted.documents.iter().all(|d| d.score.is_some()));
        // The other scorers are refused by name; BM25STD is the default one.
        for scorer in ["TFIDF", "BM25", "DISMAX"] {
            let error = refused(
                &mut c,
                pb::SearchRequest {
                    scorer: scorer.to_owned(),
                    ..request("sc", "fox")
                },
            )
            .await;
            assert_eq!(error.code(), Code::InvalidArgument, "{error:?}");
            assert!(error.message().contains(scorer), "{error:?}");
        }
        let named = search(
            &mut c,
            pb::SearchRequest {
                scorer: "BM25STD".to_owned(),
                ..scored.clone()
            },
        )
        .await;
        assert_eq!(named.total, 3);
        // The aggregation's rows come in the order of the search and carry the scores the
        // search gives.
        let with_scores = |steps| pb::AggregateRequest {
            verbatim: true,
            add_scores: true,
            ..aggregation("sc", "fox", steps)
        };
        let plain = aggregate(&mut c, with_scores(vec![load(&["__key"])])).await;
        // The unsorted rows count the documents read until the first.
        assert_eq!(plain.total, 1, "{plain:?}");
        assert_eq!(plain.rows.len(), 3);
        for (row, (want_key, want_score)) in plain.rows.iter().zip(&want) {
            assert_eq!(row.fields[0].name, "__score", "{row:?}");
            assert_eq!(row.fields[1].name, "__key", "{row:?}");
            assert_eq!(&cell(row, "__key"), want_key, "{row:?}");
            let got: f64 = cell(row, "__score").parse().unwrap();
            // An aggregated number is printed with 12 digits.
            assert!((got - want_score).abs() < 1e-9, "{row:?} against {want:?}");
        }
        // The score is a property like any other: sorted, applied, grouped.
        let ascending_rows = aggregate(
            &mut c,
            with_scores(vec![load(&["__key"]), sort_by("__score", pb::Order::Asc)]),
        )
        .await;
        let ascending_keys: Vec<String> = ascending_rows
            .rows
            .iter()
            .map(|row| cell(row, "__key"))
            .collect();
        let mut ascending: Vec<String> = want.iter().map(|(key, _)| key.clone()).collect();
        ascending.reverse();
        assert_eq!(ascending_keys, ascending);
        let applied = aggregate(
            &mut c,
            with_scores(vec![
                step(Step::Apply(pb::AggregateApply {
                    expression: "@__score*0".to_owned(),
                    alias: "zero".to_owned(),
                })),
                group_by(&["zero"], vec![reducer("COUNT", &[], "n")]),
            ]),
        )
        .await;
        assert_eq!(applied.total, 1, "{applied:?}");
        assert_eq!(rows(&applied), [["zero=0", "n=3"]], "{applied:?}");
    }
    // The index shows the weight.
    let mut c = typed(&pods[0]).await;
    let info = c
        .get_index(pb::GetIndexRequest {
            name: "sc".to_owned(),
        })
        .await
        .unwrap()
        .into_inner();
    let title = info.fields.iter().find(|f| f.name == "title").unwrap();
    assert_eq!(title.weight, Some(2.0), "{info:?}");
}

/// A pattern on one field of two: a word that a partition holds only in the other field counts
/// in the statistics as it does in one library engine that holds every document, so the scores
/// are the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pattern_on_one_field_scores_like_the_library_from_any_pod() {
    use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};

    let library = Rations::new(rations::db::Config::default());
    let definition = IndexDefinition::new("pt")
        .prefix("p:")
        .field(IndexField::text("title"))
        .field(IndexField::text("body"));
    library.create_index(&definition).unwrap();
    let pods = cluster(PARTITIONS).await;
    create_index(
        &pods[0],
        &IndexSpec {
            name: "pt",
            prefixes: &["p:"],
            fields: vec![text("title"), text("body")],
        },
    )
    .await;
    // `fox` is a title in the partition 0 alone, and a body in all of them.
    for i in 0..12 {
        let key = format!("p:{i}");
        let title = if owner(&key) == 0 { "fox" } else { "dog" };
        let pairs = [("title", title), ("body", "fox hunt")];
        set_through(&pods, i, &key, &pairs).await;
        let pairs = pairs.map(|(name, value)| (name, value.as_bytes()));
        library.hash_set(&key, &pairs).unwrap();
    }
    for p in 0..PARTITIONS as usize {
        assert!((0..12).any(|i| owner(&format!("p:{i}")) == p), "{p}");
    }
    let options = SearchOptions::new().with_scores().limit(0, 50);
    for query in ["fo*", "@title:fox", "@title:fo*"] {
        let page = library.search("pt", query, &options).unwrap();
        assert!(!page.documents.is_empty(), "{query}");
        for pod in &pods {
            let reply = search(
                &mut typed(pod).await,
                pb::SearchRequest {
                    with_scores: true,
                    limit: limit(0, 50),
                    ..keys_request("pt", query)
                },
            )
            .await;
            assert_eq!(reply.documents.len(), page.documents.len(), "{query}");
            for (got, want) in reply.documents.iter().zip(&page.documents) {
                assert_eq!(got.key, want.key, "{query}");
                let (score, wanted) = (got.score.unwrap(), want.score.unwrap());
                assert!((score - wanted).abs() < 1e-9, "{query}: {score} {wanted}");
            }
        }
    }
}

/// Should words raise the same records by the same score whichever partition holds them, though the
/// partitions hold the words unevenly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn should_words_rank_the_same_over_partitions() {
    use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};

    let library = Rations::new(rations::db::Config::default());
    let definition = IndexDefinition::new("sh")
        .prefix("p:")
        .field(IndexField::text("title"))
        .field(IndexField::tag("cat"));
    library.create_index(&definition).unwrap();
    let pods = cluster(PARTITIONS).await;
    create_index(
        &pods[0],
        &IndexSpec {
            name: "sh",
            prefixes: &["p:"],
            fields: vec![text("title"), tag("cat")],
        },
    )
    .await;
    for i in 0..18 {
        let key = format!("p:{i}");
        let title = match (owner(&key), i % 3) {
            (_, 0) => "blue hat",
            (0, _) => "red shoes",
            (_, 1) => "shoes red leather",
            _ => "shoes",
        };
        let pairs = [("title", title), ("cat", ["x", "y"][i % 2])];
        set_through(&pods, i, &key, &pairs).await;
        let pairs = pairs.map(|(name, value)| (name, value.as_bytes()));
        library.hash_set(&key, &pairs).unwrap();
    }
    let options = SearchOptions::new().with_scores().limit(0, 50);
    for query in [
        "shoes ~red",
        "~red",
        "shoes ~red ~leather",
        "shoes ~\"red shoes\"",
        "shoes ~lea*",
        "~(red @cat:{x})",
    ] {
        let page = library.search("sh", query, &options).unwrap();
        let wanted: Vec<(&str, f64)> = page
            .documents
            .iter()
            .map(|d| (&*d.key, d.score.unwrap()))
            .collect();
        for pod in &pods {
            let request = pb::SearchRequest {
                with_scores: true,
                limit: limit(0, 50),
                ..keys_request("sh", query)
            };
            let reply = search(&mut typed(pod).await, request).await;
            let got: Vec<(&str, f64)> = reply
                .documents
                .iter()
                .map(|d| (d.key.as_str(), d.score.unwrap()))
                .collect();
            assert_eq!(got, wanted, "{query}");
        }
    }
}

/// A summary weighs the words a pattern finds in the text it shows, also those that another field
/// it looks in does not hold: the library picks the fragment that every pod picks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_summary_for_a_pattern_on_two_fields_is_the_same_from_the_library_and_any_pod() {
    use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions, Summarize};

    let library = Rations::new(rations::db::Config::default());
    let definition = IndexDefinition::new("ps")
        .prefix("p:")
        .field(IndexField::text("title"))
        .field(IndexField::text("body"));
    library.create_index(&definition).unwrap();
    let pods = cluster(PARTITIONS).await;
    create_index(
        &pods[0],
        &IndexSpec {
            name: "ps",
            prefixes: &["p:"],
            fields: vec![text("title"), text("body")],
        },
    )
    .await;
    // `fox` is in every body, `forest` in one: the fragment with `forest` weighs more.
    let filler: Vec<String> = (0..60).map(|i| format!("w{i}")).collect();
    let long = format!("one fox two {} three forest end", filler.join(" "));
    for i in 0..20 {
        let key = format!("p:{i}");
        let (title, body) = if i == 0 {
            ("foo", long.as_str())
        } else {
            ("dog", "fox")
        };
        let pairs = [("title", title), ("body", body)];
        set_through(&pods, i, &key, &pairs).await;
        let pairs = pairs.map(|(name, value)| (name, value.as_bytes()));
        library.hash_set(&key, &pairs).unwrap();
    }
    let options = SearchOptions::new()
        .return_fields(&["body"])
        .summarize_with(Summarize {
            frags: Some(1),
            len: Some(4),
            ..Default::default()
        });
    let page = library
        .search("ps", "@title:fo* @body:fo*", &options)
        .unwrap();
    assert_eq!(page.documents.len(), 1, "{page:?}");
    let (_, value) = &page.documents[0].fields[0];
    let shown = String::from_utf8_lossy(value).into_owned();
    assert!(shown.contains("forest"), "{shown}");
    for pod in &pods {
        let reply = search(
            &mut typed(pod).await,
            pb::SearchRequest {
                summarize: Some(pb::Summarize {
                    frags: Some(1),
                    len: Some(4),
                    ..Default::default()
                }),
                return_fields: returns(&[("body", "")]),
                ..request("ps", "@title:fo* @body:fo*")
            },
        )
        .await;
        assert_eq!(flat(&reply), ["p:0", "body", shown.as_str()]);
    }
}

/// Fields with analyzers answer the same from any pod of a partitioned cluster as one library
/// engine that holds every document: keys, order, scores and highlights; and the errors.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fields_with_analyzers_answer_like_the_library_from_any_pod() {
    use rations::analyzer::{AnalyzerDef, Filter, Tokenizer};
    use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};

    let custom = |tokenizer| AnalyzerDef {
        tokenizer,
        filters: vec![Filter::Lowercase],
    };
    let codes = Tokenizer::RegexSplit {
        pattern: "[-_/]+".to_owned(),
    };
    let definition = IndexDefinition::new("an")
        .prefix("d:")
        .analyzer("prefixes", custom(Tokenizer::EdgeNgram { min: 2, max: 10 }))
        .analyzer("codes", custom(codes))
        .field(IndexField::text("name").analyzer("prefixes"))
        .field(IndexField::text("code").analyzer("codes"))
        .field(IndexField::text("sku").analyzer("keyword"))
        .field(IndexField::text("body"));
    let library = Rations::new(rations::db::Config::default());
    library.create_index(&definition).unwrap();
    let pods = cluster(PARTITIONS).await;
    let stored = library.definition("an").unwrap();
    for pod in &pods {
        // The network API names no analyzer yet: each pod gets the index as its commands store it.
        let database = pod.node.database();
        rations::registry::create(database, &stored, HASHES, &|_| false).unwrap();
    }
    let names = [
        "Search engine",
        "sea view",
        "Researching",
        "second hand search",
    ];
    let mut owners = std::collections::BTreeSet::new();
    for i in 0..24 {
        let key = format!("d:{i}");
        owners.insert(owner(&key));
        let fields = [
            ("name", names[i % 4].to_owned()),
            ("code", format!("AB-{}_x", i % 5)),
            ("sku", format!("Lot {}", i % 3)),
            ("body", format!("running {}", "sea ".repeat(i % 6))),
        ];
        let pairs: Vec<(&str, &str)> = fields.iter().map(|(n, v)| (*n, v.as_str())).collect();
        set_through(&pods, i, &key, &pairs).await;
        let pairs: Vec<(&str, &[u8])> = fields.iter().map(|(n, v)| (*n, v.as_bytes())).collect();
        library.hash_set(&key, &pairs).unwrap();
    }
    assert_eq!(
        owners.len(),
        PARTITIONS as usize,
        "every partition holds some"
    );

    let options = SearchOptions::new().with_scores().highlight().limit(0, 50);
    for pod in &pods {
        let mut c = typed(pod).await;
        for (query, some) in [
            ("sea", true),
            ("searching", false),
            ("@name:se", true),
            ("@code:3", true),
            ("@code:\"ab-3\"", true),
            (r"@sku:Lot\ 2", true),
            ("@sku:{Lot 1}", true),
            ("@sku:{lot 1}", false),
            ("runs", true),
            ("@name:sea*", true),
            ("@name:sea -@code:3", true),
            ("s", false),
        ] {
            let page = library.search("an", query, &options).unwrap();
            assert_eq!(page.total > 0, some, "{query}");
            let reply = search(
                &mut c,
                pb::SearchRequest {
                    with_scores: true,
                    highlight: Some(pb::Highlight::default()),
                    limit: limit(0, 50),
                    ..request("an", query)
                },
            )
            .await;
            assert_eq!(reply.total, page.total, "{query}");
            assert_eq!(reply.documents.len(), page.documents.len(), "{query}");
            for (got, want) in reply.documents.iter().zip(&page.documents) {
                assert_eq!(got.key, want.key, "{query}");
                let (score, wanted) = (got.score.unwrap(), want.score.unwrap());
                assert!((score - wanted).abs() < 1e-9, "{query}: {score} {wanted}");
                let mut shown: Vec<(Vec<u8>, Vec<u8>)> = got
                    .fields
                    .iter()
                    .map(|f| (f.name.clone().into_bytes(), f.value.clone()))
                    .collect();
                let mut fields = want.fields.clone();
                shown.sort();
                fields.sort();
                assert_eq!(shown, fields, "{query}");
            }
        }
        let error = refused(&mut c, request("an", "@name:\"sea view\"")).await;
        assert_eq!(error.code(), Code::InvalidArgument, "{error:?}");
        assert!(
            error.message().contains("a phrase on the field `name`"),
            "{error:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_fields_summaries_and_highlights_work_from_any_pod() {
    let pods = cluster(PARTITIONS).await;
    create_index(
        &pods[0],
        &IndexSpec {
            name: "hl",
            prefixes: &["h:"],
            fields: vec![text("title"), text("body")],
        },
    )
    .await;
    // Six documents hold `common`; one also holds `rare`, far from it.
    let mut docs: Vec<(String, String, String)> = (1..=6)
        .map(|i| (format!("h:{i}"), "common".to_owned(), "common".to_owned()))
        .collect();
    docs.push((
        "h:x".to_owned(),
        "fox".to_owned(),
        "common w1 w2 w3 w4 w5 w6 w7 w8 w9 w10 w11 rare".to_owned(),
    ));
    docs.push(("h:y".to_owned(), "dog".to_owned(), "fox".to_owned()));
    for (i, (key, title, body)) in docs.iter().enumerate() {
        set_through(&pods, i, key, &[("title", title), ("body", body)]).await;
    }
    let exact = pb::IndexField {
        no_stem: true,
        ..text("exact")
    };
    create_index(
        &pods[0],
        &IndexSpec {
            name: "marks",
            prefixes: &["m:"],
            fields: vec![text("title"), exact],
        },
    )
    .await;
    for (i, (title, exact)) in [("a runs", "runs"), ("b running", "runs running")]
        .iter()
        .enumerate()
    {
        let key = format!("m:{}", i + 1);
        set_through(&pods, i, &key, &[("title", title), ("exact", exact)]).await;
    }
    for pod in &pods {
        let mut c = typed(pod).await;
        // The fields a word is looked for in, whichever partition holds the document.
        let in_title = search(
            &mut c,
            pb::SearchRequest {
                in_fields: vec!["title".to_owned()],
                ..keys_request("hl", "fox")
            },
        )
        .await;
        assert_eq!(
            (in_title.total, keys(&in_title)),
            (1, vec!["h:x".to_owned()])
        );
        let in_body = search(
            &mut c,
            pb::SearchRequest {
                in_fields: vec!["body".to_owned()],
                ..keys_request("hl", "fox")
            },
        )
        .await;
        assert_eq!((in_body.total, keys(&in_body)), (1, vec!["h:y".to_owned()]));
        let none = search(
            &mut c,
            pb::SearchRequest {
                in_fields: vec!["body".to_owned()],
                ..keys_request("hl", "@title:fox")
            },
        )
        .await;
        assert_eq!(none.total, 0);
        assert!(none.documents.is_empty());
        // Highlighting wraps the words, in the fields it names.
        let marked = search(
            &mut c,
            pb::SearchRequest {
                verbatim: true,
                highlight: Some(pb::Highlight {
                    fields: vec!["title".to_owned()],
                    open: "[".to_owned(),
                    close: "]".to_owned(),
                }),
                sort_by: sort("title", pb::Order::Unspecified),
                ..request("hl", "fox")
            },
        )
        .await;
        assert_eq!(marked.total, 2);
        assert_eq!(
            flat(&marked),
            [
                "h:y",
                "title",
                "dog",
                "body",
                "fox",
                "h:x",
                "title",
                "[fox]",
                "body",
                "common w1 w2 w3 w4 w5 w6 w7 w8 w9 w10 w11 rare"
            ]
        );
        // A field marks only what is looked for in it, also where another one holds the word.
        let own = search(
            &mut c,
            pb::SearchRequest {
                highlight: Some(pb::Highlight::default()),
                return_fields: returns(&[("title", ""), ("exact", "")]),
                sort_by: sort("title", pb::Order::Unspecified),
                ..request("marks", "running")
            },
        )
        .await;
        assert_eq!(
            flat(&own),
            [
                "m:1",
                "title",
                "a <b>runs</b>",
                "exact",
                "runs",
                "m:2",
                "title",
                "b <b>running</b>",
                "exact",
                "runs <b>running</b>"
            ]
        );
        // A fragment that holds a rare word beats one that holds a common one, by the idf of
        // every partition together (one partition alone would score them alike).
        let summary = search(
            &mut c,
            pb::SearchRequest {
                verbatim: true,
                summarize: Some(pb::Summarize {
                    frags: Some(1),
                    len: Some(2),
                    ..Default::default()
                }),
                return_fields: returns(&[("body", "")]),
                ..request("hl", "common|rare")
            },
        )
        .await;
        let x = summary
            .documents
            .iter()
            .find(|d| d.key == "h:x")
            .expect("h:x is found");
        assert_eq!(
            flat(&pb::SearchResponse {
                total: 1,
                documents: vec![x.clone()],
                ..Default::default()
            }),
            ["h:x", "body", "w11 rare... "],
            "{summary:?}"
        );
        // Both fragments, in the order they stand, with the separator asked for.
        let both = search(
            &mut c,
            pb::SearchRequest {
                verbatim: true,
                summarize: Some(pb::Summarize {
                    frags: Some(2),
                    len: Some(2),
                    separator: Some("|".to_owned()),
                    ..Default::default()
                }),
                return_fields: returns(&[("body", "")]),
                in_keys: vec!["h:x".to_owned()],
                ..request("hl", "common|rare")
            },
        )
        .await;
        assert_eq!(both.total, 1);
        assert_eq!(flat(&both), ["h:x", "body", "common w1 w2|w11 rare|"]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn suggestion_dictionaries_answer_from_any_pod() {
    let pods = cluster(PARTITIONS).await;
    // Dictionaries with different names live on different partitions; each pod adds to one.
    let names: Vec<String> = (0..12).map(|i| format!("sug{i}")).collect();
    for p in 0..PARTITIONS as usize {
        assert!(
            names.iter().any(|n| owner(n) == p),
            "partition {p} holds no dictionary"
        );
    }
    for (i, name) in names.iter().enumerate() {
        let mut c = typed(&pods[i % pods.len()]).await;
        let size = c
            .suggest_add(pb::SuggestAddRequest {
                dict: name.clone(),
                text: "hello".to_owned(),
                score: 1.0,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .size;
        assert_eq!(size, 1);
        let size = c
            .suggest_add(pb::SuggestAddRequest {
                dict: name.clone(),
                text: "help".to_owned(),
                score: 3.0,
                payload: Some(b"pay".to_vec()),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .size;
        assert_eq!(size, 2);
    }
    for pod in &pods {
        let mut c = typed(pod).await;
        for name in &names {
            let len = c
                .suggest_len(pb::SuggestLenRequest { dict: name.clone() })
                .await
                .unwrap()
                .into_inner()
                .len;
            assert_eq!(len, 2, "{name}");
            let found = c
                .suggest_get(pb::SuggestGetRequest {
                    dict: name.clone(),
                    prefix: "HEL".to_owned(),
                    with_payloads: true,
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_inner();
            // help (3 / sqrt 2) before hello (1 / sqrt 3); the payload only help has.
            let got: Vec<(&str, Option<&[u8]>)> = found
                .suggestions
                .iter()
                .map(|s| (s.text.as_str(), s.payload.as_deref()))
                .collect();
            assert_eq!(
                got,
                [("help", Some(&b"pay"[..])), ("hello", None)],
                "{name}"
            );
        }
    }
    // A delete on one pod is seen by the others, and the size follows.
    let mut c = typed(&pods[1]).await;
    let gone = c
        .suggest_delete(pb::SuggestDeleteRequest {
            dict: names[0].clone(),
            text: "help".to_owned(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(gone.deleted);
    let mut c = typed(&pods[2]).await;
    let len = c
        .suggest_len(pb::SuggestLenRequest {
            dict: names[0].clone(),
        })
        .await
        .unwrap()
        .into_inner()
        .len;
    assert_eq!(len, 1);
}

/// The page of `request` after the token `after` (the first page if empty), asked of the pod at
/// position `turn` (wrapping).
async fn page_after(
    pods: &[Pod],
    turn: usize,
    request: &pb::SearchRequest,
    after: &[u8],
) -> pb::SearchResponse {
    let request = pb::SearchRequest {
        with_page_token: after.is_empty(),
        after: after.to_vec(),
        ..request.clone()
    };
    search(&mut typed(&pods[turn % pods.len()]).await, request).await
}

/// Every page of `request`, each asked of the next pod.
async fn token_pages(pods: &[Pod], request: &pb::SearchRequest) -> Vec<pb::SearchResponse> {
    let mut pages = vec![page_after(pods, 0, request, &[]).await];
    while !pages[pages.len() - 1].page_token.is_empty() {
        assert!(pages.len() < 100, "{request:?} does not end");
        let after = pages[pages.len() - 1].page_token.clone();
        pages.push(page_after(pods, pages.len(), request, &after).await);
    }
    pages
}

/// The indexes `words` (with a text field) and `plain` (without).
async fn create_paged(pods: &[Pod]) {
    for (name, prefix, title) in [
        ("words", "w:", text("title")),
        ("plain", "p:", tag("title")),
    ] {
        let fields = vec![tag("cat"), numeric_sortable("price"), title];
        let prefixes = &[prefix];
        create_index(
            &pods[0],
            &IndexSpec {
                name,
                prefixes,
                fields,
            },
        )
        .await;
    }
}

/// Writes a hash of [`create_paged`]'s indexes: few prices and words, so that many are equal.
async fn put_paged(pods: &[Pod], key: &str, i: usize) {
    let (price, title) = ((i % 4).to_string(), format!("red{}", " shoe".repeat(i % 3)));
    let mut pairs = vec![("cat", ["a", "b", "c"][i % 3]), ("title", title.as_str())];
    if !i.is_multiple_of(7) {
        pairs.push(("price", price.as_str()));
    }
    set_through(pods, i, key, &pairs).await;
}

/// Fills both indexes with `count` hashes each, on every partition.
async fn fill_paged(pods: &[Pod], count: usize) {
    create_paged(pods).await;
    for prefix in ["w", "p"] {
        for i in 0..count {
            put_paged(pods, &format!("{prefix}:{i:02}"), i).await;
        }
        for p in 0..PARTITIONS as usize {
            assert!((0..count).any(|i| owner(&format!("{prefix}:{i:02}")) == p));
        }
    }
}

/// The searches to page through: sorted, scored and with no order of their own.
fn paged_requests() -> Vec<pb::SearchRequest> {
    vec![
        request("plain", "*"),
        pb::SearchRequest {
            sort_by: sort("price", pb::Order::Asc),
            ..request("plain", "@cat:{a | b}")
        },
        pb::SearchRequest {
            sort_by: sort("price", pb::Order::Desc),
            with_scores: true,
            ..request("words", "red")
        },
        pb::SearchRequest {
            with_scores: true,
            ..request("words", "red | shoe")
        },
        pb::SearchRequest {
            with_scores: true,
            ..request("words", "sh*")
        },
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn page_tokens_cross_partitions() {
    let pods = cluster(PARTITIONS).await;
    fill_paged(&pods, 40).await;
    typed(&pods[0])
        .await
        .add_alias(pb::AliasRequest {
            alias: "other".to_owned(),
            index: "words".to_owned(),
        })
        .await
        .unwrap();
    let mut requests = paged_requests();
    // Through an alias the token is still the index's.
    requests.push(request("other", "red"));
    for request in requests {
        let whole = pb::SearchRequest {
            limit: limit(0, 100),
            ..request.clone()
        };
        let mut whole = search(&mut typed(&pods[0]).await, whole).await;
        assert!(whole.page_token.is_empty(), "a token nobody asked for");
        if request.index == "plain" && request.sort_by.is_none() {
            whole.documents.sort_by(|a, b| a.key.cmp(&b.key));
        }
        let count = whole.documents.len();
        for size in [3, 8, count] {
            let request = pb::SearchRequest {
                limit: limit(0, size as u64),
                ..request.clone()
            };
            let pages = token_pages(&pods, &request).await;
            // A full last page has a token too, and an empty page after it.
            assert_eq!(pages.len(), count / size + 1, "{request:?}");
            assert!(pages.iter().all(|page| page.total == whole.total));
            let documents: Vec<_> = pages.into_iter().flat_map(|page| page.documents).collect();
            // Keys, fields and scores are those of the search in one page.
            assert_eq!(documents, whole.documents, "{request:?}");
        }
    }
}

/// Pages over should words, each asked of another pod, are the whole list: with many equal scores,
/// a phrase, a word that some partitions lack, and a synonym.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn page_tokens_with_should_words_cross_partitions() {
    let pods = cluster(PARTITIONS).await;
    fill_paged(&pods, 40).await;
    set_through(&pods, 0, "w:40", &[("title", "red boot"), ("cat", "a")]).await;
    let queries = [
        "red ~shoe",
        "~shoe",
        "red ~boot",
        "red ~sandal",
        "red ~\"shoe shoe\"",
        "red ~(shoe @cat:{b})",
        "red ~bo* ~%shoo%",
    ];
    for synonyms in [false, true] {
        if synonyms {
            let group = pb::SetSynonymGroupRequest {
                index: "words".to_owned(),
                group: "g".to_owned(),
                words: vec!["shoe".to_owned(), "sandal".to_owned()],
            };
            let mut client = typed(&pods[1]).await;
            client.set_synonym_group(group).await.unwrap();
        }
        for query in queries {
            for sorted in [false, true] {
                let request = pb::SearchRequest {
                    with_scores: true,
                    sort_by: sort("price", pb::Order::Desc).filter(|_| sorted),
                    ..request("words", query)
                };
                let whole = pb::SearchRequest {
                    limit: limit(0, 100),
                    ..request.clone()
                };
                let whole = search(&mut typed(&pods[0]).await, whole).await;
                assert_eq!((whole.total, whole.documents.len()), (41, 41), "{query}");
                let request = pb::SearchRequest {
                    limit: limit(0, 4),
                    ..request
                };
                let pages = token_pages(&pods, &request).await;
                assert!(pages.iter().all(|page| page.total == 41), "{query}");
                let documents: Vec<_> = pages.into_iter().flat_map(|page| page.documents).collect();
                assert_eq!(documents, whole.documents, "{query}");
            }
        }
    }
}

/// The parts the partitions send are looked at on the way, and so is what they are asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deep_token_page_moves_one_page_per_partition() {
    const SIZE: usize = 5;
    let (pods, between) = cluster_recorded(PARTITIONS).await;
    fill_paged(&pods, 90).await;
    let others = PARTITIONS as usize - 1;
    for request in paged_requests() {
        let request = pb::SearchRequest {
            limit: limit(0, SIZE as u64),
            ..request
        };
        between.take();
        let first = page_after(&pods, 0, &request, &[]).await;
        // The first page asks for the statistics of the scores, if it has any.
        let scored = request.with_scores;
        let asked = between.take();
        assert_eq!(asked.statistics, if scored { others } else { 0 });
        let mut after = first.page_token;
        for turn in 1..=6 {
            let page = page_after(&pods, turn, &request, &after).await;
            assert_eq!(page.documents.len(), SIZE, "{request:?}");
            let asked = between.take();
            assert_eq!(asked.rows.len(), others, "{request:?}");
            assert!(asked.rows.iter().all(|&n| n <= SIZE), "{asked:?}");
            // Ranked by score, the statistics are in the token, and only there.
            if scored && request.sort_by.is_none() {
                assert_eq!(asked.statistics, 0, "{request:?}");
                for bytes in asked.request_bytes {
                    assert!(bytes < after.len() + 100, "{bytes} for {}", after.len());
                }
            }
            after = page.page_token;
        }
        // The same page by offset moves all the rows before it.
        let jump = pb::SearchRequest {
            limit: limit(6 * SIZE as u64, SIZE as u64),
            ..request
        };
        search(&mut typed(&pods[0]).await, jump).await;
        let asked = between.take();
        assert!(asked.rows.iter().any(|&n| n > SIZE), "{asked:?}");
    }
}

/// Hashes added, changed and deleted between the pages neither repeat nor hide one that did not
/// change, and a later page is scored as the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_between_token_pages_do_not_shift_them() {
    for request in paged_requests() {
        let pods = cluster(PARTITIONS).await;
        fill_paged(&pods, 40).await;
        let whole = pb::SearchRequest {
            limit: limit(0, 100),
            ..request.clone()
        };
        let mut before = search(&mut typed(&pods[0]).await, whole.clone()).await;
        if request.index == "plain" && request.sort_by.is_none() {
            before.documents.sort_by(|a, b| a.key.cmp(&b.key));
        }
        // Every other hash found is written over and over; the rest does not change.
        let touched: Vec<String> = keys(&before).into_iter().step_by(2).collect();
        let steady = |documents: Vec<pb::SearchDocument>| -> Vec<pb::SearchDocument> {
            documents
                .into_iter()
                .filter(|d| !touched.contains(&d.key) && !d.key.contains("new"))
                .collect()
        };
        let request = pb::SearchRequest {
            limit: limit(0, 4),
            ..request
        };
        let mut documents = Vec::new();
        let mut page = page_after(&pods, 0, &request, &[]).await;
        for turn in 1.. {
            assert!(turn < 100, "{request:?} does not end");
            documents.append(&mut page.documents);
            if page.page_token.is_empty() {
                break;
            }
            for (i, key) in touched.iter().enumerate() {
                if (i + turn).is_multiple_of(3) {
                    let key = key.clone();
                    let request = pb::KeysRequest { keys: vec![key] };
                    let mut c = typed(&pods[i % 3]).await;
                    c.delete_keys(request).await.unwrap();
                } else {
                    put_paged(&pods, key, i + turn).await;
                }
            }
            let prefix = &before.documents[0].key[..2];
            // A few pages long: as many as a page after each would never end.
            for i in 0..if turn < 8 { 4 } else { 0 } {
                put_paged(&pods, &format!("{prefix}new{turn}-{i}"), i).await;
            }
            page = page_after(&pods, turn, &request, &page.page_token).await;
        }
        let mut got = steady(documents);
        let mut want = steady(before.documents);
        assert!(want.len() > 8, "{request:?}");
        if request.sort_by.is_some() && request.with_scores {
            // The place is the sort value, so the scores shown are the current ones.
            got.iter_mut().chain(&mut want).for_each(|d| d.score = None);
        }
        assert_eq!(got, want, "{request:?}");
    }
}

/// A summary on a later page weighs the words as the first page found them, whichever pod makes
/// it and whatever was written since.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn summaries_on_token_pages_weigh_words_as_the_first_page() {
    let pods = cluster(PARTITIONS).await;
    create_index(
        &pods[0],
        &IndexSpec {
            name: "ps",
            prefixes: &["p:"],
            fields: vec![text("title"), text("body")],
        },
    )
    .await;
    let filler: Vec<String> = (0..60).map(|i| format!("w{i}")).collect();
    let long = format!("one fox two {} three forest end", filler.join(" "));
    for i in 0..12 {
        let pairs = [("title", "foo"), ("body", long.as_str())];
        set_through(&pods, i, &format!("p:{i:02}"), &pairs).await;
    }
    // `fox` is in far more bodies than `forest`, so the fragment with `forest` weighs more.
    for i in 0..30 {
        let pairs = [("title", "dog"), ("body", "fox")];
        set_through(&pods, i, &format!("p:fox{i}"), &pairs).await;
    }
    let plain = pb::SearchRequest {
        limit: limit(0, 3),
        ..request("ps", "@title:fo* @body:fo*")
    };
    let summed = pb::SearchRequest {
        summarize: Some(pb::Summarize {
            frags: Some(1),
            len: Some(4),
            ..Default::default()
        }),
        return_fields: returns(&[("body", "")]),
        ..plain.clone()
    };
    let shown = |page: &pb::SearchResponse| -> Vec<bool> {
        let has = |word: &str, text: &[u8]| String::from_utf8_lossy(text).contains(word);
        let values = page.documents.iter().map(|d| &d.fields[0].value);
        values
            .map(|text| {
                assert_ne!(has("forest", text), has("fox", text));
                has("forest", text)
            })
            .collect()
    };
    let now = page_after(&pods, 0, &summed, &[]).await;
    assert_eq!(shown(&now), [true; 3]);
    // Only the later pages ask for a summary; what it needs is in the token of the first.
    let mut after = page_after(&pods, 0, &plain, &[]).await.page_token;
    for i in 0..100 {
        let pairs = [("title", "dog"), ("body", "forest")];
        set_through(&pods, i, &format!("p:forest{i}"), &pairs).await;
    }
    let now = page_after(&pods, 0, &summed, &[]).await;
    assert_eq!(shown(&now), [false; 3], "the weights have turned");
    for turn in 1..=3 {
        let page = page_after(&pods, turn, &summed, &after).await;
        assert_eq!(shown(&page), [true; 3], "page {turn}");
        after = page.page_token;
    }
}

/// A page read while the partitions hold different definitions would give a token that skips
/// unchanged rows once they agree: it is refused, whichever partition is ahead, and the caller can
/// try again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_page_token_is_made_or_read_while_the_definitions_differ() {
    for ahead in 0..PARTITIONS as usize {
        let pods = cluster(PARTITIONS).await;
        fill_paged(&pods, 30).await;
        let requests: Vec<_> = paged_requests()
            .into_iter()
            .map(|request| pb::SearchRequest {
                limit: limit(0, 4),
                ..request
            })
            .collect();
        let mut old = Vec::new();
        for request in &requests {
            old.push(page_after(&pods, 0, request, &[]).await.page_token);
        }
        for name in ["words", "plain"] {
            alter_on(&pods[ahead], name, &[text("note")]).await;
        }
        for (request, old) in requests.iter().zip(&old) {
            for pod in &pods {
                let first = pb::SearchRequest {
                    with_page_token: true,
                    ..request.clone()
                };
                let error = refused(&mut typed(pod).await, first).await;
                assert_eq!(error.code(), Code::Unavailable, "{error:?}");
                assert!(error.message().contains("is changing"), "{error:?}");
                let next = pb::SearchRequest {
                    after: old.clone(),
                    ..request.clone()
                };
                // The merging pod reads the definition of partition 0: once that one has changed,
                // the token is out of date for good.
                let error = refused(&mut typed(pod).await, next).await;
                let expected = if ahead == 0 {
                    Code::InvalidArgument
                } else {
                    Code::Unavailable
                };
                assert_eq!(error.code(), expected, "{error:?}");
            }
        }
        // A search without a token is answered as before.
        let page = search(&mut typed(&pods[0]).await, request("words", "red")).await;
        assert_eq!(page.total, 30);
        for (_, pod) in pods.iter().enumerate().filter(|(i, _)| *i != ahead) {
            for name in ["words", "plain"] {
                alter_on(pod, name, &[text("note")]).await;
            }
        }
        // They agree again: paging works and visits every match once.
        for request in &requests {
            let pages = token_pages(&pods, request).await;
            let mut found: Vec<_> = pages.iter().flat_map(keys).collect();
            found.sort();
            found.dedup();
            assert_eq!(found.len() as u64, pages[0].total, "{request:?}");
        }
    }
}

/// A key may be named like the word that stands before the statistics between pods.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_named_like_an_internal_word_is_a_key() {
    let pods = cluster(PARTITIONS).await;
    fill_paged(&pods, 30).await;
    for in_keys in [["p:01", "__STATS"], ["__STATS", "p:01"]] {
        for with_page_token in [false, true] {
            let request = pb::SearchRequest {
                in_keys: in_keys.map(str::to_owned).to_vec(),
                with_page_token,
                ..request("plain", "*")
            };
            let page = search(&mut typed(&pods[0]).await, request).await;
            assert_eq!(keys(&page), ["p:01"]);
        }
    }
}

// ---- source scan below ----

/// This file builds no command: it has no word-command connection, no line or word entry point,
/// and no string that holds a command or option word.
#[test]
fn uses_no_command_words() {
    const SOURCE: &str = include_str!("cluster_search.rs");
    const MARK: &str = "// ---- source scan below ----";
    let (code, _) = SOURCE.split_once(MARK).unwrap();

    // Names and calls: the connection type and the two entry points that take words.
    let connection = ["C", "on"].concat();
    for token in code.split(|c: char| !(c.is_alphanumeric() || c == '_')) {
        assert_ne!(token, connection, "the word-command connection is used");
    }
    for needle in [[".li", "ne("].concat(), [".ru", "n("].concat()] {
        assert!(!code.contains(&needle), "{needle} is called");
    }

    // Strings: no token of a string literal is a command or option word. Reducer names
    // (`COUNT`, `SUM`, `MAX`) and scorer names are typed values, not words.
    const WORDS: [&str; 50] = [
        "ON",
        "HASH",
        "PREFIX",
        "SCHEMA",
        "TAG",
        "TEXT",
        "NUMERIC",
        "SORTABLE",
        "NOCONTENT",
        "LIMIT",
        "SORTBY",
        "RETURN",
        "AS",
        "DIALECT",
        "VERBATIM",
        "GROUPBY",
        "REDUCE",
        "LOAD",
        "APPLY",
        "FILTER",
        "SLOP",
        "INORDER",
        "SCORER",
        "WITHSCORES",
        "EXPLAINSCORE",
        "ADDSCORES",
        "SUMMARIZE",
        "HIGHLIGHT",
        "FRAGS",
        "LEN",
        "SEPARATOR",
        "INKEYS",
        "INFIELDS",
        "TAGS",
        "FIELDS",
        "HSET",
        "DEL",
        "NOOFFSETS",
        "INDEXEMPTY",
        "NOSTEM",
        "WITHSUFFIXTRIE",
        "WEIGHT",
        "LANGUAGE",
        "SUGADD",
        "SUGGET",
        "SUGLEN",
        "SUGDEL",
        "PAYLOAD",
        "WITHPAYLOADS",
        "WITHCURSOR",
    ];
    let mut literal = String::new();
    let mut in_string = false;
    let mut chars = code.chars().peekable();
    let mut literals = Vec::new();
    while let Some(c) = chars.next() {
        if in_string {
            match c {
                '\\' => {
                    chars.next();
                    literal.push(' ');
                }
                '"' => {
                    in_string = false;
                    literals.push(std::mem::take(&mut literal));
                }
                other => literal.push(other),
            }
        } else if c == '"' {
            in_string = true;
        } else if c == '/' && chars.peek() == Some(&'/') {
            for rest in chars.by_ref() {
                if rest == '\n' {
                    break;
                }
            }
        }
    }
    assert!(!literals.is_empty());
    for literal in literals {
        for token in literal.split(|c: char| !(c.is_alphanumeric() || c == '_' || c == '.')) {
            assert!(
                !WORDS.contains(&token) && !token.starts_with("FT."),
                "`{token}` is a command word, in \"{literal}\""
            );
        }
    }
}

// ---- by key prefix ----

/// `request` over the keys under `prefix` in place of an index.
fn by_prefix(prefix: &str, request: pb::SearchRequest) -> pb::SearchRequest {
    pb::SearchRequest {
        index: String::new(),
        key_prefix: Some(prefix.to_owned()),
        ..request
    }
}

/// [`seeded`] with a second index `cats` over the same hashes, which has only the field `cat`.
async fn seeded_twice() -> Vec<Pod> {
    let pods = seeded().await;
    let spec = IndexSpec {
        name: "cats",
        prefixes: &["d:"],
        fields: vec![tag("cat")],
    };
    create_index(&pods[1], &spec).await;
    pods
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_by_prefix_uses_one_index_on_every_partition() {
    let pods = seeded_twice().await;
    let check = |cat| {
        let pods = &pods;
        async move {
            for pod in pods {
                let mut client = typed(pod).await;
                for (query, index, found) in [
                    ("@cat:{c1}", cat, 10),
                    ("@cat:{c1} @price:[-inf +inf]", "ix", 8),
                    ("t07", "ix", 1),
                ] {
                    let all = |request| pb::SearchRequest {
                        limit: limit(0, 30),
                        ..request
                    };
                    let picked = by_prefix("d:", all(request("", query)));
                    let mut picked = search(&mut client, picked).await;
                    let mut named = search(&mut client, all(request(index, query))).await;
                    assert_eq!((picked.index.as_str(), picked.total), (index, found));
                    for answer in [&mut picked, &mut named] {
                        answer.documents.sort_by(|a, b| a.key.cmp(&b.key));
                    }
                    assert_eq!(picked, named, "{query}");
                }
            }
        }
    };
    check("cats").await;
    // With the definitions of partition 2 alone, `best` would be the first by name.
    let best = IndexSpec {
        name: "best",
        prefixes: &["d:"],
        fields: vec![tag("cat")],
    };
    create_on(&pods[2], &best).await;
    check("cats").await;
    // A definition of `cats` that partition 2 alone has: every pod takes the other index.
    alter_on(&pods[2], "cats", &["m1", "m2", "m3"].map(tag)).await;
    check("ix").await;
}

/// While an index is created or dropped some partitions lack it. The others over the prefix hold the
/// same hashes, so a call by prefix goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_that_a_partition_lacks_is_passed_over() {
    let pods = seeded_twice().await;
    drop_on(&pods[2], "cats").await;
    for pod in &pods {
        let mut client = typed(pod).await;
        let missing = refused(&mut client, request("cats", "@cat:{c1}")).await;
        assert_eq!(missing.code(), Code::NotFound, "{missing:?}");
        let picked = by_prefix("d:", request("", "@cat:{c1}"));
        let picked = search(&mut client, picked).await;
        assert_eq!((picked.index.as_str(), picked.total), ("ix", 10));

        let counted = vec![group_by(&["cat"], vec![reducer("COUNT", &[], "n")])];
        let grouped = pb::AggregateRequest {
            key_prefix: Some("d:".to_owned()),
            ..aggregation("", "*", counted)
        };
        let answer = aggregate(&mut client, grouped.clone()).await;
        assert_eq!((answer.index.as_str(), answer.rows.len()), ("ix", 3));
        let cursor = pb::AggregateCursorRequest {
            aggregate: Some(grouped),
            count: Some(2),
            max_idle_ms: None,
        };
        let batch = client.aggregate_cursor(cursor).await.unwrap().into_inner();
        assert_eq!((batch.index.as_str(), batch.rows.len()), ("ix", 2));
    }
    // With no other index to answer, the error is that of the missing one.
    typed(&pods[0])
        .await
        .drop_index(pb::DropIndexRequest {
            name: "ix".to_owned(),
            delete_documents: false,
        })
        .await
        .unwrap();
    let alone = by_prefix("d:", request("", "@cat:{c1}"));
    let missing = refused(&mut typed(&pods[1]).await, alone).await;
    assert_eq!(missing.code(), Code::NotFound, "{missing:?}");
    assert!(missing.message().contains("cats"), "{missing:?}");
}

/// The next page by prefix comes from the index of the first, also when a better one is there by then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_next_page_by_prefix_stays_on_its_index() {
    let pods = seeded().await;
    let paged = by_prefix(
        "d:",
        pb::SearchRequest {
            limit: limit(0, 4),
            with_scores: true,
            ..request("", "@cat:{c1}")
        },
    );
    let first = page_after(&pods, 0, &paged, &[]).await;
    assert_eq!((first.index.as_str(), first.documents.len()), ("ix", 4));

    let better = IndexSpec {
        name: "better",
        prefixes: &["d:"],
        fields: vec![tag("cat")],
    };
    let better = pb::CreateIndexRequest {
        priority: 9,
        ..better.request()
    };
    create_index_request(&pods[0], better).await;
    for pod in &pods {
        let fresh = search(&mut typed(pod).await, paged.clone()).await;
        assert_eq!(fresh.index, "better");
    }

    let mut found = keys(&first);
    let mut token = first.page_token.clone();
    let mut turn = 1;
    while !token.is_empty() {
        let page = page_after(&pods, turn, &paged, &token).await;
        assert_eq!(page.index, "ix", "page {turn}");
        found.extend(keys(&page));
        token = page.page_token;
        turn += 1;
    }
    found.sort();
    let whole = pb::SearchRequest {
        limit: limit(0, 30),
        ..request("ix", "@cat:{c1}")
    };
    assert_eq!(found, find(&mut typed(&pods[0]).await, whole).await);

    // Without its index the pages end, and no other index goes on with them.
    let drop = pb::DropIndexRequest {
        name: "ix".to_owned(),
        delete_documents: false,
    };
    typed(&pods[0]).await.drop_index(drop).await.unwrap();
    let next = pb::SearchRequest {
        after: first.page_token,
        ..paged
    };
    let ended = refused(&mut typed(&pods[1]).await, next).await;
    assert_eq!(ended.code(), Code::InvalidArgument, "{ended:?}");
}

// ---- the limit of a reply ----

/// The most bytes of a reply in the tests of it.
const MAX_REPLY: usize = 8192;
/// The bytes of each document's body: eight documents pass the limit.
const BODY: usize = 1100;

/// The hint of a search whose reply is too large.
const SEARCH_HINT: &str = "the reply is larger than 8192 bytes: read it in pages \
                           (with_page_token) or return fewer fields";

/// `count` keys with `prefix` that partition `partition` owns.
fn owned(prefix: &str, partition: usize, count: usize) -> Vec<String> {
    (0..)
        .map(|i| format!("{prefix}{i}"))
        .filter(|key| owner(key) == partition)
        .take(count)
        .collect()
}

/// A limited cluster with an index and a collection: ten documents `a` on the first partition,
/// so that its part alone is too large, and five documents `b` on each, so that only the three
/// parts together are.
async fn limited() -> (Vec<Pod>, Vec<(String, &'static str)>) {
    let pods = cluster_with(PARTITIONS, false, |_, node| {
        node.with_max_reply_bytes(MAX_REPLY)
    })
    .await;
    let fields = vec![tag("cat"), numeric_sortable("price")];
    create_index(
        &pods[0],
        &IndexSpec {
            name: "ix",
            prefixes: &["d:"],
            fields,
        },
    )
    .await;
    let uri = format!("http://{}", pods[0].grpc);
    let mut admin = AdminClient::connect(uri.clone()).await.unwrap();
    let request = pb::CreateCollectionRequest {
        name: "items".to_owned(),
        schema: vec![pb::FieldDef {
            name: "cat".to_owned(),
            r#type: pb::FieldType::Tag as i32,
        }],
    };
    admin.create_collection(request).await.unwrap();
    let mut records: Vec<(String, &str)> = Vec::new();
    records.extend(owned("d:a", 0, 10).into_iter().map(|key| (key, "a")));
    for p in 0..PARTITIONS as usize {
        records.extend(owned("d:b", p, 5).into_iter().map(|key| (key, "b")));
    }
    let body = "x".repeat(BODY);
    let mut data = DataClient::connect(uri).await.unwrap();
    for (i, (key, cat)) in records.iter().enumerate() {
        let price = (i % 4).to_string();
        set_through(
            &pods,
            i,
            key,
            &[("cat", cat), ("price", &price), ("body", &body)],
        )
        .await;
        let fields = [("cat", cat.as_bytes()), ("body", body.as_bytes())];
        data.insert(pb::InsertRequest {
            collection: "items".to_owned(),
            key: key.clone(),
            fields: fields
                .iter()
                .map(|(name, value)| pb::Field {
                    name: (*name).to_owned(),
                    value: value.to_vec(),
                })
                .collect(),
            ..Default::default()
        })
        .await
        .unwrap();
    }
    (pods, records)
}

/// A `Data.Query` of the records of `cat`, with a page of `limit` after `offset`.
fn data_query(cat: &str, offset: u64, limit: Option<u64>) -> pb::QueryRequest {
    pb::QueryRequest {
        collection: "items".to_owned(),
        filter: Some(pb::Filter {
            kind: Some(pb::filter::Kind::Eq(pb::EqFilter {
                field: "cat".to_owned(),
                value: cat.as_bytes().to_vec(),
            })),
        }),
        sort: vec![pb::SortField {
            field: "cat".to_owned(),
            ..Default::default()
        }],
        offset,
        limit,
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reply_above_the_limit_fails_with_a_hint() {
    let (pods, records) = limited().await;
    for pod in &pods {
        let mut c = typed(pod).await;
        let mut data = DataClient::connect(format!("http://{}", pod.grpc))
            .await
            .unwrap();
        for cat in ["a", "b"] {
            let mut expected: Vec<String> = records
                .iter()
                .filter(|(_, c)| *c == cat)
                .map(|(key, _)| key.clone())
                .collect();
            expected.sort();
            let query = format!("@cat:{{{cat}}}");
            for whole in [
                pb::SearchRequest {
                    limit: limit(0, 100),
                    ..request("ix", &query)
                },
                pb::SearchRequest {
                    limit: limit(0, 100),
                    sort_by: sort("price", pb::Order::Asc),
                    ..request("ix", &query)
                },
            ] {
                let status = refused(&mut c, whole.clone()).await;
                assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
                assert_eq!(status.message(), SEARCH_HINT);
                // Read in pages, every row comes.
                let paged = pb::SearchRequest {
                    limit: limit(0, 2),
                    ..whole
                };
                let mut found: Vec<String> = token_pages(&pods, &paged)
                    .await
                    .iter()
                    .flat_map(keys)
                    .collect();
                found.sort();
                assert_eq!(found, expected);
            }
            // Fewer fields fit.
            assert_eq!(find(&mut c, request("ix", &query)).await.len(), 10);

            let status = data.query(data_query(cat, 0, None)).await.unwrap_err();
            assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
            assert_eq!(status.message(), SEARCH_HINT);
            let mut found = Vec::new();
            for page in 0..(expected.len() as u64).div_ceil(2) {
                let reply = data.query(data_query(cat, page * 2, Some(2))).await;
                // A page deep enough makes a part too large, by all the rows before it.
                let Ok(reply) = reply else { break };
                found.extend(reply.into_inner().rows.into_iter().map(|row| row.key));
            }
            assert!(found.len() >= 6, "{found:?}");
            assert!(found.iter().all(|key| expected.contains(key)));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn other_calls_have_no_reply_limit() {
    let (pods, records) = limited().await;
    let mut c = typed(&pods[1]).await;
    // An aggregation of documents fetches them from every partition.
    let response = aggregate(&mut c, aggregation("ix", "*", vec![load(&["body"])])).await;
    assert_eq!(response.rows.len(), records.len());
    let bytes: usize = response.rows.iter().map(|r| cell(r, "body").len()).sum();
    assert!(bytes > 3 * MAX_REPLY);
    // And a `Data.Query` that groups is an aggregation.
    let mut data = DataClient::connect(format!("http://{}", pods[1].grpc))
        .await
        .unwrap();
    let grouped = pb::QueryRequest {
        collection: "items".to_owned(),
        group_by: vec!["cat".to_owned()],
        ..Default::default()
    };
    assert_eq!(
        data.query(grouped).await.unwrap().into_inner().groups.len(),
        2
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn searches_run_while_synonyms_change() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let pods = cluster(PARTITIONS).await;
    let index = IndexSpec {
        name: "ads",
        prefixes: &["a:"],
        fields: vec![text("title")],
    };
    create_index(&pods[0], &index).await;
    for i in 0..30 {
        let title = if i % 2 == 0 { "used car" } else { "old auto" };
        hash_set(&pods[0], &format!("a:{i}"), &[("title", title)]).await;
    }
    let done = std::sync::Arc::new(AtomicBool::new(false));
    let mut searches = Vec::new();
    for pod in &pods {
        let (mut client, done) = (typed(pod).await, std::sync::Arc::clone(&done));
        searches.push(tokio::spawn(async move {
            let mut ran = 0;
            while !done.load(Ordering::Relaxed) {
                let request = pb::SearchRequest {
                    with_scores: true,
                    ..keys_request("ads", "car")
                };
                let found = client.search(request).await.map_err(|e| e.to_string())?;
                let total = found.into_inner().total;
                if !(15..=30).contains(&total) {
                    return Err(format!("total {total}"));
                }
                ran += 1;
            }
            Ok::<u32, String>(ran)
        }));
    }
    let mut client = typed(&pods[1]).await;
    for _ in 0..50 {
        let request = pb::SetSynonymGroupRequest {
            index: "ads".to_owned(),
            group: "cars".to_owned(),
            words: vec!["car".to_owned(), "auto".to_owned()],
        };
        client.set_synonym_group(request).await.unwrap();
        let request = pb::DeleteSynonymGroupRequest {
            index: "ads".to_owned(),
            group: "cars".to_owned(),
        };
        client.delete_synonym_group(request).await.unwrap();
    }
    done.store(true, Ordering::Relaxed);
    for search in searches {
        let ran = search.await.unwrap().unwrap();
        assert!(ran > 0, "no search ran");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_by_a_synonym_is_held_to_the_reply_limit() {
    let pods = cluster_with(PARTITIONS, false, |_, node| {
        node.with_max_reply_bytes(MAX_REPLY)
    })
    .await;
    let index = IndexSpec {
        name: "ads",
        prefixes: &["a:"],
        fields: vec![text("title")],
    };
    create_index(&pods[0], &index).await;
    let mut c = typed(&pods[1]).await;
    let group = pb::SetSynonymGroupRequest {
        index: "ads".to_owned(),
        group: "cars".to_owned(),
        words: vec!["car".to_owned(), "auto".to_owned()],
    };
    c.set_synonym_group(group).await.unwrap();
    let body = "x".repeat(BODY);
    let mut expected: Vec<String> = (0..12).map(|i| format!("a:{i}")).collect();
    for (i, key) in expected.iter().enumerate() {
        set_through(&pods, i, key, &[("title", "old auto"), ("body", &body)]).await;
    }
    expected.sort();
    for with_scores in [false, true] {
        let whole = pb::SearchRequest {
            limit: limit(0, 100),
            with_scores,
            ..request("ads", "car")
        };
        let status = refused(&mut c, whole.clone()).await;
        assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
        assert_eq!(status.message(), SEARCH_HINT);
        let paged = pb::SearchRequest {
            limit: limit(0, 2),
            ..whole
        };
        let mut found: Vec<String> = token_pages(&pods, &paged)
            .await
            .iter()
            .flat_map(keys)
            .collect();
        found.sort();
        assert_eq!(found, expected);
    }
}

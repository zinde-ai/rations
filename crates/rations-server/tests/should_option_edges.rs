//! Edges of `SearchRequest.should` over partitions: it gives the reply of the equal query string
//! from any pod, in pages too, and is held to the same limit of a reply.

mod support;

use rations_server::pb::{self, analyzer_ref::Kind};
use support::typed_seed::{create_index, hash_set, numeric_sortable, tag, text, IndexSpec};
use support::{cluster, cluster_with, typed, Pod};
use tonic::{Code, Status};

const PARTITIONS: u32 = 3;
const RECORDS: usize = 48;

/// The index `ix` over `d:` with records whose words the partitions hold unevenly.
async fn fill(pods: &[Pod]) {
    let mut keyword = text("code");
    keyword.analyzer = Some("keyword".to_owned());
    let spec = IndexSpec {
        name: "ix",
        prefixes: &["d:"],
        fields: vec![
            text("title"),
            text("body"),
            keyword,
            tag("cat"),
            numeric_sortable("n"),
        ],
    };
    create_index(&pods[0], &spec).await;
    for i in 0..RECORDS {
        let title = ["red shoes", "shoes", "blue shoes sale", "the hat"][i % 4];
        let body = ["", "red", "leather été", "red red leather 靴", "a hat"][i % 5];
        let pairs = [
            ("title", title),
            ("body", body),
            ("code", ["Red", "red"][i % 2]),
            ("cat", ["x", "y"][i % 2]),
            ("n", &*(i % 3).to_string()),
        ];
        hash_set(&pods[i % pods.len()], &format!("d:{i}"), &pairs).await;
    }
}

fn words(words: &str, fields: &[&str]) -> Option<pb::TextQuery> {
    Some(pb::TextQuery {
        words: words.to_owned(),
        fields: fields.iter().map(|f| (*f).to_owned()).collect(),
        ..Default::default()
    })
}

fn request(query: &str, count: u64) -> pb::SearchRequest {
    pb::SearchRequest {
        index: "ix".to_owned(),
        query: query.to_owned(),
        dialect: Some(2),
        with_scores: true,
        highlight: Some(pb::Highlight::default()),
        limit: Some(pb::SearchLimit { offset: 0, count }),
        ..Default::default()
    }
}

/// Requests with `should`, each with the request of the equal query string.
fn pairs(count: u64) -> Vec<(pb::SearchRequest, pb::SearchRequest)> {
    let of = |query: &str, text, should| pb::SearchRequest {
        text,
        should,
        ..request(query, count)
    };
    let equal = |query: &str| request(query, count);
    let mut pairs = vec![
        (
            of("", words("shoes", &[]), words("red leather", &[])),
            equal("shoes ~red ~leather"),
        ),
        (
            of("", None, words("red été", &["body"])),
            equal("~@body:(red) ~@body:(été)"),
        ),
        (
            of(
                "",
                words("shoes", &["title"]),
                words("Red 靴", &["code", "body"]),
            ),
            equal("@title:(shoes) ~@code|body:(Red) ~@code|body:(靴)"),
        ),
        (
            of("shoes | hat", None, words("the nowhere sale", &[])),
            equal("(shoes | hat) ~the ~nowhere ~sale"),
        ),
        (of("*", None, words("sale", &[])), equal("~sale")),
        (
            of("", words("the", &["title"]), words("red", &[])),
            equal("@title:(the) ~red"),
        ),
    ];
    let with = |request: &pb::SearchRequest, change: &dyn Fn(&mut pb::SearchRequest)| {
        let mut request = request.clone();
        change(&mut request);
        request
    };
    let changes: [&dyn Fn(&mut pb::SearchRequest); 5] = [
        &|r| {
            r.sort_by = Some(pb::SortField {
                field: "n".to_owned(),
                order: pb::Order::Desc as i32,
            });
        },
        &|r| r.in_fields = vec!["title".to_owned()],
        &|r| r.verbatim = true,
        &|r| r.explain_score = true,
        &|r| {
            r.key_prefix = Some("d:".to_owned());
            r.index = String::new();
        },
    ];
    for change in changes {
        let (should, equal) = &pairs[0];
        pairs.push((with(should, change), with(equal, change)));
    }
    pairs
}

async fn search(pod: &Pod, request: pb::SearchRequest) -> Result<pb::SearchResponse, Status> {
    let reply = typed(pod).await.search(request).await;
    reply.map(tonic::Response::into_inner)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn should_is_the_equal_query_string_from_any_pod() {
    let pods = cluster(PARTITIONS).await;
    fill(&pods).await;
    for synonyms in [false, true] {
        if synonyms {
            let group = pb::SetSynonymGroupRequest {
                index: "ix".to_owned(),
                group: "g".to_owned(),
                words: vec!["red".to_owned(), "sale".to_owned()],
            };
            typed(&pods[1])
                .await
                .set_synonym_group(group)
                .await
                .unwrap();
        }
        for (should, equal) in pairs(100) {
            let wanted = search(&pods[0], equal).await.unwrap();
            for pod in &pods {
                let found = search(pod, should.clone()).await.unwrap();
                assert_eq!(found, wanted, "{should:?}");
            }
            // In pages, each asked of another pod.
            let mut paged = Vec::new();
            let mut page = pb::SearchRequest {
                with_page_token: true,
                limit: Some(pb::SearchLimit {
                    offset: 0,
                    count: 7,
                }),
                ..should.clone()
            };
            for turn in 0.. {
                let reply = search(&pods[turn % pods.len()], page.clone())
                    .await
                    .unwrap();
                assert_eq!(reply.total, wanted.total, "{should:?}");
                paged.extend(reply.documents);
                assert!(paged.len() <= wanted.documents.len(), "{should:?}");
                if reply.page_token.is_empty() {
                    break;
                }
                page.after = reply.page_token;
            }
            assert_eq!(paged, wanted.documents, "{should:?}");
        }
    }
}

/// The marks of the should words count in the size of a reply, as those of a query string do.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn should_is_held_to_the_limit_of_a_reply() {
    let (mut fits, mut refused) = (0, 0);
    for max in [300, 1000, 2500, 3500, 4000, 4500, 5000, 6000, 20_000] {
        let pods = cluster_with(PARTITIONS, false, |_, node| node.with_max_reply_bytes(max)).await;
        fill(&pods).await;
        for (should, equal) in pairs(100) {
            for pod in &pods {
                let wanted = search(pod, equal.clone()).await;
                match (search(pod, should.clone()).await, wanted) {
                    (Ok(found), Ok(wanted)) => {
                        assert_eq!(found, wanted, "{max}: {should:?}");
                        fits += 1;
                    }
                    (Err(found), Err(wanted)) => {
                        assert_eq!(found.code(), Code::ResourceExhausted, "{found:?}");
                        assert_eq!(found.message(), wanted.message());
                        refused += 1;
                    }
                    (found, wanted) => panic!("{max}: {should:?}: {found:?}, not {wanted:?}"),
                }
            }
        }
    }
    assert!(fits > 50 && refused > 50, "{fits} fit, {refused} do not");
}

/// The analyzer that `should` names by an index is read there, and may be gone, or be replaced by
/// another one of the same name, between two searches.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_analyzer_of_should_belongs_to_another_index() {
    let pods = cluster(PARTITIONS).await;
    fill(&pods).await;
    let analyzers = |lowercase: bool| {
        let filter = pb::AnalyzerFilter::Lowercase as i32;
        pb::CreateIndexRequest {
            name: "other".to_owned(),
            prefixes: vec!["o:".to_owned()],
            fields: vec![text("t")],
            analyzers: vec![pb::NamedAnalyzer {
                name: "mine".to_owned(),
                definition: Some(pb::AnalyzerDefinition {
                    tokenizer: Some(pb::AnalyzerTokenizer {
                        kind: Some(pb::analyzer_tokenizer::Kind::Standard(true)),
                    }),
                    filters: if lowercase { vec![filter] } else { vec![] },
                }),
            }],
            ..Default::default()
        }
    };
    let mut should = words("RED", &["title"]).unwrap();
    should.analyzer = Some(pb::AnalyzerRef {
        kind: Some(Kind::Index(pb::IndexAnalyzer {
            index: "other".to_owned(),
            name: "mine".to_owned(),
        })),
    });
    let ask = pb::SearchRequest {
        text: words("shoes", &["title"]),
        should: Some(should),
        ..request("", 100)
    };
    let plain = search(&pods[0], request("@title:(shoes)", 100))
        .await
        .unwrap();
    let raised = search(&pods[0], request("@title:(shoes) ~@title:(red)", 100));
    let raised = raised.await.unwrap();
    assert_ne!(plain, raised);
    for lowercase in [true, false] {
        let mut client = typed(&pods[2]).await;
        client.create_index(analyzers(lowercase)).await.unwrap();
        for pod in &pods {
            let found = search(pod, ask.clone()).await.unwrap();
            assert_eq!(&found, if lowercase { &raised } else { &plain });
        }
        let drop = pb::DropIndexRequest {
            name: "other".to_owned(),
            ..Default::default()
        };
        client.drop_index(drop).await.unwrap();
        for pod in &pods {
            let error = search(pod, ask.clone()).await.unwrap_err();
            assert_eq!(error.code(), Code::NotFound, "{error:?}");
            assert!(error.message().contains("`should`"), "{error:?}");
        }
    }
}

//! Page tokens over the typed `Search` of a partitioned cluster, at the edges: unusual keys and
//! values, every option at once, words, definitions and hashes that change while someone pages,
//! and a token of several megabytes.

mod support;

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use rations::score::ScoreStats;
use rations_server::pb::rations_client::RationsClient;
use rations_server::pb::{self, IndexFieldType as Type};
use support::typed_seed::{
    create_index, create_index_request, hash_set, index_field, numeric_sortable, tag, text,
    IndexSpec,
};
use support::{cluster, typed, Pod};
use tonic::transport::Channel;
use tonic::Code;

const PARTITIONS: u32 = 3;

type Client = RationsClient<Channel>;

async fn clients(pods: &[Pod]) -> Vec<Client> {
    let mut clients = Vec::new();
    for pod in pods {
        clients.push(typed(pod).await);
    }
    clients
}

fn request(index: &str, query: &str, count: u64) -> pb::SearchRequest {
    pb::SearchRequest {
        index: index.to_owned(),
        query: query.to_owned(),
        limit: Some(pb::SearchLimit { offset: 0, count }),
        ..Default::default()
    }
}

fn sort(field: &str, order: pb::Order) -> Option<pb::SortField> {
    Some(pb::SortField {
        field: field.to_owned(),
        order: order as i32,
    })
}

fn first(request: &pb::SearchRequest) -> pb::SearchRequest {
    pb::SearchRequest {
        with_page_token: true,
        ..request.clone()
    }
}

fn next(request: &pb::SearchRequest, token: &[u8]) -> pb::SearchRequest {
    pb::SearchRequest {
        after: token.to_vec(),
        ..request.clone()
    }
}

async fn search(client: &mut Client, request: pb::SearchRequest) -> pb::SearchResponse {
    client.search(request).await.unwrap().into_inner()
}

/// Every document of every page, each page asked of the next pod.
async fn paged(clients: &mut [Client], request: &pb::SearchRequest) -> Vec<pb::SearchDocument> {
    let mut page = search(&mut clients[0], first(request)).await;
    let mut documents = page.documents;
    for turn in 1.. {
        if page.page_token.is_empty() {
            break;
        }
        assert!(turn < 500, "{request:?} does not end");
        let pod = turn % clients.len();
        page = search(&mut clients[pod], next(request, &page.page_token)).await;
        documents.append(&mut page.documents);
    }
    documents
}

fn keys(documents: &[pb::SearchDocument]) -> Vec<&str> {
    documents.iter().map(|d| d.key.as_str()).collect()
}

/// Sets a hash whose values may be any bytes.
async fn set_bytes(client: &mut Client, key: &str, pairs: &[(&str, &[u8])]) {
    let fields = pairs
        .iter()
        .map(|(name, value)| pb::Field {
            name: (*name).to_owned(),
            value: value.to_vec(),
        })
        .collect();
    client
        .hash_set(pb::HashSetRequest {
            key: key.to_owned(),
            fields,
        })
        .await
        .unwrap();
}

/// Creates the index `ix` over `d:`: a text, a sortable number and a tag.
async fn create_ix(pods: &[Pod]) {
    create_index(
        &pods[0],
        &IndexSpec {
            name: "ix",
            prefixes: &["d:"],
            fields: vec![text("title"), numeric_sortable("price"), tag("cat")],
        },
    )
    .await;
}

/// Keys and sort values that a token could cut, fold or mix up: no text, NUL, bytes that are not
/// UTF-8, one value the start of another, zeros of both signs, extreme numbers and no value at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unusual_keys_and_sort_values_page_like_the_whole() {
    let pods = cluster(PARTITIONS).await;
    create_index(
        &pods[0],
        &IndexSpec {
            name: "odd",
            prefixes: &["k:"],
            fields: vec![
                index_field("name", Type::Text, true),
                index_field("label", Type::Tag, true),
                numeric_sortable("n"),
            ],
        },
    )
    .await;
    let mut clients = clients(&pods).await;
    let ends = [
        "",
        "\0",
        "a",
        "a\0",
        "aa",
        "é",
        "e\u{301}",
        "漢字",
        "😀",
        " ",
        "AFTERTOKEN",
    ];
    let names: [&[u8]; 8] = [
        b"red",
        b"RED",
        b"red\0",
        b"red\xff",
        "réd".as_bytes(),
        "ÉTÉ red".as_bytes(),
        b"red a",
        b"",
    ];
    let numbers: [&[u8]; 8] = [
        b"0",
        b"-0",
        b"1.7e308",
        b"-1.7e308",
        b"1e308",
        b"-1e-308",
        b"9007199254740993",
        b"0.1",
    ];
    let mut count = 0;
    for (i, end) in ends.iter().enumerate() {
        for j in 0..4 {
            let (name, number) = (names[(i + j) % 8], numbers[(i * 3 + j) % 8]);
            let mut pairs = vec![("name", name), ("label", name), ("n", number)];
            // Some have no value to sort by.
            if (i + j).is_multiple_of(5) {
                pairs.truncate(1);
            }
            set_bytes(&mut clients[j % 3], &format!("k:{j}{end}"), &pairs).await;
            count += 1;
        }
    }
    for field in ["name", "label", "n"] {
        for order in [pb::Order::Asc, pb::Order::Desc] {
            let whole = pb::SearchRequest {
                sort_by: sort(field, order),
                with_sort_keys: true,
                ..request("odd", "*", 1000)
            };
            let all = search(&mut clients[0], whole.clone()).await;
            assert_eq!(all.documents.len() as u64, all.total);
            assert!(all.total >= count - 11, "{} of {count}", all.total);
            for size in [1, 3, 7] {
                let small = pb::SearchRequest {
                    limit: Some(pb::SearchLimit {
                        offset: 0,
                        count: size,
                    }),
                    ..whole.clone()
                };
                let pages = paged(&mut clients, &small).await;
                assert_eq!(
                    keys(&pages),
                    keys(&all.documents),
                    "{field} {order:?} {size}"
                );
                assert_eq!(pages, all.documents, "{field} {order:?} {size}");
            }
        }
    }
}

/// No option takes the words of the token for its own, and none is lost on a later page.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_option_at_once_pages_like_the_whole() {
    let pods = cluster(PARTITIONS).await;
    create_ix(&pods).await;
    for i in 0..40 {
        let title = format!("red{} hat number {i}", " big".repeat(i % 3));
        let price = (i % 6).to_string();
        let pairs = [("title", title.as_str()), ("price", &price), ("cat", "a")];
        hash_set(&pods[i % 3], &format!("d:{i:02}"), &pairs).await;
    }
    let mut clients = clients(&pods).await;
    // The value of a parameter is bytes that read as statistics.
    let statistics = ScoreStats::new().encode();
    let ranked = pb::SearchRequest {
        with_scores: true,
        explain_score: true,
        with_sort_keys: true,
        in_fields: vec!["title".into()],
        in_keys: (0..35)
            .map(|i| format!("d:{i:02}"))
            .chain(["__STATS".into(), "PAGETOKEN".into()])
            .collect(),
        filters: vec![pb::NumericFilter {
            field: "price".into(),
            min: Some(pb::Bound {
                kind: Some(pb::bound::Kind::Exclusive(0.0)),
            }),
            max: None,
        }],
        params: [
            ("low".to_owned(), b"1".to_vec()),
            ("__STATS".to_owned(), statistics),
        ]
        .into(),
        dialect: Some(2),
        slop: Some(5),
        in_order: true,
        verbatim: true,
        language: "english".into(),
        timeout_ms: Some(10_000),
        return_fields: vec![pb::ReturnField {
            name: "title".into(),
            alias: "AFTERTOKEN".into(),
        }],
        summarize: Some(pb::Summarize {
            separator: Some("PAGETOKEN".into()),
            ..Default::default()
        }),
        highlight: Some(pb::Highlight {
            open: "AFTERTOKEN".into(),
            close: "PAGETOKEN".into(),
            ..Default::default()
        }),
        ..request("ix", "red hat", 1000)
    };
    let sorted = pb::SearchRequest {
        sort_by: sort("price", pb::Order::Desc),
        ..ranked.clone()
    };
    let plain = pb::SearchRequest {
        with_scores: false,
        explain_score: false,
        ..sorted.clone()
    };
    let by_param = pb::SearchRequest {
        query: "red @price:[$low 5]".into(),
        slop: None,
        in_order: false,
        ..ranked.clone()
    };
    for whole in [ranked, by_param, sorted, plain] {
        let all = search(&mut clients[1], first(&whole)).await;
        assert!(all.documents.len() > 20, "{}", all.documents.len());
        for size in [1, 4] {
            let small = pb::SearchRequest {
                limit: Some(pb::SearchLimit {
                    offset: 0,
                    count: size,
                }),
                ..whole.clone()
            };
            assert_eq!(paged(&mut clients, &small).await, all.documents, "{size}");
        }
    }
}

/// Words that appear between two pages and match the pattern too change neither the score nor the
/// place of the hashes that hold the old ones, to the last digit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn new_words_of_a_pattern_change_no_score_of_a_later_page() {
    let pods = cluster(PARTITIONS).await;
    create_ix(&pods).await;
    for i in 0..45usize {
        // Many words each, so that the order they are added up in would show.
        let words: Vec<String> = (0..12)
            .map(|w| format!("pre{:03}", (i * 7 + w * 31) % 97 * 5))
            .collect();
        let title = words.join(" ");
        hash_set(&pods[i % 3], &format!("d:{i:02}"), &[("title", &title)]).await;
    }
    let mut clients = clients(&pods).await;
    for query in ["pre*", "%pre001%|pre*", "pre* -zzz"] {
        let whole = pb::SearchRequest {
            with_scores: true,
            explain_score: true,
            ..request("ix", query, 1000)
        };
        let all = search(&mut clients[0], whole).await.documents;
        assert!(all.len() >= 45, "{query}");
        let small = pb::SearchRequest {
            with_scores: true,
            explain_score: true,
            ..request("ix", query, 4)
        };
        let mut page = search(&mut clients[0], first(&small)).await;
        let mut got = page.documents;
        for turn in 1..200usize {
            if page.page_token.is_empty() {
                break;
            }
            if turn < 9 {
                for (i, pod) in pods.iter().enumerate() {
                    let title = format!("pre{:03}x{turn} pre{turn}{i}", (turn * 53 + i) % 500);
                    let key = format!("d:new{}{turn}-{i}", query.len());
                    hash_set(pod, &key, &[("title", &title)]).await;
                }
            }
            page = search(&mut clients[turn % 3], next(&small, &page.page_token)).await;
            got.append(&mut page.documents);
        }
        let old: BTreeSet<&str> = keys(&all).into_iter().collect();
        got.retain(|d| old.contains(d.key.as_str()));
        assert_eq!(keys(&got), keys(&all), "{query}");
        assert_eq!(got, all, "{query}");
    }
}

/// The last hash of a page is gone when the next page is asked for, deleted or expired, and so are
/// some that would have followed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_hash_of_a_page_may_be_deleted_or_expire() {
    let requests = [
        pb::SearchRequest {
            sort_by: sort("price", pb::Order::Asc),
            ..request("ix", "*", 3)
        },
        pb::SearchRequest {
            with_scores: true,
            ..request("ix", "red", 3)
        },
    ];
    for small in requests {
        let pods = cluster(PARTITIONS).await;
        create_ix(&pods).await;
        for i in 0..30 {
            let (title, price) = (format!("red{}", " x".repeat(i % 4)), (i % 5).to_string());
            let pairs = [("title", title.as_str()), ("price", price.as_str())];
            hash_set(&pods[i % 3], &format!("d:{i:02}"), &pairs).await;
        }
        let mut clients = clients(&pods).await;
        let whole = pb::SearchRequest {
            limit: Some(pb::SearchLimit {
                offset: 0,
                count: 100,
            }),
            ..small.clone()
        };
        let all = search(&mut clients[0], whole).await.documents;
        let mut page = search(&mut clients[0], first(&small)).await;
        let (mut got, mut gone) = (Vec::new(), BTreeSet::new());
        for turn in 1..100 {
            got.append(&mut page.documents);
            if page.page_token.is_empty() {
                break;
            }
            let last = got.last().unwrap().key.clone();
            let at = all.iter().position(|d| d.key == last).unwrap();
            // The last one, and the one after the next.
            let mut victims = vec![last];
            victims.extend(all.get(at + 2).map(|d| d.key.clone()));
            let client = &mut clients[turn % 3];
            if turn.is_multiple_of(2) {
                let request = pb::KeysRequest {
                    keys: victims.clone(),
                };
                client.delete_keys(request).await.unwrap();
            } else {
                for key in &victims {
                    let request = pb::ExpireKeyRequest {
                        key: key.clone(),
                        seconds: 1,
                    };
                    assert!(
                        client
                            .expire_key(request)
                            .await
                            .unwrap()
                            .into_inner()
                            .applied
                    );
                }
                tokio::time::sleep(Duration::from_millis(1100)).await;
            }
            gone.extend(victims.into_iter().skip(1));
            page = search(&mut clients[(turn + 1) % 3], next(&small, &page.page_token)).await;
        }
        let expected: Vec<_> = all.into_iter().filter(|d| !gone.contains(&d.key)).collect();
        assert_eq!(got, expected);
    }
}

/// A first page may skip rows; the pages after it continue where it ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_first_page_with_an_offset_continues_by_token() {
    let pods = cluster(PARTITIONS).await;
    create_ix(&pods).await;
    for i in 0..25 {
        let pairs = [("title", "red"), ("price", "1")];
        hash_set(&pods[i % 3], &format!("d:{i:02}"), &pairs).await;
    }
    let mut clients = clients(&pods).await;
    for sort_by in [None, sort("price", pb::Order::Desc)] {
        let small = pb::SearchRequest {
            sort_by,
            ..request("ix", "red", 4)
        };
        let jump = pb::SearchRequest {
            limit: Some(pb::SearchLimit {
                offset: 7,
                count: 4,
            }),
            ..first(&small)
        };
        let mut page = search(&mut clients[2], jump).await;
        let mut got = Vec::new();
        for turn in 0..20 {
            assert_eq!(page.total, 25);
            got.append(&mut page.documents);
            if page.page_token.is_empty() {
                break;
            }
            page = search(&mut clients[turn % 3], next(&small, &page.page_token)).await;
        }
        let expected: Vec<String> = (7..25).map(|i| format!("d:{i:02}")).collect();
        assert_eq!(keys(&got), expected);
    }
}

/// An index dropped and made again as it was takes its old tokens; one made otherwise, or under
/// another name behind the same alias, does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_token_outlives_an_index_only_if_it_is_made_again_the_same() {
    let pods = cluster(PARTITIONS).await;
    create_ix(&pods).await;
    for i in 0..20 {
        let title = format!("red{}", " x".repeat(i % 3));
        let pairs = [("title", title.as_str()), ("price", "1")];
        hash_set(&pods[i % 3], &format!("d:{i:02}"), &pairs).await;
    }
    let mut clients = clients(&pods).await;
    let alias = |index: &str| pb::AliasRequest {
        alias: "shown".into(),
        index: index.into(),
    };
    clients[0].add_alias(alias("ix")).await.unwrap();
    let small = pb::SearchRequest {
        with_scores: true,
        ..request("shown", "red", 6)
    };
    let token = search(&mut clients[0], first(&small)).await.page_token;
    let second = search(&mut clients[1], next(&small, &token)).await;
    let drop = pb::DropIndexRequest {
        name: "ix".into(),
        delete_documents: false,
    };
    clients[2].drop_index(drop.clone()).await.unwrap();
    let direct = pb::SearchRequest {
        index: "ix".into(),
        ..next(&small, &token)
    };
    let gone = clients[1].search(direct.clone()).await.unwrap_err();
    assert_eq!(gone.code(), Code::NotFound, "{gone:?}");
    create_ix(&pods).await;
    for client in &mut clients {
        assert_eq!(search(client, direct.clone()).await, second);
    }

    clients[2].drop_index(drop).await.unwrap();
    let fields = |weight| {
        let title = pb::IndexField {
            weight,
            ..text("title")
        };
        vec![title, numeric_sortable("price"), tag("cat")]
    };
    for (name, fields) in [("ix", fields(Some(3.0))), ("ix2", fields(None))] {
        let request = pb::CreateIndexRequest {
            name: name.into(),
            prefixes: vec!["d:".into()],
            fields,
            ..Default::default()
        };
        create_index_request(&pods[1], request).await;
    }
    clients[0].update_alias(alias("ix2")).await.unwrap();
    for client in &mut clients {
        for request in [direct.clone(), next(&small, &token)] {
            let error = client.search(request).await.unwrap_err();
            assert_eq!(error.code(), Code::InvalidArgument, "{error:?}");
        }
    }
}

/// Writers on every pod while others page: the hashes nobody writes come once each, in the order
/// and with the scores of the first page.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writers_neither_hide_nor_repeat_a_steady_hash() {
    let pods = cluster(PARTITIONS).await;
    create_ix(&pods).await;
    for i in 0..60 {
        let title = format!("red{}", " shoe".repeat(i % 4));
        let price = (i % 7).to_string();
        let pairs = [("title", title.as_str()), ("price", price.as_str())];
        hash_set(&pods[i % 3], &format!("d:{i:02}"), &pairs).await;
    }
    let mut readers = clients(&pods).await;
    let stop = Arc::new(AtomicBool::new(false));
    let mut writers = Vec::new();
    for (w, mut client) in clients(&pods).await.into_iter().enumerate() {
        let stop = Arc::clone(&stop);
        writers.push(tokio::spawn(async move {
            let mut n = 0usize;
            while !stop.load(Ordering::Relaxed) {
                let key = format!("d:busy{w}-{}", n % 10);
                let title = format!("red shoe shoe{} hat", n % 50);
                let price = (n % 7).to_string();
                let pairs: [(&str, &[u8]); 2] =
                    [("title", title.as_bytes()), ("price", price.as_bytes())];
                set_bytes(&mut client, &key, &pairs).await;
                if n.is_multiple_of(3) {
                    let request = pb::KeysRequest { keys: vec![key] };
                    client.delete_keys(request).await.unwrap();
                }
                n += 1;
            }
            n
        }));
    }
    let steady = |mut documents: Vec<pb::SearchDocument>| {
        documents.retain(|d| !d.key.contains("busy"));
        documents
    };
    for _ in 0..8 {
        for sort_by in [None, sort("price", pb::Order::Desc)] {
            let scored = sort_by.is_none();
            let small = pb::SearchRequest {
                sort_by,
                with_scores: scored,
                ..request("ix", "red | sho*", 5)
            };
            let got = steady(paged(&mut readers, &small).await);
            let found: BTreeSet<&str> = keys(&got).into_iter().collect();
            assert_eq!((got.len(), found.len()), (60, 60), "scored: {scored}");
            if scored {
                let ordered = got
                    .windows(2)
                    .all(|two| (two[1].score, &two[0].key) < (two[0].score, &two[1].key));
                assert!(ordered, "{got:?}");
            }
        }
    }
    stop.store(true, Ordering::Relaxed);
    for writer in writers {
        assert!(writer.await.unwrap() > 0);
    }
}

/// While fields are added to the index, a chain of pages either ends in one of the two documented
/// errors or shows every hash once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pages_during_alter_index_are_complete_or_refused() {
    let pods = cluster(PARTITIONS).await;
    create_ix(&pods).await;
    for i in 0..60 {
        // The fields to come hold words of the query: each changes every score.
        let title = format!("red{}", " x".repeat(i % 4));
        let mut pairs = vec![("title".to_owned(), title)];
        for f in 0..12 {
            pairs.push((
                format!("extra{f}"),
                format!("red{}", " y".repeat((i * (f + 3)) % 11)),
            ));
        }
        let pairs: Vec<_> = pairs
            .iter()
            .map(|(n, v)| (n.as_str(), v.as_str()))
            .collect();
        hash_set(&pods[i % 3], &format!("d:{i:02}"), &pairs).await;
    }
    let done = Arc::new(AtomicBool::new(false));
    let mut readers = Vec::new();
    for turn in 0..3 {
        let mut clients = clients(&pods).await;
        clients.rotate_left(turn);
        let done = Arc::clone(&done);
        readers.push(tokio::spawn(async move {
            let small = pb::SearchRequest {
                no_content: true,
                ..request("ix", "red", 7)
            };
            let mut complete = 0;
            while !done.load(Ordering::Relaxed) || complete == 0 {
                let mut found = Vec::new();
                let mut reply = clients[0].search(first(&small)).await;
                for turn in 1.. {
                    let page = match reply {
                        Ok(page) => page.into_inner(),
                        Err(error) => {
                            let code = error.code();
                            let known = code == Code::Unavailable
                                || (code == Code::InvalidArgument && turn > 1);
                            assert!(known, "page {turn}: {error:?}");
                            break;
                        }
                    };
                    found.extend(page.documents.into_iter().map(|d| d.key));
                    if page.page_token.is_empty() {
                        let distinct: BTreeSet<_> = found.iter().collect();
                        assert_eq!((found.len(), distinct.len()), (60, 60));
                        complete += 1;
                        break;
                    }
                    let request = next(&small, &page.page_token);
                    reply = clients[turn % 3].search(request).await;
                }
            }
            complete
        }));
    }
    let mut client = typed(&pods[1]).await;
    for f in 0..12 {
        tokio::time::sleep(Duration::from_millis(30)).await;
        let request = pb::AlterIndexRequest {
            name: "ix".into(),
            add_fields: vec![text(&format!("extra{f}"))],
        };
        client.alter_index(request).await.unwrap();
    }
    done.store(true, Ordering::Relaxed);
    for reader in readers {
        assert!(reader.await.unwrap() > 0);
    }
}

/// A pattern of 160,000 words, below the documented 170,000: its token of nearly 4 MiB comes back
/// through every pod and gives the next page.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_token_just_below_the_documented_size_pages_through_any_pod() {
    const HASHES: usize = 64;
    const WORDS: usize = 2_500;
    let pods = cluster(PARTITIONS).await;
    create_ix(&pods).await;
    let mut clients = clients(&pods).await;
    for i in 0..HASHES {
        let words: Vec<String> = (0..WORDS)
            .map(|w| format!("wo{:06}", i * WORDS + w))
            .collect();
        let title = words.join(" ");
        hash_set(&pods[i % 3], &format!("d:{i:02}"), &[("title", &title)]).await;
    }
    let small = pb::SearchRequest {
        no_content: true,
        verbatim: true,
        ..request("ix", "wo*", 30)
    };
    let mut page = search(&mut clients[0], first(&small)).await;
    assert!(page.page_token.len() > 3 << 20, "{}", page.page_token.len());
    let mut found = Vec::new();
    for turn in 1..5 {
        found.extend(page.documents.iter().map(|d| d.key.clone()));
        if page.page_token.is_empty() {
            break;
        }
        let request = next(&small, &page.page_token);
        // Every pod gives the same page, though each sends the token to the other two.
        let again = search(&mut clients[(turn + 1) % 3], request.clone()).await;
        page = search(&mut clients[turn % 3], request).await;
        assert!(again == page, "the pods differ on page {turn}");
    }
    let distinct: BTreeSet<_> = found.iter().collect();
    assert_eq!((found.len(), distinct.len()), (HASHES, HASHES));
}

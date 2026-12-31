//! Calls by key prefix over a partitioned cluster, at the edges: definitions that change while
//! someone searches, pages or reads a cursor, partitions that do not agree on them, aliases, and
//! prefixes with odd bytes.

mod support;

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use rations_server::pb::rations_client::RationsClient;
use rations_server::pb::{self, aggregate_step::Kind as Step, aggregate_value::Kind as Value};
use support::one_pod::{alter_on, drop_on};
use support::typed_seed::{
    create_index, create_index_request, hash_set, numeric, numeric_sortable, tag, text, IndexSpec,
};
use support::{cluster, cluster_known, cluster_recorded, typed, Pod};
use tonic::transport::Channel;
use tonic::Code;

type Client = RationsClient<Channel>;

fn wide() -> IndexSpec<'static> {
    IndexSpec {
        name: "wide",
        prefixes: &["d:"],
        fields: vec![tag("cat"), numeric_sortable("price"), text("title")],
    }
}

fn narrow() -> IndexSpec<'static> {
    IndexSpec {
        name: "narrow",
        prefixes: &["d:"],
        fields: vec![tag("cat")],
    }
}

/// 30 hashes `d:0 … d:29` over every partition: `cat` is `c0 c1 c2`, `price` the number.
async fn fill(pods: &[Pod]) {
    for i in 0..30 {
        let (cat, price) = (format!("c{}", i % 3), i.to_string());
        let pairs = [("cat", &cat[..]), ("price", &price[..]), ("title", "red")];
        hash_set(&pods[i % pods.len()], &format!("d:{i}"), &pairs).await;
    }
}

async fn clients(pods: &[Pod]) -> Vec<Client> {
    let mut clients = Vec::new();
    for pod in pods {
        clients.push(typed(pod).await);
    }
    clients
}

fn by_prefix(prefix: &str, query: &str, count: u64) -> pb::SearchRequest {
    pb::SearchRequest {
        key_prefix: Some(prefix.to_owned()),
        query: query.to_owned(),
        limit: Some(pb::SearchLimit { offset: 0, count }),
        ..Default::default()
    }
}

async fn search(client: &mut Client, request: pb::SearchRequest) -> pb::SearchResponse {
    client.search(request).await.unwrap().into_inner()
}

/// The groups of `cat`, over the keys under `d:`.
fn grouped() -> pb::AggregateRequest {
    let group = pb::AggregateGroupBy {
        fields: vec!["cat".to_owned()],
        reducers: vec![pb::AggregateReducer {
            function: "COUNT".to_owned(),
            args: Vec::new(),
            alias: "n".to_owned(),
        }],
    };
    pb::AggregateRequest {
        key_prefix: Some("d:".to_owned()),
        query: "*".to_owned(),
        steps: vec![pb::AggregateStep {
            kind: Some(Step::GroupBy(group)),
        }],
        ..Default::default()
    }
}

fn cursor(count: u32) -> pb::AggregateCursorRequest {
    pb::AggregateCursorRequest {
        aggregate: Some(grouped()),
        count: Some(count),
        max_idle_ms: None,
    }
}

fn read(index: &str, id: i64) -> pb::CursorReadRequest {
    pb::CursorReadRequest {
        index: index.to_owned(),
        id,
        count: None,
    }
}

/// How many documents the groups of `rows` count together.
fn counted(rows: &[pb::AggregateRow]) -> u64 {
    let counts = rows.iter().flat_map(|row| &row.fields);
    counts
        .filter(|field| field.name == "n")
        .map(|field| match &field.value.as_ref().unwrap().kind {
            Some(Value::Text(n)) => std::str::from_utf8(n).unwrap().parse::<u64>().unwrap(),
            other => panic!("{other:?}"),
        })
        .sum()
}

/// The documents under `d:` as rows with their `cat`: an aggregation without a `group_by`.
fn loaded(query: &str) -> pb::AggregateRequest {
    let load = pb::AggregateLoad {
        all: false,
        fields: vec![pb::ReturnField {
            name: "cat".to_owned(),
            alias: String::new(),
        }],
    };
    pb::AggregateRequest {
        query: query.to_owned(),
        steps: vec![pb::AggregateStep {
            kind: Some(Step::Load(load)),
        }],
        ..grouped()
    }
}

async fn drop_index(client: &mut Client, name: &str) {
    let request = pb::DropIndexRequest {
        name: name.to_owned(),
        delete_documents: false,
    };
    client.drop_index(request).await.unwrap();
}

fn alias(alias: &str, index: &str) -> pb::AliasRequest {
    pb::AliasRequest {
        alias: alias.to_owned(),
        index: index.to_owned(),
    }
}

/// Runs calls by prefix on every pod until `stop`, while the index `narrow` changes: each must
/// answer, and with every document. Gives the names of the indexes that answered.
async fn answers_until(pods: &[Pod], stop: Arc<AtomicBool>) -> BTreeSet<String> {
    let mut clients = clients(pods).await;
    let mut answered = BTreeSet::new();
    let mut turn = 0;
    while !stop.load(Ordering::Relaxed) {
        turn += 1;
        let client = &mut clients[turn % pods.len()];
        let found = client.search(by_prefix("d:", "@cat:{c1}", 30)).await;
        let found = found
            .unwrap_or_else(|e| panic!("search {turn}: {e:?}"))
            .into_inner();
        assert_eq!((found.total, found.documents.len()), (10, 10), "{found:?}");
        answered.insert(found.index);
        let groups = client.aggregate(grouped()).await;
        let groups = groups
            .unwrap_or_else(|e| panic!("aggregation {turn}: {e:?}"))
            .into_inner();
        assert_eq!(groups.rows.len(), 3);
        answered.insert(groups.index);
        let batch = client.aggregate_cursor(cursor(5)).await;
        let batch = batch
            .unwrap_or_else(|e| panic!("cursor {turn}: {e:?}"))
            .into_inner();
        assert_eq!((batch.rows.len(), batch.id), (3, 0));
    }
    answered
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_go_on_while_a_better_index_comes_and_goes() {
    let pods = cluster(3).await;
    create_index(&pods[0], &wide()).await;
    fill(&pods).await;
    let stop = Arc::new(AtomicBool::new(false));
    let changes = async {
        let mut client = typed(&pods[2]).await;
        for _ in 0..60 {
            create_index(&pods[1], &narrow()).await;
            tokio::task::yield_now().await;
            drop_index(&mut client, "narrow").await;
        }
        stop.store(true, Ordering::Relaxed);
    };
    let (answered, ()) = tokio::join!(answers_until(&pods, Arc::clone(&stop)), changes);
    assert!(answered.contains("wide"), "{answered:?}");
}

/// `alter` adds a field on one partition after another. A page token is not given or read while
/// partitions differ, so no page lacks a row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pages_never_mix_two_definitions() {
    let pods = cluster(3).await;
    create_index(&pods[0], &narrow()).await;
    fill(&pods).await;
    let mut clients = clients(&pods).await;
    let paged = pb::SearchRequest {
        with_page_token: true,
        ..by_prefix("d:", "*", 7)
    };
    let first = search(&mut clients[0], paged.clone()).await;
    assert!(!first.page_token.is_empty());
    let next = pb::SearchRequest {
        after: first.page_token,
        ..by_prefix("d:", "*", 7)
    };
    alter_on(&pods[2], "narrow", &[numeric("price")]).await;
    for client in &mut clients {
        for request in [&paged, &next] {
            let refused = client.search(request.clone()).await.unwrap_err();
            assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
        }
    }
}

/// A new priority needs a drop and a create. The next page is that of the same index or an error,
/// never one of the index that is now preferred.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_priority_changed_between_pages_never_moves_them() {
    let pods = cluster(3).await;
    let with_priority = |spec: IndexSpec<'_>, priority| pb::CreateIndexRequest {
        priority,
        ..spec.request()
    };
    create_index_request(&pods[0], with_priority(wide(), i32::MAX)).await;
    create_index_request(&pods[1], with_priority(narrow(), 0)).await;
    fill(&pods).await;
    let mut clients = clients(&pods).await;
    let paged = pb::SearchRequest {
        with_page_token: true,
        ..by_prefix("d:", "*", 7)
    };
    let first = search(&mut clients[0], paged.clone()).await;
    assert_eq!(first.index, "wide");
    let next = pb::SearchRequest {
        after: first.page_token.clone(),
        ..by_prefix("d:", "*", 30)
    };
    for priority in [i32::MIN, i32::MAX] {
        drop_index(&mut clients[1], "wide").await;
        // Without the index no other one goes on.
        let gone = clients[2].search(next.clone()).await.unwrap_err();
        assert_eq!(gone.code(), Code::InvalidArgument, "{gone:?}");
        assert!(gone.message().contains("wide"), "{gone:?}");
        create_index_request(&pods[2], with_priority(wide(), priority)).await;
        for client in &mut clients {
            let fresh = search(client, paged.clone()).await;
            let preferred = if priority > 0 { "wide" } else { "narrow" };
            assert_eq!(fresh.index, preferred);
            match client.search(next.clone()).await {
                Ok(page) => {
                    let page = page.into_inner();
                    assert_eq!(page.index, "wide");
                    let pages = first.documents.iter().chain(&page.documents);
                    let keys: BTreeSet<&str> = pages.map(|d| d.key.as_str()).collect();
                    assert_eq!((keys.len(), page.documents.len()), (30, 23));
                }
                Err(refused) => {
                    assert!(priority < 0, "the same definition again: {refused:?}");
                    assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
                }
            }
        }
    }
}

/// An alias that moves to another index takes neither the calls by prefix nor their cursors along.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cursor_by_prefix_is_read_by_the_name_in_its_reply() {
    let pods = cluster_known(3, true).await;
    create_index(&pods[0], &wide()).await;
    create_index(&pods[0], &narrow()).await;
    fill(&pods).await;
    let mut clients = clients(&pods).await;
    clients[0].add_alias(alias("live", "narrow")).await.unwrap();
    for opened_by in 0..3 {
        let batch = clients[opened_by].aggregate_cursor(cursor(1)).await;
        let batch = batch.unwrap().into_inner();
        assert_eq!((batch.index.as_str(), batch.rows.len()), ("narrow", 1));
        assert_ne!(batch.id, 0);
        // Through the alias, by another pod: the reply still names the index.
        let other = (opened_by + 1) % 3;
        let by_alias = clients[other].cursor_read(read("live", batch.id)).await;
        let by_alias = by_alias.unwrap().into_inner();
        assert_eq!(
            (by_alias.index.as_str(), by_alias.rows.len()),
            ("narrow", 1)
        );
        clients[1]
            .update_alias(alias("live", "wide"))
            .await
            .unwrap();
        let moved = clients[other].cursor_read(read("live", batch.id)).await;
        assert_eq!(moved.unwrap_err().code(), Code::NotFound);
        let rest = clients[other].cursor_read(read(&batch.index, batch.id));
        let rest = rest.await.unwrap().into_inner();
        assert_eq!((rest.index.as_str(), rest.rows.len()), ("narrow", 1));
        clients[2]
            .update_alias(alias("live", "narrow"))
            .await
            .unwrap();
    }
    // An index dropped and made again is another one: its old cursor is gone.
    let batch = clients[1].aggregate_cursor(cursor(1)).await.unwrap();
    let batch = batch.into_inner();
    drop_index(&mut clients[0], "narrow").await;
    create_index(&pods[2], &narrow()).await;
    let gone = clients[2].cursor_read(read("narrow", batch.id)).await;
    assert_eq!(gone.unwrap_err().code(), Code::NotFound);
}

/// Prefixes are text of any kind: spaces, NUL, words of the internal commands, and texts that an
/// error is told by. Only the very same prefix has an index.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn odd_prefixes_are_plain_text() {
    let pods = cluster(3).await;
    let long = "p".repeat(3_000);
    let odd = [
        " ",
        "a b",
        "a",
        "A",
        "\0",
        "a\0b",
        "a\r\nb",
        "é:",
        "e\u{301}:",
        "漢:",
        "😀",
        "*",
        "`",
        "SCHEMA",
        "PRIORITY",
        "FILTER",
        "AFTERTOKEN",
        "__STATS",
        "REFUSED x",
        "TRYAGAIN x",
        "already exists",
        "is damaged",
        "0",
        long.as_str(),
    ];
    let mut clients = clients(&pods).await;
    // Before there is an index over it, each is not found.
    for (i, prefix) in odd.iter().enumerate() {
        let missing = clients[i % 3].search(by_prefix(prefix, "*", 5)).await;
        let missing = missing.unwrap_err();
        assert_eq!(missing.code(), Code::NotFound, "{prefix:.40?}: {missing:?}");
    }
    for (i, prefix) in odd.iter().enumerate() {
        let name = format!("i{i}");
        let spec = IndexSpec {
            name: &name,
            prefixes: &[prefix],
            fields: vec![tag("cat")],
        };
        create_index(&pods[i % 3], &spec).await;
        for n in 0..4 {
            let key = format!("{prefix}~{n}");
            hash_set(&pods[n % 3], &key, &[("cat", &name)]).await;
        }
    }
    for (i, prefix) in odd.iter().enumerate() {
        let query = format!("@cat:{{i{i}}}");
        let found = search(&mut clients[(i + 1) % 3], by_prefix(prefix, &query, 5)).await;
        assert_eq!(found.index, format!("i{i}"), "{prefix:.40?}");
        assert_eq!(found.total, 4, "{prefix:.40?}");
        assert!(found.documents.iter().all(|d| d.key.starts_with(prefix)));
    }
}

/// The empty prefix has the indexes over all keys, written without a prefix or with an empty one,
/// and no index over some keys or over all and more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_empty_prefix_takes_only_an_index_over_all_keys() {
    let pods = cluster(3).await;
    fill(&pods).await;
    create_index(&pods[0], &narrow()).await;
    let mut clients = clients(&pods).await;
    let none = clients[1].search(by_prefix("", "*", 5)).await.unwrap_err();
    assert_eq!(none.code(), Code::NotFound, "{none:?}");
    for (name, prefixes) in [("without", &[][..]), ("empty", &[""][..])] {
        let spec = IndexSpec {
            name,
            prefixes,
            fields: vec![tag("cat")],
        };
        create_index(&pods[1], &spec).await;
        for client in &mut clients {
            let all = search(client, by_prefix("", "*", 5)).await;
            assert_eq!((all.index.as_str(), all.total), (name, 30));
            let some = search(client, by_prefix("d:", "*", 5)).await;
            assert_eq!(some.index, "narrow");
        }
        drop_index(&mut clients[2], name).await;
    }
}

/// The definitions are those of partition 0's master, whatever the pod asked holds itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_first_partition_decides_which_indexes_there_are() {
    let pods = cluster(3).await;
    create_index(&pods[0], &wide()).await;
    create_index(&pods[0], &narrow()).await;
    fill(&pods).await;
    let mut clients = clients(&pods).await;
    // Only partition 0 lacks `narrow`: a drop that is under way.
    drop_on(&pods[0], "narrow").await;
    for client in &mut clients {
        let found = search(client, by_prefix("d:", "@cat:{c1}", 30)).await;
        assert_eq!((found.index.as_str(), found.total), ("wide", 10));
        let batch = client.aggregate_cursor(cursor(2)).await.unwrap();
        assert_eq!(batch.into_inner().index, "wide");
    }
}

/// `alter` adds a field on one partition after another. Until the last has it, the index that had
/// the field before still answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_altered_on_some_partitions_does_not_break_a_call() {
    let pods = cluster(3).await;
    create_index(&pods[0], &wide()).await;
    create_index(&pods[0], &narrow()).await;
    fill(&pods).await;
    let mut clients = clients(&pods).await;
    let ranged = by_prefix("d:", "@price:[10 19]", 30);
    let before = search(&mut clients[0], ranged.clone()).await;
    assert_eq!((before.index.as_str(), before.total), ("wide", 10));
    for (altered, pod) in pods.iter().enumerate() {
        alter_on(pod, "narrow", &[numeric_sortable("price")]).await;
        // Only the definition that every partition has answers.
        let index = if altered < 2 { "wide" } else { "narrow" };
        for client in &mut clients {
            for dialect in [None, Some(2)] {
                let request = pb::SearchRequest {
                    dialect,
                    ..ranged.clone()
                };
                let found = client.search(request).await;
                let found = found
                    .unwrap_or_else(|e| panic!("altered up to {altered}, {dialect:?}: {e:?}"))
                    .into_inner();
                assert_eq!(found.total, 10, "altered up to {altered}: {found:?}");
                assert_eq!(found.index, index, "altered up to {altered}");

                let groups = pb::AggregateRequest {
                    query: ranged.query.clone(),
                    dialect,
                    ..grouped()
                };
                let found = client.aggregate(groups.clone()).await;
                let found = found
                    .unwrap_or_else(|e| panic!("altered up to {altered}, {dialect:?}: {e:?}"))
                    .into_inner();
                assert_eq!((found.index.as_str(), counted(&found.rows)), (index, 10));

                let opened = pb::AggregateCursorRequest {
                    aggregate: Some(groups),
                    ..cursor(2)
                };
                let first = client.aggregate_cursor(opened).await;
                let first = first
                    .unwrap_or_else(|e| panic!("altered up to {altered}, {dialect:?}: {e:?}"))
                    .into_inner();
                assert_eq!(first.index, index);
                let rest = client.cursor_read(read(&first.index, first.id)).await;
                let rest = rest.unwrap().into_inner();
                assert_eq!(counted(&first.rows) + counted(&rest.rows), 10);

                let documents = pb::AggregateRequest {
                    dialect,
                    ..loaded(&ranged.query)
                };
                let found = client.aggregate(documents).await.unwrap().into_inner();
                assert_eq!((found.index.as_str(), found.rows.len()), (index, 10));
            }
        }
    }
}

/// With no other index that can answer, a call by prefix can be sent again. A call by name does not
/// compare the definitions, and a page token never moves to another index.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_another_index_a_half_done_alter_is_unavailable() {
    let pods = cluster(3).await;
    create_index(&pods[0], &narrow()).await;
    fill(&pods).await;
    let mut clients = clients(&pods).await;
    let paged = pb::SearchRequest {
        with_page_token: true,
        ..by_prefix("d:", "*", 7)
    };
    let first = search(&mut clients[0], paged.clone()).await;
    let next = pb::SearchRequest {
        after: first.page_token,
        ..paged.clone()
    };
    alter_on(&pods[1], "narrow", &[numeric("price")]).await;
    for client in &mut clients {
        let refused = [
            client.search(by_prefix("d:", "*", 5)).await.unwrap_err(),
            client.aggregate(grouped()).await.unwrap_err(),
            client.aggregate(loaded("*")).await.unwrap_err(),
            client.aggregate_cursor(cursor(1)).await.unwrap_err(),
        ];
        for refused in refused {
            assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
            assert!(refused.message().contains("definition"), "{refused:?}");
        }
        let by_name = pb::SearchRequest {
            index: "narrow".to_owned(),
            key_prefix: None,
            ..by_prefix("", "*", 5)
        };
        assert_eq!(search(client, by_name).await.total, 30);
        let by_name = pb::AggregateRequest {
            index: "narrow".to_owned(),
            key_prefix: None,
            ..grouped()
        };
        let by_name = client.aggregate(by_name).await.unwrap().into_inner();
        assert_eq!(counted(&by_name.rows), 30);
    }
    // Another index takes the new searches, not the next page.
    create_index(&pods[0], &wide()).await;
    for client in &mut clients {
        assert_eq!(search(client, paged.clone()).await.index, "wide");
        let refused = client.search(next.clone()).await.unwrap_err();
        assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
    }
    // One index changes and the other is missing: sending the call again may still help.
    drop_on(&pods[2], "wide").await;
    for client in &mut clients {
        let refused = client.search(by_prefix("d:", "*", 5)).await.unwrap_err();
        assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
    }
}

/// Once an index is passed over, a word without a field is looked for in the text fields of the
/// indexes left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_word_without_a_field_reads_the_fields_of_the_indexes_left() {
    let pods = cluster(3).await;
    let over = |name, fields| IndexSpec {
        name,
        prefixes: &["d:"],
        fields,
    };
    create_index(&pods[0], &over("wide", vec![text("title"), text("body")])).await;
    create_index(&pods[0], &over("narrow", vec![text("title")])).await;
    for i in 0..12 {
        let pairs = match i % 2 {
            0 => [("title", "red"), ("body", "hat")],
            _ => [("title", "hat"), ("body", "red")],
        };
        hash_set(&pods[i % 3], &format!("d:{i}"), &pairs).await;
    }
    let mut clients = clients(&pods).await;
    for client in &mut clients {
        let both = search(client, by_prefix("d:", "red", 20)).await;
        assert_eq!((both.index.as_str(), both.total), ("wide", 12));
    }
    drop_on(&pods[2], "wide").await;
    for client in &mut clients {
        let title = search(client, by_prefix("d:", "red", 20)).await;
        assert_eq!((title.index.as_str(), title.total), ("narrow", 6));
        // A field by name is never left out: no other index has it.
        let body = client.search(by_prefix("d:", "@body:red", 20)).await;
        assert_eq!(body.unwrap_err().code(), Code::NotFound);
    }
}

/// The page after a token whose index a partition lacks is not found, whatever other index there is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_token_of_an_index_missing_on_a_partition_is_not_found() {
    let pods = cluster(3).await;
    create_index(&pods[0], &wide()).await;
    create_index(&pods[0], &narrow()).await;
    fill(&pods).await;
    let mut clients = clients(&pods).await;
    let paged = pb::SearchRequest {
        with_page_token: true,
        ..by_prefix("d:", "*", 7)
    };
    let first = search(&mut clients[0], paged.clone()).await;
    assert_eq!(first.index, "narrow");
    let next = pb::SearchRequest {
        after: first.page_token,
        ..paged.clone()
    };
    drop_on(&pods[2], "narrow").await;
    for client in &mut clients {
        let gone = client.search(next.clone()).await.unwrap_err();
        assert_eq!(gone.code(), Code::NotFound, "{gone:?}");
        assert!(gone.message().contains("narrow"), "{gone:?}");
        // A search from the start has the other index.
        assert_eq!(search(client, paged.clone()).await.index, "wide");
    }
}

/// A scored search learns that an index is missing when it asks for the statistics, an aggregation
/// without a `group_by` when it fetches the documents: the other index answers both.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scores_and_documents_come_from_the_index_every_partition_has() {
    let (pods, recorder) = cluster_recorded(3).await;
    let slim = IndexSpec {
        name: "slim",
        prefixes: &["d:"],
        fields: vec![text("title")],
    };
    create_index(&pods[0], &wide()).await;
    create_index(&pods[0], &slim).await;
    fill(&pods).await;
    let mut client = typed(&pods[0]).await;
    let scored = pb::SearchRequest {
        with_scores: true,
        ..by_prefix("d:", "@title:red", 30)
    };
    assert_eq!(search(&mut client, scored.clone()).await.index, "slim");
    let documents = loaded("@title:red");
    let before = client.aggregate(documents.clone()).await.unwrap();
    assert_eq!(before.into_inner().index, "slim");
    drop_on(&pods[2], "slim").await;
    recorder.take();
    let found = search(&mut client, scored).await;
    assert_eq!((found.index.as_str(), found.total), ("wide", 30));
    assert!(found.documents.iter().all(|d| d.score > Some(0.0)));
    // Both other partitions were asked twice for statistics, and for parts of `wide` only.
    let asked = recorder.take();
    assert_eq!((asked.statistics, asked.rows.len()), (4, 2), "{asked:?}");
    let rows = client.aggregate(documents).await.unwrap().into_inner();
    assert_eq!((rows.index.as_str(), rows.rows.len()), ("wide", 30));
}

//! A query whose limit passes while it waits for a thread or an index change never begins. Writes
//! that wait keep their behaviour.

mod support;

#[path = "support/altering.rs"]
mod altering;
#[path = "support/query_limits.rs"]
mod query_limits;

use std::sync::mpsc::{self, Sender};
use std::time::{Duration, Instant};

use altering::Altering;
use query_limits::{
    aggregation, aggregation_by_prefix, assert_query_limit, runtime, search, search_by_prefix,
    seed, slow_query, until_idle, Ask, LONG,
};
use rations_server::pb;
use support::typed_seed::hash_get_all;
use support::{cluster, raw, typed};
use tonic::Code;

/// Far more than the limit, and far less than the test holds a query up.
const SOON: Duration = Duration::from_secs(20);

/// Takes the only blocking thread until the sender is dropped.
async fn take_the_thread() -> Sender<()> {
    let (release, released) = mpsc::channel::<()>();
    let (holds, held) = tokio::sync::oneshot::channel();
    tokio::task::spawn_blocking(move || {
        holds.send(()).unwrap();
        let _ = released.recv_timeout(LONG);
    });
    held.await.unwrap();
    release
}

/// Every kind of call for `search` and `groups`, by the name of their index and by its prefix.
fn asks(search: &pb::SearchRequest, groups: &pb::AggregateRequest, prefix: &str) -> [Ask; 6] {
    let by_prefix = aggregation_by_prefix(groups.clone(), prefix);
    [
        Ask::Search(search_by_prefix(search.clone(), prefix)),
        Ask::Search(search.clone()),
        Ask::Aggregate(by_prefix.clone()),
        Ask::Aggregate(groups.clone()),
        Ask::Cursor(by_prefix),
        Ask::Cursor(groups.clone()),
    ]
}

/// [`asks`] on the index of [`altering::seed`].
fn asks_of_goods() -> [Ask; 6] {
    let search = pb::SearchRequest {
        index: "goods".to_owned(),
        ..search("*", None)
    };
    let group = pb::AggregateGroupBy {
        fields: vec!["brand".to_owned()],
        reducers: Vec::new(),
    };
    let groups = pb::AggregateRequest {
        index: "goods".to_owned(),
        steps: vec![pb::AggregateStep {
            kind: Some(pb::aggregate_step::Kind::GroupBy(group)),
        }],
        ..aggregation("*", None)
    };
    asks(&search, &groups, "g:")
}

#[test]
fn queued_work_past_its_limit_does_not_begin() {
    runtime(1).block_on(async {
        let pods = cluster(1).await;
        seed(&pods[0]).await;
        let mut client = typed(&pods[0]).await;
        let slow = slow_query(20);
        let (found, groups) = (search(&slow, None), aggregation(&slow, None));
        for ask in asks(&found, &groups, "s:") {
            let (_, whole) = ask.whole(&mut client).await;
            until_idle(1).await;
            let thread = take_the_thread().await;
            let limited = ask.limited(Some(200));
            let run = tokio::time::timeout(SOON, limited.run(&mut client, None)).await;
            let status = run.expect("it waited for a free thread").unwrap_err();
            assert_query_limit(&status);
            let start = Instant::now();
            drop(thread);
            until_idle(1).await;
            let worked = start.elapsed();
            assert!(worked < whole / 2, "{ask:?} began: {worked:?} of {whole:?}");
        }
        // The pod answers as before.
        let found = Ask::Search(search("word7", None))
            .run(&mut client, None)
            .await;
        assert!(found.is_ok(), "{found:?}");
    });
}

#[test]
fn a_query_does_not_wait_for_an_index_change_past_its_limit() {
    runtime(4).block_on(async {
        let pod = cluster(1).await.remove(0);
        let channel = raw::channel(pod.grpc).await;
        altering::seed(&pod, &channel).await;
        let mut client = typed(&pod).await;
        let change = Altering::start(&pod, &channel).await;
        for ask in asks_of_goods() {
            let limited = ask.limited(Some(200));
            let run = tokio::time::timeout(SOON, limited.run(&mut client, None)).await;
            let status = run.expect("it waited for the index change").unwrap_err();
            assert_query_limit(&status);
        }
        assert!(change.runs());
        change.finish().await;
        for ask in asks_of_goods() {
            let answer = ask.limited(Some(60_000)).run(&mut client, None).await;
            assert!(answer.is_ok(), "{ask:?}: {answer:?}");
        }
    });
}

/// Writes that wait for the thread while their client's deadline passes: each hash has all of its new
/// fields or none of them, and no write is told that a query's limit passed.
#[test]
fn a_write_is_not_stopped_at_the_deadline() {
    runtime(1).block_on(async {
        let pods = cluster(2).await;
        let mut client = typed(&pods[0]).await;
        let fields = |value: &str| -> Vec<pb::Field> {
            let field = |i| pb::Field {
                name: format!("f{i}"),
                value: value.as_bytes().to_vec(),
            };
            (0..20).map(field).collect()
        };
        let keys: Vec<String> = (0..50).map(|i| format!("w:{i}")).collect();
        let entries = |value: &str| {
            let entry = |key: &String| pb::HashEntry {
                key: key.clone(),
                fields: fields(value),
            };
            keys.iter().map(entry).collect()
        };
        let many = |value: &str| pb::HashSetManyRequest {
            entries: entries(value),
        };
        client.hash_set_many(many("old")).await.unwrap();

        let thread = take_the_thread().await;
        let mut one = tonic::Request::new(pb::HashSetRequest {
            key: "one".to_owned(),
            fields: fields("new"),
        });
        one.set_timeout(Duration::from_millis(200));
        let mut all = tonic::Request::new(many("new"));
        all.set_timeout(Duration::from_millis(200));
        let errors = [
            client.hash_set(one).await.map(drop).unwrap_err(),
            client.hash_set_many(all).await.map(drop).unwrap_err(),
        ];
        for status in errors {
            let code = status.code();
            assert!(
                matches!(code, Code::Cancelled | Code::DeadlineExceeded),
                "{status:?}"
            );
            assert_eq!(query_limits::passed(&status), None, "{status:?}");
        }
        drop(thread);

        // A write goes to one partition after another and is not given up with its call.
        let deadline = Instant::now() + LONG;
        let mut waiting = true;
        while waiting {
            assert!(Instant::now() < deadline, "the writes never ended");
            tokio::time::sleep(Duration::from_millis(50)).await;
            waiting = false;
            for key in &keys {
                let found = hash_get_all(&pods[0], key).await;
                let new = found.iter().filter(|(_, value)| value == b"new").count();
                assert!(new == 0 || new == 20, "{key} has {new} of 20 new fields");
                waiting |= new == 0;
            }
        }
        let one = hash_get_all(&pods[0], "one").await;
        assert!(one.is_empty() || one.len() == 20, "{one:?}");
    });
}

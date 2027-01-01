//! Edges of the time limit of a query: limits that pass just as the answer is ready, odd values of
//! the time left between pods, calls that a limit must not touch, and a replica without its master.

mod support;

#[path = "support/cut_pods.rs"]
mod cut_pods;
#[path = "support/query_limits.rs"]
mod query_limits;

use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use cut_pods::{Cluster, Setup};
use futures::future::join_all;
use query_limits::{
    aggregation, assert_query_limit, assert_stops, cursor, long_end, runtime, search, seed,
    slow_query, until_idle, Answer, Ask, LONG, TIME_LEFT,
};
use rations_server::pb::{self, forward_reply::Kind, internal_client::InternalClient};
use support::typed_seed::{create_index, hash_get, hash_set, numeric_sortable, text, IndexSpec};
use support::{cluster, raw, typed, Pod};
use tonic::{Code, Status};

/// An aggregation over 2000 documents, long enough for a limit to pass in any of its steps.
fn middling(timeout_ms: Option<u64>) -> pb::AggregateRequest {
    pb::AggregateRequest {
        query: "@n:[0 1999]".to_owned(),
        ..long_end(true, timeout_ms)
    }
}

/// An index like that of `seed` with 2000 documents only.
async fn seed_few(pod: &Pod) {
    let spec = IndexSpec {
        name: "slow",
        prefixes: &["s:"],
        fields: vec![text("title"), numeric_sortable("n")],
    };
    create_index(pod, &spec).await;
    let entries = (0..2000).map(|i| pb::HashEntry {
        key: format!("s:{i}"),
        fields: [
            ("title", "Straße 東京 common".to_owned()),
            ("n", i.to_string()),
        ]
        .map(|(name, value)| pb::Field {
            name: name.to_owned(),
            value: value.into_bytes(),
        })
        .to_vec(),
    });
    let request = pb::HashSetManyRequest {
        entries: entries.collect(),
    };
    typed(pod).await.hash_set_many(request).await.unwrap();
}

/// Many callers at once, whose limits pass at every moment from the start of the work to its end:
/// each gets the whole answer or the error, and only who got an answer has a cursor.
#[test]
fn a_limit_near_the_end_gives_the_whole_answer_or_the_error() {
    const CALLS: u32 = 100;
    runtime(8).block_on(async {
        let pods = cluster(2).await;
        seed_few(&pods[0]).await;
        let client = typed(&pods[0]).await;
        let ask = Ask::Cursor(middling(None));
        let start = Instant::now();
        let whole = ask.run(&mut client.clone(), None).await.unwrap();
        let took = start.elapsed();
        assert!(matches!(&whole, Answer::Cursor(2000, rows) if rows.len() == 1));

        let (mut given, mut refused) = (1, 0);
        for round in 0..CALLS / 4 {
            // Four at once: the last of each round has all the time it needs.
            let calls = (0..4).map(|at| {
                let limit = match at {
                    3 => LONG,
                    _ => took * (round * 3 + at) / 25,
                };
                let limit = u64::try_from(limit.as_millis()).unwrap().max(1);
                let (ask, mut client) = (ask.limited(Some(limit)), client.clone());
                async move { ask.run(&mut client, None).await }
            });
            for answer in join_all(calls).await {
                match answer {
                    Ok(answer) => {
                        assert!(answer == whole, "a part of the answer");
                        given += 1;
                    }
                    Err(status) => {
                        assert_query_limit(&status);
                        refused += 1;
                    }
                }
            }
        }
        assert!(given > CALLS / 4 && refused > 0, "{given} and {refused}");
        until_idle(8).await;
        // An index may have 128 cursors open on a pod (docs/SPEC.md).
        let mut free = 0;
        let full = loop {
            let request = cursor(middling(None));
            match client.clone().aggregate_cursor(request).await {
                Ok(_) => free += 1,
                Err(status) => break status,
            }
        };
        assert_eq!(full.code(), Code::ResourceExhausted, "{full:?}");
        assert_eq!(free + given, 128, "{refused} calls were refused");
    });
}

/// What `pod` answers to the words of another pod that come with `left` as the time left.
async fn forward(pod: &Pod, words: &[&str], left: &str) -> Result<Kind, Status> {
    let args = words.iter().map(|word| word.as_bytes().to_vec()).collect();
    let mut request = tonic::Request::new(pb::ForwardRequest { args });
    request
        .metadata_mut()
        .insert(TIME_LEFT, left.parse().unwrap());
    let mut client = InternalClient::new(raw::channel(pod.grpc).await);
    let reply = client.forward(request).await?;
    Ok(reply.into_inner().kind.unwrap())
}

#[test]
fn only_a_time_left_that_reads_as_one_limits_a_part() {
    runtime(4).block_on(async {
        let pod = cluster(1).await.remove(0);
        seed_few(&pod).await;
        let commands: [&[&str]; 3] = [
            &["FT._PARTS", "slow", "common"],
            &["FT._STATS", "slow", "common"],
            &["FT._APARTS", "slow", "*", "GROUPBY", "1", "@n"],
        ];
        for words in commands {
            let whole = forward(&pod, words, "60000000").await.unwrap();
            assert!(matches!(whole, Kind::Bulk(_)), "{words:?}: {whole:?}");
            // The largest number must not overflow; what is no number is no limit.
            for left in [
                "18446744073709551615",
                "18446744073709551616",
                "-1",
                "1.5",
                "",
                "soon",
            ] {
                let answer = forward(&pod, words, left).await.unwrap();
                assert!(answer == whole, "{words:?} with {left:?}");
            }
            match forward(&pod, words, "0").await {
                Err(status) => assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}"),
                Ok(Kind::Error(text)) => assert!(text.starts_with(b"TIMEOUT "), "{text:?}"),
                Ok(_) => panic!("{words:?} answered without any time"),
            }
        }
    });
}

/// A limit is for queries: a write or a read of a hash that comes with a time left is done.
#[test]
fn a_time_left_does_not_touch_writes_or_hashes() {
    runtime(4).block_on(async {
        let pod = cluster(1).await.remove(0);
        hash_set(&pod, "h", &[("a", "1")]).await;
        let created = forward(
            &pod,
            &["FT.CREATE", "new", "PREFIX", "1", "h", "SCHEMA", "a", "TAG"],
            "0",
        );
        assert_eq!(created.await.unwrap(), Kind::Simple("OK".to_owned()));
        let mut client = typed(&pod).await;
        let names = client.list_indexes(pb::ListIndexesRequest {}).await;
        assert_eq!(names.unwrap().into_inner().names, ["new"]);
        let set = forward(&pod, &["HSET", "h", "b", "2"], "0").await.unwrap();
        assert_eq!(set, Kind::Integer(1));
        assert_eq!(hash_get(&pod, "h", "b").await, Some(b"2".to_vec()));
        let read = forward(&pod, &["HLEN", "h"], "0").await.unwrap();
        assert_eq!(read, Kind::Integer(2));
    });
}

/// Words that an analyzer splits are read on a blocking thread too, before any partition is asked.
#[test]
fn a_text_that_waits_for_a_thread_ends_at_the_limit() {
    runtime(1).block_on(async {
        let pod = cluster(1).await.remove(0);
        seed_few(&pod).await;
        let mut client = typed(&pod).await;
        let words = pb::TextQuery {
            words: "straße 東京".to_owned(),
            ..Default::default()
        };
        let ask = Ask::Search(pb::SearchRequest {
            text: Some(words),
            ..search("*", None)
        });
        let whole = ask.run(&mut client, None).await.unwrap();
        assert!(matches!(&whole, Answer::Search(found) if found.total == 2000));

        let (release, released) = mpsc::channel::<()>();
        let (holds, held) = tokio::sync::oneshot::channel();
        tokio::task::spawn_blocking(move || {
            holds.send(()).unwrap();
            let _ = released.recv_timeout(LONG);
        });
        held.await.unwrap();
        let limited = ask.limited(Some(200));
        let run = tokio::time::timeout(Duration::from_secs(20), limited.run(&mut client, None));
        let status = run.await.expect("it waited for a thread").unwrap_err();
        assert_query_limit(&status);
        drop(release);
        let again = ask.limited(Some(60_000)).run(&mut client, None).await;
        assert!(again.unwrap() == whole);
    });
}

/// While no master leads, a replica answers in its place: under the same limit.
#[test]
fn a_replica_that_stands_in_obeys_the_limit() {
    const THREADS: usize = 4;
    runtime(THREADS).block_on(async {
        let cluster = Cluster::start(&Setup::new(2, false, Duration::from_millis(1500))).await;
        let pod = |at: usize| Pod {
            node: Arc::clone(&cluster.pods[at].node),
            grpc: cluster.pods[at].addr(),
        };
        seed(&pod(0)).await;
        cluster.replicated().await;
        cluster.lease.hold_back();
        cluster.pods[0].die();
        let replica = pod(1);
        let mut client = typed(&replica).await;
        let small = Ask::Search(search("word7", Some(60_000)));
        let deadline = Instant::now() + LONG;
        while small.run(&mut client, None).await.is_err() {
            assert!(Instant::now() < deadline, "no replica ever stood in");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        for ask in [
            Ask::Search(search(&slow_query(20), None)),
            Ask::Aggregate(aggregation("*", None)),
        ] {
            assert_stops(&mut client, &ask, THREADS).await;
        }
        assert!(small.run(&mut client, None).await.is_ok());
        assert_eq!(cluster.successor(), None, "the replica leads");
    });
}

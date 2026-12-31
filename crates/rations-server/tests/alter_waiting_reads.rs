//! Hash reads and the internal reads of the indexes wait for an index change without a blocking
//! thread; reads that need no index lock do not wait at all.

#[path = "support/altering.rs"]
mod altering;
mod support;

use std::time::{Duration, Instant};

use altering::{ask, get, runtime, seed, wait_together, Altering, LIMIT};
use rations_server::pb::forward_reply::Kind;
use rations_server::pb::{self, admin_client::AdminClient, data_client::DataClient};
use support::{cluster, cluster_with, raw::channel};
use tonic::{Code, Status};

#[test]
fn hash_reads_wait_for_an_alter_without_a_blocking_thread() {
    let answers = wait_together(
        &[
            &["HGET", "g:2", "size"],
            &["EXISTS", "g:1", "g:2", "none"],
            &["HMGET", "g:1", "brand", "none"],
            &["HLEN", "g:3"],
            &["TTL", "g:1"],
            &["HGET", "none", "size"],
        ],
        2,
    );
    assert_eq!(answers[0], Kind::Bulk(b"2".to_vec()));
    assert_eq!(answers[1], Kind::Integer(2));
    assert_eq!(answers[3], Kind::Integer(2));
    assert_eq!(answers[4], Kind::Integer(-1));
    assert_eq!(answers[5], Kind::Null(true));
}

#[test]
fn index_reads_wait_for_an_alter_without_a_blocking_thread() {
    let answers = wait_together(
        &[
            &["FT._COUNT", "goods"],
            &["FT._DEF", "goods"],
            &["FT._DEFS"],
            &["FT._LIST"],
            &["FT._SIZE", "goods"],
            &["FT._TAGVALS", "goods", "brand"],
            &["FT._ALTERCHECK", "goods", "SCHEMA", "ADD", "colour", "TAG"],
            &[
                "FT._CHECK",
                "other",
                "ON",
                "HASH",
                "PREFIX",
                "1",
                "o:",
                "SCHEMA",
                "f",
                "TAG",
            ],
            &["FT._SYNCHECK", "goods", "makers", "firm"],
            &["FT._SYNHAS", "goods", "makers"],
            &["FT._ALIASCHECK", "aliasdel", "wares"],
        ],
        1,
    );
    assert_eq!(answers[0], Kind::Integer(3));
    let Kind::Bulk(definition) = &answers[1] else {
        panic!("{:?}", answers[1]);
    };
    let added = definition.windows(4).any(|word| word == b"size");
    assert!(added, "the definition from before the change");
    assert_eq!(answers[9], Kind::Integer(1));
}

/// The reads that take no index lock answer while the index is changed.
#[test]
fn reads_without_the_index_lock_do_not_wait_for_an_alter() {
    // Enough threads for the reads that wait on one.
    runtime(16).block_on(async {
        let pod = cluster(1).await.remove(0);
        let channel = channel(pod.grpc).await;
        seed(&pod, &channel).await;
        let items = || "items".to_owned();
        let collection = pb::CreateCollectionRequest {
            name: items(),
            ..Default::default()
        };
        let mut admin = AdminClient::new(channel.clone());
        admin.create_collection(collection).await.unwrap();
        let mut data = DataClient::new(channel.clone());
        let record = pb::InsertRequest {
            collection: items(),
            key: "k".to_owned(),
            ..Default::default()
        };
        data.insert(record).await.unwrap();
        let altering = Altering::start(&pod, &channel).await;

        let reads = async {
            let key = || "k".to_owned();
            let request = pb::GetRequest {
                collection: items(),
                key: key(),
                ..Default::default()
            };
            assert!(data.get(request).await.unwrap().into_inner().found);
            let request = pb::ExistsRequest {
                collection: items(),
                key: key(),
                ..Default::default()
            };
            assert!(data.exists(request).await.unwrap().into_inner().exists);
            let request = pb::TtlRequest {
                collection: items(),
                key: key(),
                ..Default::default()
            };
            data.ttl(request).await.unwrap();
            let request = pb::CountRequest {
                collection: items(),
                ..Default::default()
            };
            assert_eq!(data.count(request).await.unwrap().into_inner().count, 1);
            let request = pb::QueryRequest {
                collection: items(),
                ..Default::default()
            };
            data.query(request).await.unwrap();
            let target = ask(&channel, "FT._ALIAS wares").await.unwrap();
            assert_eq!(target, Some(Kind::Bulk(b"goods".to_vec())));
            let room = ask(&channel, "FT._ROOM more").await.unwrap();
            assert_eq!(room, Some(Kind::Simple("OK".to_owned())));
            // There is no such cursor; that is an answer too.
            let _ = ask(&channel, "FT._CURSOR READ goods 1").await;
            ask(&channel, "_KEYS *").await.unwrap();
        };
        let answered = tokio::time::timeout(Duration::from_secs(20), reads).await;
        assert!(altering.runs());
        altering.finish().await;
        assert!(answered.is_ok(), "a read waited for the change");
    });
}

/// A read that waits counts under the limit of calls. One that is given up while it waits ends, so
/// its place is free before the change is over.
#[test]
fn a_waiting_read_keeps_its_place_until_it_is_given_up() {
    runtime(16).block_on(async {
        let mut pods = cluster_with(1, false, |_, node| node.with_max_calls(1)).await;
        let pod = pods.remove(0);
        let channel = channel(pod.grpc).await;
        seed(&pod, &channel).await;
        let altering = Altering::start(&pod, &channel).await;
        let to = channel.clone();
        let waiting = tokio::spawn(async move { get(&to, "g:1", "size").await });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!waiting.is_finished());
        // Refused for its missing fields if it is taken, and it waits for nothing.
        let probe = || async {
            let nothing = pb::HashSetRequest {
                key: "h".to_owned(),
                fields: Vec::new(),
            };
            let mut client = pb::rations_client::RationsClient::new(channel.clone());
            client.hash_set(nothing).await.unwrap_err().code()
        };
        assert_eq!(probe().await, Code::ResourceExhausted);
        waiting.abort();
        assert!(waiting.await.unwrap_err().is_cancelled());
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut code = probe().await;
        while code == Code::ResourceExhausted && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
            code = probe().await;
        }
        assert!(altering.runs());
        altering.finish().await;
        assert_eq!(code, Code::InvalidArgument, "the place was not given back");
        let read = tokio::time::timeout(LIMIT, get(&channel, "g:1", "size")).await;
        let read: Result<_, Status> = read.unwrap();
        assert_eq!(read.unwrap(), Some(b"1".to_vec()));
    });
}

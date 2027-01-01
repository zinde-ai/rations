//! A passed `timeout_ms` ends a search and an aggregation, and the work of every partition for it.

mod support;

#[path = "support/query_limits.rs"]
mod query_limits;

use query_limits::{aggregation, assert_stops, long_end, runtime, search, seed, slow_query, Ask};
use support::{cluster, typed};
use tonic::Code;

const PARTITIONS: u32 = 3;

/// Runs each of `asks` against the first pod of a cluster that holds the slow index.
fn all_stop(partitions: u32, asks: &[Ask]) {
    let threads = partitions as usize + 1;
    runtime(threads).block_on(async {
        let pods = cluster(partitions).await;
        seed(&pods[0]).await;
        let mut client = typed(&pods[0]).await;
        for ask in asks {
            assert_stops(&mut client, ask, threads).await;
        }
    });
}

#[test]
fn a_search_stops_at_its_time_limit() {
    all_stop(1, &[Ask::Search(search(&slow_query(20), None))]);
}

#[test]
fn an_aggregation_stops_at_its_time_limit() {
    // The groups of a partition, then what only comes after them, for groups and for documents.
    all_stop(
        1,
        &[
            Ask::Aggregate(aggregation("*", None)),
            Ask::Aggregate(long_end(false, None)),
            Ask::Aggregate(long_end(true, None)),
        ],
    );
}

#[test]
fn every_partition_stops_at_the_time_limit() {
    all_stop(
        PARTITIONS,
        &[
            Ask::Search(search(&slow_query(60), None)),
            Ask::Aggregate(aggregation(&slow_query(20), None)),
            Ask::Aggregate(long_end(true, None)),
        ],
    );
}

/// A limit that no time can hold is refused as before, and 0 is none.
#[test]
fn the_ends_of_the_range_keep_their_meaning() {
    runtime(4).block_on(async {
        let pods = cluster(2).await;
        seed(&pods[0]).await;
        let mut client = typed(&pods[1]).await;
        for ask in [
            Ask::Search(search("common", None)),
            Ask::Aggregate(aggregation("common", None)),
            Ask::Cursor(aggregation("common", None)),
        ] {
            let free = ask.run(&mut client, None).await.unwrap();
            let zero = ask.limited(Some(0)).run(&mut client, None).await.unwrap();
            assert!(zero == free, "0 changed the answer");
            let largest = ask.limited(Some(i64::MAX as u64));
            let largest = largest.run(&mut client, None).await.unwrap();
            assert!(largest == free, "the largest limit changed the answer");
            let above = ask.limited(Some(i64::MAX as u64 + 1));
            let refused = above.run(&mut client, None).await.unwrap_err();
            assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
        }
    });
}

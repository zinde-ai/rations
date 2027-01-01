//! Opening a cursor, and the calls by key prefix, obey `timeout_ms`; reading on does not.

mod support;

#[path = "support/query_limits.rs"]
mod query_limits;

use std::time::Duration;

use query_limits::{
    aggregation, aggregation_by_prefix, assert_stops, cursor, long_end, runtime, search,
    search_by_prefix, seed, slow_query, Ask, Client,
};
use rations_server::pb;
use support::{cluster, typed};
use tonic::{Code, Status};

/// How many cursors an index may have open on a pod (docs/SPEC.md).
const MOST_CURSORS: usize = 128;

/// Opens a cursor over six documents.
async fn open_small(
    client: &mut Client,
    timeout_ms: Option<u64>,
) -> Result<pb::CursorBatchResponse, Status> {
    let request = pb::AggregateRequest {
        query: "@n:[0 5]".to_owned(),
        ..long_end(true, timeout_ms)
    };
    let reply = client.aggregate_cursor(cursor(request)).await?;
    Ok(reply.into_inner())
}

#[test]
fn a_cursor_and_prefix_query_obey_the_limit() {
    const THREADS: usize = 3;
    runtime(THREADS).block_on(async {
        let pods = cluster(2).await;
        seed(&pods[0]).await;
        let mut client = typed(&pods[0]).await;
        let groups = aggregation("*", None);
        for ask in [
            Ask::Cursor(groups.clone()),
            Ask::Cursor(long_end(true, None)),
            Ask::Cursor(aggregation_by_prefix(groups.clone(), "s:")),
            Ask::Aggregate(aggregation_by_prefix(groups, "s:")),
            Ask::Search(search_by_prefix(search(&slow_query(40), None), "s:")),
        ] {
            assert_stops(&mut client, &ask, THREADS).await;
        }
        // Each cursor above was opened twice without a passed limit, and once with one. Only the
        // first two are open: every other place is free.
        let opened = 3 * 2;
        for at in opened..MOST_CURSORS {
            let batch = open_small(&mut client, None).await;
            let batch = batch.unwrap_or_else(|status| panic!("cursor {at}: {status:?}"));
            assert_ne!(batch.id, 0);
        }
        let full = open_small(&mut client, None).await.unwrap_err();
        assert_eq!(full.code(), Code::ResourceExhausted, "{full:?}");
    });
}

#[test]
fn reading_an_open_cursor_has_no_query_limit() {
    runtime(3).block_on(async {
        let pods = cluster(2).await;
        seed(&pods[0]).await;
        let mut client = typed(&pods[0]).await;
        let opening = 3_000;
        let first = open_small(&mut client, Some(opening)).await.unwrap();
        assert_ne!(first.id, 0);
        assert_eq!(first.rows.len(), 1);
        tokio::time::sleep(Duration::from_millis(opening + 100)).await;
        // Through the other pod too, which passes the call on.
        for pod in &pods {
            let mut client = typed(pod).await;
            let read = pb::CursorReadRequest {
                index: "slow".to_owned(),
                id: first.id,
                count: Some(2),
            };
            let batch = client.cursor_read(read).await.unwrap().into_inner();
            assert_eq!(batch.rows.len(), 2);
            assert_eq!(batch.id, first.id);
        }
    });
}

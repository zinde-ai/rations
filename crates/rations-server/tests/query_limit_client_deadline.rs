//! Without a `timeout_ms` the deadline of the client's call ends the work; with both, the earlier.

mod support;

#[path = "support/query_limits.rs"]
mod query_limits;

use std::time::{Duration, Instant};

use query_limits::{
    aggregation, assert_client_deadline, assert_query_limit, cut_off, early, runtime, search, seed,
    slow_query, until_idle, Ask, Client,
};
use support::{cluster, typed};
use tonic::Status;

const PARTITIONS: u32 = 3;
const THREADS: usize = 4;

/// Makes the call with the deadline `client` and gives the server's own error. The connection layer
/// gives a call up 20 ms after the server does, so on a busy machine a try may be lost.
async fn refused(to: &mut Client, ask: &Ask, client: Duration, whole: Duration) -> Status {
    for _ in 0..5 {
        let start = Instant::now();
        let status = ask.run(to, Some(client)).await.unwrap_err();
        until_idle(THREADS).await;
        let idle = start.elapsed();
        assert!(
            idle < whole * 2 / 3,
            "a pod worked on for {idle:?}, a whole query takes {whole:?}"
        );
        if !cut_off(&status) {
            return status;
        }
    }
    panic!("the error of the server never arrived before the connection layer gave up");
}

fn asks() -> [Ask; 3] {
    [
        Ask::Search(search(&slow_query(60), None)),
        Ask::Aggregate(aggregation(&slow_query(20), None)),
        Ask::Cursor(aggregation(&slow_query(20), None)),
    ]
}

#[test]
fn work_ends_at_the_deadline_of_the_client() {
    runtime(THREADS).block_on(async {
        let pods = cluster(PARTITIONS).await;
        seed(&pods[0]).await;
        let mut client = typed(&pods[0]).await;
        for ask in asks() {
            let (_, whole) = ask.whole(&mut client).await;
            for none in [None, Some(0)] {
                let ask = ask.limited(none);
                let status = refused(&mut client, &ask, early(whole), whole).await;
                assert_client_deadline(&status);
            }
        }
    });
}

#[test]
fn the_earlier_query_limit_wins() {
    runtime(THREADS).block_on(async {
        let pods = cluster(PARTITIONS).await;
        seed(&pods[0]).await;
        let mut client = typed(&pods[0]).await;
        for ask in asks() {
            let (_, whole) = ask.whole(&mut client).await;
            let limit = early(whole);
            let late = Duration::from_secs(600);
            let own = ask.limited(Some(u64::try_from(limit.as_millis()).unwrap()));
            assert_query_limit(&refused(&mut client, &own, late, whole).await);
            let own = ask.limited(Some(u64::try_from(late.as_millis()).unwrap()));
            assert_client_deadline(&refused(&mut client, &own, limit, whole).await);
        }
    });
}

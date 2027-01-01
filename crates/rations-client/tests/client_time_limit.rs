//! A passed time limit over the client: the server's error comes back after one try, and a program
//! can tell a passed `timeout_ms` from a pod that did not answer in time.

mod support;

use std::sync::mpsc::{self, Sender};
use std::time::{Duration, Instant};

use rations_client::{
    AggregateOptions, Client, ClientConfig, Error, IndexDefinition, IndexField, Reduce,
    SearchOptions,
};
use tonic::Code;

const LIMIT_MS: u64 = 1_500;

/// Takes the only blocking thread of the pods until the sender is dropped, so that no query ends.
async fn take_the_thread() -> Sender<()> {
    let (release, released) = mpsc::channel::<()>();
    let (holds, held) = tokio::sync::oneshot::channel();
    tokio::task::spawn_blocking(move || {
        holds.send(()).unwrap();
        let _ = released.recv_timeout(Duration::from_secs(120));
    });
    held.await.unwrap();
    release
}

/// Each kind of query with the limit `ms`, if given: its name and its error.
async fn errors(client: &Client, ms: Option<u64>) -> Vec<(&'static str, Error, Duration)> {
    let (mut search, mut aggregate) = (SearchOptions::new(), AggregateOptions::new());
    aggregate = aggregate.group_by(&["cat"], &[Reduce::count().alias("n")]);
    if let Some(ms) = ms {
        (search, aggregate) = (search.timeout_ms(ms), aggregate.timeout_ms(ms));
    }
    let mut all = Vec::new();
    let start = Instant::now();
    let error = client.search("shop", "*", &search).await.unwrap_err();
    all.push(("search", error, start.elapsed()));
    let start = Instant::now();
    let error = client.aggregate("shop", "*", &aggregate).await.unwrap_err();
    all.push(("aggregate", error, start.elapsed()));
    all
}

#[test]
fn a_time_limit_is_not_retried() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let pods = support::cluster(2).await;
        let connect = |timeout| {
            let pods = pods.iter().map(ToString::to_string);
            Client::connect(ClientConfig::new(pods).timeout(timeout))
        };
        let client = connect(Duration::from_secs(60)).await.unwrap();
        let shop = IndexDefinition::new("shop")
            .prefix("item:")
            .field(IndexField::tag("cat"));
        client.create_index(&shop).await.unwrap();

        let thread = take_the_thread().await;
        for (call, error, took) in errors(&client, Some(LIMIT_MS)).await {
            assert_eq!(error.code(), Code::DeadlineExceeded, "{call}: {error}");
            assert!(error.message().contains("timeout_ms"), "{call}: {error}");
            assert!(error.is_query_timeout(), "{call}: {error}");
            // A second try would have the whole limit again.
            assert!(took >= Duration::from_millis(LIMIT_MS), "{call}: {took:?}");
            assert!(
                took < Duration::from_millis(2 * LIMIT_MS),
                "{call}: {took:?}"
            );
        }
        // The time of the client's call, whether the pod or the client sees it first.
        let hasty = connect(Duration::from_millis(300)).await.unwrap();
        for limit in [None, Some(60_000)] {
            for (call, error, _) in errors(&hasty, limit).await {
                assert_eq!(error.code(), Code::DeadlineExceeded, "{call}: {error}");
                assert!(!error.is_query_timeout(), "{call}: {error}");
            }
        }
        drop(thread);
        let generous = SearchOptions::new().timeout_ms(60_000);
        let found = client.search("shop", "*", &generous).await.unwrap();
        assert_eq!(found.total, 0);
    });
    assert!(!Error::new(Code::DeadlineExceeded, "timeout_ms").is_query_timeout());
}

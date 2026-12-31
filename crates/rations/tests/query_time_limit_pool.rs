//! A query with a time limit does not wait for worker threads that other work keeps busy.
//! In its own file: it blocks the pool that every test of a program shares.

use std::num::NonZeroUsize;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use rations::db::Config;
use rations::engine::{AggregateOptions, IndexDefinition, IndexField, Rations, SearchOptions};
use rations::lock::write_session;
use rations::query::Order;

#[test]
fn a_busy_pool_does_not_hold_a_limited_query_back() {
    let engine = Rations::new(Config {
        shards_per_collection: NonZeroUsize::new(8).unwrap(),
        ..Config::default()
    });
    engine
        .create_index(
            &IndexDefinition::new("timed")
                .prefix("item:")
                .field(IndexField::text("title"))
                .field(IndexField::numeric("price").sortable()),
        )
        .unwrap();
    for i in 0..100 {
        let price = i.to_string();
        engine
            .hash_set(
                &format!("item:{i}"),
                &[("title", b"red"), ("price", price.as_bytes())],
            )
            .unwrap();
    }

    // Occupy every pool thread until the queries have answered.
    let workers = rayon::current_num_threads();
    let (started, running) = mpsc::channel();
    let mut releases = Vec::new();
    for _ in 0..workers {
        let started = started.clone();
        let (release, released) = mpsc::channel::<()>();
        releases.push(release);
        rayon::spawn(move || {
            started.send(()).unwrap();
            let _ = released.recv();
        });
    }
    for _ in 0..workers {
        running.recv_timeout(Duration::from_secs(10)).unwrap();
    }

    let queries = |ms: u64| {
        let search = SearchOptions::new().timeout_ms(ms);
        [
            engine
                .search("timed", "*", &search.clone().sort_by("price", Order::Desc))
                .map(|r| r.total),
            engine
                .search("timed", "red", &search.clone().with_scores())
                .map(|r| r.total),
            engine
                .aggregate(
                    "timed",
                    "*",
                    &AggregateOptions::new().load_all().timeout_ms(ms),
                )
                .map(|r| r.rows.len() as u64),
        ]
        .map(|result| result.map_err(|error| format!("{error:?}")))
    };
    let (done, completed) = mpsc::channel();
    let (held, ready) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    thread::scope(|scope| {
        let (engine, queries) = (&engine, &queries);
        let free = done.clone();
        scope.spawn(move || free.send(queries(30_000)));
        // All shards free: the calling thread does the work itself.
        let free = completed.recv_timeout(Duration::from_secs(5));
        scope.spawn(move || {
            write_session(move || {
                engine.hash_set("item:0", &[("title", b"red")]).unwrap();
                held.send(()).unwrap();
                let _ = released.recv();
            });
        });
        ready.recv().unwrap();
        scope.spawn(move || done.send(queries(50)));
        let stopped = completed.recv_timeout(Duration::from_secs(5));
        // Release before the checks, so that a failure does not hang the test.
        let _ = release.send(());
        releases.clear();

        for total in free.expect("the queries waited for the pool") {
            assert_eq!(total.unwrap(), 100);
        }
        for result in stopped.expect("the queries waited for the pool") {
            assert_eq!(result.unwrap_err(), "QueryTimeout(50)");
        }
    });
}

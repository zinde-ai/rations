//! Shard waits use the public Rust query deadline.

use std::num::NonZeroUsize;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use rations::db::Config;
use rations::engine::{AggregateOptions, IndexDefinition, IndexField, Rations, SearchOptions};
use rations::lock::write_session;
use rations::query::Order;

#[test]
fn waiting_for_a_shard_counts_towards_the_limit() {
    let engine = Rations::new(Config {
        shards_per_collection: NonZeroUsize::new(8).unwrap(),
        ..Config::default()
    });
    engine
        .create_index(
            &IndexDefinition::new("timed")
                .prefix("item:")
                .field(IndexField::numeric("price").sortable()),
        )
        .unwrap();
    for (key, price) in [("item:low", &b"1"[..]), ("item:high", &b"2"[..])] {
        engine.hash_set(key, &[("price", price)]).unwrap();
    }
    let search = SearchOptions::new().sort_by("price", Order::Desc);
    let sorted = || {
        let result = engine.search("timed", "*", &search).unwrap();
        assert_eq!(result.total, 2);
        let keys: Vec<_> = result
            .documents
            .iter()
            .map(|doc| doc.key.as_str())
            .collect();
        assert_eq!(keys, ["item:high", "item:low"]);
    };
    sorted();

    let (held, ready) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let (done, completed) = mpsc::channel();
    let ms = 50;
    thread::scope(|scope| {
        let engine = &engine;
        scope.spawn(move || {
            write_session(move || {
                engine.hash_set("item:low", &[("price", b"1")]).unwrap();
                held.send(()).unwrap();
                let _ = released.recv();
            });
        });
        ready.recv().unwrap();
        let search = &search;
        scope.spawn(move || {
            let search = engine.search("timed", "*", &search.clone().timeout_ms(ms));
            let aggregate = engine.aggregate(
                "timed",
                "*",
                &AggregateOptions::new().load_all().timeout_ms(ms),
            );
            let _ = done.send((search, aggregate));
        });
        let results = completed.recv_timeout(Duration::from_secs(2));
        let _ = release.send(());

        let (search, aggregate) =
            results.expect("query waited for the writer to release the shard");
        for error in [search.unwrap_err(), aggregate.unwrap_err()] {
            assert_eq!(format!("{error:?}"), format!("QueryTimeout({ms})"));
        }
    });
    sorted();
}

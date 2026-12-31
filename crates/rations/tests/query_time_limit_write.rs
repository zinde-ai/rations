//! Writes can proceed after a search deadline expires.

mod query_time_limit_data;

use std::num::NonZeroUsize;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use query_time_limit_data::{populated, ROWS};
use rations::engine::SearchOptions;
use rations::query::Order;
use rations::Error;

#[test]
fn a_stopped_search_holds_no_lock() {
    let workers = rayon::ThreadPoolBuilder::new()
        .num_threads(4)
        .build()
        .unwrap();
    for shards in [1, 8] {
        let engine = populated(NonZeroUsize::new(shards).unwrap());
        let search = SearchOptions::new()
            .sort_by("price", Order::Desc)
            .limit(0, ROWS)
            .timeout_ms(1);
        let error = workers
            .install(|| engine.search("timed", "*", &search))
            .unwrap_err();
        assert!(
            matches!(error, Error::QueryTimeout(1)),
            "{shards} shards: {error}"
        );

        // Write the same keys that the query read, spread across the configured shards.
        let (done, result) = mpsc::channel();
        let writer = thread::spawn(move || {
            for n in 0..256 {
                engine
                    .hash_set(&format!("item:{n}"), &[("cat", b"after")])
                    .unwrap();
            }
            done.send(engine).unwrap();
        });
        let engine = result
            .recv_timeout(Duration::from_secs(2))
            .expect("writes could not finish after the timeout");
        writer.join().unwrap();
        let changed = engine
            .search("timed", "@cat:{after}", &SearchOptions::new())
            .unwrap();
        assert_eq!(changed.total, 256);
    }
}

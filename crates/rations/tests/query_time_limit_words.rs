//! Scoring a pattern looks at every word it found for each record, so a pattern that finds many
//! words has to watch the time limit inside that loop.

use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use rations::db::Config;
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
use rations::Error;

#[test]
fn a_scored_pattern_of_many_words_stops_at_its_time_limit() {
    let engine = Rations::new(Config {
        shards_per_collection: NonZeroUsize::MIN,
        ..Config::default()
    });
    engine
        .create_index(
            &IndexDefinition::new("timed")
                .prefix("item:")
                .field(IndexField::text("title")),
        )
        .unwrap();
    // A word of its own for each record. Scoring all of them takes minutes, and so would the
    // first 4,096 records alone take seconds.
    for i in 0..100_000 {
        let title = format!("sku{i:06}");
        engine
            .hash_set(&format!("item:{i}"), &[("title", title.as_bytes())])
            .unwrap();
    }

    // Long enough to get as far as the scoring.
    let ms = 500;
    let start = Instant::now();
    let error = engine
        .search("timed", "sku*", &SearchOptions::new().timeout_ms(ms))
        .unwrap_err();
    let elapsed = start.elapsed();
    assert!(matches!(error, Error::QueryTimeout(500)), "{error}");
    // Room for a busy machine and a test build; without the check it is many times this.
    assert!(
        elapsed < Duration::from_millis(ms + 500),
        "stopped after {elapsed:?}"
    );
}

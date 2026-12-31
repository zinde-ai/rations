//! Memory per record of a `TEXT` field matched by words: a counting global
//! allocator (`stats_alloc`) measures the live heap after loading the same descriptions into
//! a plain text field, a whole-value tag (a `SORTABLE` Redis `TEXT` field, T107), a word field,
//! and a word field that also sorts by its folded value. Prints a markdown table; run with
//! `cargo bench -p rations --bench words`.

#![allow(missing_docs)]

mod support;

use std::alloc::System;
use std::num::NonZeroUsize;

use rations::bulk::BatchOptions;
use rations::db::{Config, Database};
use rations::schema::{Schema, TagOptions};
use stats_alloc::{StatsAlloc, INSTRUMENTED_SYSTEM};
use support::mix;

#[global_allocator]
static ALLOC: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

fn live_bytes() -> isize {
    let s = ALLOC.stats();
    s.bytes_allocated as isize - s.bytes_deallocated as isize
}

/// A description of `words` words drawn from a vocabulary of `vocabulary` words with a
/// skewed choice (a few common words, a long tail), like prose.
fn description(i: u64, words: u64, vocabulary: u64) -> String {
    (0..words)
        .map(|w| {
            let r = mix(i.wrapping_mul(97).wrapping_add(w));
            // Squaring the unit draw skews it towards small word numbers.
            let u = (r % 1_000_000) as f64 / 1_000_000.0;
            format!("word{}", (u * u * vocabulary as f64) as u64)
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn measure(schema: Schema, records: usize, words: u64, vocabulary: u64) -> f64 {
    let before = live_bytes();
    let db = Database::new(Config {
        shards_per_collection: NonZeroUsize::new(4).expect("nonzero"),
        ..Config::default()
    });
    let items = db.create_collection("items", schema).expect("collection");
    let batch = (0..records).map(|i| {
        (
            format!("rec:{i:09}"),
            vec![(
                "title",
                description(i as u64, words, vocabulary).into_bytes(),
            )],
            None,
        )
    });
    items.insert_batch(batch, BatchOptions::default());
    let bytes = live_bytes() - before;
    drop(items);
    drop(db);
    bytes as f64 / records as f64
}

fn main() {
    const RECORDS: usize = 200_000;
    println!("\nOne description field, {RECORDS} records, bytes per record:\n");
    println!("| words per value | vocabulary | plain text | whole-value tag | words | words + folded sort |");
    println!("|---|---|---|---|---|---|");
    for (words, vocabulary) in [(3, 5_000), (8, 20_000), (30, 50_000)] {
        let whole = TagOptions {
            case_sensitive: true,
            fold_sort: true,
            whole: true,
            ..TagOptions::default()
        };
        let by_words = TagOptions {
            words: true,
            ..TagOptions::default()
        };
        let sorted = TagOptions {
            fold_sort: true,
            ..by_words.clone()
        };
        let plain = measure(Schema::new().text("title"), RECORDS, words, vocabulary);
        let whole = measure(
            Schema::new().tag("title", whole),
            RECORDS,
            words,
            vocabulary,
        );
        let by_words = measure(
            Schema::new().tag("title", by_words),
            RECORDS,
            words,
            vocabulary,
        );
        let sorted = measure(
            Schema::new().tag("title", sorted),
            RECORDS,
            words,
            vocabulary,
        );
        println!(
            "| {words} | {vocabulary} | {plain:.0} | {whole:.0} | {by_words:.0} | {sorted:.0} |"
        );
    }
}

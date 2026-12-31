//! The words that generated texts are made of. They repeat, and have plural and inflected forms
//! (`index`, `indexes`, `indexing`), so stemming, phrases, fuzzy and wildcard queries have
//! something to match.

use super::pick;
use crate::dummy::Rng;

/// Nouns of the descriptions: singular and plural forms side by side.
const NOUNS: [&str; 24] = [
    "search",
    "searches",
    "index",
    "indexes",
    "query",
    "queries",
    "document",
    "documents",
    "cluster",
    "clusters",
    "replica",
    "replicas",
    "shard",
    "shards",
    "token",
    "tokens",
    "filter",
    "filters",
    "field",
    "fields",
    "result",
    "results",
    "engine",
    "engines",
];

/// Verbs and adjectives: inflected forms of the same stems.
const VERBS: [&str; 16] = [
    "runs", "running", "scans", "scanning", "indexing", "indexed", "matches", "matching", "ranks",
    "ranked", "stores", "storing", "returns", "returned", "builds", "building",
];

/// Adjectives and other short words.
const MODIFIERS: [&str; 12] = [
    "fast", "quick", "small", "large", "fresh", "stable", "sorted", "simple", "memory", "cached",
    "live", "tidy",
];

/// Joining words that repeat a lot.
const GLUE: [&str; 6] = ["the", "and", "with", "for", "over", "every"];

/// The values of a field `tags`.
pub(super) const TAGS: [&str; 8] = [
    "news", "guide", "howto", "api", "release", "design", "ops", "faq",
];

/// A phrase of `count` words: a modifier, a noun or a verb, in turn.
pub(super) fn words(rng: &mut Rng, count: u64) -> Vec<&'static str> {
    (0..count)
        .map(|i| match (i + rng.below(2)) % 3 {
            0 => pick(rng, &MODIFIERS),
            1 => pick(rng, &NOUNS),
            _ => pick(rng, &VERBS),
        })
        .collect()
}

/// One sentence of 6 to 10 words: glue words between the others.
pub(super) fn sentence(rng: &mut Rng) -> String {
    let count = 6 + rng.below(5);
    let mut out: Vec<&str> = Vec::new();
    for i in 0..count {
        if i % 3 == 2 {
            out.push(pick(rng, &GLUE));
        } else {
            out.push(match rng.below(3) {
                0 => pick(rng, &MODIFIERS),
                1 => pick(rng, &NOUNS),
                _ => pick(rng, &VERBS),
            });
        }
    }
    let mut text = out.join(" ");
    if let Some(first) = text.get_mut(0..1) {
        first.make_ascii_uppercase();
    }
    text.push('.');
    text
}

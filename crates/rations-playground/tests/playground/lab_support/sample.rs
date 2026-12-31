//! Fixed documents for the tests of the lab routes: a small, text-heavy set of hashes and the
//! index that fits them. The same `seed` and number always give the same document, so a test can
//! work out what a query must find.
//!
//! The descriptions repeat the words of a fixed list with plural and inflected forms (`index`,
//! `indexes`, `indexing`), so stemming, phrases, fuzzy and wildcard queries have something to
//! match.

use axum::http::StatusCode;
use rations_playground::dummy::Rng;
use rations_server::pb;
use serde_json::{json, Value};

use super::Lab;

/// The text of document 0's description that shows escaping.
pub const MARKUP_TEXT: &str = "Escaping check: <b>bold</b> & <script>x</script>";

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

/// The tags a document draws from.
const TAGS: [&str; 8] = [
    "news", "guide", "howto", "api", "release", "design", "ops", "faq",
];

/// One sample document: its number and its fields as text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SampleDoc {
    /// The number the key is made of (`<prefix><n>`).
    pub n: u64,
    /// `title`, `description`, `tags`, `price` and `rating`, in this order.
    pub fields: Vec<(&'static str, String)>,
}

/// A word of one of the lists, drawn with `rng`.
fn pick(rng: &mut Rng, words: &[&'static str]) -> &'static str {
    words[rng.below(words.len() as u64) as usize]
}

/// A phrase of `count` words: a modifier, a noun or a verb, in turn.
fn words(rng: &mut Rng, count: u64) -> Vec<&'static str> {
    (0..count)
        .map(|i| match (i + rng.below(2)) % 3 {
            0 => pick(rng, &MODIFIERS),
            1 => pick(rng, &NOUNS),
            _ => pick(rng, &VERBS),
        })
        .collect()
}

/// One sentence of 6 to 10 words: glue words between the others.
fn sentence(rng: &mut Rng) -> String {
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

/// Document `n` of the data set `seed`. The same `seed` and `n` always give the same document;
/// document 0 is the fixed one that carries markup text.
pub fn document(seed: u64, n: u64) -> SampleDoc {
    if n == 0 {
        return SampleDoc {
            n,
            fields: vec![
                ("title", "Escaping check for search".to_owned()),
                (
                    "description",
                    format!("{MARKUP_TEXT} next to ordinary words: search index."),
                ),
                ("tags", "guide,faq".to_owned()),
                ("price", "9.99".to_owned()),
                ("rating", "4.5".to_owned()),
            ],
        };
    }
    let mut rng = Rng::derived(seed, n, 0);
    let title_words = 3 + rng.below(4);
    let title = words(&mut rng, title_words).join(" ");
    let mut description = sentence(&mut rng);
    if rng.below(2) == 0 {
        description.push(' ');
        description.push_str(&sentence(&mut rng));
    }
    let tag_count = 1 + rng.below(3) as usize;
    let mut tags: Vec<&str> = Vec::with_capacity(tag_count);
    while tags.len() < tag_count {
        let tag = pick(&mut rng, &TAGS);
        if !tags.contains(&tag) {
            tags.push(tag);
        }
    }
    let price = 1.0 + rng.unit() * rng.unit() * 499.0;
    let rating = 1.0 + (rng.unit() + rng.unit()) * 2.0;
    SampleDoc {
        n,
        fields: vec![
            ("title", title),
            ("description", description),
            ("tags", tags.join(",")),
            ("price", format!("{price:.2}")),
            ("rating", format!("{rating:.1}")),
        ],
    }
}

/// The body of `POST /api/lab/indexes` that fits the sample documents.
pub fn index_definition() -> Value {
    json!({
        "name": "docs",
        "prefixes": ["doc:"],
        "fields": [
            {"name": "title", "type": "text", "weight": 2.0, "sortable": true},
            {"name": "description", "type": "text"},
            {"name": "tags", "type": "tag", "separator": ","},
            {"name": "price", "type": "numeric", "sortable": true},
            {"name": "rating", "type": "numeric", "sortable": true},
        ],
    })
}

impl Lab {
    /// A lab with the index `docs` and `count` documents of seed 1 in it.
    pub async fn with_documents(count: u64) -> Lab {
        let lab = Lab::start().await;
        lab.create_index(index_definition()).await;
        lab.write_documents("doc:", 1, count).await;
        lab
    }

    /// Creates an index with a body of `POST /api/lab/indexes`.
    pub async fn create_index(&self, body: Value) {
        let (status, out) = self.call("POST", "/api/lab/indexes", Some(body)).await;
        assert_eq!(status, StatusCode::CREATED, "{out}");
    }

    /// Writes the documents 0 to `count - 1` of `seed` as the hashes `<prefix><n>`, behind the
    /// playground's back.
    pub async fn write_documents(&self, prefix: &str, seed: u64, count: u64) {
        let mut client = self.client().await;
        for n in 0..count {
            let field = |(name, value): (&str, String)| pb::Field {
                name: name.to_owned(),
                value: value.into_bytes(),
            };
            let fields = document(seed, n).fields.into_iter().map(field).collect();
            let key = format!("{prefix}{n}");
            client
                .hash_set(pb::HashSetRequest { key, fields })
                .await
                .unwrap();
        }
    }
}

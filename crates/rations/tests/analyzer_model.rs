//! Searches through analyzers against a slow, simple reference: every document's fields and every
//! word of the query are analyzed with [`AnalyzerDef::analyze`] and matched by hand. The same
//! questions go to an engine with one shard, one with several, one that replayed the write log
//! and one restored from a snapshot.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use proptest::prelude::*;
use rations::analyzer::{Analyzer, AnalyzerDef, Filter, Tokenizer};
use rations::db::{Config, Database};
use rations::engine::{Highlight, IndexDefinition, IndexField, Rations, SearchOptions, Summarize};
use rations::expiry::ManualClock;
use rations::log::LogEntry;
use rations::schema::{stem_token, STOPWORDS};
use rations::search::SearchResult;

const FIELDS: [&str; 2] = ["a", "b"];

/// The pieces of the values; some cannot be a word of a query, or need an escape there.
const PIECES: [&str; 30] = [
    "run",
    "runs",
    "Running",
    "runner",
    "the",
    "The",
    "their",
    "there",
    "search",
    "SEARCHES",
    "sea",
    "seal",
    "arc",
    "a",
    "ab",
    "AB",
    "abab",
    "aaaa",
    "x9",
    "12",
    "\u{e9}t\u{e9}",
    "\u{c9}T\u{c9}S",
    "\u{65e5}\u{672c}\u{8a9e}",
    "\u{672c}",
    "\u{1f600}b",
    "r\\-un",
    "ab\\ sea",
    "\\",
    "'",
    "",
];
const JOINTS: [&str; 7] = [" ", " ", "-", "_", ", ", "", "  "];

/// The words of the queries, as they are written there.
const WORDS: [&str; 30] = [
    "run",
    "runs",
    "running",
    "RUNNER",
    "the",
    "The",
    "their",
    "there",
    "search",
    "searches",
    "sea",
    "SEA",
    "seals",
    "arc",
    "arch",
    "a",
    "ab",
    "AB",
    "ababab",
    "aaa",
    "x9",
    "x_9",
    "12",
    "\u{e9}t\u{e9}",
    "\u{e9}t",
    "\u{672c}\u{8a9e}",
    "\u{65e5}",
    "\u{1f600}b",
    "run_ab",
    "r\\-un",
];

/// The analyzer of a field: a built-in one by name, or a custom one.
#[derive(Clone, Debug)]
enum Chosen {
    Builtin(Analyzer),
    Custom(AnalyzerDef),
}

impl Chosen {
    fn definition(&self) -> AnalyzerDef {
        match self {
            Chosen::Builtin(analyzer) => analyzer.definition(),
            Chosen::Custom(definition) => definition.clone(),
        }
    }

    fn field(&self, name: &str) -> IndexField {
        match self {
            Chosen::Builtin(analyzer) => IndexField::text(name).analyzer(analyzer.name()),
            Chosen::Custom(_) => IndexField::text(name).analyzer(&format!("own_{name}")),
        }
    }
}

fn chosen() -> impl Strategy<Value = Chosen> {
    let gram = (1u32..4, 0u32..4);
    let tokenizer = prop_oneof![
        Just(Tokenizer::Standard),
        Just(Tokenizer::Keyword),
        gram.clone().prop_map(|(min, more)| Tokenizer::Ngram {
            min,
            max: min + more
        }),
        gram.prop_map(|(min, more)| Tokenizer::EdgeNgram {
            min,
            max: min + more
        }),
        proptest::sample::select(vec!["[-_ ]+", "[aA]", r"\W+"])
            .prop_map(str::to_owned)
            .prop_map(|pattern| Tokenizer::RegexSplit { pattern }),
        prop_oneof![
            Just((r"\w+".to_owned(), 0)),
            Just((r"(\w)(\w*)".to_owned(), 2)),
            Just((r"([a-z]+)|([A-Z]+)".to_owned(), 1)),
            Just((r"\w\w".to_owned(), 0)),
        ]
        .prop_map(|(pattern, group)| Tokenizer::RegexCapture { pattern, group }),
    ];
    let filters = proptest::sample::subsequence(
        vec![
            Filter::Lowercase,
            Filter::EnglishStopwords,
            Filter::EnglishStem,
            Filter::FoldAccents,
        ],
        0..=4,
    )
    .prop_shuffle();
    prop_oneof![
        1 => Just(Chosen::Builtin(Analyzer::English)),
        1 => Just(Chosen::Builtin(Analyzer::Standard)),
        1 => Just(Chosen::Builtin(Analyzer::Keyword)),
        9 => (tokenizer, filters)
            .prop_map(|(tokenizer, filters)| Chosen::Custom(AnalyzerDef { tokenizer, filters })),
    ]
}

fn is_stopword(text: &[u8]) -> bool {
    STOPWORDS
        .iter()
        .any(|s| s.as_bytes().eq_ignore_ascii_case(text))
}

fn lower(text: &[u8]) -> Vec<u8> {
    match std::str::from_utf8(text) {
        Ok(text) => text.to_lowercase().into_bytes(),
        Err(_) => text.to_ascii_lowercase(),
    }
}

fn folded(text: &[u8]) -> Vec<u8> {
    let definition = AnalyzerDef {
        tokenizer: Tokenizer::Keyword,
        filters: vec![Filter::FoldAccents],
    };
    let terms = definition.analyze(text).unwrap();
    terms.into_iter().flat_map(|term| term.text).collect()
}

/// The text of a prefix, suffix, infix or fuzzy term as the chain writes its words.
fn pattern_text(filters: &[Filter], word: &[u8]) -> Vec<u8> {
    let mut text = word.to_vec();
    for filter in filters {
        match filter {
            Filter::Lowercase => text = lower(&text),
            Filter::FoldAccents => text = folded(&text),
            _ => {}
        }
    }
    text
}

/// What the filters make of one term: the word, unless dropped, and its stem.
fn through(filters: &[Filter], term: &[u8]) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
    let (mut word, mut stem) = (Some(term.to_vec()), None);
    for filter in filters {
        match *filter {
            Filter::Lowercase => {
                word = word.map(|w| lower(&w));
                stem = stem.map(|s: Vec<u8>| lower(&s));
            }
            Filter::EnglishStopwords => word = word.filter(|w| !is_stopword(w)),
            Filter::EnglishStem => stem = stem.or_else(|| word.as_deref().and_then(stem_token)),
            Filter::FoldAccents => {
                word = word.map(|w| folded(&w));
                stem = stem.map(|s: Vec<u8>| folded(&s));
            }
            Filter::Stopwords(_) | Filter::Stem(_) => unreachable!("the model is of English"),
        }
    }
    (word, stem)
}

/// What an analyzer asks for one word of a query.
#[derive(Debug, PartialEq)]
enum Asked {
    /// A stopword: the word is no part of the query.
    Dropped,
    /// Every one of these, each in any of its forms, with the part of the word it is of; none at
    /// all is never there.
    All(Vec<(u32, Vec<Vec<u8>>)>),
}

fn unescaped(word: &str) -> String {
    word.replace('\\', "")
}

fn asked(definition: &AnalyzerDef, word: &str, verbatim: bool) -> Asked {
    // An escaped separator stays in a word; the tokenizers that read no words see the plain text.
    let grams = matches!(
        definition.tokenizer,
        Tokenizer::Ngram { .. } | Tokenizer::EdgeNgram { .. }
    );
    let plain = unescaped(word);
    let text = if grams || definition.tokenizer == Tokenizer::Standard {
        word
    } else {
        &plain
    };
    let cut = AnalyzerDef {
        filters: Vec::new(),
        ..definition.clone()
    };
    let made = cut.analyze(text.as_bytes()).unwrap();
    if made.is_empty() {
        return Asked::All(Vec::new());
    }
    let mut all = Vec::new();
    for term in made {
        let (word, stem) = through(&definition.filters, &term.text);
        let kept = word.is_some();
        let forms: Vec<Vec<u8>> = word.into_iter().chain(stem.filter(|_| !verbatim)).collect();
        if grams && kept && term.text == plain.as_bytes() {
            // The gram that the word equals.
            return Asked::All(vec![(term.position, forms)]);
        }
        if !forms.is_empty() {
            all.push((term.position, forms));
        }
    }
    if all.is_empty() {
        Asked::Dropped
    } else {
        Asked::All(all)
    }
}

fn keeps_order(definition: &AnalyzerDef) -> bool {
    !matches!(
        definition.tokenizer,
        Tokenizer::Keyword | Tokenizer::Ngram { .. } | Tokenizer::EdgeNgram { .. }
    )
}

#[derive(Clone, Copy, Debug)]
enum Shape {
    Prefix,
    Suffix,
    Infix,
    Fuzzy(usize),
}

#[derive(Clone, Debug)]
enum Ask {
    Word(Vec<usize>, &'static str),
    Braces(usize, Vec<&'static str>),
    Pattern(Vec<usize>, Shape, &'static str),
    Phrase(Vec<usize>, Vec<&'static str>),
    And(Vec<Ask>),
    Or(Vec<Ask>),
    Not(Box<Ask>),
}

/// The fields a term names; none is a term without `@…:`.
fn scope(fields: &[usize]) -> String {
    match fields {
        [] => String::new(),
        fields => {
            let names: Vec<&str> = fields.iter().map(|&f| FIELDS[f]).collect();
            format!("@{}:", names.join("|"))
        }
    }
}

impl Ask {
    fn text(&self) -> String {
        let joined = |parts: &[Ask], by: &str| {
            let parts: Vec<String> = parts.iter().map(|p| format!("({})", p.text())).collect();
            parts.join(by)
        };
        match self {
            Ask::Word(fields, word) => format!("{}{word}", scope(fields)),
            Ask::Braces(field, words) => format!("@{}:{{{}}}", FIELDS[*field], words.join(" | ")),
            Ask::Pattern(fields, shape, word) => {
                let term = match shape {
                    Shape::Prefix => format!("{word}*"),
                    Shape::Suffix => format!("*{word}"),
                    Shape::Infix => format!("*{word}*"),
                    Shape::Fuzzy(n) => format!("{0}{word}{0}", "%".repeat(*n)),
                };
                format!("{}{term}", scope(fields))
            }
            Ask::Phrase(fields, words) => format!("{}\"{}\"", scope(fields), words.join(" ")),
            Ask::And(parts) => joined(parts, " "),
            Ask::Or(parts) => joined(parts, " | "),
            Ask::Not(part) => format!("-({})", part.text()),
        }
    }
}

fn any_word() -> impl Strategy<Value = &'static str> {
    proptest::sample::select(WORDS.to_vec())
}

/// A word that a pattern may be made of: two characters or more.
fn long_word() -> impl Strategy<Value = &'static str> {
    any_word().prop_filter("long", |w| unescaped(w).chars().count() >= 2)
}

fn any_scope() -> impl Strategy<Value = Vec<usize>> {
    prop_oneof![
        3 => Just(vec![]),
        2 => Just(vec![0]),
        2 => Just(vec![1]),
        1 => Just(vec![0, 1]),
    ]
}

fn any_ask() -> impl Strategy<Value = Ask> {
    let shape = prop_oneof![
        Just(Shape::Prefix),
        Just(Shape::Suffix),
        Just(Shape::Infix),
        (1usize..4).prop_map(Shape::Fuzzy),
    ];
    let plain = || any_word().prop_filter("plain", |w| !w.contains('\\'));
    let leaf = prop_oneof![
        6 => (any_scope(), any_word()).prop_map(|(f, w)| Ask::Word(f, w)),
        2 => (0usize..2, proptest::collection::vec(any_word(), 1..3))
            .prop_map(|(f, w)| Ask::Braces(f, w)),
        4 => (any_scope(), shape, long_word()).prop_map(|(f, s, w)| Ask::Pattern(f, s, w)),
        2 => (any_scope(), proptest::collection::vec(plain(), 1..4))
            .prop_map(|(f, w)| Ask::Phrase(f, w)),
    ];
    leaf.prop_recursive(3, 8, 3, |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 2..4).prop_map(Ask::And),
            proptest::collection::vec(inner.clone(), 2..4).prop_map(Ask::Or),
            inner.prop_map(|part| Ask::Not(Box::new(part))),
        ]
    })
}

fn distance<T: PartialEq>(a: &[T], b: &[T]) -> usize {
    match (a, b) {
        ([], rest) | (rest, []) => rest.len(),
        ([x, a_rest @ ..], [y, b_rest @ ..]) if x == y => distance(a_rest, b_rest),
        ([_, a_rest @ ..], [_, b_rest @ ..]) => {
            1 + distance(a_rest, b_rest)
                .min(distance(a_rest, b))
                .min(distance(a, b_rest))
        }
    }
}

/// Whether two words are at most `max` edits apart, in characters or, for one that is not valid
/// UTF-8, in bytes.
fn near_in_edits(a: &[u8], b: &[u8], max: usize) -> bool {
    fn within<T: PartialEq>(a: &[T], b: &[T], max: usize) -> bool {
        a.len().abs_diff(b.len()) <= max && distance(a, b) <= max
    }
    match (std::str::from_utf8(a), std::str::from_utf8(b)) {
        (Ok(a), Ok(b)) => {
            let (a, b): (Vec<char>, Vec<char>) = (a.chars().collect(), b.chars().collect());
            within(&a, &b, max)
        }
        _ => within(a, b, max),
    }
}

type Doc = BTreeMap<&'static str, Vec<u8>>;

/// The reference: the documents, their fields' analyzers and the options of the search.
struct Reference<'a> {
    docs: &'a BTreeMap<String, Doc>,
    analyzers: &'a [AnalyzerDef],
    in_fields: Option<Vec<usize>>,
    verbatim: bool,
}

/// The query is refused.
#[derive(Debug, PartialEq)]
struct Refused;

/// The documents found, `None` for a part of a query that is left out.
type Found = Result<Option<BTreeSet<String>>, Refused>;

impl Reference<'_> {
    fn matching(&self, holds: impl Fn(&Doc) -> bool) -> BTreeSet<String> {
        self.docs
            .iter()
            .filter(|(_, doc)| holds(doc))
            .map(|(key, _)| key.clone())
            .collect()
    }

    fn fields(&self, scope: &[usize]) -> Vec<usize> {
        (0..self.analyzers.len())
            .filter(|f| scope.is_empty() || scope.contains(f))
            .filter(|f| self.in_fields.as_ref().is_none_or(|only| only.contains(f)))
            .collect()
    }

    /// The terms of a document's field, all of them.
    fn terms(&self, doc: &Doc, field: usize) -> BTreeSet<Vec<u8>> {
        let value = doc.get(FIELDS[field]).map_or(&b""[..], Vec::as_slice);
        let terms = self.analyzers[field].analyze(value).unwrap();
        terms.into_iter().map(|t| t.text).collect()
    }

    /// Its words at each position; what a phrase or a pattern reads.
    fn words(&self, doc: &Doc, field: usize) -> Vec<(u32, Vec<u8>)> {
        let value = doc.get(FIELDS[field]).map_or(&b""[..], Vec::as_slice);
        let mut unstemmed = self.analyzers[field].clone();
        unstemmed.filters.retain(|f| *f != Filter::EnglishStem);
        let terms = unstemmed.analyze(value).unwrap();
        terms.into_iter().map(|t| (t.position, t.text)).collect()
    }

    fn has(&self, doc: &Doc, field: usize, asked: &Asked) -> bool {
        let held = self.terms(doc, field);
        match asked {
            Asked::Dropped => false,
            Asked::All(all) => {
                !all.is_empty()
                    && all
                        .iter()
                        .all(|(_, forms)| forms.iter().any(|f| held.contains(f)))
            }
        }
    }

    fn find(&self, ask: &Ask) -> Found {
        match ask {
            Ask::Word(scope, word) => {
                let asked: Vec<(usize, Asked)> = self
                    .fields(scope)
                    .into_iter()
                    .map(|f| (f, asked(&self.analyzers[f], word, self.verbatim)))
                    .collect();
                let nowhere = asked.is_empty() && is_stopword(word.as_bytes());
                if nowhere || asked.iter().any(|(_, a)| *a == Asked::Dropped) {
                    return Ok(None);
                }
                Ok(Some(self.matching(|doc| {
                    asked.iter().any(|(f, a)| self.has(doc, *f, a))
                })))
            }
            Ask::Braces(field, words) => {
                let asked: Vec<Asked> = words
                    .iter()
                    .map(|w| asked(&self.analyzers[*field], w, true))
                    .collect();
                Ok(Some(self.matching(|doc| {
                    asked.iter().any(|a| self.has(doc, *field, a))
                })))
            }
            Ask::Pattern(scope, shape, word) => {
                let word = unescaped(word);
                let mut wanted = Vec::new();
                for field in self.fields(scope) {
                    let filters = &self.analyzers[field].filters;
                    if matches!(shape, Shape::Fuzzy(_))
                        && filters.contains(&Filter::EnglishStopwords)
                        && is_stopword(word.as_bytes())
                    {
                        return Err(Refused);
                    }
                    wanted.push((field, pattern_text(filters, word.as_bytes())));
                }
                let fuzzy_stopword =
                    matches!(shape, Shape::Fuzzy(_)) && is_stopword(word.as_bytes());
                if wanted.is_empty() && fuzzy_stopword {
                    return Err(Refused);
                }
                Ok(Some(self.matching(|doc| {
                    wanted.iter().any(|(field, text)| {
                        self.words(doc, *field).iter().any(|(_, held)| match shape {
                            Shape::Prefix => held.starts_with(text),
                            Shape::Suffix => held.ends_with(text),
                            Shape::Infix => held.windows(text.len()).any(|w| w == text.as_slice()),
                            Shape::Fuzzy(n) => near_in_edits(held, text, *n),
                        })
                    })
                })))
            }
            Ask::Phrase(scope, words) => {
                let fields = self.fields(scope);
                if fields.iter().any(|&f| !keeps_order(&self.analyzers[f])) {
                    return Err(Refused);
                }
                let phrase = words.join(" ").into_bytes();
                let mut wanted = Vec::new();
                for field in fields {
                    let text = Doc::from([(FIELDS[field], phrase.clone())]);
                    let words = self.words(&text, field);
                    let cut = AnalyzerDef {
                        filters: Vec::new(),
                        ..self.analyzers[field].clone()
                    };
                    if words.is_empty() && !cut.analyze(&phrase).unwrap().is_empty() {
                        return Ok(None);
                    }
                    wanted.push((field, words));
                }
                Ok(Some(self.matching(|doc| {
                    wanted.iter().any(|(field, words)| {
                        let held = self.words(doc, *field);
                        !words.is_empty()
                            && held
                                .windows(words.len())
                                .any(|run| run.iter().zip(words).all(|(a, b)| a.1 == b.1))
                    })
                })))
            }
            Ask::And(parts) => self.join(parts, |a, b| a.intersection(&b).cloned().collect()),
            Ask::Or(parts) => self.join(parts, |a, b| a.union(&b).cloned().collect()),
            Ask::Not(part) => Ok(self.find(part)?.map(|found| {
                self.docs
                    .keys()
                    .filter(|key| !found.contains(*key))
                    .cloned()
                    .collect()
            })),
        }
    }

    fn join(
        &self,
        parts: &[Ask],
        with: impl Fn(BTreeSet<String>, BTreeSet<String>) -> BTreeSet<String>,
    ) -> Found {
        let found = parts
            .iter()
            .map(|p| self.find(p))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(found.into_iter().flatten().reduce(with))
    }

    /// A query of plain words with a `slop` or `in_order`: by trying every choice of positions.
    fn near(&self, words: &[&'static str], slop: Option<u32>, in_order: bool) -> Found {
        let fields = self.fields(&[]);
        let kept: Vec<&'static str> = words
            .iter()
            .copied()
            .filter(|w| match fields.as_slice() {
                [] => !is_stopword(w.as_bytes()),
                fields => !fields
                    .iter()
                    .any(|&f| asked(&self.analyzers[f], w, self.verbatim) == Asked::Dropped),
            })
            .collect();
        if kept.len() < 2 {
            let parts: Vec<Ask> = words.iter().map(|w| Ask::Word(vec![], w)).collect();
            return self.find(&Ask::And(parts));
        }
        if fields.iter().any(|&f| !keeps_order(&self.analyzers[f])) {
            return Err(Refused);
        }
        Ok(Some(self.matching(|doc| {
            fields.iter().any(|&f| {
                let definition = &self.analyzers[f];
                let mut lists: Vec<Vec<u32>> = Vec::new();
                // Without the stems only the words as written have a position.
                let held: Vec<(u32, Vec<u8>)> = if self.verbatim {
                    self.words(doc, f)
                } else {
                    let value = doc.get(FIELDS[f]).map_or(&b""[..], Vec::as_slice);
                    let terms = definition.analyze(value).unwrap();
                    terms.into_iter().map(|t| (t.position, t.text)).collect()
                };
                for word in &kept {
                    match asked(definition, word, self.verbatim) {
                        Asked::All(all) if !all.is_empty() => {
                            for (_, forms) in all {
                                let at = held.iter().filter(|(_, text)| forms.contains(text));
                                lists.push(at.map(|(position, _)| *position).collect());
                            }
                        }
                        _ => return false,
                    }
                }
                stand_near(&lists, &mut Vec::new(), slop, in_order)
            })
        })))
    }
}

/// Whether one position of each list can be picked, all different, near enough and in order.
fn stand_near(lists: &[Vec<u32>], picked: &mut Vec<u32>, slop: Option<u32>, order: bool) -> bool {
    let Some(next) = lists.get(picked.len()) else {
        let (low, high) = (picked.iter().min().unwrap(), picked.iter().max().unwrap());
        let between = high - low + 1 - picked.len() as u32;
        return slop.is_none_or(|slop| between <= slop);
    };
    next.iter().any(|&at| {
        if picked.contains(&at) || (order && picked.last().is_some_and(|&last| last > at)) {
            return false;
        }
        picked.push(at);
        let near = stand_near(lists, picked, slop, order);
        picked.pop();
        near
    })
}

#[derive(Clone, Debug)]
enum Write {
    /// The key, and the value of each field that is set.
    Put(u8, Option<Vec<u8>>, Option<Vec<u8>>),
    Remove(u8, usize),
    Delete(u8),
    /// The key expires after this many seconds.
    Expire(u8, u64),
    /// The clock moves on.
    Wait(u64),
}

fn any_value() -> impl Strategy<Value = Vec<u8>> {
    let pieces = proptest::collection::vec(
        (
            proptest::sample::select(PIECES.to_vec()),
            proptest::sample::select(JOINTS.to_vec()),
        ),
        0..6,
    )
    .prop_map(|pieces| {
        let parts: Vec<String> = pieces.iter().map(|(p, j)| format!("{p}{j}")).collect();
        parts.concat().into_bytes()
    });
    prop_oneof![
        12 => pieces.clone(),
        // Not valid UTF-8, inside a word or between two.
        1 => (pieces.clone(), pieces).prop_map(|(a, b)| [a, vec![0xff], b].concat()),
    ]
}

fn any_write() -> impl Strategy<Value = Write> {
    prop_oneof![
        10 => (0u8..8, proptest::option::weighted(0.8, any_value()),
              proptest::option::weighted(0.6, any_value()))
            .prop_map(|(key, a, b)| Write::Put(key, a, b)),
        1 => (0u8..8, 0usize..2).prop_map(|(key, field)| Write::Remove(key, field)),
        1 => (0u8..8).prop_map(Write::Delete),
        1 => (0u8..8, 1u64..20).prop_map(|(key, after)| Write::Expire(key, after)),
        1 => (1u64..15).prop_map(Write::Wait),
    ]
}

#[derive(Clone, Debug)]
enum Question {
    Tree(Ask),
    Near(Vec<&'static str>, Option<u32>, bool),
}

fn any_question() -> impl Strategy<Value = Question> {
    let plain = any_word().prop_filter("plain", |w| !w.contains('\\'));
    let near = (
        proptest::collection::vec(plain, 2..4),
        proptest::option::of(0u32..3),
        any::<bool>(),
    )
        .prop_filter("near", |(_, slop, order)| slop.is_some() || *order)
        .prop_map(|(words, slop, order)| Question::Near(words, slop, order));
    prop_oneof![6 => any_ask().prop_map(Question::Tree), 1 => near]
}

fn config(shards: usize, clock: &Arc<ManualClock>, log_enabled: bool) -> Config {
    Config {
        shards_per_collection: NonZeroUsize::new(shards).unwrap(),
        clock: clock.clone(),
        snapshot_interval: None,
        log_enabled,
        ..Config::default()
    }
}

fn scores(page: &SearchResult) -> BTreeMap<String, f64> {
    page.documents
        .iter()
        .map(|d| (d.key.clone(), d.score.unwrap()))
        .collect()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(192))]

    #[test]
    fn searches_find_what_the_analyzers_say(
        chosen in proptest::collection::vec(chosen(), 1..3),
        writes in proptest::collection::vec(any_write(), 1..16),
        alter_at in proptest::option::of(0usize..16),
        questions in proptest::collection::vec(
            (any_question(), any::<bool>(), proptest::option::weighted(
                0.2, proptest::sample::subsequence(vec![0usize, 1], 1..=2))), 1..10),
    ) {
        let clock = Arc::new(ManualClock::new(UNIX_EPOCH + Duration::from_secs(1_000_000)));
        let one = Rations::new(config(1, &clock, true));
        let many = Rations::new(config(5, &clock, false));
        // The second field comes later, by an alter, if `alter_at` says so.
        let later = alter_at.filter(|&at| chosen.len() == 2 && at < writes.len());
        let mut definition = IndexDefinition::new("i").prefix("d:");
        for (field, chosen) in chosen.iter().enumerate() {
            if let Chosen::Custom(custom) = chosen {
                definition = definition.analyzer(&format!("own_{}", FIELDS[field]), custom.clone());
            }
            if field == 0 || later.is_none() {
                definition = definition.field(chosen.field(FIELDS[field]).index_empty().sortable());
            }
        }
        for engine in [&one, &many] {
            engine.create_index(&definition).unwrap();
        }

        // Each key: its fields and when it expires.
        let mut now = 0u64;
        let mut model: BTreeMap<String, (Doc, Option<u64>)> = BTreeMap::new();
        for (n, write) in writes.iter().enumerate() {
            if later == Some(n) {
                for engine in [&one, &many] {
                    engine.alter_index("i", &[chosen[1].field("b").index_empty().sortable()]).unwrap();
                }
            }
            match write {
                Write::Put(key, a, b) => {
                    let key = format!("d:{key}");
                    let mut pairs: Vec<(&'static str, &[u8])> = vec![("n", b"1")];
                    pairs.extend(a.as_deref().map(|v| ("a", v)));
                    pairs.extend(b.as_deref().map(|v| ("b", v)));
                    for engine in [&one, &many] {
                        engine.hash_set(&key, &pairs).unwrap();
                    }
                    let doc = model.entry(key).or_default();
                    doc.0.extend(pairs.iter().map(|(n, v)| (*n, v.to_vec())));
                }
                Write::Remove(key, field) => {
                    let key = format!("d:{key}");
                    for engine in [&one, &many] {
                        engine.hash_remove(&key, &[FIELDS[*field]]).unwrap();
                    }
                    if let Some(doc) = model.get_mut(&key) {
                        doc.0.remove(FIELDS[*field]);
                    }
                }
                Write::Delete(key) => {
                    let key = format!("d:{key}");
                    let there = model.remove(&key).is_some();
                    for engine in [&one, &many] {
                        prop_assert_eq!(engine.delete(&key), there);
                    }
                }
                Write::Expire(key, after) => {
                    let key = format!("d:{key}");
                    for engine in [&one, &many] {
                        engine.expire(&key, Duration::from_secs(*after));
                    }
                    if let Some(doc) = model.get_mut(&key) {
                        doc.1 = Some(now + after);
                    }
                }
                Write::Wait(seconds) => {
                    now += seconds;
                    clock.advance(Duration::from_secs(*seconds));
                    model.retain(|_, (_, due)| due.is_none_or(|due| due > now));
                }
            }
        }
        let docs: BTreeMap<String, Doc> =
            model.into_iter().map(|(key, (doc, _))| (key, doc)).collect();

        // The same data by the write log, and by a snapshot.
        let replica = Database::new(config(3, &clock, false));
        // The entries come after the expiry of some records that later ones extend.
        replica.keep_due(true);
        for entry in one.db().log_from(1).unwrap() {
            replica.apply(&LogEntry::decode(&entry.encode()).unwrap()).unwrap();
        }
        replica.keep_due(false);
        let replica = Rations::over(replica);
        let mut bytes = Vec::new();
        many.db().snapshot_to(&mut bytes).unwrap();
        let restored = Database::new(config(5, &clock, false));
        restored.restore(&bytes[..], &[]).unwrap();
        let restored = Rations::over(restored);

        let analyzers: Vec<AnalyzerDef> = chosen.iter().map(Chosen::definition).collect();
        for (question, verbatim, in_fields) in &questions {
            let mut options = SearchOptions::new().with_scores().dialect(2).limit(0, 100);
            if *verbatim {
                options = options.verbatim();
            }
            if let Some(fields) = in_fields {
                let names: Vec<&str> = fields.iter().map(|&f| FIELDS[f]).collect();
                options = options.in_fields(&names);
            }
            let reference = Reference {
                docs: &docs,
                analyzers: &analyzers,
                in_fields: in_fields.clone(),
                verbatim: *verbatim,
            };
            // A field that the index does not have is another test's.
            if analyzers.len() == 1 && uses_b(question) {
                continue;
            }
            let (text, expected) = match question {
                Question::Tree(ask) => (ask.text(), reference.find(ask)),
                Question::Near(words, slop, in_order) => {
                    if let Some(slop) = slop {
                        options = options.slop(*slop);
                    }
                    if *in_order {
                        options = options.in_order();
                    }
                    (words.join(" "), reference.near(words, *slop, *in_order))
                }
            };
            let mut first: Option<BTreeMap<String, f64>> = None;
            for (name, engine) in
                [("one", &one), ("many", &many), ("replica", &replica), ("restored", &restored)]
            {
                let page = engine.search("i", &text, &options);
                let expected = match (&expected, &page) {
                    (Err(Refused), Err(_)) => continue,
                    (Ok(found), Ok(_)) => found.clone().unwrap_or_default(),
                    _ => panic!("{name}: {text}: expected {expected:?}, got {page:?}"),
                };
                let page = page.unwrap();
                let keys: BTreeSet<String> = page.documents.iter().map(|d| d.key.clone()).collect();
                prop_assert_eq!(&keys, &expected, "{}: {} verbatim {}", name, &text, verbatim);
                prop_assert_eq!(page.total as usize, expected.len(), "{}: {}", name, &text);
                let scores = scores(&page);
                match &first {
                    None => first = Some(scores),
                    Some(first) => {
                        for (key, score) in &scores {
                            let of_one = first[key];
                            prop_assert!(score.is_finite() && (score - of_one).abs() < 1e-9,
                                "{name}: {text}: {key} scores {score}, {of_one} on one shard");
                        }
                    }
                }
            }
        }
    }
}

/// Whether a question names the field `b`.
fn uses_b(question: &Question) -> bool {
    fn ask(part: &Ask) -> bool {
        match part {
            Ask::Word(fields, _) | Ask::Pattern(fields, ..) | Ask::Phrase(fields, _) => {
                fields.contains(&1)
            }
            Ask::Braces(field, _) => *field == 1,
            Ask::And(parts) | Ask::Or(parts) => parts.iter().any(ask),
            Ask::Not(part) => ask(part),
        }
    }
    match question {
        Question::Tree(part) => ask(part),
        Question::Near(..) => false,
    }
}

/// What a highlight makes of `value`: each position whose terms have all that one part of a word
/// of the query asks for, or a word that a prefix matches, is between brackets.
fn marked(definition: &AnalyzerDef, value: &[u8], asks: &[Ask], verbatim: bool) -> Vec<u8> {
    let mut positions: BTreeMap<u32, (usize, usize, Vec<Vec<u8>>)> = BTreeMap::new();
    for term in definition.analyze(value).unwrap() {
        let at = (term.start, term.end, Vec::new());
        positions
            .entry(term.position)
            .or_insert(at)
            .2
            .push(term.text);
    }
    let hit = |texts: &[Vec<u8>]| {
        asks.iter().any(|ask| match ask {
            Ask::Word(_, word) => match asked(definition, word, verbatim) {
                Asked::Dropped => false,
                Asked::All(all) => {
                    let mut parts: BTreeMap<u32, Vec<Vec<Vec<u8>>>> = BTreeMap::new();
                    for (position, forms) in all {
                        parts.entry(position).or_default().push(forms);
                    }
                    parts.values().any(|part| {
                        part.iter()
                            .all(|forms| forms.iter().any(|f| texts.contains(f)))
                    })
                }
            },
            Ask::Pattern(_, _, word) => {
                let word = pattern_text(&definition.filters, unescaped(word).as_bytes());
                texts.iter().any(|text| text.starts_with(&word))
            }
            _ => false,
        })
    };
    let (mut out, mut at) = (Vec::new(), 0);
    for (start, end, texts) in positions.values() {
        if hit(texts) {
            out.extend_from_slice(&value[at..*start]);
            out.push(b'[');
            out.extend_from_slice(&value[*start..*end]);
            out.push(b']');
            at = *end;
        }
    }
    out.extend_from_slice(&value[at..]);
    out
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(192))]

    /// A highlight marks whole words where the analyzer says they stand, and a summary over the
    /// same words only cuts: it never splits a character.
    #[test]
    fn highlights_mark_the_words_the_analyzer_finds(
        definition in chosen().prop_map(|c| c.definition()),
        value in any_value(),
        asks in proptest::collection::vec(prop_oneof![
            3 => any_word().prop_map(|w| Ask::Word(vec![], w)),
            1 => long_word().prop_map(|w| Ask::Pattern(vec![], Shape::Prefix, w)),
        ], 1..4),
        verbatim in any::<bool>(),
        len in 0u32..5,
        frags in 0u32..4,
    ) {
        let engine = Rations::new(Config::default());
        let index = IndexDefinition::new("i")
            .analyzer("own", definition.clone())
            .field(IndexField::text("t").analyzer("own"))
            .field(IndexField::numeric("n"));
        engine.create_index(&index).unwrap();
        engine.hash_set("d", &[("t", &value), ("n", b"1")]).unwrap();
        // The number finds the document whatever the words do.
        let query: Vec<String> = asks.iter().map(|a| format!("({})", a.text())).collect();
        let query = format!("{} | @n:[1 1]", query.join(" | "));
        let brackets = Highlight {
            open: "[".to_owned(),
            close: "]".to_owned(),
            ..Highlight::default()
        };
        let shown = |options: SearchOptions| {
            let options = if verbatim { options.verbatim() } else { options };
            let page = engine.search("i", &query, &options.dialect(2)).unwrap();
            assert_eq!(page.total, 1, "{query}");
            let fields = &page.documents[0].fields;
            fields.iter().find(|(n, _)| n == b"t").map(|(_, v)| v.clone()).unwrap_or_default()
        };
        let expected = marked(&definition, &value, &asks, verbatim);
        let got = shown(SearchOptions::new().highlight_with(brackets));
        prop_assert_eq!(
            String::from_utf8_lossy(&got), String::from_utf8_lossy(&expected), "{}", query);
        let summary = shown(SearchOptions::new().summarize_with(Summarize {
            len: Some(len),
            frags: Some(frags),
            ..Summarize::default()
        }));
        if std::str::from_utf8(&value).is_ok() {
            prop_assert!(std::str::from_utf8(&summary).is_ok(), "{}: {:?}", query, summary);
        }
    }
}

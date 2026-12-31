//! A word in very many synonym groups: the search is fast, and answers as the same words typed as
//! `(a|b)` on an index without groups.

mod common;

use std::sync::mpsc::{channel, RecvTimeoutError};
use std::sync::Arc;
use std::time::Duration;

use common::{engine, keys, put};
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
use rations::search::SearchResult;

/// As many groups hold `car`.
const GROUPS: usize = 150;
/// As many words are in each group of the large search, `car` among them.
const WORDS: usize = 100;
/// As many are in each group where every document is highlighted, which takes long for each
/// document of a query of very many words. The documents hold no words past these.
const FEW_WORDS: usize = 10;
const DOCS: usize = 100;
/// What a search may take in a test build on a busy machine. Comparing each of the 15,000 words
/// with all others takes far longer.
const LIMIT: Duration = Duration::from_secs(10);

/// Member `at` of group `group`: a made-up word that no other member equals or shares a stem with,
/// and that is its own stem.
fn member(group: usize, at: usize) -> String {
    let syllable = |n: usize| {
        let consonant = char::from(b"bdfglmnprstvz"[n / 4]);
        format!("{consonant}{}", char::from(b"aiou"[n % 4]))
    };
    let two = |n: usize| syllable(n % 50) + &syllable(n / 50);
    format!("{}{}k", two(group), two(at))
}

/// The first `words` words of group `group`.
fn group(group: usize, words: usize) -> Vec<String> {
    let made_up = (1..words).map(|at| member(group, at));
    std::iter::once("car".to_owned()).chain(made_up).collect()
}

/// Text `n` of a document. Every 25th has none of the words, the others have different ones.
fn text(n: usize) -> String {
    let mut words = Vec::new();
    if n % 25 != 24 {
        words.push(member(n, 1));
        if n.is_multiple_of(2) {
            words.push(member(149, 9));
        }
        if n.is_multiple_of(3) {
            words.extend([member(n + 1, 2), member(n + 1, 2)]);
        }
        if n.is_multiple_of(7) {
            // Only a field that stems finds the plural.
            words.push(member(5, 3) + "s");
        }
        if n.is_multiple_of(10) {
            words.push("car".to_owned());
        }
    }
    words.extend((0..n % 4 + 1).map(|_| "filler".to_owned()));
    words.join(" ")
}

/// A field: its name, its analyzer, and which text document `n` has there.
type Field = (&'static str, &'static str, fn(usize) -> usize);

/// An index `i` of the documents with `fields`.
fn index(fields: &[Field]) -> Rations {
    let engine = engine();
    let mut index = IndexDefinition::new("i");
    for (name, analyzer, _) in fields {
        index = index.field(IndexField::text(name).analyzer(analyzer));
    }
    engine.create_index(&index).unwrap();
    for n in 0..DOCS {
        let texts: Vec<String> = fields.iter().map(|(_, _, of)| text(of(n))).collect();
        let pairs: Vec<(&str, &str)> = fields
            .iter()
            .zip(&texts)
            .map(|((name, ..), text)| (*name, text.as_str()))
            .collect();
        put(&engine, &format!("d:{n:02}"), &pairs);
    }
    engine
}

const ONE_FIELD: Field = ("t", "english", |n| n);
const TWO_FIELDS: [Field; 2] = [ONE_FIELD, ("o", "standard", |n| (n * 7 + 3) % DOCS)];

/// The answer to `query`. Fails as soon as it takes longer than [`LIMIT`], without waiting for it.
fn quick(engine: &Arc<Rations>, what: &str, query: &str, options: SearchOptions) -> SearchResult {
    let (send, answer) = channel();
    let (engine, query) = (Arc::clone(engine), query.to_owned());
    std::thread::spawn(move || {
        // Nobody listens any more if it took too long.
        let _ = send.send(engine.search("i", &query, &options));
    });
    match answer.recv_timeout(LIMIT) {
        Ok(page) => page.unwrap(),
        Err(RecvTimeoutError::Timeout) => panic!("{what} takes longer than {LIMIT:?}"),
        Err(RecvTimeoutError::Disconnected) => panic!("{what} panicked"),
    }
}

/// An index with groups of `words` words, one without groups, and the words of the groups typed out
/// as a query for that one.
fn grouped_and_typed(fields: &[Field], words: usize) -> (Arc<Rations>, Arc<Rations>, String) {
    let (grouped, plain) = (index(fields), index(fields));
    let mut typed = vec!["car".to_owned()];
    for n in 0..GROUPS {
        let words = group(n, words);
        let members: Vec<&str> = words.iter().map(String::as_str).collect();
        grouped
            .set_synonym_group("i", &format!("g{n:03}"), &members)
            .unwrap();
        typed.extend_from_slice(&words[1..]);
    }
    let typed = format!("({})", typed.join("|"));
    (Arc::new(grouped), Arc::new(plain), typed)
}

/// Both have the same total and the same documents in the same order, with equal scores,
/// explanations and texts.
fn assert_equal(found: &SearchResult, expected: &SearchResult) {
    assert_eq!(found.total, expected.total);
    assert_eq!(found.documents.len(), expected.documents.len());
    for (at, (one, other)) in found.documents.iter().zip(&expected.documents).enumerate() {
        let (one, other) = (format!("{one:?}"), format!("{other:?}"));
        assert_eq!(one, other, "document {at} of the ranking");
    }
}

/// Searches for `car` with the large groups, and for their words typed out: both are quick and
/// equal. Returns every document that is found.
fn check_large(fields: &[Field]) -> (SearchResult, [(Arc<Rations>, String); 2]) {
    let (grouped, plain, typed) = grouped_and_typed(fields, WORDS);
    let first = quick(&grouped, "a default search", "car", SearchOptions::new());
    let all = || {
        let options = SearchOptions::new().with_scores().explain_score();
        options.limit(0, DOCS)
    };
    let found = quick(&grouped, "a search with scores", "car", all());
    let expected = quick(&plain, "a search for the typed words", &typed, all());
    assert_equal(&found, &expected);
    assert_eq!(found.documents.len() as u64, found.total);
    // The default search ranks by score too: it is the first page of the same.
    assert_eq!(first.total, found.total);
    assert_eq!(keys(&first), keys(&found)[..10]);
    (found, [(grouped, "car".to_owned()), (plain, typed)])
}

/// Compares the scores of some documents with values worked out from the texts alone, outside of
/// this project, by the formula of BM25: a word counts once, with its stem if the document has it in
/// the field that stems and it has at least 4 letters.
fn assert_scores(found: &SearchResult, expected: &[(&str, f64)]) {
    for (key, score) in expected {
        let document = found.documents.iter().find(|d| d.key == *key).expect(key);
        let actual = document.score.expect("a score");
        assert!(
            (actual - score).abs() < 1e-4,
            "{key}: {actual}, not {score}"
        );
    }
}

/// In field `t`, which stems, every word but the filler is a word of the groups or the plural of one,
/// and is marked.
fn assert_marked(found: &SearchResult) {
    for document in &found.documents {
        let n: usize = document.key[2..].parse().unwrap();
        let marked = |word| match word {
            "filler" => String::from(word),
            word => format!("<b>{word}</b>"),
        };
        let expected: Vec<String> = text(n).split(' ').map(marked).collect();
        let (_, value) = (document.fields.iter().find(|(name, _)| name[..] == *b"t")).unwrap();
        assert_eq!(String::from_utf8_lossy(value), expected.join(" "));
    }
}

#[test]
fn a_word_in_many_groups_is_searched_quickly() {
    let (found, searches) = check_large(&[ONE_FIELD]);
    assert_eq!(found.total, 96);
    assert_eq!(keys(&found)[..4], ["d:00", "d:60", "d:84", "d:12"]);
    assert_scores(
        &found,
        &[
            ("d:00", 22.161158),
            ("d:01", 9.957436),
            ("d:03", 17.374902),
            ("d:07", 9.417147),
            ("d:30", 19.332499),
            ("d:42", 19.078327),
        ],
    );
    // The last document, highlighted. No limit: marking takes long, whatever the ranking does.
    let options = SearchOptions::new().with_scores().highlight().limit(95, 1);
    let [one, other] = searches.map(|(engine, q)| engine.search("i", &q, &options).unwrap());
    assert_equal(&one, &other);
    assert_eq!(keys(&one), keys(&found)[95..]);
    assert_marked(&one);
}

#[test]
fn a_word_in_many_groups_is_searched_quickly_in_two_fields() {
    let (found, _) = check_large(&TWO_FIELDS);
    assert_eq!(found.total, 100);
    assert_eq!(keys(&found)[..2], ["d:00", "d:90"]);
    assert_scores(
        &found,
        &[
            ("d:00", 27.595082),
            ("d:01", 13.617432),
            ("d:03", 19.920674),
            ("d:07", 13.973375),
            // Only the field that does not stem has a word of the groups.
            ("d:24", 4.374570),
            ("d:30", 23.677429),
            ("d:42", 24.004811),
        ],
    );
}

#[test]
fn a_word_in_many_groups_is_highlighted_as_the_typed_words() {
    for fields in [&[ONE_FIELD][..], &TWO_FIELDS] {
        let (grouped, plain, typed) = grouped_and_typed(fields, FEW_WORDS);
        let options = SearchOptions::new().with_scores().explain_score();
        let options = options.highlight().limit(0, DOCS);
        let found = grouped.search("i", "car", &options).unwrap();
        assert_equal(&found, &plain.search("i", &typed, &options).unwrap());
        assert!(found.total >= 96, "{}", found.total);
        assert_marked(&found);
    }
}

//! Custom analyzers: a tokenizer and filters built from a definition value, the gram
//! tokenizers, the filters in order, and the guarantee that the built-in analyzers and
//! `schema::word_spans` did not change when they were rebuilt on the same splitting, but for the marks
//! that separate words and the accents that `english` and `standard` fold.

use proptest::prelude::*;
use rations::analyzer::{
    Analyzer, AnalyzerDef, Filter, Term, Tokenizer, BUILTIN_NAMES, MAX_GRAM_SIZE, MAX_GRAM_WORD_LEN,
};
use rations::schema::{stem_token, word_spans, TagOptions, WordSpan, STOPWORDS};
use rations::Error;

fn def(tokenizer: Tokenizer, filters: &[Filter]) -> AnalyzerDef {
    AnalyzerDef {
        tokenizer,
        filters: filters.to_vec(),
    }
}

fn run(tokenizer: Tokenizer, filters: &[Filter], text: &[u8]) -> Vec<Term> {
    def(tokenizer, filters).analyze(text).unwrap()
}

fn strs(terms: &[Term]) -> Vec<String> {
    terms
        .iter()
        .map(|t| String::from_utf8_lossy(&t.text).into_owned())
        .collect()
}

fn positions(terms: &[Term]) -> Vec<u32> {
    terms.iter().map(|t| t.position).collect()
}

const LOWER: Filter = Filter::Lowercase;
const STOP: Filter = Filter::EnglishStopwords;
const STEM: Filter = Filter::EnglishStem;
const FOLD: Filter = Filter::FoldAccents;

// ---------------------------------------------------------------------------------------
// The T273 reference: the word split and the analyzer as they were before the rebuild.
// ---------------------------------------------------------------------------------------

fn old_separates(byte: u8) -> bool {
    byte.is_ascii_whitespace() || b",.<>{}[]\"':;!@#$%^&*()-+=~".contains(&byte)
}

/// The marks that separate words too, written out once more: the one thing the splitting has gained.
const MARKS: &str = "?¿¡«»„“”‘‚’…–—\u{a0}\u{202f}،؛؟";

fn mark_at(text: &[u8]) -> Option<usize> {
    let mut marks = MARKS.chars().map(String::from);
    marks
        .find(|mark| text.starts_with(mark.as_bytes()))
        .map(|mark| mark.len())
}

fn old_lower(bytes: &[u8]) -> Vec<u8> {
    match std::str::from_utf8(bytes) {
        Ok(text) => text.to_lowercase().into_bytes(),
        Err(_) => bytes.to_ascii_lowercase(),
    }
}

/// `schema::word_spans` as it was, copied, and cut at the marks.
fn old_word_spans(value: &[u8], case_sensitive: bool) -> Vec<WordSpan> {
    let mut found: Vec<WordSpan> = Vec::new();
    let mut word: Vec<u8> = Vec::new();
    let mut start = 0usize;
    let mut end = |word: &mut Vec<u8>, start: usize, stop: usize| {
        if !word.is_empty() {
            let finished = std::mem::take(word);
            let folded = if case_sensitive {
                finished
            } else {
                old_lower(&finished)
            };
            let stop_word = std::str::from_utf8(&folded)
                .ok()
                .is_some_and(|w| STOPWORDS.iter().any(|s| s.eq_ignore_ascii_case(w)));
            if !stop_word {
                let position = u32::try_from(found.len()).unwrap_or(u32::MAX);
                found.push(WordSpan {
                    position,
                    word: folded,
                    start,
                    end: stop,
                });
            }
        }
    };
    let mut i = 0usize;
    while i < value.len() {
        let byte = value[i];
        if byte == b'\\' {
            match value.get(i + 1) {
                Some(&next) if old_separates(next) || next == b'\\' => {
                    if word.is_empty() {
                        start = i;
                    }
                    word.push(next);
                    i += 2;
                }
                _ => {
                    end(&mut word, start, i);
                    i += 1;
                }
            }
        } else if old_separates(byte) {
            end(&mut word, start, i);
            i += 1;
        } else if let Some(len) = mark_at(&value[i..]) {
            end(&mut word, start, i);
            i += len;
        } else {
            if word.is_empty() {
                start = i;
            }
            word.push(byte);
            i += 1;
        }
    }
    end(&mut word, start, value.len());
    found
}

/// The T273 `Analyzer::analyze`, copied.
fn old_analyze(analyzer: Analyzer, text: &[u8]) -> Vec<Term> {
    match analyzer {
        Analyzer::Dictionary(_) => panic!("there was none"),
        Analyzer::Keyword => {
            if text.is_empty() {
                return Vec::new();
            }
            vec![Term {
                text: text.to_vec(),
                position: 0,
                start: 0,
                end: text.len(),
            }]
        }
        Analyzer::Standard | Analyzer::English => {
            let stem = analyzer == Analyzer::English;
            let mut terms = Vec::new();
            for mut span in old_word_spans(text, false) {
                // Accents are folded now, after the stopwords and before the stem.
                span.word = run(Tokenizer::Keyword, &[FOLD], &span.word).remove(0).text;
                let stemmed = if stem { stem_token(&span.word) } else { None };
                terms.push(Term {
                    text: span.word,
                    position: span.position,
                    start: span.start,
                    end: span.end,
                });
                if let Some(stemmed) = stemmed {
                    terms.push(Term {
                        text: stemmed,
                        position: span.position,
                        start: span.start,
                        end: span.end,
                    });
                }
            }
            terms
        }
        Analyzer::Stemmed(_) => unreachable!("the copy knows the three first built-ins"),
    }
}

/// The words of `text` as the standard tokenizer cuts them: the old split with the case
/// kept and the stopwords left in (positions count every word).
fn model_words(value: &[u8]) -> Vec<(u32, Vec<u8>, usize, usize)> {
    // The old splitter with stopwords not dropped: re-implemented on purpose, simply.
    let mut out = Vec::new();
    let mut word: Vec<u8> = Vec::new();
    let mut start = 0usize;
    let mut push = |word: &mut Vec<u8>, start: usize, stop: usize| {
        if !word.is_empty() {
            let position = out.len() as u32;
            out.push((position, std::mem::take(word), start, stop));
        }
    };
    let mut i = 0;
    while i < value.len() {
        let byte = value[i];
        if byte == b'\\' {
            match value.get(i + 1) {
                Some(&next) if old_separates(next) || next == b'\\' => {
                    if word.is_empty() {
                        start = i;
                    }
                    word.push(next);
                    i += 2;
                }
                _ => {
                    push(&mut word, start, i);
                    i += 1;
                }
            }
        } else if old_separates(byte) {
            push(&mut word, start, i);
            i += 1;
        } else if let Some(len) = mark_at(&value[i..]) {
            push(&mut word, start, i);
            i += len;
        } else {
            if word.is_empty() {
                start = i;
            }
            word.push(byte);
            i += 1;
        }
    }
    push(&mut word, start, value.len());
    out
}

/// The grams of the words of `text` computed from `Vec<char>` windows, no byte arithmetic.
fn model_grams(
    text: &[u8],
    min: usize,
    max: usize,
    edge: bool,
) -> Vec<(u32, Vec<u8>, usize, usize)> {
    let mut out = Vec::new();
    for (position, word, start, end) in model_words(text) {
        let Ok(word) = String::from_utf8(word) else {
            continue;
        };
        let chars: Vec<char> = word.chars().collect();
        for size in min..=max {
            if size > chars.len() {
                break;
            }
            let last = if edge { 0 } else { chars.len() - size };
            for from in 0..=last {
                let gram: String = chars[from..from + size].iter().collect();
                out.push((position, gram.into_bytes(), start, end));
            }
        }
    }
    out
}

// ---------------------------------------------------------------------------------------
// Acceptance criteria, through the public API (the builder's unit tests in analyzer.rs
// prove the same; these are the integration-level pairs).
// ---------------------------------------------------------------------------------------

#[test]
fn criterion_ngram_2_3_on_search() {
    let terms = run(Tokenizer::Ngram { min: 2, max: 3 }, &[], b"search");
    assert_eq!(
        strs(&terms),
        ["se", "ea", "ar", "rc", "ch", "sea", "ear", "arc", "rch"]
    );
    assert!(terms
        .iter()
        .all(|t| (t.position, t.start, t.end) == (0, 0, 6)));
}

#[test]
fn criterion_edge_ngram_2_4_on_search() {
    let terms = run(Tokenizer::EdgeNgram { min: 2, max: 4 }, &[], b"search");
    assert_eq!(strs(&terms), ["se", "sea", "sear"]);
}

#[test]
fn criterion_grams_cut_characters_not_bytes() {
    let text = "caf\u{e9}\u{1f600}\u{65e5}";
    let terms = run(Tokenizer::Ngram { min: 1, max: 1 }, &[], text.as_bytes());
    assert_eq!(
        strs(&terms),
        ["c", "a", "f", "\u{e9}", "\u{1f600}", "\u{65e5}"]
    );
    for term in &terms {
        assert!(std::str::from_utf8(&term.text).is_ok());
    }
    let edge = run(
        Tokenizer::EdgeNgram { min: 4, max: 5 },
        &[],
        text.as_bytes(),
    );
    assert_eq!(strs(&edge), ["caf\u{e9}", "caf\u{e9}\u{1f600}"]);
}

#[test]
fn criterion_bad_sizes_and_names_are_refused() {
    for (min, max) in [
        (0, 3),
        (0, 0),
        (3, 2),
        (1, 16),
        (16, 16),
        (1, u32::MAX),
        (u32::MAX, u32::MAX),
    ] {
        for tokenizer in [
            Tokenizer::Ngram { min, max },
            Tokenizer::EdgeNgram { min, max },
        ] {
            let definition = def(tokenizer, &[]);
            let error = definition.validate().unwrap_err();
            assert!(matches!(error, Error::InvalidArgument(_)), "{min} {max}");
            assert!(!error.to_string().is_empty());
            assert!(matches!(
                definition.analyze(b"search"),
                Err(Error::InvalidArgument(_))
            ));
        }
    }
    for &name in BUILTIN_NAMES {
        assert!(matches!(
            AnalyzerDef::check_name(name),
            Err(Error::InvalidArgument(_))
        ));
    }
    AnalyzerDef::check_name("my_ngrams").unwrap();
}

#[test]
fn criterion_filters_run_in_listed_order() {
    let a = run(Tokenizer::Standard, &[LOWER, STEM], b"RUNNING");
    let b = run(Tokenizer::Standard, &[STEM, LOWER], b"RUNNING");
    assert_eq!(strs(&a), ["running", "+run"]);
    assert_ne!(strs(&a), strs(&b));
    // Stopwords before and after lower case: an upper case stopword is dropped either way.
    let c = run(Tokenizer::Standard, &[STOP, LOWER], b"THE Fox");
    let d = run(Tokenizer::Standard, &[LOWER, STOP], b"THE Fox");
    assert_eq!(strs(&c), ["fox"]);
    assert_eq!(strs(&d), ["fox"]);
}

// ---------------------------------------------------------------------------------------
// Edge cases the criteria did not name.
// ---------------------------------------------------------------------------------------

#[test]
fn empty_and_separator_only_text_has_no_terms_for_every_tokenizer() {
    let tokenizers = [
        Tokenizer::Standard,
        Tokenizer::Keyword,
        Tokenizer::Ngram { min: 1, max: 15 },
        Tokenizer::EdgeNgram { min: 1, max: 15 },
    ];
    for tokenizer in tokenizers {
        for filters in [&[][..], &[LOWER, STOP, STEM][..]] {
            assert!(
                run(tokenizer.clone(), filters, b"").is_empty(),
                "{tokenizer:?}"
            );
        }
    }
    for tokenizer in [
        Tokenizer::Standard,
        Tokenizer::Ngram { min: 1, max: 3 },
        Tokenizer::EdgeNgram { min: 1, max: 3 },
    ] {
        assert!(
            run(tokenizer.clone(), &[], b" \t\n,.;- \\").is_empty(),
            "{tokenizer:?}"
        );
    }
    // A lone backslash is a separator; the keyword tokenizer still keeps the value.
    assert_eq!(run(Tokenizer::Keyword, &[], b"\\").len(), 1);
}

#[test]
fn gram_size_one_and_fifteen() {
    // Size 1 on both tokenizers.
    let ones = run(Tokenizer::Ngram { min: 1, max: 1 }, &[], b"abc");
    assert_eq!(strs(&ones), ["a", "b", "c"]);
    let edge_one = run(Tokenizer::EdgeNgram { min: 1, max: 1 }, &[], b"abc xyz");
    assert_eq!(strs(&edge_one), ["a", "x"]);
    assert_eq!(positions(&edge_one), [0, 1]);
    // Size 15 exactly: a 15-character word gives one gram, a 14-character word none.
    let fifteen = "abcdefghijklmno";
    assert_eq!(fifteen.len(), 15);
    let one = run(
        Tokenizer::Ngram { min: 15, max: 15 },
        &[],
        fifteen.as_bytes(),
    );
    assert_eq!(strs(&one), [fifteen]);
    let none = run(
        Tokenizer::Ngram { min: 15, max: 15 },
        &[],
        &fifteen.as_bytes()[..14],
    );
    assert!(none.is_empty());
    let edge = run(
        Tokenizer::EdgeNgram { min: 15, max: 15 },
        &[],
        b"abcdefghijklmnop",
    );
    assert_eq!(strs(&edge), ["abcdefghijklmno"]);
    // 1..=15 on a 16-character word.
    let all = run(
        Tokenizer::Ngram { min: 1, max: 15 },
        &[],
        b"abcdefghijklmnop",
    );
    let expected: usize = (1..=15).map(|size| 16 - size + 1).sum();
    assert_eq!(all.len(), expected);
    // The limit constant is the one the validator enforces.
    assert_eq!(MAX_GRAM_SIZE, 15);
    def(Tokenizer::Ngram { min: 15, max: 15 }, &[])
        .validate()
        .unwrap();
    assert!(def(Tokenizer::Ngram { min: 15, max: 16 }, &[])
        .validate()
        .is_err());
}

#[test]
fn max_fifteen_on_a_very_long_word() {
    let word = "x".repeat(200_000);
    let ngram = run(Tokenizer::Ngram { min: 1, max: 15 }, &[], word.as_bytes());
    // Only the first 256 characters are cut; a term still has the range of the whole word.
    let expected: usize = (1..=15).map(|size| MAX_GRAM_WORD_LEN - size + 1).sum();
    assert_eq!(ngram.len(), expected);
    assert!(ngram
        .iter()
        .all(|t| (t.position, t.start, t.end) == (0, 0, 200_000)));
    assert!(ngram.iter().all(|t| (1..=15).contains(&t.text.len())));
    let edge = run(
        Tokenizer::EdgeNgram { min: 1, max: 15 },
        &[],
        word.as_bytes(),
    );
    assert_eq!(edge.len(), 15);
    // A long word of 4 byte characters: 100k characters, 400k bytes.
    let wide = "\u{1f600}".repeat(100_000);
    let grams = run(Tokenizer::Ngram { min: 15, max: 15 }, &[], wide.as_bytes());
    assert_eq!(grams.len(), MAX_GRAM_WORD_LEN - 14);
    assert!(grams.iter().all(|t| t.text.len() == 60));
    // Many words, each with grams: positions follow the words.
    let many = "ab ".repeat(5_000);
    let terms = run(Tokenizer::Ngram { min: 1, max: 2 }, &[], many.as_bytes());
    assert_eq!(terms.len(), 5_000 * 3);
    assert_eq!(terms.last().unwrap().position, 4_999);
}

#[test]
fn multi_byte_characters_of_every_width() {
    // 1, 2, 3 and 4 byte characters, and a combining mark (a character of its own).
    let word = "a\u{e9}\u{65e5}\u{1f600}e\u{301}";
    let chars: Vec<char> = word.chars().collect();
    assert_eq!(chars.len(), 6);
    for size in 1..=6usize {
        let terms = run(
            Tokenizer::Ngram {
                min: size as u32,
                max: size as u32,
            },
            &[],
            word.as_bytes(),
        );
        assert_eq!(terms.len(), 6 - size + 1);
        for (from, term) in terms.iter().enumerate() {
            let expected: String = chars[from..from + size].iter().collect();
            assert_eq!(term.text, expected.as_bytes());
        }
    }
    // The range of a gram is the word's byte range, not the gram's.
    let text = format!("  {word}  ");
    let terms = run(Tokenizer::Ngram { min: 2, max: 2 }, &[], text.as_bytes());
    assert!(terms
        .iter()
        .all(|t| (t.start, t.end) == (2, 2 + word.len())));
    // A lower case that changes the length (U+0130 becomes two characters) does not panic.
    let terms = run(
        Tokenizer::Ngram { min: 1, max: 2 },
        &[LOWER],
        "\u{130}x".as_bytes(),
    );
    assert!(terms.iter().all(|t| std::str::from_utf8(&t.text).is_ok()));
    // The gram is cut before the filter: `\u{130}` is one gram character, lowered to two.
    assert_eq!(strs(&terms)[0], "i\u{307}");
    // Lower case on grams of upper case multi-byte text.
    let terms = run(
        Tokenizer::EdgeNgram { min: 1, max: 3 },
        &[LOWER],
        "\u{c9}T\u{c9}".as_bytes(),
    );
    assert_eq!(strs(&terms), ["\u{e9}", "\u{e9}t", "\u{e9}t\u{e9}"]);
}

#[test]
fn escaped_separators_stay_in_the_word_and_are_gram_characters() {
    let text = b"a\\-b c\\\\d";
    // `a\-b` is the word `a-b` (bytes 0..5); `c\\d` is the word `c\d` (bytes 6..10).
    let terms = run(Tokenizer::Ngram { min: 2, max: 3 }, &[], text);
    assert_eq!(strs(&terms), ["a-", "-b", "a-b", "c\\", "\\d", "c\\d"]);
    assert_eq!(positions(&terms), [0, 0, 0, 1, 1, 1]);
    assert!(terms[..3].iter().all(|t| (t.start, t.end) == (0, 4)));
    assert!(terms[3..].iter().all(|t| (t.start, t.end) == (5, 9)));
    assert_eq!(&text[0..4], b"a\\-b");
    assert_eq!(&text[5..9], b"c\\\\d");
    // An unescaped separator splits: no gram crosses it.
    let split = run(Tokenizer::Ngram { min: 2, max: 3 }, &[], b"a-b");
    assert!(split.is_empty());
    // A backslash before an ordinary byte ends the word.
    let ended = run(Tokenizer::EdgeNgram { min: 1, max: 2 }, &[], b"ab\\cd");
    assert_eq!(strs(&ended), ["a", "ab", "c", "cd"]);
    // An escaped separator at the start of a word: the word starts at the backslash.
    let start = run(Tokenizer::EdgeNgram { min: 1, max: 3 }, &[], b" \\,ab");
    assert_eq!(strs(&start), [",", ",a", ",ab"]);
    assert!(start.iter().all(|t| (t.start, t.end) == (1, 5)));
    // The standard tokenizer agrees with the built-in split on what a word is.
    let standard = run(Tokenizer::Standard, &[], text);
    assert_eq!(strs(&standard), ["a-b", "c\\d"]);
}

#[test]
fn a_word_that_starts_with_plus_is_not_a_stem() {
    // `\+run` is the word `+run`; `running` has the stem `+run`; both are terms.
    let terms = run(
        Tokenizer::Standard,
        &[LOWER, STOP, STEM],
        b"\\+running running",
    );
    assert_eq!(strs(&terms), ["+running", "++run", "running", "+run"]);
    assert_eq!(positions(&terms), [0, 0, 1, 1]);
    // Grams of such a word keep the plus.
    let grams = run(Tokenizer::EdgeNgram { min: 1, max: 3 }, &[], b"\\+ab");
    assert_eq!(strs(&grams), ["+", "+a", "+ab"]);
    // The second stem filter does not take a word that starts with `+` for a stem.
    let twice = run(Tokenizer::Standard, &[LOWER, STEM, STEM], b"\\+running");
    assert_eq!(strs(&twice), ["+running", "++run"]);
    // The word `+run` is stemmed on its own: it is long enough.
    let own = run(Tokenizer::Standard, &[STEM], b"\\+walks");
    assert_eq!(strs(&own), ["+walks", "++walk"]);
    // The built-in english agrees.
    let english = Analyzer::English.analyze(b"\\+running");
    assert_eq!(strs(&english), ["+running", "++run"]);
}

#[test]
fn filters_listed_twice() {
    assert_eq!(
        strs(&run(
            Tokenizer::Standard,
            &[LOWER, LOWER, STOP, STOP],
            b"The FOX"
        )),
        ["fox"]
    );
    // A second stem filter adds nothing, also over several words and with stopwords between.
    let once = run(Tokenizer::Standard, &[LOWER, STEM], b"Running Walks cat");
    let twice = run(
        Tokenizer::Standard,
        &[LOWER, STEM, STEM],
        b"Running Walks cat",
    );
    let thrice = run(
        Tokenizer::Standard,
        &[LOWER, STEM, STOP, STEM, STEM],
        b"Running Walks cat",
    );
    assert_eq!(strs(&once), ["running", "+run", "walks", "+walk", "cat"]);
    assert_eq!(once, twice);
    assert_eq!(once, thrice);
    // Stem twice on grams: each gram is stemmed at most once.
    let grams = run(
        Tokenizer::EdgeNgram { min: 4, max: 6 },
        &[LOWER, STEM, STEM],
        b"walking",
    );
    let single = run(
        Tokenizer::EdgeNgram { min: 4, max: 6 },
        &[LOWER, STEM],
        b"walking",
    );
    assert_eq!(grams, single);
}

#[test]
fn positions_follow_the_words_that_are_left() {
    // Stopwords take no position, between words and at both ends.
    let terms = run(
        Tokenizer::Standard,
        &[LOWER, STOP],
        b"The a fox is the red of",
    );
    assert_eq!(strs(&terms), ["fox", "red"]);
    assert_eq!(positions(&terms), [0, 1]);
    // The same text, stopwords kept: each word has its position.
    let kept = run(Tokenizer::Standard, &[LOWER], b"The a fox is the red of");
    assert_eq!(positions(&kept), [0, 1, 2, 3, 4, 5, 6]);
    // Grams: a word whose every gram is a stopword is dropped whole and takes no position.
    let terms = run(
        Tokenizer::Ngram { min: 2, max: 2 },
        &[LOWER, STOP],
        b"of fox to red",
    );
    assert_eq!(strs(&terms), ["fo", "ox", "re", "ed"]);
    assert_eq!(positions(&terms), [0, 0, 1, 1]);
    // A word with some grams dropped keeps its position.
    let terms = run(
        Tokenizer::Ngram { min: 2, max: 2 },
        &[LOWER, STOP],
        b"fox oft red",
    );
    assert_eq!(strs(&terms), ["fo", "ox", "ft", "re", "ed"]);
    assert_eq!(positions(&terms), [0, 0, 1, 2, 2]);
    // Byte ranges are those of the word in the original text, not renumbered.
    assert_eq!((terms[0].start, terms[0].end), (0, 3));
    assert_eq!((terms[2].start, terms[2].end), (4, 7));
    assert_eq!((terms[3].start, terms[3].end), (8, 11));
    // Every word dropped: nothing.
    assert!(run(Tokenizer::Standard, &[LOWER, STOP], b"to be or not to be").is_empty());
    assert!(run(Tokenizer::Standard, &[LOWER, STOP], b"the of a is").is_empty());
    // A stem filter after the stopwords gives the stems of the words that are left.
    let terms = run(
        Tokenizer::Standard,
        &[LOWER, STOP, STEM],
        b"the running the walks",
    );
    assert_eq!(strs(&terms), ["running", "+run", "walks", "+walk"]);
    assert_eq!(positions(&terms), [0, 0, 1, 1]);
    // The keyword tokenizer has one position at most.
    let kw = run(Tokenizer::Keyword, &[LOWER, STOP], b"The");
    assert!(kw.is_empty());
    let kw = run(Tokenizer::Keyword, &[LOWER, STOP], b"The Fox");
    assert_eq!(
        (positions(&kw), strs(&kw)),
        (vec![0], vec!["the fox".to_owned()])
    );
}

#[test]
fn stopwords_are_matched_in_any_case_before_lower_case() {
    let terms = run(Tokenizer::Standard, &[STOP], b"THE The tHe fox");
    assert_eq!(strs(&terms), ["fox"]);
    assert_eq!(positions(&terms), [0]);
}

/// Known bug: `Filter::EnglishStem` decides that a term "has its stem" by looking at the
/// next term: if that is a stem, the term is skipped. After a stopword filter dropped the word
/// a stem belonged to, the next term is the stem of a different word, so a term that has no
/// stem yet is skipped, and its stem depends on its neighbour. `\u{130}a` is 3 bytes (too short
/// to stem) until lower case makes it 4 bytes.
#[test]
fn a_stem_of_a_dropped_word_does_not_stop_the_next_word_from_being_stemmed() {
    let filters = [STEM, STOP, LOWER, STEM];
    let alone = run(Tokenizer::Standard, &filters, "\u{130}a".as_bytes());
    assert_eq!(strs(&alone), ["i\u{307}a", "+i\u{307}a"]);
    // `there` is dropped, its stem `+there` stays; `\u{130}a` must be stemmed all the same.
    let before = run(Tokenizer::Standard, &filters, "\u{130}a there".as_bytes());
    assert_eq!(
        strs(&before),
        ["i\u{307}a", "+i\u{307}a", "+there"],
        "the stem of the first word is lost"
    );
}

#[test]
fn non_utf8_input() {
    let text = b"\xff\xfe ab \xc3 cd";
    // The standard tokenizer keeps the bytes; lower case is ASCII only for them.
    let standard = run(Tokenizer::Standard, &[LOWER, STOP, STEM], b"\xffAB \xc3(X");
    assert_eq!(standard.len(), 3);
    assert_eq!(standard[0].text, b"\xffab");
    assert_eq!(standard[1].text, b"\xc3");
    // Grams skip the words that are not valid UTF-8 and the others keep their positions
    // counted over the words that still have a term.
    let ngram = run(Tokenizer::Ngram { min: 1, max: 2 }, &[], text);
    assert_eq!(strs(&ngram), ["a", "b", "ab", "c", "d", "cd"]);
    assert_eq!(positions(&ngram), [0, 0, 0, 1, 1, 1]);
    assert_eq!((ngram[0].start, ngram[0].end), (3, 5));
    let edge = run(
        Tokenizer::EdgeNgram { min: 1, max: 2 },
        &[LOWER],
        b"\xffab AB",
    );
    assert_eq!(strs(&edge), ["a", "ab"]);
    // The keyword tokenizer keeps any bytes; lower case is ASCII for invalid UTF-8.
    let keyword = run(Tokenizer::Keyword, &[LOWER], b"\xff\xfeABC");
    assert_eq!(keyword[0].text, b"\xff\xfeabc");
    // A single invalid byte, and a text that is only invalid bytes.
    assert!(run(Tokenizer::Ngram { min: 1, max: 3 }, &[], b"\xff").is_empty());
    assert!(run(
        Tokenizer::EdgeNgram { min: 1, max: 3 },
        &[],
        b"\x80\x81\x82"
    )
    .is_empty());
    // An invalid word has no stem.
    assert_eq!(
        strs(&run(Tokenizer::Standard, &[STEM], b"\xff\xff\xff\xff\xff")).len(),
        1
    );
    // A truncated multi-byte character at the end of a word that is otherwise fine.
    assert!(run(
        Tokenizer::Ngram { min: 1, max: 3 },
        &[],
        "ab\u{e9}".as_bytes().split_last().unwrap().1
    )
    .is_empty());
}

#[test]
fn definitions_are_plain_values() {
    let a = def(Tokenizer::Ngram { min: 2, max: 3 }, &[LOWER, STOP]);
    let b = a.clone();
    assert_eq!(a, b);
    assert_ne!(a, def(Tokenizer::Ngram { min: 2, max: 3 }, &[STOP, LOWER]));
    assert_ne!(
        a,
        def(Tokenizer::EdgeNgram { min: 2, max: 3 }, &[LOWER, STOP])
    );
    let mut set = std::collections::HashSet::new();
    set.insert(a);
    assert!(set.contains(&b));
    // Analyzing twice gives the same terms.
    assert_eq!(
        b.analyze(b"Hello World").unwrap(),
        b.analyze(b"Hello World").unwrap()
    );
}

#[test]
fn builtin_definitions_are_what_they_say() {
    assert_eq!(Analyzer::Standard.definition().filters, [LOWER, STOP, FOLD]);
    assert_eq!(
        Analyzer::English.definition().filters,
        [LOWER, STOP, FOLD, STEM]
    );
    assert!(Analyzer::Keyword.definition().filters.is_empty());
    // A custom definition that spells the built-in out gives the same terms.
    let spelled = def(Tokenizer::Standard, &[LOWER, STOP, FOLD, STEM]);
    for sample in [
        &b"The Running Shoes"[..],
        b"",
        b"\xff running",
        b"Red\\-ish walks",
        "Thé résumés".as_bytes(),
    ] {
        assert_eq!(
            spelled.analyze(sample).unwrap(),
            Analyzer::English.analyze(sample)
        );
    }
}

// ---------------------------------------------------------------------------------------
// Properties.
// ---------------------------------------------------------------------------------------

/// Bytes that hit the splitter: separators, the escape, ASCII letters, stopwords' letters,
/// and arbitrary bytes.
fn splitty_bytes() -> impl Strategy<Value = Vec<u8>> {
    let pool: Vec<u8> = b"\\ ,.-+_aAtThHeE\t\nxyz09'".to_vec();
    proptest::collection::vec(
        prop_oneof![
            3 => proptest::sample::select(pool),
            1 => any::<u8>(),
        ],
        0..120,
    )
}

fn any_text() -> impl Strategy<Value = Vec<u8>> {
    prop_oneof![
        splitty_bytes(),
        // Valid Unicode, escapes and spaces mixed in.
        "[a-zA-Z\\\\ ,\\-+\u{e9}\u{c9}\u{65e5}\u{1f600}\u{130}]{0,40}".prop_map(String::into_bytes),
        // The marks next to letters, escapes and separators.
        "[abT\\\\ ,\u{e9}?¿¡«»„“”‘‚’…–—\u{a0}\u{202f}،؛؟]{0,40}".prop_map(String::into_bytes),
        proptest::collection::vec(any::<u8>(), 0..200),
    ]
}

fn any_tokenizer() -> impl Strategy<Value = Tokenizer> {
    prop_oneof![
        Just(Tokenizer::Standard),
        Just(Tokenizer::Keyword),
        (1u32..=15, 0u32..=14).prop_map(|(min, extra)| Tokenizer::Ngram {
            min,
            max: (min + extra).min(15)
        }),
        (1u32..=15, 0u32..=14).prop_map(|(min, extra)| Tokenizer::EdgeNgram {
            min,
            max: (min + extra).min(15)
        }),
    ]
}

fn any_filters() -> impl Strategy<Value = Vec<Filter>> {
    proptest::collection::vec(prop_oneof![Just(LOWER), Just(STOP), Just(STEM)], 0..6)
}

proptest! {
    /// The built-in analyzers give what they gave before the rebuild: the same terms,
    /// positions and byte ranges, in the same order, for arbitrary bytes.
    #[test]
    fn builtins_equal_their_t273_behaviour(text in any_text()) {
        for analyzer in [Analyzer::English, Analyzer::Standard, Analyzer::Keyword] {
            prop_assert_eq!(analyzer.analyze(&text), old_analyze(analyzer, &text), "{}", analyzer.name());
            prop_assert_eq!(
                analyzer.definition().analyze(&text).unwrap(),
                old_analyze(analyzer, &text)
            );
        }
    }

    /// `english` still equals `TagOptions::tokens` with words and stems.
    #[test]
    fn english_terms_equal_tag_options_tokens(text in any_text()) {
        let stemmed = TagOptions { words: true, stem: true, ..TagOptions::default() };
        let mut texts: Vec<Vec<u8>> =
            Analyzer::English.analyze(&text).into_iter().map(|t| t.text).collect();
        texts.sort_unstable();
        texts.dedup();
        prop_assert_eq!(texts, stemmed.tokens(&text));
        let plain = TagOptions { words: true, ..TagOptions::default() };
        let mut texts: Vec<Vec<u8>> =
            Analyzer::Standard.analyze(&text).into_iter().map(|t| t.text).collect();
        texts.sort_unstable();
        texts.dedup();
        prop_assert_eq!(texts, plain.tokens(&text));
        let keyword = Analyzer::Keyword.analyze(&text);
        prop_assert_eq!(keyword.len(), usize::from(!text.is_empty()));
    }

    /// `schema::word_spans` is unchanged for arbitrary bytes, both cases.
    #[test]
    fn word_spans_are_unchanged(text in any_text()) {
        for case_sensitive in [false, true] {
            prop_assert_eq!(
                word_spans(&text, case_sensitive),
                old_word_spans(&text, case_sensitive)
            );
        }
    }

    /// Any definition on any bytes: terms are inside the text, not empty, ordered, and the
    /// positions are consecutive from 0.
    #[test]
    fn any_definition_gives_well_formed_terms(
        text in any_text(),
        tokenizer in any_tokenizer(),
        filters in any_filters(),
    ) {
        let definition = def(tokenizer, &filters);
        let terms = definition.analyze(&text).unwrap();
        prop_assert_eq!(&terms, &definition.analyze(&text).unwrap());
        let mut last: Option<&Term> = None;
        for term in &terms {
            prop_assert!(term.start <= term.end && term.end <= text.len());
            prop_assert!(!term.text.is_empty());
            match last {
                None => prop_assert_eq!(term.position, 0),
                Some(before) => {
                    prop_assert!(term.position == before.position || term.position == before.position + 1);
                    if term.position == before.position {
                        prop_assert_eq!((before.start, before.end), (term.start, term.end));
                    } else {
                        prop_assert!(term.start >= before.end);
                    }
                }
            }
            last = Some(term);
        }
    }

    /// Grams equal a model that cuts `Vec<char>` windows of each word, with no filters.
    #[test]
    fn grams_equal_a_character_window_model(
        text in any_text(),
        min in 1u32..=15,
        extra in 0u32..=14,
        edge in any::<bool>(),
    ) {
        let max = (min + extra).min(15);
        let tokenizer = if edge { Tokenizer::EdgeNgram { min, max } } else { Tokenizer::Ngram { min, max } };
        let terms = run(tokenizer, &[], &text);
        let model = model_grams(&text, min as usize, max as usize, edge);
        // Positions of the model count every word; the analyzer counts the words that have a
        // term. Compare through the byte ranges, which identify the word.
        prop_assert_eq!(terms.len(), model.len());
        let mut dense = 0u32;
        let mut previous: Option<(usize, usize)> = None;
        for (term, (_, gram, start, end)) in terms.iter().zip(&model) {
            prop_assert_eq!(&term.text, gram);
            prop_assert_eq!((term.start, term.end), (*start, *end));
            if previous.is_some_and(|p| p != (*start, *end)) {
                dense += 1;
            }
            previous = Some((*start, *end));
            prop_assert_eq!(term.position, dense);
        }
    }

    /// The standard tokenizer with no filters is the old split without the stopwords dropped.
    #[test]
    fn standard_without_filters_is_the_raw_split(text in any_text()) {
        let terms = run(Tokenizer::Standard, &[], &text);
        let model = model_words(&text);
        prop_assert_eq!(terms.len(), model.len());
        for (term, (position, word, start, end)) in terms.iter().zip(model) {
            prop_assert_eq!((term.position, &term.text, term.start, term.end), (position, &word, start, end));
        }
    }

    /// A filter listed twice gives what it gives once, except the ones that are not
    /// idempotent by design (none of the three: lower case, stopwords and stem are).
    #[test]
    fn a_repeated_filter_adds_nothing(
        text in any_text(),
        tokenizer in any_tokenizer(),
        filter in prop_oneof![Just(LOWER), Just(STOP), Just(STEM)],
    ) {
        let once = run(tokenizer.clone(), &[LOWER, filter], &text);
        let twice = run(tokenizer, &[LOWER, filter, filter], &text);
        prop_assert_eq!(once, twice);
    }

    /// Validation accepts exactly `1 <= min <= max <= 15`.
    #[test]
    fn validation_is_the_size_rule(min in 0u32..40, max in 0u32..40) {
        for tokenizer in [Tokenizer::Ngram { min, max }, Tokenizer::EdgeNgram { min, max }] {
            let ok = min >= 1 && min <= max && max <= 15;
            prop_assert_eq!(def(tokenizer.clone(), &[]).validate().is_ok(), ok);
            prop_assert_eq!(def(tokenizer, &[]).analyze(b"search").is_ok(), ok);
        }
    }
}

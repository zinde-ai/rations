//! The `regex_split` and `regex_capture` tokenizers: each acceptance criterion, the refusals,
//! the process-wide compiled-pattern cache under many threads, non-UTF-8 and multi-byte text,
//! flags and Unicode classes, large texts, and properties of the terms they give.

use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use proptest::prelude::*;
use rations::analyzer::{AnalyzerDef, Filter, Term, Tokenizer, MAX_PATTERN_LEN};
use rations::Error;

fn split_def(pattern: &str) -> AnalyzerDef {
    AnalyzerDef {
        tokenizer: Tokenizer::RegexSplit {
            pattern: pattern.to_string(),
        },
        filters: vec![],
    }
}

fn capture_def(pattern: &str, group: u32) -> AnalyzerDef {
    AnalyzerDef {
        tokenizer: Tokenizer::RegexCapture {
            pattern: pattern.to_string(),
            group,
        },
        filters: vec![],
    }
}

fn split(pattern: &str, text: &[u8]) -> Vec<Term> {
    split_def(pattern).analyze(text).unwrap()
}

fn capture(pattern: &str, group: u32, text: &[u8]) -> Vec<Term> {
    capture_def(pattern, group).analyze(text).unwrap()
}

fn strs(terms: &[Term]) -> Vec<String> {
    terms
        .iter()
        .map(|t| String::from_utf8_lossy(&t.text).into_owned())
        .collect()
}

fn ranges(terms: &[Term]) -> Vec<(usize, usize)> {
    terms.iter().map(|t| (t.start, t.end)).collect()
}

fn refusal(definition: &AnalyzerDef) -> String {
    match definition.validate() {
        Err(Error::InvalidArgument(message)) => message,
        other => panic!("expected InvalidArgument, got {other:?}"),
    }
}

/// Every term is non-empty, its text is the slice of the input at its range, the ranges are in
/// order and do not overlap, and the positions count up from 0.
fn assert_well_formed(text: &[u8], terms: &[Term]) {
    let mut last_end = 0usize;
    for (index, term) in terms.iter().enumerate() {
        assert!(!term.text.is_empty(), "empty term at {index}");
        assert!(term.start < term.end, "empty range at {index}");
        assert!(term.end <= text.len(), "range past the text at {index}");
        assert_eq!(
            &text[term.start..term.end],
            term.text.as_slice(),
            "term {index} is not the slice at its range"
        );
        assert!(term.start >= last_end, "ranges overlap at {index}");
        assert_eq!(term.position as usize, index);
        last_end = term.end;
    }
}

// ---------------------------------------------------------------------------------------
// The acceptance criteria of T275.
// ---------------------------------------------------------------------------------------

/// Criterion: `regex_split` with `[-_/]+` on `"a-b_c/d"` gives `a, b, c, d`
/// (the builder's `analyzer::regex_split_cuts_at_matches` is the unit test; this is the
/// integration one).
#[test]
fn criterion_regex_split_cuts_at_matches() {
    let terms = split("[-_/]+", b"a-b_c/d");
    assert_eq!(strs(&terms), ["a", "b", "c", "d"]);
    assert_eq!(ranges(&terms), [(0, 1), (2, 3), (4, 5), (6, 7)]);
}

/// Criterion: `regex_capture` with `(\w+)@(\w+)\.com` and group 2 on two addresses gives the
/// two domains.
#[test]
fn criterion_regex_capture_returns_the_group() {
    let text = b"ann@acme.com bob@globex.com";
    let terms = capture(r"(\w+)@(\w+)\.com", 2, text);
    assert_eq!(strs(&terms), ["acme", "globex"]);
    assert_well_formed(text, &terms);
}

/// Criterion: each refusal gives its own clear error.
#[test]
fn criterion_each_refusal_has_its_own_error() {
    let too_long = refusal(&split_def(&"a".repeat(MAX_PATTERN_LEN + 1)));
    let bad = refusal(&split_def("(unclosed"));
    let empty = refusal(&split_def("a*"));
    let group = refusal(&capture_def("(a)", 7));
    assert!(too_long.contains("1000"), "{too_long}");
    assert!(bad.contains("does not compile"), "{bad}");
    assert!(empty.contains("empty string"), "{empty}");
    assert!(group.contains("group 7"), "{group}");
    let all = [&too_long, &bad, &empty, &group];
    let distinct: HashSet<&&String> = all.iter().collect();
    assert_eq!(distinct.len(), 4);
}

/// Criterion: a pattern like `(a+)+$` on 100,000 `a` finishes within a second.
#[test]
fn criterion_a_pattern_cannot_run_away() {
    let text = "a".repeat(100_000);
    // Warm the cache so the clock sees matching, not compiling.
    split_def("(a+)+$").validate().unwrap();
    capture_def("(a+)+$", 1).validate().unwrap();
    let started = Instant::now();
    let a = split("(a+)+$", text.as_bytes());
    let b = capture("(a+)+$", 1, text.as_bytes());
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
    assert!(a.is_empty());
    assert_eq!(ranges(&b), [(0, 100_000)]);
}

// ---------------------------------------------------------------------------------------
// Plain data: Clone, Eq, Hash, Debug, Send, Sync.
// ---------------------------------------------------------------------------------------

#[test]
fn definitions_are_clone_eq_hash_debug_send_sync() {
    fn needs<T: Clone + Eq + std::hash::Hash + std::fmt::Debug + Send + Sync + 'static>() {}
    needs::<Tokenizer>();
    needs::<AnalyzerDef>();
    needs::<Filter>();

    let a = capture_def("(a)(b)", 2);
    let b = a.clone();
    assert_eq!(a, b);
    let mut set = HashSet::new();
    assert!(set.insert(a.clone()));
    assert!(!set.insert(b));
    // Every field takes part in equality and hash.
    for other in [
        capture_def("(a)(b)", 1),
        capture_def("(a)(c)", 2),
        split_def("(a)(b)"),
    ] {
        assert_ne!(a, other);
        assert!(set.insert(other));
    }
    assert_eq!(set.len(), 4);
    // A clone is independent: it analyzes alike.
    assert_eq!(
        a.analyze(b"ab ab").unwrap(),
        a.clone().analyze(b"ab ab").unwrap()
    );
    // Debug shows the pattern.
    assert!(format!("{a:?}").contains("(a)(b)"));
}

// ---------------------------------------------------------------------------------------
// Refusals: boundaries.
// ---------------------------------------------------------------------------------------

#[test]
fn pattern_length_is_in_bytes_not_characters() {
    // 500 two-byte characters are 1,000 bytes: allowed. 501 are 1,002 bytes: refused.
    split_def(&"\u{e9}".repeat(500)).validate().unwrap();
    let message = refusal(&split_def(&"\u{e9}".repeat(501)));
    assert!(message.contains("1002"), "{message}");
    // A thousand-byte pattern that is a capture with the group at the end is fine too.
    let pattern = format!("{}(b)", "a".repeat(MAX_PATTERN_LEN - 3));
    assert_eq!(pattern.len(), MAX_PATTERN_LEN);
    capture_def(&pattern, 1).validate().unwrap();
}

#[test]
fn a_long_pattern_is_refused_every_time_not_cached() {
    let long = "a".repeat(MAX_PATTERN_LEN + 1);
    for _ in 0..3 {
        assert!(refusal(&split_def(&long)).contains("limit of 1000"));
        assert!(refusal(&capture_def(&long, 0)).contains("limit of 1000"));
    }
    // A refused pattern analyzes to an error, not to silence.
    assert!(split_def(&long).analyze(b"a").is_err());
}

#[test]
fn an_absurd_group_number_is_refused_without_panicking() {
    for group in [2, 255, 65_536, u32::MAX - 1, u32::MAX] {
        let message = refusal(&capture_def("(a)", group));
        assert!(
            message.contains(&format!("group {group} does not exist")),
            "{message}"
        );
    }
    // Named groups count by position.
    capture_def("(?P<x>a)(b)", 2).validate().unwrap();
    assert!(capture_def("(?P<x>a)(b)", 3).validate().is_err());
    // A non-capturing group is not a group.
    assert!(capture_def("(?:a)", 1).validate().is_err());
    capture_def("(?:a)", 0).validate().unwrap();
}

#[test]
fn empty_matching_patterns_are_refused_in_every_form() {
    for pattern in [
        "",
        "a*",
        "a?",
        "a{0}",
        "a{0,3}",
        "(?:)",
        "()",
        "(a*)(b*)",
        "^",
        "$",
        r"\A",
        r"\z",
        r"\b",
        r"\B",
        r"\b{start}",
        r"\b{end}",
        r"\b{start-half}",
        r"\b{end-half}",
        "(?m)^",
        "(?m)$",
        "(?m)^$",
        "(?mR)^",
        r"(?-u:\b)",
        r"(?-u:\B)",
        "(?i)x*",
        r"\p{L}*",
        r"[^a]*",
        "a|",
        "|a",
        "(?:a|b|)",
        r"^\b",
        r"$\B",
        r"\s*",
        r"\w?\b",
    ] {
        for definition in [split_def(pattern), capture_def(pattern, 0)] {
            let message = refusal(&definition);
            assert!(
                message.contains("empty string"),
                "{pattern:?} was refused for another reason: {message}"
            );
        }
    }
}

#[test]
fn non_empty_patterns_that_look_risky_are_accepted() {
    for pattern in [
        r"\s+",
        r"\w",
        "a{1}",
        "a|b",
        r"\bfoo\b",
        r"^foo",
        r"foo$",
        r"(?m)^#",
        r"\Bx",
        r"(?i)ß",
        r"\x00",
        r"[\x00-\x1f]",
        r"(?s).",
        r"\n",
        r"(?-u:\xff)",
        r"\p{Greek}+",
    ] {
        split_def(pattern)
            .validate()
            .unwrap_or_else(|e| panic!("{pattern}: {e}"));
        capture_def(pattern, 0)
            .validate()
            .unwrap_or_else(|e| panic!("{pattern}: {e}"));
    }
}

#[test]
fn unsupported_syntax_is_a_compile_error() {
    for pattern in [
        r"(?=a)a",
        r"(?!a)a",
        r"(?<=a)b",
        r"(?<!a)b",
        r"(a)\1",
        r"[z-a]",
        r"\p{NoSuchClass}",
        r"(?P<n>a)(?P<n>b)",
        "a{2,1}",
        r"\",
    ] {
        let message = refusal(&split_def(pattern));
        assert!(message.contains("does not compile"), "{pattern}: {message}");
    }
}

#[test]
fn a_pattern_too_big_to_compile_is_an_error_not_a_hang_or_a_panic() {
    let started = Instant::now();
    for pattern in [
        r"((a{100}){100}){100}",
        r"\p{L}{1000}",
        r"(\w{200}){200}",
        r"[a-z]{1000}{1000}",
        r"a{100000}",
        r"(?i)\w{500}",
        r".{1000}",
    ] {
        // Accepted or refused is the engine's choice; neither may panic, and both are quick.
        match split_def(pattern).validate() {
            Ok(()) | Err(Error::InvalidArgument(_)) => {}
            Err(other) => panic!("{pattern}: {other:?}"),
        }
    }
    assert!(
        started.elapsed() < Duration::from_secs(30),
        "{:?}",
        started.elapsed()
    );
}

// ---------------------------------------------------------------------------------------
// Text: invalid UTF-8, multi-byte, big.
// ---------------------------------------------------------------------------------------

#[test]
fn invalid_utf8_does_not_panic_and_keeps_its_bytes() {
    let text: &[u8] = b"\xff-\xfe\x80-ok-\xc3";
    let terms = split("-", text);
    assert_eq!(
        terms.iter().map(|t| t.text.clone()).collect::<Vec<_>>(),
        [
            b"\xff".to_vec(),
            b"\xfe\x80".to_vec(),
            b"ok".to_vec(),
            b"\xc3".to_vec()
        ]
    );
    assert_well_formed(text, &terms);
    // A pattern may name the bad byte with a byte class.
    let terms = split(r"(?-u:\xff)", b"a\xffb\xffc");
    assert_eq!(strs(&terms), ["a", "b", "c"]);
    let terms = capture(r"(?-u:(\xff+))", 1, b"a\xff\xffb\xff");
    assert_eq!(
        terms.iter().map(|t| t.text.clone()).collect::<Vec<_>>(),
        [b"\xff\xff".to_vec(), b"\xff".to_vec()]
    );
    // Every byte value, as a text, does not panic with any pattern kind.
    let all: Vec<u8> = (0..=255u8).collect();
    for definition in [
        split_def(r"\s+"),
        split_def(r"(?-u:[\x80-\xff])"),
        capture_def(r"(\w+)", 1),
        capture_def(r"(?-u:([\x00-\xff]))", 1),
    ] {
        let terms = definition.analyze(&all).unwrap();
        assert_well_formed(&all, &terms);
    }
}

#[test]
fn a_dot_does_not_match_an_invalid_byte_in_unicode_mode() {
    // `.` stops at a byte that is not UTF-8; the terms are still slices of the text.
    let text = b"ab\xffcd";
    let terms = capture("(.+)", 1, text);
    assert_eq!(strs(&terms), ["ab", "cd"]);
    assert_well_formed(text, &terms);
}

#[test]
fn multi_byte_text_has_byte_ranges_on_character_boundaries() {
    let text = "caf\u{e9}\u{2014}\u{65e5}\u{672c}\u{2014}\u{1f600}x".as_bytes();
    let terms = split("\u{2014}", text);
    assert_eq!(
        strs(&terms),
        ["caf\u{e9}", "\u{65e5}\u{672c}", "\u{1f600}x"]
    );
    assert_eq!(ranges(&terms), [(0, 5), (8, 14), (17, 22)]);
    assert_well_formed(text, &terms);
    for term in &terms {
        assert!(std::str::from_utf8(&text[term.start..term.end]).is_ok());
    }
    let terms = capture(r"(\p{Han}+)", 1, text);
    assert_eq!(strs(&terms), ["\u{65e5}\u{672c}"]);
    assert_eq!(ranges(&terms), [(8, 14)]);
    // A pattern with a multi-byte literal and a four-byte character class.
    let terms = capture("(\u{1f600})", 1, text);
    assert_eq!(ranges(&terms), [(17, 21)]);
    // Combining marks and a zero-width joiner are kept in the piece.
    let text = "e\u{301}-a\u{200d}b".as_bytes();
    assert_eq!(strs(&split("-", text)), ["e\u{301}", "a\u{200d}b"]);
}

#[test]
fn flags_and_unicode_classes() {
    // Case-insensitive.
    let text = b"Red RED red rEd blue";
    assert_eq!(
        strs(&capture("(?i)(red)", 1, text)),
        ["Red", "RED", "red", "rEd"]
    );
    assert_eq!(strs(&capture("(red)", 1, text)), ["red"]);
    assert_eq!(strs(&split("(?i)RED ?", text)), ["blue"]);
    // Unicode case folding: Greek sigma forms, and the Kelvin sign for k.
    let text = "\u{3a3} \u{3c3} \u{3c2}".as_bytes();
    assert_eq!(capture("(?i)(\u{3c3})", 1, text).len(), 3);
    let kelvin = "\u{212a}".as_bytes();
    assert_eq!(capture("(?i)(k)", 1, kelvin).len(), 1);
    assert_eq!(capture("(?i-u)(k)", 1, kelvin).len(), 0);
    // Flags inside a group, and multi-line and dot-all.
    assert_eq!(strs(&capture("(?m)^(\\w+):", 1, b"a: 1\nb: 2")), ["a", "b"]);
    assert_eq!(strs(&capture("^(\\w+):", 1, b"a: 1\nb: 2")), ["a"]);
    assert_eq!(strs(&capture("(?s)<(.+?)>", 1, b"<a\nb>")), ["a\nb"]);
    assert_eq!(strs(&capture("<(.+?)>", 1, b"<a\nb> <c>")), ["c"]);
    assert_eq!(strs(&capture("(?x) ( a b ) ", 1, b"ab ab")), ["ab", "ab"]);
    // Unicode classes: scripts, general categories, and `\w` on non-ASCII.
    let text =
        "abc \u{3b1}\u{3b2}\u{3b3} \u{43f}\u{440}\u{438} \u{65e5}\u{672c} 123 \u{663}".as_bytes();
    assert_eq!(
        strs(&capture(r"(\p{Greek}+)", 1, text)),
        ["\u{3b1}\u{3b2}\u{3b3}"]
    );
    assert_eq!(
        strs(&capture(r"(\p{Cyrillic}+)", 1, text)),
        ["\u{43f}\u{440}\u{438}"]
    );
    assert_eq!(strs(&capture(r"(\p{Han}+)", 1, text)), ["\u{65e5}\u{672c}"]);
    assert_eq!(strs(&capture(r"(\p{Nd}+)", 1, text)), ["123", "\u{663}"]);
    assert_eq!(strs(&capture(r"(\d+)", 1, text)), ["123", "\u{663}"]);
    assert_eq!(capture(r"(?-u)(\d+)", 1, text).len(), 1);
    assert_eq!(strs(&capture(r"(\pL+)", 1, text)).len(), 4);
    assert_eq!(strs(&split(r"\P{L}+", text)).len(), 4);
    assert_eq!(strs(&split(r"[^\p{L}]+", "ab1cd".as_bytes())), ["ab", "cd"]);
}

#[test]
fn captures_that_do_not_participate_or_are_empty_give_no_term() {
    // Alternation: only one side takes part in each match.
    assert_eq!(strs(&capture("(a)|(b)|(c)", 3, b"a b c b c")), ["c", "c"]);
    assert_eq!(strs(&capture("(a)|(b)|(c)", 1, b"a b c")), ["a"]);
    // An optional group.
    assert_eq!(strs(&capture("x(y)?z", 1, b"xz xyz xz")), ["y"]);
    // A group inside a repetition keeps the last iteration.
    assert_eq!(strs(&capture("(?:(\\d)-)+x", 1, b"1-2-3-x")), ["3"]);
    // An empty group text is no term; positions stay dense.
    let terms = capture("<(a*)>", 1, b"<> <a> <> <aa>");
    assert_eq!(strs(&terms), ["a", "aa"]);
    assert_eq!(terms.iter().map(|t| t.position).collect::<Vec<_>>(), [0, 1]);
    assert_eq!(ranges(&terms), [(4, 5), (11, 13)]);
    // A pattern whose whole match is fine but whose group never takes part.
    assert!(capture("a(b)?|c", 1, b"a c a").is_empty());
    // A group that is valid but beyond the participating ones for this text.
    assert!(capture("(a)|(b)", 2, b"aaa").is_empty());
}

#[test]
fn a_nested_group_and_group_zero_have_the_right_ranges() {
    let text = b"ab-cd";
    let outer = capture("((a)b)-((c)d)", 1, text);
    assert_eq!(ranges(&outer), [(0, 2)]);
    assert_eq!(ranges(&capture("((a)b)-((c)d)", 4, text)), [(3, 4)]);
    assert_eq!(ranges(&capture("((a)b)-((c)d)", 0, text)), [(0, 5)]);
    assert_eq!(ranges(&capture("((a)b)-((c)d)", 3, text)), [(3, 5)]);
}

#[test]
fn adjacent_matches_and_separators_at_the_ends() {
    let terms = split("-", b"-a--b---c-");
    assert_eq!(strs(&terms), ["a", "b", "c"]);
    assert_eq!(ranges(&terms), [(1, 2), (4, 5), (8, 9)]);
    // Matches next to each other are two matches of a single-character pattern.
    assert!(split("-", b"-").is_empty());
    assert!(split("-", b"").is_empty());
    assert!(split("-+", b"----").is_empty());
    // Overlapping candidates: leftmost-first, no overlap.
    assert_eq!(strs(&capture("(aa)", 1, b"aaaaa")), ["aa", "aa"]);
    assert_eq!(strs(&capture("(a|ab)(c|bcd)", 2, b"abcd")), ["bcd"]);
    // Newlines and carriage returns are ordinary text.
    assert_eq!(strs(&split(r"\r?\n", b"a\r\nb\nc\r\n")), ["a", "b", "c"]);
}

#[test]
fn filters_see_regex_terms_in_order() {
    let definition = AnalyzerDef {
        tokenizer: Tokenizer::RegexSplit {
            pattern: "[,;]\\s*".to_string(),
        },
        filters: vec![Filter::Lowercase, Filter::EnglishStopwords],
    };
    let terms = definition
        .analyze(b"The Red Shoes, THE, Running; and")
        .unwrap();
    // "The Red Shoes" is one term (no space separator), so the stopword filter drops only
    // exact stopwords.
    assert_eq!(strs(&terms), ["the red shoes", "running"]);
    assert_eq!(terms.iter().map(|t| t.position).collect::<Vec<_>>(), [0, 1]);
}

#[test]
fn a_regex_tokenizer_is_the_same_for_a_clone_and_after_a_refusal() {
    let good = split_def("[-_]+");
    let first = good.analyze(b"a-b").unwrap();
    let _ = split_def("[-_]+(").validate();
    let _ = capture_def("[-_]+", 4).validate();
    assert_eq!(good.clone().analyze(b"a-b").unwrap(), first);
    // The same pattern as split and capture does not leak the group check into split.
    let _ = capture_def("[-_]+", 4).analyze(b"a-b").unwrap_err();
    assert_eq!(good.analyze(b"a-b").unwrap(), first);
}

// ---------------------------------------------------------------------------------------
// Big text and hostile patterns.
// ---------------------------------------------------------------------------------------

fn one_megabyte() -> Vec<u8> {
    let unit = "alpha-beta_gamma/delta ann@acme.com \u{e9}t\u{e9}\u{65e5} ";
    unit.repeat(1_048_576 / unit.len() + 1)[..]
        .as_bytes()
        .to_vec()
}

#[test]
fn one_megabyte_of_text_is_quick() {
    let text = one_megabyte();
    assert!(text.len() >= 1_048_576);
    for definition in [
        split_def("[-_/ ]+"),
        split_def(r"\s+"),
        split_def(r"\W+"),
        capture_def(r"(\w+)@(\w+)\.com", 2),
        capture_def(r"(?i)(\p{L}+)", 1),
        capture_def("(zzz)", 1),
        split_def("zzz"),
    ] {
        definition.validate().unwrap();
        let started = Instant::now();
        let terms = definition.analyze(&text).unwrap();
        let took = started.elapsed();
        assert_well_formed(&text, &terms);
        assert!(
            took < Duration::from_secs(10),
            "{definition:?} took {took:?}"
        );
    }
}

/// Text lengths to time, each 4 times the one before.
const LENGTHS: [usize; 4] = [2_000, 8_000, 32_000, 128_000];

/// Linear work takes about 4 times as long on 4 times the text, quadratic work about 16 times.
const LINEAR_GROWTH: f64 = 8.0;

/// Times `work` on every one of the [`LENGTHS`] and says whether it is linear, with the growth
/// from each length to the next. One jump is allowed: the `regex` crate changes to another
/// matcher, slower but linear too, when a text gets too long for the first one. Quadratic work
/// is too slow at every step.
///
/// Each length counts its quickest run, and a round is repeated while the answer is "not
/// linear", so a machine that is busy with other work does not change the answer.
fn is_linear(work: impl Fn(usize)) -> (bool, Vec<f64>) {
    let mut quickest = [f64::MAX; LENGTHS.len()];
    let mut growth = Vec::new();
    for _ in 0..10 {
        for (best, n) in quickest.iter_mut().zip(LENGTHS) {
            let started = Instant::now();
            work(n);
            *best = best.min(started.elapsed().as_secs_f64().max(1e-9));
        }
        growth = quickest.windows(2).map(|pair| pair[1] / pair[0]).collect();
        if growth
            .iter()
            .filter(|&&times| times > LINEAR_GROWTH)
            .count()
            <= 1
        {
            return (true, growth);
        }
    }
    (false, growth)
}

#[test]
fn nested_quantifier_patterns_stay_linear() {
    let cases: [(&str, &str); 14] = [
        ("(a+)+$", "a"),
        ("(a+)+b", "a"),
        ("(a*)*b", "a"),
        ("(a|aa)+$", "a"),
        ("(a|a)+b", "a"),
        ("(a+a+)+b", "a"),
        ("((a+)+)+$", "a"),
        ("(?:a+)+(?:a+)+c", "a"),
        ("(x+x+)+y", "a"),
        ("(ab|a|b)+d", "ab"),
        ("(\\w+\\s?)+$", "word "),
        ("(\\w+\\s?)+!", "word "),
        ("(.*a){20}", "a"),
        ("(a?){30}a{30}", "a"),
    ];
    for (pattern, unit) in cases {
        for definition in [split_def(pattern), capture_def(pattern, 0)] {
            // A pattern that can match nothing is refused; the rest must run.
            if definition.validate().is_err() {
                continue;
            }
            let (linear, growth) = is_linear(|n| {
                let mut text = unit.repeat(n / unit.len());
                if unit == "ab" {
                    text.push('c');
                }
                let terms = definition.analyze(text.as_bytes()).unwrap();
                assert_well_formed(text.as_bytes(), &terms);
            });
            assert!(
                linear,
                "{definition:?} grows by {growth:.1?} per 4 times the text"
            );
        }
    }
}

/// The measure itself: quadratic work is not called linear, also not with a jump in it.
#[test]
fn the_growth_measure_tells_quadratic_work_from_linear() {
    let steps = |count: usize| {
        for n in 0..count {
            std::hint::black_box(n);
        }
    };
    let (linear, growth) = is_linear(|n| steps(n * 10));
    assert!(linear, "linear work grew by {growth:.1?}");
    let (linear, growth) = is_linear(|n| steps(if n > 10_000 { n * 50 } else { n }));
    assert!(linear, "linear work with a jump grew by {growth:.1?}");
    let (linear, growth) = is_linear(|n| steps(n * n / 2_000));
    assert!(!linear, "quadratic work grew by {growth:.1?}");
}

#[test]
fn many_patterns_one_after_the_other_each_work() {
    // 600 distinct patterns: past the cache size twice over.
    for n in 0..600 {
        let pattern = format!("-{n}-");
        let text = format!("a-{n}-b-{n}-c");
        assert_eq!(strs(&split(&pattern, text.as_bytes())), ["a", "b", "c"]);
        let again = capture(&format!("(a)-{n}"), 1, text.as_bytes());
        assert_eq!(strs(&again), ["a"]);
    }
}

// ---------------------------------------------------------------------------------------
// Many threads, a small cache that is cleared while others analyze.
// ---------------------------------------------------------------------------------------

#[test]
fn many_threads_with_more_than_the_cache_size_of_distinct_patterns() {
    const THREADS: usize = 16;
    const PER_THREAD: usize = 400;
    let checks = Arc::new(AtomicUsize::new(0));
    let stable = Arc::new(split_def("[-_/]+"));
    let stable_capture = Arc::new(capture_def(r"(\w+)@(\w+)\.com", 2));
    let handles: Vec<_> = (0..THREADS)
        .map(|thread| {
            let checks = checks.clone();
            let stable = stable.clone();
            let stable_capture = stable_capture.clone();
            std::thread::spawn(move || {
                for n in 0..PER_THREAD {
                    match thread % 4 {
                        // Distinct patterns, each used once: they fill and clear the cache.
                        0 => {
                            let pattern = format!("t{thread}x{n}[-]");
                            let text = format!("a t{thread}x{n}- b");
                            let terms = split(&pattern, text.as_bytes());
                            assert_eq!(strs(&terms), ["a ", " b"]);
                        }
                        // The same pattern, again and again, while the others clear the cache.
                        1 => {
                            let terms = stable.analyze(b"a-b_c/d").unwrap();
                            assert_eq!(strs(&terms), ["a", "b", "c", "d"]);
                        }
                        2 => {
                            let terms = stable_capture.analyze(b"ann@acme.com bob@x.com").unwrap();
                            assert_eq!(strs(&terms), ["acme", "x"]);
                            // The group check on a hot cached pattern still refuses.
                            assert!(capture_def(r"(\w+)@(\w+)\.com", 3).validate().is_err());
                        }
                        // Distinct patterns that are refused, mixed with accepted ones.
                        _ => {
                            let bad = format!("(t{thread}x{n}");
                            assert!(split_def(&bad).validate().is_err());
                            let empty = format!("(t{thread}x{n})*");
                            assert!(split_def(&empty).validate().is_err());
                            let ok = format!("g{thread}_{n}");
                            let terms = capture(&format!("({ok})"), 1, ok.as_bytes());
                            assert_eq!(strs(&terms), [ok.as_str()]);
                        }
                    }
                    checks.fetch_add(1, Ordering::Relaxed);
                }
            })
        })
        .collect();
    for handle in handles {
        handle.join().unwrap();
    }
    assert_eq!(checks.load(Ordering::Relaxed), THREADS * PER_THREAD);
}

#[test]
fn a_long_analysis_survives_the_cache_being_cleared_under_it() {
    // One thread runs a slow analysis of a big text again and again while others churn through
    // distinct patterns so the cache clears many times.
    let text = Arc::new(one_megabyte());
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let churn: Vec<_> = (0..4)
        .map(|thread| {
            let stop = stop.clone();
            std::thread::spawn(move || {
                let mut n = 0usize;
                while !stop.load(Ordering::Relaxed) {
                    let pattern = format!("c{thread}_{n}");
                    split_def(&pattern).validate().unwrap();
                    n += 1;
                }
                n
            })
        })
        .collect();
    let definition = split_def("[-_/ ]+");
    let expected = definition.analyze(&text).unwrap();
    for _ in 0..3 {
        let terms = definition.analyze(&text).unwrap();
        assert_eq!(terms, expected);
    }
    stop.store(true, Ordering::Relaxed);
    let churned: usize = churn.into_iter().map(|h| h.join().unwrap()).sum();
    // The churn went past the cache size many times.
    assert!(churned > 256, "only {churned} patterns churned");
}

// ---------------------------------------------------------------------------------------
// Properties.
// ---------------------------------------------------------------------------------------

/// Atoms that match at least one byte.
const ATOMS: [&str; 16] = [
    "a", "b", "[ab]", r"\d", r"\w", r"\s", r"\p{L}", ".", "-", "[-_/]", "\u{e9}", "(?i:a)", "x|y",
    r"[^a]", r"\W", "\u{65e5}",
];

fn atom() -> impl Strategy<Value = String> {
    (0..ATOMS.len(), 0..4u8).prop_map(|(i, q)| {
        let base = format!("(?:{})", ATOMS[i]);
        match q {
            0 => base,
            1 => format!("{base}+"),
            2 => format!("{base}{{1,3}}"),
            _ => format!("{base}+?"),
        }
    })
}

/// A pattern of one to four atoms, some of them wrapped in a capture group.
fn pattern_strategy() -> impl Strategy<Value = String> {
    proptest::collection::vec((atom(), any::<bool>()), 1..5).prop_map(|parts| {
        parts
            .into_iter()
            .map(|(atom, grouped)| if grouped { format!("({atom})") } else { atom })
            .collect::<String>()
    })
}

fn text_strategy() -> impl Strategy<Value = Vec<u8>> {
    prop_oneof![
        // Arbitrary bytes.
        proptest::collection::vec(any::<u8>(), 0..120),
        // A small alphabet with separators and multi-byte characters.
        proptest::collection::vec(
            prop_oneof![
                Just("a"),
                Just("b"),
                Just("A"),
                Just("x"),
                Just("1"),
                Just("-"),
                Just("_"),
                Just("/"),
                Just(" "),
                Just("\n"),
                Just("\u{e9}"),
                Just("\u{65e5}"),
                Just("\u{1f600}"),
            ],
            0..60
        )
        .prop_map(|parts| parts.concat().into_bytes()),
    ]
}

proptest! {
    /// Terms of `regex_split` are non-empty, in order, do not overlap, are the slices of the
    /// text at their ranges, and equal what splitting with the `regex` crate gives.
    #[test]
    fn split_terms_are_slices_of_the_text(pattern in pattern_strategy(), text in text_strategy()) {
        let definition = split_def(&pattern);
        prop_assume!(definition.validate().is_ok());
        let terms = definition.analyze(&text).unwrap();
        assert_well_formed(&text, &terms);
        let model = regex::bytes::Regex::new(&pattern).unwrap();
        let mut expected: Vec<(usize, usize)> = Vec::new();
        let mut from = 0;
        for found in model.find_iter(&text) {
            expected.push((from, found.start()));
            from = found.end();
        }
        expected.push((from, text.len()));
        expected.retain(|(a, b)| a < b);
        prop_assert_eq!(ranges(&terms), expected);
        // The terms and the matches tile the text: nothing is lost or invented.
        let mut covered = vec![false; text.len()];
        for term in &terms {
            for flag in &mut covered[term.start..term.end] {
                *flag = true;
            }
        }
        for found in model.find_iter(&text) {
            for flag in &covered[found.start()..found.end()] {
                prop_assert!(!flag, "a match is inside a term");
            }
        }
        // Running it again gives the same terms (the cache does not change the answer).
        prop_assert_eq!(&terms, &definition.analyze(&text).unwrap());
    }

    /// Terms of `regex_capture` are non-empty, in order, do not overlap, are the slices of the
    /// text at their ranges, and equal the group's matches found with the `regex` crate.
    #[test]
    fn capture_terms_are_slices_of_the_text(
        pattern in pattern_strategy(),
        group in 0u32..6,
        text in text_strategy(),
    ) {
        let model = regex::bytes::Regex::new(&pattern).unwrap();
        let definition = capture_def(&pattern, group);
        let valid = definition.validate().is_ok();
        if (group as usize) >= model.captures_len() {
            prop_assert!(!valid);
            prop_assert!(definition.analyze(&text).is_err());
            return Ok(());
        }
        prop_assume!(valid);
        let terms = definition.analyze(&text).unwrap();
        assert_well_formed(&text, &terms);
        let expected: Vec<(usize, usize)> = model
            .captures_iter(&text)
            .filter_map(|c| c.get(group as usize))
            .filter(|m| !m.is_empty())
            .map(|m| (m.start(), m.end()))
            .collect();
        prop_assert_eq!(ranges(&terms), expected);
    }

    /// Group 0 of a capture is the whole match, so it equals the split's complement: the
    /// matches themselves.
    #[test]
    fn capture_group_zero_is_the_matches(pattern in pattern_strategy(), text in text_strategy()) {
        let definition = capture_def(&pattern, 0);
        prop_assume!(definition.validate().is_ok());
        let terms = definition.analyze(&text).unwrap();
        assert_well_formed(&text, &terms);
        let model = regex::bytes::Regex::new(&pattern).unwrap();
        let found: Vec<(usize, usize)> = model
            .find_iter(&text)
            .filter(|m| !m.is_empty())
            .map(|m| (m.start(), m.end()))
            .collect();
        prop_assert_eq!(ranges(&terms), found);
    }

    /// The validity of a definition does not depend on the text, and analyzing a refused
    /// definition is an error whatever the text is.
    #[test]
    fn validity_does_not_depend_on_the_text(pattern in pattern_strategy(), text in text_strategy()) {
        let definition = split_def(&pattern);
        prop_assert_eq!(definition.validate().is_ok(), definition.analyze(&text).is_ok());
    }

    /// Random pattern text never panics `validate` or `analyze`.
    #[test]
    fn arbitrary_pattern_text_never_panics(pattern in "\\PC{0,40}", group in 0u32..4, text in text_strategy()) {
        for definition in [split_def(&pattern), capture_def(&pattern, group)] {
            let valid = definition.validate().is_ok();
            let analyzed = definition.analyze(&text);
            prop_assert_eq!(valid, analyzed.is_ok());
            if let Ok(terms) = analyzed {
                assert_well_formed(&text, &terms);
            }
        }
    }
}

// ---------------------------------------------------------------------------------------
// The empty-match check is exact: a pattern whose shortest match is empty is refused.
// ---------------------------------------------------------------------------------------

/// These patterns can match the empty string (on `b`, `ab` or `1`, at a position where the
/// optional part is empty and the ASCII word boundary holds), so `validate` refuses them.
#[test]
fn a_pattern_that_matches_empty_only_next_to_an_ascii_word_char_is_refused() {
    let mut wrongly_accepted = Vec::new();
    for pattern in [
        r"^a?(?-u:\b)",
        r"(?-u:\b)a?$",
        r"^(?:a|)(?-u:\b)",
        r"(?m:^)a?(?-u:\b)",
        r"(?-u:\b)^a?",
        r"^[a-z]?(?-u:\b)",
    ] {
        let model = regex::bytes::Regex::new(pattern).unwrap();
        let shows_empty = [&b"b"[..], b"ab", b"1", b"x y"]
            .iter()
            .any(|text| model.find_iter(text).any(|m| m.is_empty()));
        assert!(
            shows_empty,
            "{pattern:?} was meant to match the empty string"
        );
        if split_def(pattern).validate().is_ok() {
            wrongly_accepted.push(pattern);
        }
        if capture_def(pattern, 0).validate().is_ok() {
            wrongly_accepted.push(pattern);
        }
    }
    assert!(
        wrongly_accepted.is_empty(),
        "can match the empty string but were accepted: {wrongly_accepted:?}"
    );
}

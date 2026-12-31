//! The standalone fold_accents filter preserves case, scripts, positions and byte ranges.

use rations::analyzer::{AnalyzerDef, Filter, Term, Tokenizer};

#[test]
fn only_latin_letters_are_folded() {
    let standard = AnalyzerDef {
        tokenizer: Tokenizer::Standard,
        filters: vec![Filter::FoldAccents],
    };
    let words = [
        ("café", "cafe"),
        ("Cafe\u{301}", "Cafe"),
        ("Ǻu\u{308}\u{301}", "Au"),
        ("ßæœøłđðþ", "ssaeoeolddth"),
        ("ẞÆŒØŁĐÐÞ", "SSAEOEOLDDTH"),
        ("ǿǽǣǾǼǢ", "oaeaeOAEAE"),
        (
            "ø\u{301}æ\u{301}æ\u{304}Ø\u{301}Æ\u{301}Æ\u{304}",
            "oaeaeOAEAE",
        ),
        ("й", "й"),
        ("и\u{306}", "и\u{306}"),
        ("が", "が"),
        ("か\u{3099}", "か\u{3099}"),
        ("किताब", "किताब"),
    ];
    let source = words.map(|(source, _)| source).join(" ");
    let expected: Vec<Term> = words
        .into_iter()
        .enumerate()
        .scan(0, |start, (position, (source, folded))| {
            let term = Term {
                text: folded.as_bytes().to_vec(),
                start: *start,
                end: *start + source.len(),
                position: u32::try_from(position).unwrap(),
            };
            *start = term.end + 1;
            Some(term)
        })
        .collect();
    assert_eq!(standard.analyze(source.as_bytes()).unwrap(), expected);
    assert!(standard.analyze(b"").unwrap().is_empty());

    let keyword = AnalyzerDef {
        tokenizer: Tokenizer::Keyword,
        ..standard
    };
    let invalid = b"\xff\xfe";
    assert_eq!(
        keyword.analyze(invalid).unwrap(),
        [Term {
            text: invalid.to_vec(),
            position: 0,
            start: 0,
            end: invalid.len(),
        }]
    );
}

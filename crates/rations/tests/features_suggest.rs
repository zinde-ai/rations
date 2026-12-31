//! Proofs for the suggestion row of `docs/FEATURES.md` (T206): `suggest_add`, `suggest_get`,
//! `suggest_delete` and `suggest_len` over [`rations::engine::Rations`].

mod common;

use common::engine;
use rations::suggest::GetOptions;

fn texts(hits: &[rations::suggest::Hit]) -> Vec<&str> {
    hits.iter().map(|h| h.text.as_str()).collect()
}

#[test]
fn suggest_add_adds_strings_and_suggest_len_counts_them() {
    let engine = engine();
    assert_eq!(engine.suggest_len("d").unwrap(), 0);
    assert_eq!(
        engine.suggest_add("d", "hello", 1.0, false, None).unwrap(),
        1
    );
    assert_eq!(
        engine.suggest_add("d", "help", 2.0, false, None).unwrap(),
        2
    );
    // The same string again changes it, and an empty or very long one is ignored.
    assert_eq!(
        engine.suggest_add("d", "hello", 3.0, false, None).unwrap(),
        2
    );
    assert_eq!(engine.suggest_add("d", "", 1.0, false, None).unwrap(), 2);
    assert_eq!(
        engine
            .suggest_add("d", &"x".repeat(256), 1.0, false, None)
            .unwrap(),
        2
    );
    assert_eq!(engine.suggest_len("d").unwrap(), 2);
    assert_eq!(
        engine.suggest_len("other").unwrap(),
        0,
        "dictionaries are separate"
    );
}

#[test]
fn suggest_get_finds_the_strings_of_a_prefix_best_score_first() {
    let engine = engine();
    for (text, score) in [
        ("hello", 1.0),
        ("help", 5.0),
        ("helmet", 3.0),
        ("world", 9.0),
    ] {
        engine.suggest_add("d", text, score, false, None).unwrap();
    }
    let hits = engine
        .suggest_get("d", "hel", &GetOptions::default())
        .unwrap();
    assert_eq!(texts(&hits), ["help", "helmet", "hello"]);
    let few = engine
        .suggest_get(
            "d",
            "HEL",
            &GetOptions {
                max: Some(2),
                ..GetOptions::default()
            },
        )
        .unwrap();
    assert_eq!(
        texts(&few),
        ["help", "helmet"],
        "the prefix is read in lower case"
    );
    assert!(engine
        .suggest_get("d", "zzz", &GetOptions::default())
        .unwrap()
        .is_empty());
    assert!(engine
        .suggest_get("nope", "hel", &GetOptions::default())
        .unwrap()
        .is_empty());
    assert!(
        engine
            .suggest_get("d", "h", &GetOptions::default())
            .is_err(),
        "prefix of 2 or more"
    );
}

#[test]
fn suggest_add_with_incr_keeps_the_payload_and_suggest_get_shows_scores() {
    let engine = engine();
    engine
        .suggest_add("d", "hello", 1.0, false, Some(b"p1"))
        .unwrap();
    engine.suggest_add("d", "hello", 2.0, true, None).unwrap();
    let options = GetOptions {
        with_scores: true,
        with_payloads: true,
        ..GetOptions::default()
    };
    let hits = engine.suggest_get("d", "hel", &options).unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(
        hits[0].payload.as_deref(),
        Some(&b"p1"[..]),
        "INCR keeps the payload"
    );
    assert!(hits[0].score > 0.0);
    assert!(engine.suggest_add("d", "x", f64::NAN, false, None).is_err());
}

#[test]
fn fuzzy_finds_strings_one_edit_from_the_prefix() {
    let engine = engine();
    engine.suggest_add("d", "hello", 1.0, false, None).unwrap();
    let exact = engine
        .suggest_get("d", "hxl", &GetOptions::default())
        .unwrap();
    assert!(exact.is_empty());
    let fuzzy = engine
        .suggest_get(
            "d",
            "hxl",
            &GetOptions {
                fuzzy: true,
                ..GetOptions::default()
            },
        )
        .unwrap();
    assert_eq!(texts(&fuzzy), ["hello"]);
}

#[test]
fn suggest_delete_removes_a_string_and_says_whether_it_was_there() {
    let engine = engine();
    engine.suggest_add("d", "hello", 1.0, false, None).unwrap();
    assert!(engine.suggest_delete("d", "hello").unwrap());
    assert!(!engine.suggest_delete("d", "hello").unwrap());
    assert!(!engine.suggest_delete("nope", "x").unwrap());
    assert_eq!(engine.suggest_len("d").unwrap(), 0);
}

#[test]
fn a_dictionary_is_not_a_hash_key() {
    let engine = engine();
    engine.suggest_add("d", "hello", 1.0, false, None).unwrap();
    assert!(!engine.exists("d"));
    assert!(engine.list_keys("*").unwrap().is_empty());
    assert!(!engine.delete("d"));
}

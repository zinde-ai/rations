//! The guide puts the new filter in an executable analyzer example.

#[test]
fn the_guide_shows_how_to_select_fold_accents() {
    let guide = include_str!("../../../docs/GUIDE.md");
    let (_, analyzers) = guide.split_once("\n### Analyzers\n").unwrap();
    let (analyzers, _) = analyzers.split_once("\n## ").unwrap();
    let rust_examples = analyzers.split("```rust\n").skip(1);
    assert!(
        rust_examples
            .filter_map(|example| example.split_once("```").map(|(code, _)| code))
            .any(|code| code.contains("FoldAccents")),
        "the Analyzers section should use FoldAccents in a Rust doctest"
    );
}

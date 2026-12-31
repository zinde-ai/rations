//! The documented Search options example uses the library time limit.

#[test]
fn the_search_options_example_sets_a_time_limit() {
    let guide = include_str!("../../../docs/GUIDE.md");
    let (_, section) = guide.split_once("\n## Search options\n").unwrap();
    let section = section.split("\n## ").next().unwrap();
    let (example, _) = section
        .split_once("```rust\n")
        .and_then(|(_, rest)| rest.split_once("\n```"))
        .expect("Search options has a Rust example");
    assert!(
        example.contains(".timeout_ms("),
        "the Search options example should demonstrate the time limit"
    );
}

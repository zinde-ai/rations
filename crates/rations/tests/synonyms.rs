//! Counts the analyzer work around a change and the first search after it.

mod common;

use common::{engine, keys, put};
use rations::engine::{IndexDefinition, IndexField, SearchOptions};
use rations::index::Synonyms;

#[test]
fn a_group_change_reuses_unchanged_member_lookups() {
    let engine = engine();
    engine
        .create_index(&IndexDefinition::new("ads").field(IndexField::text("title")))
        .unwrap();
    put(&engine, "before", &[("title", "auto")]);
    put(&engine, "after", &[("title", "sedan")]);
    put(&engine, "steady", &[("title", "cycle")]);

    const GROUPS: usize = 64;
    const MEMBERS: usize = 16;
    let set_cars = |word| {
        engine
            .set_synonym_group("ads", "cars", &["car", word])
            .unwrap();
    };
    let search = |car_match| {
        let result = engine
            .search("ads", "(car|bike)", &SearchOptions::new())
            .unwrap();
        let mut found = keys(&result);
        found.sort();
        assert_eq!(found, [car_match, "steady"]);
    };

    // The test hook counts each synonym-member input to the analyzer in this scope, even when
    // the work happens during a write. It excludes analysis of query text and document text.
    let initial = Synonyms::count_member_analyses(|| {
        for group in 0..GROUPS {
            let members: Vec<_> = (0..MEMBERS)
                .map(|at| format!("member{group:02}{at:02}"))
                .collect();
            let words: Vec<_> = members.iter().map(String::as_str).collect();
            engine
                .set_synonym_group("ads", &format!("group{group:02}"), &words)
                .unwrap();
        }
        engine
            .set_synonym_group("ads", "bikes", &["bike", "cycle"])
            .unwrap();
        set_cars("auto");
        search("before");
    });
    assert!(
        initial > 0,
        "the initial lookup recorded no member analyses"
    );

    let after = Synonyms::count_member_analyses(|| {
        set_cars("sedan");
        search("after");
    });
    assert!(
        after < GROUPS * MEMBERS,
        "analyzed {after} members after changing two words, enough to reread every untouched group"
    );
}

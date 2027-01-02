//! The language of an index in its stored definition: it is the same after the bytes, damaged bytes
//! are refused, and fields that are added after the database was opened again follow it.

mod common;

use common::{engine, keys, put};
use rations::analyzer::{AnalyzerDef, Filter, Tokenizer};
use rations::db::{Config, Database};
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions, StorageOption};
use rations::index::{decode, decode_stored, encode, IndexDef};

/// The definition an engine keeps of `index`, which is named `i`, with these synonym groups.
fn kept(index: &IndexDefinition, groups: &[&str]) -> IndexDef {
    let engine = engine();
    engine.create_index(index).expect("create");
    for group in groups {
        let words = [*group, "zapato"];
        engine.set_synonym_group("i", group, &words).expect("group");
    }
    engine.definition("i").expect("definition")
}

/// The keys that `query` finds in the index `i`, sorted.
fn found(engine: &Rations, query: &str) -> Vec<String> {
    let result = engine.search("i", query, &SearchOptions::new());
    let mut keys = keys(&result.expect(query));
    keys.sort();
    keys
}

fn spanish() -> IndexDefinition {
    IndexDefinition::new("i").language("spanish")
}

/// Indexes in Spanish with every mix of the parts that may stand near the language in the bytes.
fn definitions() -> Vec<IndexDef> {
    let mut out = Vec::new();
    for mix in 0..64 {
        let has = |bit: u32| mix & (1 << bit) != 0;
        let mut index = spanish();
        if has(0) {
            let filters = vec![Filter::Lowercase];
            let tokenizer = Tokenizer::Keyword;
            let whole = AnalyzerDef { tokenizer, filters };
            index = index.analyzer("whole", whole);
        }
        if has(1) {
            index = index.priority(-7);
        }
        if has(2) {
            index = index.filter("@n > 1");
        }
        if has(3) {
            index = index.default_score(0.5).storage_option(StorageOption::NoHl);
        }
        if has(4) {
            index = index.field(IndexField::text("t").weight(2.0));
        }
        let index = index.field(IndexField::numeric("n"));
        let groups: &[&str] = if has(5) { &["a", "b"] } else { &[] };
        out.push(kept(&index, groups));
    }
    out
}

#[test]
fn a_definition_is_the_same_after_its_bytes() {
    for def in definitions() {
        let bytes = encode(&def);
        let read = decode("i", &bytes).expect("the bytes are whole");
        assert_eq!(read, def);
        assert_eq!(encode(&read), bytes);
    }
}

/// The language is part of what makes two definitions equal, and it is kept in lower case.
#[test]
fn the_language_is_part_of_the_definition() {
    let tag = || IndexField::tag("t");
    let of = |language: &str| {
        kept(
            &IndexDefinition::new("i").language(language).field(tag()),
            &[],
        )
    };
    assert_ne!(of("spanish"), of("english"));
    assert_ne!(of("spanish"), of("french"));
    assert_eq!(of("SPANISH"), of("spanish"));
    assert_eq!(encode(&of("SPANISH")), encode(&of("spanish")));
}

#[test]
fn damaged_bytes_are_refused() {
    for def in definitions() {
        let bytes = encode(&def);
        // Cut anywhere, it is never taken for the whole; without its last byte it is no definition.
        for end in 0..bytes.len() {
            assert_ne!(decode("i", &bytes[..end]), Some(def.clone()), "{end}");
        }
        assert_eq!(decode("i", &bytes[..bytes.len() - 1]), None);
        assert_eq!(decode("i", &[&bytes[..], b"x"].concat()), None);
        assert_eq!(decode("i", &[&bytes[..], &[0; 4]].concat()), None);
    }
    // Another word in the place of the language, which a tag field does not name.
    let bytes = encode(&kept(&spanish().field(IndexField::tag("t")), &[]));
    let at = bytes
        .windows(7)
        .position(|part| part == b"spanish")
        .expect("the language is in the bytes");
    for word in [b"klingon", b"keyword", b"spanis\xff"] {
        let mut damaged = bytes.clone();
        damaged[at..at + 7].copy_from_slice(word);
        let error = decode_stored("i", &damaged).expect_err("damaged");
        assert_eq!(
            error.to_string(),
            "the definition of index 'i' is damaged",
            "{word:?}"
        );
    }
}

/// C3: after the database was saved and opened again, twice, with a synonym group and without.
#[test]
fn a_field_added_after_a_restart_follows_the_language() {
    for group in [false, true] {
        let name = format!("rations-index-language-{}-{group}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("temp dir");
        let open = || {
            let config = Config {
                snapshot_dir: Some(dir.clone()),
                snapshot_interval: None,
                ..Config::default()
            };
            Rations::over(Database::open(config).expect("open"))
        };
        let engine = open();
        engine
            .create_index(&spanish().field(IndexField::tag("brand")))
            .expect("create");
        if group {
            engine
                .set_synonym_group("i", "shoes", &["zapato", "bota"])
                .expect("group");
        }
        put(
            &engine,
            "d:1",
            &[("title", "Los zapatos"), ("note", "Gatos")],
        );
        engine.db().snapshot().expect("snapshot");
        drop(engine);

        let engine = open();
        for (field, query) in [("title", "@title:zapata"), ("note", "@note:gata")] {
            engine
                .alter_index("i", &[IndexField::text(field)])
                .expect("alter");
            let def = engine.index_info("i").expect("info").definition;
            let added = def.attributes.last().expect("a field");
            assert_eq!(added.analyzer_name(), Some("spanish"), "{field}");
            assert_eq!(found(&engine, query), ["d:1"]);
        }
        let def = engine.definition("i").expect("definition");
        engine.db().snapshot().expect("snapshot");
        drop(engine);

        let engine = open();
        assert_eq!(engine.definition("i").expect("definition"), def);
        assert_eq!(found(&engine, "@title:zapata"), ["d:1"]);
        assert_eq!(found(&engine, "@note:gata"), ["d:1"]);
        drop(engine);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

//! Proofs for sections 1 to 3 of `docs/FEATURES.md` (T204): the index calls, the
//! options of an index definition and the field types, over [`rations::engine::Rations`].

mod common;

use common::{engine, found, put, shop};
use rations::analyzer::{AnalyzerDef, Filter, Tokenizer};
use rations::db::Config;
use rations::engine::{
    AggregateOptions, IndexDefinition, IndexField, Rations, Reduce, SearchOptions, StorageOption,
};
use rations::index::IndexDef;
use rations::query::Order;

/// Creates `index` on an empty engine and returns the definition the engine keeps.
fn definition(index: IndexDefinition) -> IndexDef {
    let engine = engine();
    engine.create_index(&index).expect("create");
    let name = engine.list_indexes().expect("list").remove(0);
    engine.definition(&name).expect("definition")
}

/// An index of one tag field `f`, named `name`.
fn tags(name: &str) -> IndexDefinition {
    IndexDefinition::new(name).field(IndexField::tag("f"))
}

// ---- 1. Indexes ----

#[test]
fn create_index_makes_an_index_and_list_indexes_names_it() {
    let engine = engine();
    assert!(engine.list_indexes().unwrap().is_empty());
    engine.create_index(&tags("a")).unwrap();
    engine.create_index(&tags("b")).unwrap();
    let mut names = engine.list_indexes().unwrap();
    names.sort();
    assert_eq!(names, ["a", "b"]);
    let error = engine.create_index(&tags("a")).unwrap_err();
    assert!(
        error.to_string().contains("Index already exists"),
        "{error}"
    );
}

#[test]
fn alter_index_adds_a_field_over_the_hashes_already_stored() {
    let engine = engine();
    put(&engine, "d:1", &[("a", "x"), ("n", "5")]);
    engine
        .create_index(
            &IndexDefinition::new("i")
                .prefix("d:")
                .field(IndexField::tag("a")),
        )
        .unwrap();
    let before = engine.search("i", "@n:[0 9]", &SearchOptions::new());
    assert!(before.is_err() || before.unwrap().total == 0);
    // The existing hash is indexed under the new field.
    engine
        .alter_index("i", &[IndexField::numeric("n")])
        .unwrap();
    assert_eq!(
        engine
            .search("i", "@n:[0 9]", &SearchOptions::new())
            .unwrap()
            .total,
        1
    );
    let error = engine
        .alter_index("i", &[IndexField::numeric("n")])
        .unwrap_err();
    assert!(error.to_string().contains("Duplicate field"), "{error}");
}

#[test]
fn alter_index_over_several_shards_changes_every_record_or_none() {
    let engine = Rations::new(Config {
        shards_per_collection: 8.try_into().unwrap(),
        ..Config::default()
    });
    engine.create_index(&tags("i")).unwrap();
    let keys: Vec<String> = (0..400).map(|n| format!("d:{n}")).collect();
    let hour = std::time::Duration::from_secs(3600);
    for (n, key) in keys.iter().enumerate() {
        put(&engine, key, &[("f", "x"), ("n", "5")]);
        if n % 2 == 0 {
            assert!(engine.expire(key, hour));
        }
    }
    let collection = engine.db().collection("i").unwrap();
    let shards: Vec<Vec<String>> = (0..collection.shard_count())
        .map(|shard| collection.matching_keys(shard, |_| true))
        .collect();
    assert_eq!(shards.len(), 8);
    drop(collection);
    let unchanged = |n_of: &dyn Fn(&str) -> &'static str| {
        for (n, key) in keys.iter().enumerate() {
            let mut fields = engine.hash_get_all(key).unwrap();
            fields.sort();
            let wanted = [("f", "x"), ("n", n_of(key))]
                .map(|(name, value)| (name.as_bytes().to_vec(), value.as_bytes().to_vec()));
            assert_eq!(fields, wanted, "{key}");
            match engine.ttl(key) {
                Some(left) => assert!(n % 2 == 0 && left <= hour && left > hour / 2, "{key}"),
                None => assert!(n % 2 == 1, "{key}"),
            }
        }
    };
    let total = |query: &str| {
        let found = engine.search("i", query, &SearchOptions::new());
        found.map(|found| found.total)
    };
    let added = [IndexField::numeric("n")];

    let before = engine.definition("i").unwrap().attributes;
    for bad in shards.iter().map(|of_shard| &of_shard[0]) {
        put(&engine, bad, &[("n", "many")]);
        let error = engine.alter_index("i", &added).unwrap_err().to_string();
        assert!(error.contains(&format!("'{bad}'")), "{error}");
        assert_eq!(engine.definition("i").unwrap().attributes, before);
        assert_eq!(total("@f:{x}").unwrap(), 400);
        unchanged(&|key| if key == bad { "many" } else { "5" });
        put(&engine, bad, &[("n", "5")]);
    }

    engine.alter_index("i", &added).unwrap();
    unchanged(&|_| "5");
    assert_eq!(total("@n:[5 5]").unwrap(), 400);
}

/// Every option word of a field, then the other words that have a meaning in a definition.
const OPTION_WORDS: [&str; 24] = [
    "sortable",
    "unf",
    "noindex",
    "indexmissing",
    "indexempty",
    "casesensitive",
    "separator",
    "nostem",
    "withsuffixtrie",
    "weight",
    "analyzer",
    "languageversions",
    "phonetic",
    "as",
    "text",
    "tag",
    "numeric",
    "schema",
    "add",
    "skipinitialscan",
    "prefix",
    "filter",
    "analyzers",
    "score",
];

#[test]
fn a_field_may_be_named_like_an_option() {
    let names: Vec<String> = OPTION_WORDS
        .iter()
        .flat_map(|word| [(*word).to_owned(), word.to_ascii_uppercase()])
        .collect();
    let kinds = [IndexField::tag, IndexField::text, IndexField::numeric];
    for name in &names {
        for first in kinds {
            let engine = engine();
            put(&engine, "d:1", &[("a", "1"), ("b", "1"), (name, "red")]);
            put(&engine, "d:2", &[("a", "1"), ("b", "1"), (name, "blue")]);
            let named = |fields: IndexDefinition| fields.field(first("a"));
            let index = named(IndexDefinition::new("made").prefix("d:"));
            engine
                .create_index(&index.field(IndexField::tag(name)).field(first("b")))
                .unwrap_or_else(|e| panic!("{name}: {e}"));
            engine
                .create_index(&named(IndexDefinition::new("altered").prefix("d:")))
                .unwrap();
            engine
                .alter_index("altered", &[first("b"), IndexField::tag(name).sortable()])
                .unwrap_or_else(|e| panic!("{name}: {e}"));
            // As the only field added, too.
            engine
                .create_index(&named(IndexDefinition::new("alone").prefix("d:")))
                .unwrap();
            engine
                .alter_index("alone", &[IndexField::tag(name)])
                .unwrap();

            let sorted = SearchOptions::new().sort_by(name, Order::Asc);
            for (index, fields) in [
                ("made", vec!["a", name, "b"]),
                ("altered", vec!["a", "b", name]),
                ("alone", vec!["a", name]),
            ] {
                let def = engine.definition(index).unwrap();
                let shown: Vec<(&str, &str)> = def
                    .attributes
                    .iter()
                    .map(|a| (a.identifier.as_str(), a.alias.as_str()))
                    .collect();
                let wanted: Vec<(&str, &str)> = fields.iter().map(|f| (*f, *f)).collect();
                assert_eq!(shown, wanted, "{name} in {index}");
                let query = format!("@{name}:{{red}}");
                let found = engine.search(index, &query, &SearchOptions::new()).unwrap();
                assert_eq!(common::keys(&found), ["d:1"], "{name} in {index}");
                let all = engine.search(index, "*", &sorted).unwrap();
                assert_eq!(common::keys(&all), ["d:2", "d:1"], "{name} in {index}");
            }
        }
    }

    // All of them in one index, each with options of its own, and an alias.
    let fields = |index: IndexDefinition| {
        OPTION_WORDS.iter().fold(index, |index, word| {
            index.field(IndexField::text(word).weight(2.0).sortable())
        })
    };
    let index = fields(IndexDefinition::new("all").field(IndexField::tag("a")))
        .field(IndexField::tag("Weight").alias("Sortable").separator('|'));
    let def = definition(index);
    assert_eq!(def.attributes.len(), OPTION_WORDS.len() + 2);
    for (field, word) in def.attributes[1..].iter().zip(OPTION_WORDS) {
        assert_eq!((field.identifier.as_str(), field.weight), (word, 2.0));
        assert!(field.sortable, "{word}");
    }
    let last = def.attributes.last().unwrap();
    assert_eq!(
        (
            last.identifier.as_str(),
            last.alias.as_str(),
            last.separator
        ),
        ("Weight", "Sortable", b'|')
    );
}

#[test]
fn drop_index_keeps_the_hashes_unless_delete_docs_is_set() {
    let engine = shop();
    engine.drop_index("shop", false).unwrap();
    assert!(engine.list_indexes().unwrap().is_empty());
    assert!(engine.exists("item:1"));
    assert_eq!(
        engine.hash_get("item:1", "cat").unwrap(),
        Some(b"shoes".to_vec())
    );

    let engine = shop();
    engine.drop_index("shop", true).unwrap();
    assert!(!engine.exists("item:1"));
    assert!(engine.drop_index("shop", false).is_err());
}

// ---- 2. Options of an index definition ----

#[test]
fn prefix_picks_the_hashes_and_may_be_given_several_times() {
    let engine = engine();
    put(&engine, "in:1", &[("f", "x")]);
    put(&engine, "out:1", &[("f", "x")]);
    engine
        .create_index(&tags("i").prefix("in:").prefix("also:"))
        .unwrap();
    assert_eq!(
        engine
            .search("i", "*", &SearchOptions::new())
            .unwrap()
            .total,
        1
    );
}

#[test]
fn indexes_may_share_a_prefix_and_each_holds_its_own_copy() {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("one")
                .prefix("d:")
                .field(IndexField::tag("t")),
        )
        .unwrap();
    engine
        .create_index(
            &IndexDefinition::new("two")
                .prefix("d:")
                .field(IndexField::numeric("n")),
        )
        .unwrap();
    // An index with no prefix sits next to the others.
    engine
        .create_index(&IndexDefinition::new("all").field(IndexField::tag("t")))
        .unwrap();
    put(&engine, "d:1", &[("t", "red"), ("n", "4")]);
    assert_eq!(
        engine
            .search("one", "@t:{red}", &SearchOptions::new())
            .unwrap()
            .total,
        1
    );
    assert_eq!(
        engine
            .search("two", "@n:[1 9]", &SearchOptions::new())
            .unwrap()
            .total,
        1
    );
    assert_eq!(
        engine
            .search("all", "@t:{red}", &SearchOptions::new())
            .unwrap()
            .total,
        1
    );
    // One key, whatever the number of indexes.
    assert_eq!(engine.list_keys("d:*").unwrap(), ["d:1"]);
    engine.drop_index("one", true).unwrap();
    assert!(!engine.exists("d:1"));
    assert_eq!(
        engine
            .search("two", "*", &SearchOptions::new())
            .unwrap()
            .total,
        0
    );
}

#[test]
fn filter_keeps_a_failing_hash_plain_until_it_starts_to_pass() {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("i")
                .prefix("d:")
                .filter("@n > 5")
                .field(IndexField::numeric("n")),
        )
        .unwrap();
    put(&engine, "d:1", &[("n", "3")]);
    put(&engine, "d:2", &[("n", "9")]);
    assert_eq!(
        engine
            .search("i", "*", &SearchOptions::new().no_content())
            .unwrap()
            .total,
        1
    );
    assert_eq!(engine.hash_get("d:1", "n").unwrap(), Some(b"3".to_vec()));
    engine.hash_increment("d:1", "n", 4).unwrap();
    assert_eq!(
        engine
            .search("i", "*", &SearchOptions::new().no_content())
            .unwrap()
            .total,
        2
    );
    assert!(engine
        .create_index(
            &IndexDefinition::new("j")
                .filter("@n >")
                .field(IndexField::numeric("n"))
        )
        .is_err());
}

#[test]
fn a_language_is_accepted_and_an_unknown_one_is_refused_by_name() {
    let index = |language: &str| {
        IndexDefinition::new("a")
            .language(language)
            .field(IndexField::text("t"))
    };
    for language in ["english", "german"] {
        let def = definition(index(language));
        assert_eq!(def.attributes[0].analyzer_name(), Some(language));
    }
    let error = engine().create_index(&index("klingon")).unwrap_err();
    assert_eq!(
        error.to_string(),
        "the language klingon is not supported by Rations"
    );
}

#[test]
fn default_score_is_kept_and_a_value_out_of_range_is_refused() {
    assert_eq!(
        definition(tags("a").default_score(0.25)).default_score,
        0.25
    );
    assert_eq!(definition(tags("a")).default_score, 1.0);
    assert!(engine()
        .create_index(&tags("a").default_score(2.0))
        .is_err());
}

#[test]
fn default_score_multiplies_the_scores_of_an_index_with_a_text_field() {
    let score = |default: f64| {
        let engine = engine();
        engine
            .create_index(
                &IndexDefinition::new("i")
                    .default_score(default)
                    .field(IndexField::text("t")),
            )
            .unwrap();
        put(&engine, "d:1", &[("t", "red hat")]);
        engine
            .search("i", "red", &SearchOptions::new().with_scores())
            .unwrap()
            .documents[0]
            .score
            .unwrap()
    };
    let (full, half) = (score(1.0), score(0.5));
    assert!(
        full > 0.0 && (half - full / 2.0).abs() < 1e-9,
        "{full} {half}"
    );
}

#[test]
fn storage_options_are_accepted_and_stored() {
    let text = || IndexDefinition::new("a").field(IndexField::text("t"));
    let plain = definition(text());
    let with = definition(
        [
            StorageOption::MaxTextFields,
            StorageOption::NoOffsets,
            StorageOption::NoHl,
            StorageOption::NoFields,
            StorageOption::NoFreqs,
        ]
        .into_iter()
        .fold(text(), |index, option| index.storage_option(option)),
    );
    assert_eq!(plain.options, 0);
    assert_ne!(with.options, 0);
    // They change nothing in what a search answers.
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("i")
                .storage_option(StorageOption::NoHl)
                .storage_option(StorageOption::NoFreqs)
                .field(IndexField::text("t")),
        )
        .unwrap();
    put(&engine, "d:1", &[("t", "red hat")]);
    assert_eq!(
        engine
            .search("i", "red", &SearchOptions::new())
            .unwrap()
            .total,
        1
    );
}

#[test]
fn a_definition_needs_a_field_and_keeps_the_order_of_its_fields() {
    let def = definition(
        IndexDefinition::new("a")
            .field(IndexField::tag("x"))
            .field(IndexField::numeric("y"))
            .field(IndexField::text("z")),
    );
    let names: Vec<_> = def
        .attributes
        .iter()
        .map(|a| a.identifier.as_str())
        .collect();
    assert_eq!(names, ["x", "y", "z"]);
    assert!(engine().create_index(&IndexDefinition::new("a")).is_err());
}

// ---- 3. Field types and options ----

#[test]
fn tag_options_separator_case_and_empty_values() {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("i")
                .field(IndexField::tag("a").separator(';'))
                .field(IndexField::tag("b").case_sensitive())
                .field(IndexField::tag("c").index_empty().index_missing()),
        )
        .unwrap();
    put(&engine, "d:1", &[("a", "x y;Z"), ("b", "Up"), ("c", "")]);
    put(&engine, "d:2", &[("a", "q"), ("b", "up")]);
    let count = |q: &str| {
        engine
            .search("i", q, &SearchOptions::new().dialect(2))
            .unwrap()
            .total
    };
    assert_eq!(count("@a:{x y}"), 1);
    assert_eq!(count("@a:{z}"), 1, "tags fold case unless CASESENSITIVE");
    assert_eq!(count("@b:{Up}"), 1);
    assert_eq!(count("@b:{up}"), 1);
    assert_eq!(count(r#"@c:{""}"#), 1);
    assert_eq!(count("ismissing(@c)"), 1);
}

#[test]
fn numeric_is_a_64_bit_float() {
    let engine = engine();
    engine
        .create_index(&IndexDefinition::new("i").field(IndexField::numeric("n")))
        .unwrap();
    put(&engine, "d:1", &[("n", "9007199254740993")]);
    let found = engine
        .search(
            "i",
            "@n:[9007199254740992 9007199254740992]",
            &SearchOptions::new().no_content(),
        )
        .unwrap();
    assert_eq!(found.total, 1, "an integer past 2^53 reads back rounded");
    assert!(engine.hash_set("d:2", &[("n", b"not a number")]).is_err());
}

#[test]
fn text_is_matched_by_its_words_in_any_case_with_english_stems() {
    let engine = shop();
    assert_eq!(found(&engine, "jeans"), ["item:5", "item:6"]);
    assert_eq!(found(&engine, "BLUE"), ["item:2", "item:5"]);
    assert_eq!(
        found(&engine, "shoe"),
        ["item:1", "item:2"],
        "stems: shoe finds shoes"
    );
    let verbatim = engine
        .search(
            "shop",
            "shoe",
            &SearchOptions::new().verbatim().no_content(),
        )
        .unwrap();
    assert_eq!(verbatim.total, 0);
}

#[test]
fn alias_reads_a_hash_field_under_another_name() {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("i").field(IndexField::numeric("price_cents").alias("price")),
        )
        .unwrap();
    put(&engine, "d:1", &[("price_cents", "250")]);
    assert_eq!(
        engine
            .search("i", "@price:[200 300]", &SearchOptions::new())
            .unwrap()
            .total,
        1
    );
}

#[test]
fn sortable_fields_sort_and_the_flag_is_kept() {
    let engine = shop();
    let by = |field: &str| {
        common::keys(
            &engine
                .search(
                    "shop",
                    "*",
                    &SearchOptions::new()
                        .sort_by(field, Order::Desc)
                        .no_content(),
                )
                .unwrap(),
        )
    };
    assert_eq!(by("price")[0], "item:6");
    // Every field sorts, flagged SORTABLE or not.
    assert_eq!(by("stock")[0], "item:5");
    let def = definition(IndexDefinition::new("a").field(IndexField::tag("t").sortable().unf()));
    assert!(def.attributes[0].sortable);
}

#[test]
fn a_sortable_field_sorts_in_lower_case_unless_its_case_is_kept() {
    let sorted = |field: IndexField| {
        let engine = engine();
        engine
            .create_index(&IndexDefinition::new("i").field(field))
            .unwrap();
        put(&engine, "A", &[("t", "A")]);
        put(&engine, "b", &[("t", "b")]);
        put(&engine, "C", &[("t", "C")]);
        let by_t = SearchOptions::new().sort_by("t", Order::Asc).no_content();
        common::keys(&engine.search("i", "*", &by_t).unwrap())
    };
    assert_eq!(sorted(IndexField::tag("t").sortable()), ["A", "b", "C"]);
    assert_eq!(
        sorted(IndexField::tag("t").sortable().unf()),
        ["A", "C", "b"]
    );
    assert_eq!(
        sorted(IndexField::tag("t").sortable().case_sensitive()),
        ["A", "C", "b"]
    );
}

#[test]
fn no_index_is_stored_but_cannot_be_searched_sorted_or_grouped_by() {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("i")
                .field(IndexField::tag("t"))
                .field(IndexField::numeric("n").no_index()),
        )
        .unwrap();
    put(&engine, "d:1", &[("t", "a"), ("n", "5")]);
    assert_eq!(
        engine
            .search("i", "@t:{a}", &SearchOptions::new())
            .unwrap()
            .documents[0]
            .fields
            .iter()
            .filter(|(name, _)| name == b"n")
            .count(),
        1,
        "the NOINDEX field is stored and returned"
    );
    assert!(engine
        .search("i", "*", &SearchOptions::new().sort_by("n", Order::Asc))
        .is_err());
    assert!(engine
        .aggregate(
            "i",
            "*",
            &AggregateOptions::new().group_by(&["n"], &[Reduce::count()]),
        )
        .is_err());
}

#[test]
fn index_empty_and_index_missing_find_empty_and_missing_values() {
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("i")
                .field(IndexField::text("t").index_empty().index_missing())
                .field(IndexField::numeric("n").index_missing()),
        )
        .unwrap();
    put(&engine, "d:1", &[("t", ""), ("n", "1")]);
    put(&engine, "d:2", &[("t", "word")]);
    let count = |q: &str| {
        engine
            .search("i", q, &SearchOptions::new().dialect(2))
            .unwrap()
            .total
    };
    assert_eq!(count("ismissing(@n)"), 1);
    assert_eq!(count("ismissing(@t)"), 0);
    assert_eq!(count(r#"@t:"""#), 1);
}

#[test]
fn weight_is_stored_and_counted_in_scores() {
    let weighted = |name: &str, weight: f64| {
        IndexDefinition::new(name).field(IndexField::text("t").weight(weight))
    };
    let def = definition(weighted("a", 2.5));
    assert!(def.attributes[0].weight - 2.5 < 1e-9);
    assert!(engine().create_index(&weighted("a", 0.0)).is_err());
    let score = |weight: f64| {
        let engine = engine();
        engine.create_index(&weighted("i", weight)).unwrap();
        put(&engine, "d:1", &[("t", "red hat")]);
        engine
            .search("i", "red", &SearchOptions::new().with_scores())
            .unwrap()
            .documents[0]
            .score
            .unwrap()
    };
    assert!(score(2.0) > score(1.0));
}

#[test]
fn with_suffix_trie_is_stored_and_changes_no_result() {
    let plain = IndexDefinition::new("plain")
        .field(IndexField::text("t"))
        .field(IndexField::tag("g"));
    let kept = IndexDefinition::new("kept")
        .field(IndexField::text("t").with_suffix_trie())
        .field(IndexField::tag("g").with_suffix_trie());
    let shown = |index: &IndexDefinition| {
        let fields = definition(index.clone()).attributes;
        fields.iter().map(|a| a.suffixtrie).collect::<Vec<_>>()
    };
    assert_eq!(shown(&plain), [false, false]);
    assert_eq!(shown(&kept), [true, true]);

    let engine = engine();
    engine.create_index(&plain).unwrap();
    engine.create_index(&kept).unwrap();
    put(&engine, "d:1", &[("t", "running shoe"), ("g", "leather")]);
    put(&engine, "d:2", &[("t", "red hat"), ("g", "wool")]);
    for query in ["*ing", "*unn*", "@g:{*ther}", "@g:{*oo*}"] {
        let keys = |index: &str| {
            let options = SearchOptions::new().no_content();
            let found = engine.search(index, query, &options).unwrap();
            let keys = found.documents.into_iter().map(|d| d.key);
            keys.collect::<Vec<_>>()
        };
        assert_eq!(keys("plain").len(), 1, "{query}");
        assert_eq!(keys("plain"), keys("kept"), "{query}");
    }
    let number = IndexDefinition::new("n").field(IndexField::numeric("p").with_suffix_trie());
    assert!(engine.create_index(&number).is_err());
}

// ---- 1. Indexes: index_info, aliases and tag_values (T206) ----

#[test]
fn index_info_gives_the_definition_and_the_exact_document_count() {
    let engine = shop();
    let info = engine.index_info("shop").unwrap();
    assert_eq!(info.num_docs, 6);
    assert_eq!(info.definition.name, "shop");
    assert_eq!(info.definition.prefixes, ["item:"]);
    assert_eq!(info.definition.attributes.len(), 4);
    engine.delete("item:1");
    assert_eq!(engine.index_info("shop").unwrap().num_docs, 5);
    let error = engine.index_info("nope").unwrap_err().to_string();
    assert_eq!(error, "nope: no such index");
}

#[test]
fn index_info_estimates_the_memory_of_an_index() {
    let engine = Rations::new(Config::default());
    engine.create_index(&tags("few").prefix("d:")).unwrap();
    let size = |name: &str| {
        let info = engine.index_info(name).unwrap();
        (info.data_bytes, info.index_bytes)
    };
    assert_eq!(size("few"), (0, 0));
    let write = |from: usize, to: usize| {
        for i in from..to {
            let (tag, word) = (format!("t{}", i % 50), format!("word{i} common"));
            let fields = [("f", tag.as_bytes()), ("body", word.as_bytes())];
            engine.hash_set(&format!("d:{i}"), &fields).unwrap();
        }
    };
    write(0, 500);
    let some = size("few");
    assert!(some.0 > 0 && some.1 > 0, "{some:?}");
    write(500, 5000);
    let more = size("few");
    assert!(more.0 > some.0 && more.1 > some.1, "{more:?}");

    // The same hashes with one more field indexed.
    let both = tags("both").prefix("d:").field(IndexField::text("body"));
    engine.create_index(&both).unwrap();
    assert!(size("both").1 > size("few").1, "{:?}", size("both"));

    engine.add_alias("live", "both").unwrap();
    assert_eq!(size("live"), size("both"));
}

#[test]
fn an_alias_stands_for_its_index_until_it_is_moved_or_deleted() {
    let engine = shop();
    engine.create_index(&tags("other").prefix("o:")).unwrap();
    engine.add_alias("live", "shop").unwrap();
    // It works wherever an index name does.
    assert_eq!(
        engine
            .search("live", "*", &SearchOptions::new())
            .unwrap()
            .total,
        6
    );
    assert_eq!(engine.index_info("live").unwrap().definition.name, "shop");
    assert_eq!(engine.tag_values("live", "cat").unwrap().len(), 3);
    let counted = engine
        .aggregate(
            "live",
            "*",
            &AggregateOptions::new().group_by(&[], &[Reduce::count().alias("n")]),
        )
        .unwrap();
    assert_eq!(counted.rows.len(), 1);
    // ALIASADD refuses an alias that exists or is named like an index; ALIASUPDATE moves it.
    assert!(engine.add_alias("live", "other").is_err());
    assert!(engine.add_alias("shop", "other").is_err());
    assert!(engine.add_alias("x", "missing").is_err());
    engine.update_alias("live", "other").unwrap();
    assert_eq!(
        engine
            .search("live", "*", &SearchOptions::new())
            .unwrap()
            .total,
        0
    );
    engine.update_alias("new", "shop").unwrap();
    assert_eq!(
        engine
            .search("new", "*", &SearchOptions::new())
            .unwrap()
            .total,
        6
    );
    // DROPINDEX and ALTER given an alias are refused.
    assert!(engine.drop_index("new", false).is_err());
    assert!(engine.alter_index("new", &[IndexField::tag("z")]).is_err());
    engine.delete_alias("new").unwrap();
    assert!(engine.search("new", "*", &SearchOptions::new()).is_err());
    assert!(engine.delete_alias("new").is_err());
    // Dropping an index takes its aliases with it.
    engine.drop_index("other", false).unwrap();
    assert!(engine.search("live", "*", &SearchOptions::new()).is_err());
}

#[test]
fn tag_values_lists_the_distinct_values_and_follows_deletes_at_once() {
    let engine = shop();
    let values = |field: &str| {
        engine.tag_values("shop", field).map(|v| {
            v.into_iter()
                .map(|t| String::from_utf8(t).unwrap())
                .collect::<Vec<_>>()
        })
    };
    assert_eq!(values("cat").unwrap(), ["hats", "pants", "shoes"]);
    engine.delete("item:1");
    engine.delete("item:2");
    assert_eq!(
        values("cat").unwrap(),
        ["hats", "pants"],
        "a deleted value leaves the list at once"
    );
    assert_eq!(values("price").unwrap_err().to_string(), "Not a tag field");
    assert_eq!(values("nope").unwrap_err().to_string(), "No such field");
}

// ---- 3. Field types: analyzers of a TEXT field ----

/// A custom analyzer that cuts every word into its first 2 to 5 letters.
fn prefixes() -> AnalyzerDef {
    AnalyzerDef {
        tokenizer: Tokenizer::EdgeNgram { min: 2, max: 5 },
        filters: vec![Filter::Lowercase],
    }
}

#[test]
fn custom_analyzers_are_kept_and_shown() {
    let codes = AnalyzerDef {
        tokenizer: Tokenizer::RegexCapture {
            pattern: r"([A-Z]+)-\d+".to_owned(),
            group: 1,
        },
        filters: vec![Filter::Lowercase, Filter::EnglishStem],
    };
    let engine = engine();
    engine
        .create_index(
            &IndexDefinition::new("docs")
                .analyzer("prefixes", prefixes())
                .analyzer("codes", codes.clone())
                .field(IndexField::text("title").analyzer("prefixes"))
                .field(IndexField::text("ref").analyzer("codes"))
                .field(IndexField::text("body"))
                .field(IndexField::tag("cat")),
        )
        .unwrap();
    let info = engine.index_info("docs").unwrap().definition;
    assert_eq!(
        info.analyzers,
        [
            ("prefixes".to_owned(), prefixes()),
            ("codes".to_owned(), codes)
        ]
    );
    let shown: Vec<_> = info
        .attributes
        .iter()
        .map(|a| (a.alias.as_str(), a.analyzer_name()))
        .collect();
    assert_eq!(
        shown,
        [
            ("title", Some("prefixes")),
            ("ref", Some("codes")),
            ("body", Some("english")),
            ("cat", None),
        ]
    );
    // The definition is kept as it is: a second read of the stored one gives the same.
    assert_eq!(engine.definition("docs").unwrap(), info);
}

#[test]
fn an_unknown_analyzer_is_refused_by_name() {
    let engine = engine();
    let unknown = IndexDefinition::new("a")
        .analyzer("prefixes", prefixes())
        .field(IndexField::text("t").analyzer("klingon"));
    let error = engine.create_index(&unknown).unwrap_err().to_string();
    for name in ["klingon", "english", "standard", "keyword", "prefixes"] {
        assert!(error.contains(name), "{name} is not in: {error}");
    }
    assert!(engine.list_indexes().unwrap().is_empty());
    // With no custom analyzer the error says so.
    let error = engine
        .create_index(&IndexDefinition::new("b").field(IndexField::text("t").analyzer("nope")))
        .unwrap_err()
        .to_string();
    assert!(error.contains("no custom analyzers"), "{error}");

    // A custom analyzer may not take a built-in name, a name twice, or a range that is too wide.
    let wide = AnalyzerDef {
        tokenizer: Tokenizer::Ngram { min: 1, max: 16 },
        filters: vec![],
    };
    for (index, expected) in [
        (
            IndexDefinition::new("c").analyzer("english", prefixes()),
            "built-in",
        ),
        (
            IndexDefinition::new("c")
                .analyzer("p", prefixes())
                .analyzer("p", prefixes()),
            "twice",
        ),
        (IndexDefinition::new("c").analyzer("w", wide), "limit"),
    ] {
        let error = engine
            .create_index(&index.field(IndexField::text("t")))
            .unwrap_err()
            .to_string();
        assert!(error.contains(expected), "{expected}: {error}");
    }

    // A field added later may name a custom analyzer of the index, and no other.
    engine
        .create_index(
            &IndexDefinition::new("d")
                .analyzer("prefixes", prefixes())
                .field(IndexField::text("t")),
        )
        .unwrap();
    engine
        .alter_index("d", &[IndexField::text("u").analyzer("prefixes")])
        .unwrap();
    let error = engine
        .alter_index("d", &[IndexField::text("v").analyzer("klingon")])
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("klingon") && error.contains("prefixes"),
        "{error}"
    );
    let fields = engine.index_info("d").unwrap().definition.attributes;
    assert_eq!(fields.len(), 2, "the refused field was not added");
}

#[test]
fn no_stem_and_language_english_map_to_analyzers() {
    let named = |index: IndexDefinition| -> Vec<Option<String>> {
        definition(index)
            .attributes
            .iter()
            .map(|a| a.analyzer_name().map(str::to_owned))
            .collect()
    };
    let fields = |index: IndexDefinition| {
        index
            .field(IndexField::text("a"))
            .field(IndexField::text("b").no_stem())
            .field(IndexField::text("c").analyzer("keyword"))
            .field(IndexField::text("d").no_index())
            .field(IndexField::numeric("n"))
    };
    let expected = [
        Some("english".to_owned()),
        Some("standard".to_owned()),
        Some("keyword".to_owned()),
        None,
        None,
    ];
    assert_eq!(named(fields(IndexDefinition::new("x"))), expected);
    // `LANGUAGE english` is the analyzer `english`, so it changes nothing.
    assert_eq!(
        named(fields(IndexDefinition::new("x").language("english"))),
        expected
    );
    // NOSTEM is the analyzer `standard`: naming both is refused.
    let error = engine()
        .create_index(
            &IndexDefinition::new("x").field(IndexField::text("a").no_stem().analyzer("english")),
        )
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("`no_stem`") && error.contains("analyzer"),
        "{error}"
    );
}

// ---- The priority ----

#[test]
fn an_index_keeps_its_priority() {
    assert_eq!(definition(tags("a")).priority, 0);
    let engine = engine();
    engine.create_index(&tags("a").priority(-3)).unwrap();
    let priority = || engine.index_info("a").unwrap().definition.priority;
    assert_eq!(priority(), -3);
    engine.alter_index("a", &[IndexField::tag("g")]).unwrap();
    assert_eq!(priority(), -3, "adding a field does not change it");
}

/// The state of index `i` that every kind of call sees: the number of fields of its definition,
/// and the documents a search, an aggregation and a search by key prefix find with `query`.
/// `None` where a call fails.
fn seen(engine: &Rations, name: &str, query: &str) -> [Option<u64>; 4] {
    let options = SearchOptions::new();
    let all = AggregateOptions::new().load(&["a"]);
    let rows = engine.aggregate(name, query, &all);
    [
        engine
            .definition(name)
            .ok()
            .map(|def| def.attributes.len() as u64),
        engine.search(name, query, &options).ok().map(|r| r.total),
        rows.ok().map(|r| r.rows.len() as u64),
        engine
            .search_prefix("d:", query, &options)
            .ok()
            .map(|r| r.total),
    ]
}

#[test]
fn a_search_sees_an_index_change_at_once() {
    let engine = engine();
    put(&engine, "d:1", &[("a", "x"), ("n", "5")]);
    put(&engine, "d:2", &[("a", "y"), ("n", "6")]);
    let index = |name: &str, field| IndexDefinition::new(name).prefix("d:").field(field);
    let (tag, number) = ("@a:{x}", "@n:[0 9]");
    assert_eq!(seen(&engine, "i", tag), [None; 4]);

    engine
        .create_index(&index("i", IndexField::tag("a")))
        .unwrap();
    assert_eq!(seen(&engine, "i", tag), [Some(1); 4]);
    assert_eq!(seen(&engine, "i", number)[3], None, "no such field yet");

    engine
        .alter_index("i", &[IndexField::numeric("n")])
        .unwrap();
    assert_eq!(seen(&engine, "i", number), [Some(2); 4]);

    engine.drop_index("i", false).unwrap();
    assert_eq!(seen(&engine, "i", tag), [None; 4]);

    // The same name again, with another field.
    engine
        .create_index(&index("i", IndexField::numeric("n")))
        .unwrap();
    assert_eq!(
        seen(&engine, "i", number),
        [Some(1), Some(2), Some(2), Some(2)]
    );
    assert_eq!(seen(&engine, "i", tag)[3], None, "the old field is gone");

    // An alias that moves to an index with other fields.
    let other = IndexDefinition::new("other")
        .prefix("o:")
        .field(IndexField::numeric("n"))
        .field(IndexField::tag("a"));
    engine.create_index(&other).unwrap();
    engine.add_alias("live", "i").unwrap();
    assert_eq!(
        seen(&engine, "live", number)[..3],
        [Some(1), Some(2), Some(2)]
    );
    engine.update_alias("live", "other").unwrap();
    assert_eq!(
        seen(&engine, "live", number)[..3],
        [Some(2), Some(0), Some(0)]
    );
    engine.delete_alias("live").unwrap();
    assert_eq!(seen(&engine, "live", number)[..3], [None; 3]);
}

#[test]
fn searches_during_index_changes_see_one_whole_definition() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    const DOCS: u64 = 40;
    const ADDED: usize = 12;
    let engine = engine();
    let names: Vec<String> = (0..ADDED).map(|i| format!("n{i}")).collect();
    for i in 0..DOCS {
        let mut fields = vec![("a", "x")];
        fields.extend(names.iter().map(|name| (name.as_str(), "5")));
        put(&engine, &format!("d:{i}"), &fields);
    }
    let index = tags("i").prefix("d:").field(IndexField::tag("a"));
    engine.create_index(&index).unwrap();
    // How many alters have ended.
    let ended = AtomicUsize::new(0);
    // Set when no alter follows, also after one that failed: the searchers have to end.
    let done = AtomicBool::new(false);
    let options = SearchOptions::new();
    std::thread::scope(|scope| {
        let searchers: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    // How many of the added fields were there at the last look.
                    let mut known = 0;
                    loop {
                        let last = done.load(Ordering::Acquire);
                        let total =
                            |query: &str| engine.search("i", query, &options).unwrap().total;
                        assert_eq!(total("@a:{x}"), DOCS);
                        for (at, name) in names.iter().enumerate() {
                            // Read before the search: a search that starts after the alter ended,
                            // or after one that found the field, has to find it.
                            known = known.max(ended.load(Ordering::Acquire));
                            match total(&format!("@{name}:[5 5]")) {
                                DOCS => known = known.max(at + 1),
                                // The old definition: dialect 1 finds nothing by a field that the
                                // index does not have.
                                0 => assert!(at >= known, "{name} is not found, {known} known"),
                                part => panic!("{name}: {part} of {DOCS} documents"),
                            }
                        }
                        let fields = engine.definition("i").unwrap().attributes.len();
                        assert!(fields >= 2 + known, "{fields} fields, {known} known");
                        if last {
                            return known;
                        }
                    }
                })
            })
            .collect();
        let altered = names.iter().try_for_each(|name| {
            let field = IndexField::numeric(name.as_str());
            engine.alter_index("i", &[field])?;
            ended.fetch_add(1, Ordering::Release);
            Ok::<_, rations::Error>(())
        });
        done.store(true, Ordering::Release);
        altered.unwrap();
        for searcher in searchers {
            assert_eq!(searcher.join().unwrap(), ADDED, "the last state is seen");
        }
    });
}

// ---- Synonym groups ----

/// The groups of `i` as `name: words`.
fn groups(engine: &Rations) -> Vec<String> {
    engine
        .synonym_groups("i")
        .unwrap()
        .into_iter()
        .map(|(name, words)| format!("{name}: {}", words.join(" ")))
        .collect()
}

/// An engine with the index `i` of one text field.
fn synonym_index() -> Rations {
    let engine = engine();
    engine
        .create_index(&IndexDefinition::new("i").field(IndexField::text("t")))
        .unwrap();
    engine
}

#[test]
fn synonym_groups_are_changed_and_listed() {
    let engine = synonym_index();
    assert!(groups(&engine).is_empty());
    engine
        .set_synonym_group("i", "b", &["car", "auto"])
        .unwrap();
    engine.set_synonym_group("i", "a", &["tv"]).unwrap();
    assert_eq!(groups(&engine), ["a: tv", "b: car auto"]);
    put(&engine, "d:1", &[("t", "auto")]);
    let total = |query: &str| {
        let options = SearchOptions::new();
        engine.search("i", query, &options).unwrap().total
    };
    assert_eq!(total("car"), 1);
    engine
        .set_synonym_group("i", "b", &["car", "wagon"])
        .unwrap();
    assert_eq!(groups(&engine), ["a: tv", "b: car wagon"]);
    assert_eq!(total("car"), 0, "the old words are gone");
    engine.delete_synonym_group("i", "a").unwrap();
    assert_eq!(groups(&engine), ["b: car wagon"]);
    assert!(engine.delete_synonym_group("i", "a").is_err());

    // Listing takes an alias; a change takes the name of the index.
    engine.add_alias("al", "i").unwrap();
    assert_eq!(engine.synonym_groups("al").unwrap().len(), 1);
    for index in ["al", "nothing"] {
        assert!(engine.set_synonym_group(index, "x", &["y"]).is_err());
        assert!(engine.delete_synonym_group(index, "b").is_err());
    }
    assert!(engine.synonym_groups("nothing").is_err());
}

#[test]
fn alter_index_keeps_the_synonym_groups() {
    let engine = synonym_index();
    engine
        .set_synonym_group("i", "b", &["car", "auto"])
        .unwrap();
    engine.alter_index("i", &[IndexField::text("u")]).unwrap();
    assert_eq!(groups(&engine), ["b: car auto"]);
    put(&engine, "d:1", &[("u", "auto")]);
    let found = engine.search("i", "car", &SearchOptions::new()).unwrap();
    assert_eq!(found.total, 1);
}

#[test]
fn bad_synonym_groups_are_refused() {
    let engine = synonym_index();
    engine.set_synonym_group("i", "g0", &["car"]).unwrap();
    let words: Vec<String> = (0..101).map(|n| format!("w{n}")).collect();
    let none: [&str; 0] = [];
    for (words, reason) in [
        (vec!["a", "new york"], "white space"),
        (vec!["a\tb"], "white space"),
        (vec![""], "not empty"),
        (none.to_vec(), "no words"),
        (words.iter().map(String::as_str).collect(), "limit of 100"),
    ] {
        let error = engine
            .set_synonym_group("i", "g0", &words)
            .unwrap_err()
            .to_string();
        assert!(error.contains(reason), "{error}");
        assert_eq!(groups(&engine), ["g0: car"]);
    }
    engine.set_synonym_group("i", "g0", &words[..100]).unwrap();
    for n in 1..1000 {
        engine
            .set_synonym_group("i", &format!("g{n}"), &["a"])
            .unwrap();
    }
    let error = engine
        .set_synonym_group("i", "one more", &["a"])
        .unwrap_err()
        .to_string();
    assert!(error.contains("limit of 1000 groups"), "{error}");
    assert_eq!(engine.synonym_groups("i").unwrap().len(), 1000);
    engine.set_synonym_group("i", "g1", &["b"]).unwrap();
}

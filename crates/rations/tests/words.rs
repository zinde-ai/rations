//! Word fields (T160): a stored value kept as written, matched by its words (split on white
//! space and punctuation, lower-cased, without stopwords), through writes, updates, deletes,
//! the write log and snapshots.

use std::collections::BTreeMap;
use std::fs;
use std::num::NonZeroUsize;
use std::sync::Arc;

use rations::analyzer::{self, AnalyzerDef, Tokenizer};
use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
use rations::expiry::ManualClock;
use rations::log::LogEntry;
use rations::query::filter::{Filter, Pattern};
use rations::query::sort::Order;
use rations::query::{Query, ScoreSpec};
use rations::schema::{words, Schema, TagOptions, STOPWORDS};
use rations::score::ScoreStats;
use rations::Result;

fn options() -> TagOptions {
    TagOptions {
        words: true,
        ..TagOptions::default()
    }
}

fn database(log: bool) -> Database {
    Database::new(Config {
        shards_per_collection: NonZeroUsize::new(3).expect("nonzero"),
        log_enabled: log,
        ..Config::default()
    })
}

fn load(db: &Database) -> Result<Collection> {
    let items = db.create_collection("items", Schema::new().tag("title", options()))?;
    items.insert("a", &[("title", b"The Quick Brown Fox")])?;
    items.insert("b", &[("title", b"quick-witted, brown-eyed")])?;
    items.insert("c", &[("title", b"A lazy dog; the END")])?;
    items.insert("d", &[("title", b"")])?;
    Ok(items)
}

fn matching(items: &Collection, filter: Filter) -> Result<Vec<String>> {
    let result = items.query(&Query::new().filter(filter).keys_only())?;
    let mut keys: Vec<String> = result.rows.iter().map(|r| r.key.to_string()).collect();
    keys.sort();
    Ok(keys)
}

#[test]
fn the_words_of_a_value_follow_the_rules() {
    let w = |text: &str| -> Vec<String> {
        words(text.as_bytes(), false)
            .into_iter()
            .map(|w| String::from_utf8(w).expect("utf-8"))
            .collect()
    };
    assert_eq!(w("Hello, World"), ["hello", "world"]);
    // Every separator Redis lists, and white space of every kind.
    assert_eq!(
        w("a1,b2.c3<d4>e5{f6}g7[h8]i9\"j0'k1:l2;m3!n4@o5#p6$q7%r8^s9&t0*u1(v2)w3-x4+y5=z6~z7\tz8\nz9 z0"),
        [
            "a1", "b2", "c3", "d4", "e5", "f6", "g7", "h8", "i9", "j0", "k1", "l2", "m3", "n4",
            "o5", "p6", "q7", "r8", "s9", "t0", "u1", "v2", "w3", "x4", "y5", "z0", "z6", "z7",
            "z8", "z9"
        ]
    );
    // `_`, digits and non-ASCII letters stay in a word; non-ASCII is lower-cased.
    assert_eq!(w("snake_case ÉCOLE 3rd"), ["3rd", "snake_case", "école"]);
    // Distinct, and stopwords go in any case.
    assert_eq!(w("red RED Red the The AND of"), ["red"]);
    assert!(w("").is_empty());
    assert!(w("  ,;  ").is_empty());
    // A backslash before a separator keeps it in the word; before a letter it ends the word.
    assert_eq!(w(r"well\-known"), ["well-known"]);
    assert_eq!(w(r"x\yz"), ["x", "yz"]);
    assert_eq!(w(r"back\\slash"), ["back\\slash"]);
    assert_eq!(w(r"end\"), ["end"]);
    // Case-sensitive: kept as written, but a stopword is still a stopword.
    assert_eq!(
        words(b"Red red The", true),
        [b"Red".to_vec(), b"red".to_vec()]
    );
    assert_eq!(STOPWORDS.len(), 33);
    // Invalid UTF-8 lower-cases as ASCII and is never a stopword.
    assert_eq!(
        words(b"AB \xff\xfeC", false),
        [b"ab".to_vec(), b"\xff\xfec".to_vec()]
    );
}

#[test]
fn options_round_trip_through_their_flags() {
    let o = TagOptions {
        case_sensitive: true,
        fold_sort: true,
        ..options()
    };
    assert_eq!(TagOptions::from_flags(b',', o.flags()), Some(o.clone()));
    assert_eq!(o.flags(), 1 | 2 | 16);
    // A flags byte from before T160 has no word bit, and a whole-value word field is nonsense.
    assert_eq!(
        TagOptions::from_flags(b',', 1 | 2 | 4).map(|o| o.words),
        Some(false)
    );
    assert_eq!(TagOptions::from_flags(b',', 4 | 16), None);
    assert_eq!(TagOptions::from_flags(b',', 32), None);
}

#[test]
fn words_are_found_by_word_and_by_prefix() -> Result<()> {
    let items = load(&database(false))?;
    assert_eq!(matching(&items, Filter::eq("title", "quick"))?, ["a", "b"]);
    assert_eq!(matching(&items, Filter::eq("title", "QUICK"))?, ["a", "b"]);
    assert_eq!(matching(&items, Filter::eq("title", "brown"))?, ["a", "b"]);
    assert_eq!(matching(&items, Filter::eq("title", "dog"))?, ["c"]);
    // Stopwords are not indexed; a whole value is not a word.
    assert!(matching(&items, Filter::eq("title", "the"))?.is_empty());
    assert!(matching(&items, Filter::eq("title", "The Quick Brown Fox"))?.is_empty());
    assert_eq!(
        matching(
            &items,
            Filter::Pattern("title".into(), Pattern::Prefix(b"br".to_vec()))
        )?,
        ["a", "b"]
    );
    assert_eq!(
        matching(
            &items,
            Filter::Pattern("title".into(), Pattern::Prefix(b"e".to_vec()))
        )?,
        ["b", "c"]
    );
    // AND, OR and NOT come from the filter algebra.
    let and = Filter::And(vec![
        Filter::eq("title", "quick"),
        Filter::eq("title", "fox"),
    ]);
    assert_eq!(matching(&items, and)?, ["a"]);
    let or = Filter::Or(vec![Filter::eq("title", "fox"), Filter::eq("title", "dog")]);
    assert_eq!(matching(&items, or)?, ["a", "c"]);
    let not = Filter::Not(Box::new(Filter::eq("title", "quick")));
    assert_eq!(matching(&items, not)?, ["c", "d"]);
    // The stored value comes back as written, and a field sorts by it (byte-wise).
    assert!(items
        .get("a")
        .expect("stored")
        .contains(&("title".into(), b"The Quick Brown Fox".to_vec())));
    let sorted = items.query(
        &Query::new()
            .filter(Filter::All)
            .sort_by("title", Order::Asc),
    )?;
    let keys: Vec<&str> = sorted.rows.iter().map(|r| &*r.key).collect();
    assert_eq!(keys, ["d", "c", "a", "b"]);
    Ok(())
}

#[test]
fn updates_deletes_and_expiry_keep_the_words_in_step() -> Result<()> {
    let db = database(false);
    let items = load(&db)?;
    items.set_fields("a", &[("title", b"Slow green turtle")])?;
    assert_eq!(matching(&items, Filter::eq("title", "quick"))?, ["b"]);
    assert_eq!(matching(&items, Filter::eq("title", "turtle"))?, ["a"]);
    items.remove_fields("a", &["title"]);
    assert!(matching(&items, Filter::eq("title", "turtle"))?.is_empty());
    items.insert("e", &[("title", b"brown bread")])?;
    assert_eq!(matching(&items, Filter::eq("title", "brown"))?, ["b", "e"]);
    items.delete("b");
    assert_eq!(matching(&items, Filter::eq("title", "brown"))?, ["e"]);
    assert!(matching(&items, Filter::eq("title", "witted"))?.is_empty());
    items.insert_with_ttl(
        "f",
        &[("title", b"fleeting word")],
        std::time::Duration::ZERO,
    )?;
    assert!(matching(&items, Filter::eq("title", "fleeting"))?.is_empty());
    Ok(())
}

#[test]
fn word_fields_replicate_through_the_write_log() -> Result<()> {
    let primary = database(true);
    let items = load(&primary)?;
    items.set_fields("b", &[("title", b"Purple Rain")])?;
    items.delete("c");
    let replica = database(false);
    for entry in primary.log_from(1).expect("buffered") {
        let decoded = LogEntry::decode(&entry.encode())?;
        assert_eq!(decoded, entry);
        replica.apply(&decoded)?;
    }
    let copy = replica.collection("items")?;
    assert_eq!(copy.schema(), items.schema());
    for word in ["quick", "brown", "purple", "rain", "dog"] {
        assert_eq!(
            matching(&copy, Filter::eq("title", word))?,
            matching(&items, Filter::eq("title", word))?,
            "{word}"
        );
    }
    assert_eq!(matching(&copy, Filter::eq("title", "purple"))?, ["b"]);
    Ok(())
}

#[test]
fn word_fields_survive_a_snapshot() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("rations-t160-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let config = || Config {
        shards_per_collection: NonZeroUsize::new(2).expect("nonzero"),
        snapshot_dir: Some(dir.clone()),
        snapshot_interval: None,
        clock: Arc::new(ManualClock::new(std::time::UNIX_EPOCH)),
        ..Config::default()
    };
    let db = Database::open(config())?;
    let items = load(&db)?;
    db.snapshot()?;
    let loaded = Database::open(config())?;
    let copy = loaded.collection("items")?;
    assert_eq!(copy.schema(), items.schema());
    assert_eq!(matching(&copy, Filter::eq("title", "quick"))?, ["a", "b"]);
    assert_eq!(
        matching(
            &copy,
            Filter::Pattern("title".into(), Pattern::Prefix(b"br".to_vec()))
        )?,
        ["a", "b"]
    );
    let _ = fs::remove_dir_all(&dir);
    Ok(())
}

#[test]
fn an_empty_value_is_a_token_only_when_asked_for() -> Result<()> {
    let keep = TagOptions {
        keep_empty: true,
        ..options()
    };
    assert_eq!(keep.tokens(b""), vec![Vec::<u8>::new()]);
    // A value of spaces or stopwords is not empty: it has no words.
    assert!(keep.tokens(b" ").is_empty());
    assert!(keep.tokens(b"the").is_empty());
    assert!(options().tokens(b"").is_empty());

    let db = database(false);
    let items = db.create_collection("items", Schema::new().tag("title", keep))?;
    items.insert("a", &[("title", b"")])?;
    items.insert("b", &[("title", b"hello")])?;
    assert_eq!(matching(&items, Filter::eq("title", ""))?, ["a"]);
    assert_eq!(matching(&items, Filter::eq("title", "hello"))?, ["b"]);
    Ok(())
}

#[test]
fn a_stemmed_word_field_also_holds_the_stems_of_its_words() -> Result<()> {
    use rations::schema::stem_token;
    let stemmed = TagOptions {
        stem: true,
        ..options()
    };
    // Four bytes or more, English (Snowball) stems under a `+`.
    assert_eq!(stem_token(b"running"), Some(b"+run".to_vec()));
    assert_eq!(
        stem_token(b"Ponies".to_ascii_lowercase().as_slice()),
        Some(b"+poni".to_vec())
    );
    assert_eq!(stem_token(b"cat"), None);
    assert_eq!(stem_token(&[0xff, 0xfe, 0xfd, 0xfc]), None);
    let tokens: Vec<String> = stemmed
        .tokens(b"Running runs, the dog")
        .into_iter()
        .map(|t| String::from_utf8(t).expect("utf-8"))
        .collect();
    // `dog` is under four bytes: no stem.
    assert_eq!(tokens, ["+run", "dog", "running", "runs"]);
    assert_eq!(
        TagOptions::from_flags(b',', stemmed.flags()),
        Some(stemmed.clone())
    );
    // A stem without words is no field.
    assert_eq!(TagOptions::from_flags(b',', 0b10_0000), None);

    let db = database(true);
    let items = db.create_collection("items", Schema::new().tag("title", stemmed))?;
    items.insert("a", &[("title", b"he was running home")])?;
    items.insert("b", &[("title", b"she runs")])?;
    items.insert("c", &[("title", b"a run")])?;
    items.insert("d", &[("title", b"walking")])?;
    // `running`, `runs` and the stem itself share the token `+run`: `run` is too short to have one.
    assert_eq!(matching(&items, Filter::eq("title", "+run"))?, ["a", "b"]);
    assert_eq!(matching(&items, Filter::eq("title", "run"))?, ["c"]);
    assert_eq!(matching(&items, Filter::eq("title", "+walk"))?, ["d"]);
    // A prefix reads the words as written, and the stems sit before them.
    assert_eq!(
        matching(
            &items,
            Filter::Pattern("title".into(), Pattern::Prefix(b"run".to_vec()))
        )?,
        ["a", "b", "c"]
    );
    Ok(())
}

#[test]
fn phrases_and_slop_read_the_positions_of_the_words() -> Result<()> {
    let db = database(true);
    let items = db.create_collection("items", Schema::new().tag("title", options()))?;
    items.insert("a", &[("title", b"The quick brown fox")])?;
    items.insert("b", &[("title", b"brown quick fox")])?;
    items.insert("c", &[("title", b"quick, very very brown")])?;
    items.insert("d", &[("title", b"quick and brown")])?;
    items.insert("e", &[("title", b"quick brown quick brown fox")])?;
    items.insert("f", &[("title", b"fox")])?;
    let find = |terms: &[&str], slop: Option<u32>, in_order: bool| {
        matching(
            &items,
            Filter::phrase("title", terms.iter().copied(), slop, in_order),
        )
    };
    // An exact phrase: next to each other, in order. A stopword takes no position (`d`).
    assert_eq!(find(&["quick", "brown"], Some(0), true)?, ["a", "d", "e"]);
    assert_eq!(find(&["brown", "fox"], Some(0), true)?, ["a", "e"]);
    // Case does not matter, and one word is a phrase of one.
    assert_eq!(find(&["QUICK", "Brown"], Some(0), true)?, ["a", "d", "e"]);
    assert_eq!(find(&["fox"], Some(0), true)?, ["a", "b", "e", "f"]);
    // Slop: the words allowed between the first and the last.
    assert_eq!(find(&["quick", "brown"], Some(1), true)?, ["a", "d", "e"]);
    assert_eq!(
        find(&["quick", "brown"], Some(2), true)?,
        ["a", "c", "d", "e"]
    );
    assert_eq!(find(&["quick", "brown"], None, true)?, ["a", "c", "d", "e"]);
    // Out of order: `b` has them the other way round.
    assert_eq!(
        find(&["quick", "brown"], Some(0), false)?,
        ["a", "b", "d", "e"]
    );
    assert_eq!(find(&["brown", "quick"], Some(0), true)?, ["b", "e"]);
    // A term repeated needs two positions of its own.
    assert_eq!(find(&["quick", "quick"], None, false)?, ["e"]);
    assert_eq!(find(&["fox", "fox"], None, false)?, Vec::<String>::new());
    // No terms or no such word: nothing.
    assert_eq!(find(&[], Some(0), true)?, Vec::<String>::new());
    assert_eq!(
        find(&["quick", "zebra"], None, false)?,
        Vec::<String>::new()
    );

    // A field without words has no phrases, and an unknown one is an error.
    let plain = db.create_collection("plain", Schema::new().text("t"))?;
    plain.insert("a", &[("t", b"quick brown")])?;
    let phrase = Query::new().filter(Filter::phrase("t", ["quick"], Some(0), true));
    assert!(plain.query(&phrase).is_err());
    let missing = Query::new().filter(Filter::phrase("nope", ["quick"], Some(0), true));
    assert!(items.query(&missing).is_err());

    // Stems stand at the position of their word: `+run` at `running`.
    let stemmed = TagOptions {
        stem: true,
        ..options()
    };
    let st = db.create_collection("st", Schema::new().tag("title", stemmed))?;
    st.insert("a", &[("title", b"he was running home")])?;
    st.insert("b", &[("title", b"home runs")])?;
    let either = Filter::Phrase {
        field: "title".into(),
        terms: vec![
            vec![b"run".to_vec(), b"+run".to_vec()],
            vec![b"home".to_vec()],
        ],
        slop: Some(0),
        in_order: true,
        verbatim: false,
    };
    assert_eq!(matching(&st, either)?, ["a"]);
    Ok(())
}

#[test]
fn a_phrase_follows_updates_deletes_and_snapshots() -> Result<()> {
    let db = database(false);
    let items = db.create_collection("items", Schema::new().tag("title", options()))?;
    items.insert("a", &[("title", b"red car")])?;
    items.insert("b", &[("title", b"car red")])?;
    let red_car = || {
        matching(
            &items,
            Filter::phrase("title", ["red", "car"], Some(0), true),
        )
    };
    assert_eq!(red_car()?, ["a"]);
    items.insert("b", &[("title", b"a red car")])?;
    assert_eq!(red_car()?, ["a", "b"]);
    items.insert("a", &[("title", b"car red")])?;
    assert_eq!(red_car()?, ["b"]);
    assert!(items.delete("b"));
    assert_eq!(red_car()?, Vec::<String>::new());
    Ok(())
}

#[test]
fn suffix_infix_and_fuzzy_patterns_read_words_and_not_stems_or_the_empty_token() -> Result<()> {
    let stemmed = TagOptions {
        stem: true,
        keep_empty: true,
        ..options()
    };
    let db = database(true);
    let items = db.create_collection("items", Schema::new().tag("title", stemmed))?;
    items.insert("a", &[("title", b"Running home")])?;
    items.insert("b", &[("title", b"the hello world")])?;
    items.insert("c", &[("title", b"ponies")])?;
    items.insert("d", &[("title", b"")])?;
    items.insert("e", &[("title", b"h\xc3\xa9llo")])?;
    // A Greek letter, which is not folded.
    items.insert("f", &[("title", b"h\xce\xb5llo")])?;
    let find = |pattern: Pattern| matching(&items, Filter::Pattern("title".into(), pattern));
    let bytes = |s: &str| s.as_bytes().to_vec();
    // A suffix and an infix read the words: not `+run` or `+poni`, which are stems, nor the
    // empty token of `d`.
    assert_eq!(find(Pattern::Suffix(bytes("ing")))?, ["a"]);
    assert_eq!(find(Pattern::Suffix(bytes("i")))?, Vec::<String>::new());
    assert_eq!(find(Pattern::Suffix(bytes("run")))?, Vec::<String>::new());
    assert_eq!(find(Pattern::Contains(bytes("un")))?, ["a"]);
    assert_eq!(find(Pattern::Contains(bytes("oni")))?, ["c"]);
    // `héllo` is `hello` without its accent, in the value and in the pattern.
    assert_eq!(find(Pattern::Contains(bytes("ell")))?, ["b", "e"]);
    assert_eq!(find(Pattern::Suffix(bytes("éllo")))?, ["b", "e"]);
    assert_eq!(matching(&items, Filter::eq("title", "Héllo"))?, ["b", "e"]);
    // Fuzzy: a word within the edits, characters and not bytes (`hεllo` is one edit from `hello`),
    // never a stem, and an empty value is no word.
    let fuzzy = |word: &str, edits: u8| {
        find(Pattern::Fuzzy {
            word: bytes(word),
            edits,
        })
    };
    assert_eq!(fuzzy("hello", 0)?, ["b", "e"]);
    assert_eq!(fuzzy("hello", 1)?, ["b", "e", "f"]);
    assert_eq!(fuzzy("hell", 1)?, ["b", "e"]);
    assert_eq!(fuzzy("hell", 2)?, ["b", "e", "f"]);
    assert_eq!(fuzzy("runnin", 1)?, ["a"]);
    assert_eq!(fuzzy("a", 1)?, Vec::<String>::new());
    assert_eq!(fuzzy("rain", 2)?, Vec::<String>::new());
    assert_eq!(fuzzy("home", 1)?, ["a"]);
    assert_eq!(fuzzy("homes", 1)?, ["a"]);
    // A prefix still reads the empty and stem tokens' neighbours: `+` never starts a word.
    assert_eq!(find(Pattern::Prefix(bytes("run")))?, ["a"]);
    Ok(())
}

/// An engine of `shards` shards with the index `i` of `fields`, holding the hashes `docs`, each
/// with its pairs of field and value.
fn engine_of(shards: usize, index: &IndexDefinition, docs: &[Vec<(&str, &str)>]) -> Rations {
    let engine = Rations::new(Config {
        shards_per_collection: NonZeroUsize::new(shards).expect("nonzero"),
        ..Config::default()
    });
    engine.create_index(index).expect("a new index");
    for (i, doc) in docs.iter().enumerate() {
        let pairs: Vec<(&str, &[u8])> = doc.iter().map(|(f, v)| (*f, v.as_bytes())).collect();
        engine.hash_set(&format!("d:{i}"), &pairs).expect("a hash");
    }
    engine
}

/// The score of each document that `query` finds.
fn scores_of(engine: &Rations, query: &str) -> BTreeMap<String, f64> {
    let options = SearchOptions::new().with_scores().dialect(2).limit(0, 1000);
    let page = engine.search("i", query, &options).expect(query);
    let scored = page.documents.into_iter();
    scored.map(|d| (d.key, d.score.expect("a score"))).collect()
}

/// Whether `a` and `b` hold the same documents with the same scores.
fn assert_same_scores(a: &BTreeMap<String, f64>, b: &BTreeMap<String, f64>, what: &str) {
    assert!(a.keys().eq(b.keys()), "{what}: {a:?} against {b:?}");
    for (key, score) in a {
        assert!(
            (score - b[key]).abs() < 1e-9,
            "{what}: {key} scores {score} and {}",
            b[key]
        );
    }
}

/// Documents over the fields `a` and `b`, made of every pair of `texts`.
fn pairs_of<'a>(texts: &[&'a str]) -> Vec<Vec<(&'a str, &'a str)>> {
    let pair = |a| texts.iter().map(move |b| vec![("a", a), ("b", *b)]);
    texts.iter().flat_map(|a| pair(*a)).collect()
}

fn two_text_fields() -> IndexDefinition {
    IndexDefinition::new("i")
        .prefix("d:")
        .field(IndexField::text("a"))
        .field(IndexField::text("b"))
}

/// Whichever words the shards hold in one field or the other, a prefix over both counts each
/// word of a document once.
#[test]
fn a_prefix_over_two_fields_scores_the_same_on_any_number_of_shards() {
    let texts = ["sea", "seal", "sea seal season", "dog", "sea dog sea", ""];
    let docs = pairs_of(&texts);
    let one = scores_of(&engine_of(1, &two_text_fields(), &docs), "sea*");
    assert_eq!(one.len(), 32, "all but those without such a word");
    let many = scores_of(&engine_of(16, &two_text_fields(), &docs), "sea*");
    assert_same_scores(&one, &many, "sea*");
    // `sea` in `a`, `b` or both, next to no other such word, is the one word `sea`.
    let engine = engine_of(16, &two_text_fields(), &docs);
    let word = scores_of(&engine, "sea");
    let only_sea = docs.iter().enumerate().filter(|(_, doc)| {
        let mut words = doc.iter().flat_map(|(_, text)| text.split(' '));
        words.clone().any(|w| w == "sea") && !words.any(|w| w.len() > 3)
    });
    let mut checked = 0;
    for (i, doc) in only_sea {
        let key = format!("d:{i}");
        assert!((many[&key] - word[&key]).abs() < 1e-9, "{doc:?}");
        checked += 1;
    }
    assert_eq!(checked, 12);
}

/// Two patterns of an OR each count, on any number of shards, and a pattern on one field of two
/// does not see which words the other field holds.
#[test]
fn patterns_on_one_field_score_the_same_on_any_number_of_shards() {
    let texts = [
        "other",
        "the other",
        "bathe",
        "then",
        "dog lathe",
        "thee",
        "",
    ];
    // `the` is a word here: a fuzzy term may not be a stopword.
    let lower = AnalyzerDef {
        tokenizer: Tokenizer::Standard,
        filters: vec![analyzer::Filter::Lowercase],
    };
    let one_field = IndexDefinition::new("i")
        .prefix("d:")
        .analyzer("lower", lower)
        .field(IndexField::text("a").analyzer("lower"));
    let docs: Vec<Vec<(&str, &str)>> = texts
        .iter()
        .cycle()
        .take(35)
        .map(|text| vec![("a", *text)])
        .collect();
    let (one, many) = (
        engine_of(1, &one_field, &docs),
        engine_of(5, &one_field, &docs),
    );
    for query in [
        "(*the*) | (%the%)",
        "(the*) | (*the*)",
        "(%the%) | (%%the%%)",
        "(*the) | (*the*) | dog",
    ] {
        let scores = scores_of(&one, query);
        assert!(!scores.is_empty(), "{query}");
        assert_same_scores(&scores, &scores_of(&many, query), query);
    }
    // `thee` (d:5) is found by both patterns, and both count.
    let (both, infix) = (
        scores_of(&many, "(*the*) | (%the%)"),
        scores_of(&many, "*the*"),
    );
    assert!((both["d:5"] - 2.0 * infix["d:5"]).abs() < 1e-9);

    let docs = pairs_of(&texts);
    let (one, many) = (
        engine_of(1, &two_text_fields(), &docs),
        engine_of(5, &two_text_fields(), &docs),
    );
    for query in [
        "@a:*the* -@b:dog",
        "@a:the* -(@b:the*)",
        "@a:*the* | -(@b:other)",
        "(@a:*the*) | (@b:%lathe%)",
    ] {
        let scores = scores_of(&one, query);
        assert!(!scores.is_empty(), "{query}");
        assert_same_scores(&scores, &scores_of(&many, query), query);
    }
}

/// An index whose fields `a` and `b` have the analyzers named, among them `cased` and
/// `cased_stems`: words with their case kept.
fn analyzed(a: &str, b: &str) -> IndexDefinition {
    let own = |tokenizer, filters: &[analyzer::Filter]| AnalyzerDef {
        tokenizer,
        filters: filters.to_vec(),
    };
    let lower = [analyzer::Filter::Lowercase];
    IndexDefinition::new("i")
        .prefix("d:")
        .analyzer("cased", own(Tokenizer::Standard, &[]))
        .analyzer(
            "cased_stems",
            own(Tokenizer::Standard, &[analyzer::Filter::EnglishStem]),
        )
        .analyzer("lower", own(Tokenizer::Standard, &lower))
        .analyzer(
            "stems",
            own(
                Tokenizer::Standard,
                &[analyzer::Filter::Lowercase, analyzer::Filter::EnglishStem],
            ),
        )
        .analyzer(
            "stems_then_stopwords",
            own(
                Tokenizer::Standard,
                &[
                    analyzer::Filter::Lowercase,
                    analyzer::Filter::EnglishStem,
                    analyzer::Filter::EnglishStopwords,
                ],
            ),
        )
        .analyzer("grams", own(Tokenizer::Ngram { min: 2, max: 3 }, &lower))
        .analyzer(
            "edges",
            own(Tokenizer::EdgeNgram { min: 1, max: 4 }, &lower),
        )
        .field(IndexField::text("a").analyzer(a))
        .field(IndexField::text("b").analyzer(b))
}

/// Fields that cut and fold their texts differently: a pattern over both, or several, score the
/// same on any number of shards.
#[test]
fn patterns_over_fields_with_other_analyzers_score_the_same_on_any_number_of_shards() {
    let texts = [
        "Sea",
        "sea SEAL",
        "running Runs",
        "SE run",
        "\u{c9}t\u{e9} sea",
        "a1 1",
        "",
    ];
    let docs = pairs_of(&texts);
    let names = ["english", "standard", "keyword", "cased", "grams", "edges"];
    // Whether each query finds documents for some pair of analyzers.
    let mut found = BTreeMap::new();
    for a in names {
        for b in names {
            let index = analyzed(a, b);
            let one = engine_of(1, &index, &docs);
            let others = [2, 5, 16].map(|shards| (shards, engine_of(shards, &index, &docs)));
            for query in [
                "sea*",
                "SE*",
                "*EA",
                "*un*",
                "%sea%",
                "%%A1%%",
                "\u{c9}t*",
                "(se*) | (SE*)",
                "(se*) | (sea*) | sea",
                "@a:se* | @b:SE*",
                "@a:se* -@b:run*",
                "(run*) (*un*)",
                "running | run*",
            ] {
                let scores = scores_of(&one, query);
                *found.entry(query).or_insert(false) |= !scores.is_empty();
                for (shards, engine) in &others {
                    let what = format!("{query} over {a} and {b} on {shards} shards");
                    assert_same_scores(&scores, &scores_of(engine, query), &what);
                }
            }
        }
    }
    assert!(found.values().all(|&found| found), "{found:?}");
}

/// The score of the document `{a: text, b: text}` for `query`, and for `word`, one word that it
/// holds, looked for in `b` alone.
fn once_and_over_both(index: &IndexDefinition, text: &str, query: &str, word: &str) -> (f64, f64) {
    let mut docs = vec![vec![("a", text), ("b", text)]];
    docs.extend((0..5).map(|_| vec![("a", "other"), ("b", "other")]));
    let engine = engine_of(3, index, &docs);
    let word = scores_of(&engine, &format!("@b:{word}"))["d:0"];
    (word, scores_of(&engine, query)["d:0"])
}

/// A fuzzy term folds to `a1` in one field and stays `A1` in the other; the word `1` is near
/// both, and is still one word of one pattern.
#[test]
fn a_fuzzy_term_over_fields_of_other_case_rules_counts_a_word_once() {
    let (once, both) = once_and_over_both(&analyzed("standard", "cased"), "1", "%A1%", "1");
    assert!(
        (once - both).abs() < 1e-9,
        "{both}, but {once} for the word"
    );
}

/// `running` over a plain field and one that stems counts once, with its stem, in every way a
/// query can ask for it.
#[test]
fn a_word_over_a_stemmed_and_an_unstemmed_field_counts_once() {
    for index in [
        analyzed("standard", "english"),
        analyzed("lower", "stems"),
        analyzed("cased", "english"),
    ] {
        for query in ["running", "@a:running | @b:running", "@a|b:(running)"] {
            let (once, both) = once_and_over_both(&index, "running", query, "running");
            assert!((once - both).abs() < 1e-9, "{query}: {both}, not {once}");
        }
        let text = "running shoes";
        let (once, both) = once_and_over_both(&index, text, text, "(running shoes)");
        assert!((once - both).abs() < 1e-9, "{both}, not {once}");
    }
    // Other words of a query count as before: `runs` has the stem of `running`, and the word as
    // written is not the word with its stem in the one field that is searched.
    let plain = analyzed("standard", "standard");
    let mixed = analyzed("standard", "english");
    let word = |index, query| once_and_over_both(index, "running", query, "running");
    let (_, written) = word(&plain, "running");
    let (stemmed, two) = word(&mixed, "running | runs");
    assert!((two - (2.0 * stemmed - written)).abs() < 1e-9, "{two}");
    let (stemmed, two) = word(&mixed, "@b:(running | \"running\")");
    assert!((two - (stemmed + written)).abs() < 1e-9, "{two}");
    // Only the plain field has the word: it counts as when that field is searched alone.
    let docs = [
        vec![("a", "running"), ("b", "dog")],
        vec![("a", "dog"), ("b", "dog")],
    ];
    let engine = engine_of(3, &mixed, &docs);
    let (both, plain) = (
        scores_of(&engine, "running"),
        scores_of(&engine, "@a:running"),
    );
    assert_eq!(both.len(), 1, "{both:?}");
    assert_same_scores(&both, &plain, "running in the plain field only");
}

/// A field that stems and then drops stopwords looks for the stem of `their` alone: that is
/// still the word `their` of the other field.
#[test]
fn a_stopword_kept_by_its_stem_counts_once() {
    let drops = "stems_then_stopwords";
    for (plain, text) in [("lower", "their"), ("cased", "Their"), ("stems", "their")] {
        // The fields in the other order, too.
        for (index, stems, other) in [
            (analyzed(plain, drops), "b", "a"),
            (analyzed(drops, plain), "a", "b"),
        ] {
            let docs = [
                vec![("a", text), ("b", text)],
                vec![(other, text), (stems, "dog")],
                vec![("a", "dog"), ("b", "dog")],
            ];
            let engine = engine_of(3, &index, &docs);
            let both = scores_of(&engine, text);
            let alone = |field| scores_of(&engine, &format!("@{field}:{text}"));
            // Where both fields stem, the one that keeps the word too has all that is found.
            let first = if plain == "stems" { other } else { stems };
            assert_eq!(both.len(), 2, "{both:?}");
            let what = format!("{text} over {plain}, stems in {stems}");
            for (key, once) in [("d:0", alone(first)["d:0"]), ("d:1", alone(other)["d:1"])] {
                assert!((both[key] - once).abs() < 1e-9, "{what}: {both:?}, {once}");
            }
        }
    }
}

/// A stem looked for alone is one word with the word it is the stem of, not with the word that is
/// spelled like it.
#[test]
fn a_stem_alone_joins_the_word_it_comes_from() -> Result<()> {
    let db = database(false);
    let stemmed = TagOptions {
        stem: true,
        ..options()
    };
    let schema = Schema::new().tag("a", options()).tag("b", stemmed);
    let items = db.create_collection("items", schema)?;
    items.insert("d:0", &[("a", b"running run"), ("b", b"running")])?;
    items.insert("d:1", &[("a", b"dog"), ("b", b"dog")])?;
    let score = |filter| -> Result<f64> {
        let spec = ScoreSpec::new([("a", 1.0), ("b", 1.0)]);
        let rows = items.query(&Query::new().filter(filter).scored(spec))?.rows;
        assert_eq!(rows.len(), 1);
        Ok(rows[0].score.expect("a score"))
    };
    let stem = || Filter::eq("b", "+run");
    let alone = score(stem())?;
    let same = score(Filter::or([Filter::eq("a", "running"), stem()]))?;
    assert!((same - alone).abs() < 1e-9, "{same}, not {alone}");
    let run = score(Filter::eq("a", "run"))?;
    let two = score(Filter::or([Filter::eq("a", "run"), stem()]))?;
    assert!((two - (run + alone)).abs() < 1e-9, "{two}");
    Ok(())
}

/// `Fox` over a field that keeps the case and one that folds it is one word, and so is each word
/// that `Fo*` finds.
#[test]
fn a_word_over_a_cased_and_a_folding_field_counts_once() {
    for folds in ["standard", "english", "lower"] {
        for index in [analyzed("cased", folds), analyzed("cased_stems", folds)] {
            for query in ["Fox", "Fo*", "%Fox%", "@a:Fox | @b:Fox"] {
                let (once, both) = once_and_over_both(&index, "Fox", query, "Fox");
                assert!((once - both).abs() < 1e-9, "{query}: {both}, not {once}");
            }
        }
    }
    // One field stems and keeps the case, the other folds it: the one that stems counts.
    let index = analyzed("standard", "cased_stems");
    let (once, both) = once_and_over_both(&index, "Running", "Running", "Running");
    assert!((once - both).abs() < 1e-9, "Running: {both}, not {once}");
    // A field alone that has the word counts as when it is searched alone, whatever else is there.
    let docs = [
        vec![("a", "Fox fox"), ("b", "dog")],
        vec![("a", "dog"), ("b", "Fox")],
        vec![("a", "FOX Fox"), ("b", "fox Fox")],
        vec![("a", "fox"), ("b", "dog")],
        vec![("a", "Fox"), ("b", "")],
        vec![("a", "dog"), ("b", "dog")],
    ];
    let engine = engine_of(3, &analyzed("cased", "standard"), &docs);
    for query in ["Fox", "Fo*"] {
        let both = scores_of(&engine, query);
        let a = scores_of(&engine, &format!("@a:{query}"));
        let b = scores_of(&engine, &format!("@b:{query}"));
        assert_eq!(both.len(), 4, "{both:?}");
        for (key, score) in &both {
            let alone = b.get(key).unwrap_or_else(|| &a[key]);
            assert!((score - alone).abs() < 1e-9, "{query} {key}: {score}");
        }
    }
    // Two words where the case is kept are two words.
    let cased = analyzed("cased", "cased");
    let (one, two) = once_and_over_both(&cased, "Fox fox", "Fox | fox", "Fox");
    assert!((two - 2.0 * one).abs() < 1e-9, "{two}, not twice {one}");
}

/// Mixed fields score the same on any number of shards, and page by page with the statistics that
/// a page token carries.
#[test]
fn words_over_mixed_fields_score_the_same_by_shards_and_pages() {
    let texts = [
        "Running",
        "running shoes",
        "runs",
        "Shoes RUNNING",
        "dog",
        "",
    ];
    let docs = pairs_of(&texts);
    let names = ["english", "standard", "cased", "cased_stems", "stems"];
    for (a, b) in names.iter().flat_map(|a| names.map(|b| (*a, b))) {
        let index = analyzed(a, b);
        let (one, many) = (engine_of(1, &index, &docs), engine_of(7, &index, &docs));
        for query in [
            "Running",
            "Run*",
            "Running Shoes",
            "Running | dog",
            "-Running",
        ] {
            let what = format!("{query} over {a} and {b}");
            let scores = scores_of(&one, query);
            assert_same_scores(&scores, &scores_of(&many, query), &what);
            let options = SearchOptions::new().with_scores().dialect(2).limit(0, 4);
            let options = options.with_page_token();
            let mut page = many.search("i", query, &options).expect(query);
            let mut paged = BTreeMap::new();
            loop {
                for d in page.documents {
                    let again = paged.insert(d.key, d.score.expect("a score"));
                    assert_eq!(again, None, "{what}: a document twice");
                }
                let Some(token) = page.page_token else { break };
                let next = options.clone().after(&token);
                page = many.search("i", query, &next).expect(query);
            }
            assert_same_scores(&scores, &paged, &what);
        }
    }
}

/// Three partitions, scored with their statistics added up, give the scores of one collection
/// that holds every document.
#[test]
fn words_over_mixed_fields_score_the_same_on_several_partitions() -> Result<()> {
    let kept = TagOptions::analyzed(AnalyzerDef {
        tokenizer: Tokenizer::Standard,
        filters: vec![],
    })?;
    let stemmed = TagOptions {
        stem: true,
        ..options()
    };
    let docs = pairs_of(&["Running", "running shoes", "runs", "Shoes RUNNING", "dog"]);
    let schema = || {
        let schema = Schema::new().tag("a", kept.clone());
        schema.tag("b", stemmed.clone())
    };
    let databases = [(); 4].map(|()| database(false));
    let mut held = Vec::new();
    for db in &databases {
        held.push(db.create_collection("items", schema())?);
    }
    let (whole, parts) = held.split_first().expect("four collections");
    for (i, doc) in docs.iter().enumerate() {
        let fields: Vec<(&str, &[u8])> = doc.iter().map(|(f, v)| (*f, v.as_bytes())).collect();
        for to in [whole, &parts[i % 3]] {
            to.insert(&format!("d:{i}"), &fields)?;
        }
    }
    let word = Filter::or([
        Filter::eq("a", "Running"),
        Filter::or([Filter::eq("b", "running"), Filter::eq("b", "+run")]),
    ]);
    let prefix = Filter::or([
        Filter::Pattern("a".into(), Pattern::Prefix(b"Run".to_vec())),
        Filter::Pattern("b".into(), Pattern::Prefix(b"run".to_vec())),
    ]);
    for filter in [word, prefix] {
        let spec = || ScoreSpec::new([("a", 1.0), ("b", 1.0)]);
        let base = Query::new().filter(filter).keys_only().limit(100);
        let query = base.clone().scored(spec());
        let mut stats = ScoreStats::new();
        for part in parts {
            stats.merge(&part.score_stats_for(&query)?);
        }
        let shared = base.scored(spec().stats(Arc::new(stats)));
        let mut scores = BTreeMap::new();
        for part in parts {
            for row in part.query(&shared)?.rows {
                scores.insert(row.key.to_string(), row.score.expect("a score"));
            }
        }
        let rows = whole.query(&query)?.rows.into_iter();
        let one: BTreeMap<String, f64> = rows
            .map(|row| (row.key.to_string(), row.score.expect("a score")))
            .collect();
        assert!(!one.is_empty());
        assert_same_scores(&one, &scores, "three partitions");
    }
    Ok(())
}

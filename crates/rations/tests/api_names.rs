//! Public method names of the library are Rations names, not command words. Each rename task adds
//! its old names to a scan here; a `pub fn` that comes back under an old name fails the test.
//! Nor does a public function take command words, outside the hidden module `wire`.

use std::fs;
use std::path::{Path, PathBuf};

use rations::analyzer::{AnalyzerDef, AnalyzerRef, Tokenizer, MAX_ANALYZE_LEN};
use rations::db::Config;
use rations::engine::{
    AggregateOptions, FieldFilter, IndexDefinition, IndexField, Rations, Reduce, SearchOptions,
    StorageOption, TextQuery,
};
use rations::query::Order;
use rations::search::PageToken;
use rations::suggest::GetOptions;

/// Names of the public functions declared in `path` (a `pub fn name` at any indentation).
fn public_functions(path: &str) -> Vec<String> {
    let file = Path::new(env!("CARGO_MANIFEST_DIR")).join(path);
    let source =
        fs::read_to_string(&file).unwrap_or_else(|e| panic!("read {}: {e}", file.display()));
    source
        .lines()
        .filter_map(|line| {
            let rest = line.trim_start().strip_prefix("pub fn ")?;
            let end = rest.find(|c: char| !(c.is_alphanumeric() || c == '_'))?;
            Some(rest[..end].to_owned())
        })
        .collect()
}

/// Fails if any `pub fn` of `files` is named in `old_names`.
fn assert_none_named(files: &[&str], old_names: &[&str]) {
    for file in files {
        let found: Vec<String> = public_functions(file)
            .into_iter()
            .filter(|name| old_names.contains(&name.as_str()))
            .collect();
        assert!(found.is_empty(), "{file} still has old names: {found:?}");
    }
}

/// The only file whose public functions may read command words.
const WIRE: &str = "src/wire.rs";

/// A public function: its file, its name and its signature on one line.
struct Signature {
    file: String,
    name: String,
    text: String,
}

/// Every `.rs` file under `dir`.
fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap_or_else(|e| panic!("read {}: {e}", dir.display())) {
        let path = entry.unwrap().path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

/// The public functions declared in `source` (comments and restricted ones, such as
/// `pub(crate) fn`, are not among them).
fn signatures_in(file: &str, source: &str) -> Vec<Signature> {
    let code: Vec<&str> = source
        .lines()
        .map(str::trim)
        .filter(|line| !line.starts_with("//"))
        .collect();
    let mut out = Vec::new();
    for (i, line) in code.iter().enumerate() {
        let Some((qualifiers, rest)) = line
            .strip_prefix("pub ")
            .and_then(|rest| rest.split_once("fn "))
        else {
            continue;
        };
        if !qualifiers
            .split_whitespace()
            .all(|q| matches!(q, "const" | "async"))
        {
            continue;
        }
        let end = rest
            .find(|c: char| !(c.is_alphanumeric() || c == '_'))
            .unwrap_or(rest.len());
        let whole = code[i..].join(" ");
        let text = whole.split(['{', ';']).next().unwrap_or_default();
        out.push(Signature {
            file: file.to_owned(),
            name: rest[..end].to_owned(),
            text: text.split_whitespace().collect::<Vec<_>>().join(" "),
        });
    }
    out
}

/// The public functions of the whole crate.
fn all_signatures() -> Vec<Signature> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut files = Vec::new();
    rust_files(&root.join("src"), &mut files);
    files
        .iter()
        .flat_map(|path| {
            let file = path.strip_prefix(root).unwrap().to_str().unwrap();
            signatures_in(file, &fs::read_to_string(path).unwrap())
        })
        .collect()
}

/// Whether the function has a command's name, or takes a list of strings that is not one of the
/// lists of data a typed call takes.
fn is_a_word_function(function: &Signature) -> bool {
    const LISTS: [&str; 5] = [
        "&[&str]",
        "&[String]",
        "&[Vec<u8>]",
        "&[&[u8]]",
        "Vec<Vec<u8>>",
    ];
    // Lists that are data: names of fields, keys, the tokens of a text, and a list to fill.
    const DATA: [&str; 6] = ["fields", "names", "keys", "tokens", "infields", "out"];
    // The arguments of one reducer (`Reduce::new("SUM", &["@price"])`), a typed option.
    const REDUCER: &str = "pub fn new(function: &str, args: &[&str]) -> Reduce";

    let name = function.name.as_str();
    if name.starts_with("ft_") || name.ends_with("_words") || name == "command" {
        return true;
    }
    if function.file == "src/engine.rs" && function.text == REDUCER {
        return false;
    }
    let parameters = function.text.split(" -> ").next().unwrap_or_default();
    LISTS.iter().any(|list| {
        parameters.match_indices(list).any(|(at, _)| {
            // The name before the last `: ` that comes before the type.
            let before = &parameters[..at];
            let name = before
                .rsplit_once(": ")
                .and_then(|(name, _)| name.rsplit([' ', '(']).next())
                .unwrap_or_default();
            !DATA.contains(&name)
        })
    })
}

#[test]
fn no_public_method_has_a_redis_name_or_takes_words() {
    let functions = all_signatures();
    let found: Vec<String> = functions
        .iter()
        .filter(|f| f.file != WIRE && is_a_word_function(f))
        .map(|f| format!("{}: {}", f.file, f.text))
        .collect();
    assert!(found.is_empty(), "{found:#?}");

    // The scan sees what it must refuse, on one line or several, and nothing else.
    let refused = "
        pub fn ft_create(&self, name: &str) {}
        pub fn search(&self, args: &[&str]) {}
        pub fn parse(def: &IndexDef, args: &[Vec<u8>]) {}
        pub fn parse_scored(
            def: &IndexDef,
            args: &[Vec<u8>],
        ) {}
        pub fn command(&self, index: &str) -> Vec<Vec<u8>> {}";
    let refused = signatures_in("x.rs", refused);
    assert_eq!(refused.len(), 5);
    assert!(refused.iter().all(is_a_word_function));
    let accepted = "
        pub fn delete_many(&self, keys: &[&str]) -> Vec<bool> {}
        pub fn tag_values(&self, index: &str) -> Result<Vec<Vec<u8>>> {}
        pub(crate) fn parse(args: &[Vec<u8>]) {}";
    let accepted = signatures_in("x.rs", accepted);
    assert_eq!(accepted.len(), 2);
    assert!(!accepted.iter().any(is_a_word_function));
}

#[test]
fn the_word_parsers_are_only_in_the_hidden_wire_module() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let lib = fs::read_to_string(root.join("src/lib.rs")).unwrap();
    let lines: Vec<&str> = lib.lines().map(str::trim).collect();
    let at = lines.iter().position(|l| *l == "pub mod wire;").unwrap();
    assert_eq!(lines[at - 1], "#[doc(hidden)]");

    let functions = all_signatures();
    let mut wire: Vec<&str> = functions
        .iter()
        .filter(|f| f.file == WIRE)
        .map(|f| f.name.as_str())
        .collect();
    wire.sort_unstable();
    assert_eq!(
        wire,
        [
            "analyzer_named",
            "analyzer_words",
            "choose_for_aggregation",
            "choose_for_search",
            "decode_parts",
            "documents_search",
            "encode_analyzer",
            "encode_parts",
            "limit",
            "no_index_over",
            "outcome_of",
            "parse_aggregate",
            "parse_alter",
            "parse_create",
            "parse_get_options",
            "parse_search",
            "parse_search_internal",
            "parse_search_internal_scored",
            "parse_search_scored",
            "returned_words",
            "stage",
            "start_cursor",
        ]
    );

    // The definitions behind it are private to the crate.
    for (file, parsers) in [
        ("src/index.rs", &["parse_create", "parse_alter"][..]),
        (
            "src/search.rs",
            &[
                "parse",
                "parse_internal",
                "parse_internal_scored",
                "parse_scored",
                "parse_params",
                "check_scorer",
                "check_timeout",
                "execute",
            ],
        ),
        ("src/aggregate/mod.rs", &["parse", "execute"]),
        ("src/aggregate/documents.rs", &["fetch"]),
        ("src/suggest.rs", &["parse_get_options"]),
        ("src/highlight.rs", &["parse_clause"]),
    ] {
        let source = fs::read_to_string(root.join(file)).unwrap();
        for parser in parsers {
            assert!(
                source.contains(&format!("pub(crate) fn {parser}(")),
                "{file} has no {parser}: update this list"
            );
            assert!(
                !functions
                    .iter()
                    .any(|f| f.file == file && f.name == *parser),
                "{file}: {parser} is public"
            );
        }
    }
}

#[test]
fn no_hash_or_key_method_has_a_redis_name() {
    assert_none_named(
        &["src/engine.rs", "src/hash/mod.rs"],
        &[
            "hset",
            "hget",
            "hmget",
            "hgetall",
            "hdel",
            "hsetnx",
            "hexists",
            "hlen",
            "hkeys",
            "hvals",
            "hstrlen",
            "hincrby",
            "hincrbyfloat",
            "hrandfield",
            "hscan",
            "del",
            "keys",
        ],
    );
}

#[test]
fn no_index_alias_or_suggestion_method_has_a_redis_name() {
    assert_none_named(
        &["src/engine.rs"],
        &[
            "ft_dropindex",
            "ft_list",
            "ft_info",
            "ft_alias_add",
            "ft_alias_update",
            "ft_alias_del",
            "ft_tagvals",
            "ft_sugadd",
            "ft_sugget",
            "ft_sugdel",
            "ft_suglen",
        ],
    );
}

#[test]
fn the_scan_sees_the_new_names() {
    let names = public_functions("src/engine.rs");
    for expected in [
        "hash_set",
        "hash_get_many",
        "delete",
        "list_keys",
        "drop_index",
        "list_indexes",
        "index_info",
        "add_alias",
        "tag_values",
        "suggest_add",
        "suggest_len",
    ] {
        assert!(names.iter().any(|n| n == expected), "{expected} missing");
    }
}

// ------------------------------------------------------------------ error texts

/// The words written in capitals an error text may hold: names of reducers and scorers (a typed
/// option takes them so) and abbreviations. Any other word in capitals is read as a command or
/// option word.
const CAPITALS: [&str; 9] = [
    "COUNT",
    "FIRST_VALUE",
    "QUANTILE",
    "RANDOM_SAMPLE",
    "SUM",
    "TFIDF",
    "TFIDF.DOCNORM",
    "UTF",
    // The name of a check, in the error for an argument of another type in an expression.
    "VALIDATE_ARG__STRING",
];

/// The command or option words of `text`: any word in capitals that is not in [`CAPITALS`], the
/// name of a hash or suggestion command in any case, or a sentence about a command.
fn command_words(text: &str) -> Vec<String> {
    const COMMANDS: [&str; 14] = [
        "hset",
        "hget",
        "hmget",
        "hgetall",
        "hdel",
        "hsetnx",
        "hincrby",
        "hincrbyfloat",
        "hrandfield",
        "hscan",
        "expireat",
        "sugadd",
        "sugget",
        "command",
    ];
    text.split(|c: char| !(c.is_alphanumeric() || matches!(c, '_' | '.')))
        .map(|word| word.trim_matches('.'))
        .filter(|word| {
            let capitals = word.len() > 1
                && word.starts_with(|c: char| c.is_ascii_uppercase())
                && !word.contains(|c: char| c.is_lowercase());
            (capitals && !CAPITALS.contains(word))
                || COMMANDS.contains(&word.to_lowercase().as_str())
        })
        .map(str::to_owned)
        .collect()
}

/// The error text of each call with an invalid input, by what the call does.
#[derive(Default)]
struct Refused(Vec<(String, String)>);

impl Refused {
    fn add<T>(&mut self, what: &str, result: rations::Result<T>) {
        match result {
            Ok(_) => panic!("{what} is not refused"),
            Err(error) => self.0.push((what.to_owned(), error.to_string())),
        }
    }

    /// Fails with every text that has a command or option word.
    fn check(&self) {
        let bad: Vec<String> = self
            .0
            .iter()
            .filter(|(_, text)| !command_words(text).is_empty())
            .map(|(what, text)| format!("{what}: {text} {:?}", command_words(text)))
            .collect();
        assert!(bad.is_empty(), "{bad:#?}");
    }
}

/// An engine with the index `ix` over `d:`, an alias of it, and one with a storage option.
fn engine_with_indexes() -> Rations {
    let engine = Rations::new(Config::default());
    engine
        .create_index(
            &IndexDefinition::new("ix")
                .prefix("d:")
                .field(IndexField::text("title"))
                .field(IndexField::tag("cat"))
                .field(IndexField::numeric("price").sortable())
                .field(IndexField::tag("hidden").no_index()),
        )
        .unwrap();
    engine
        .create_index(
            &IndexDefinition::new("bare")
                .prefix("b:")
                .storage_option(StorageOption::NoOffsets)
                .field(IndexField::text("title")),
        )
        .unwrap();
    engine.add_alias("shown", "ix").unwrap();
    for i in 0..3 {
        engine
            .hash_set(
                &format!("d:{i}"),
                &[("title", &b"red shoe"[..]), ("cat", b"a"), ("price", b"1")],
            )
            .unwrap();
    }
    engine
}

/// Index definitions, aliases and tag values.
fn refused_definitions(engine: &Rations, refused: &mut Refused) {
    let new = |field: IndexField| IndexDefinition::new("new").field(field);
    let analyzer = |tokenizer: Tokenizer| AnalyzerDef {
        tokenizer,
        filters: Vec::new(),
    };
    let with_analyzer = |name: &str, tokenizer: Tokenizer| {
        new(IndexField::text("a")).analyzer(name, analyzer(tokenizer))
    };
    for (what, definition) in [
        (
            "a taken name",
            IndexDefinition::new("ix").field(IndexField::tag("a")),
        ),
        (
            "a name an alias has",
            IndexDefinition::new("shown").field(IndexField::tag("a")),
        ),
        (
            "a reserved name",
            IndexDefinition::new("__x").field(IndexField::tag("a")),
        ),
        ("no field", IndexDefinition::new("new")),
        (
            "one field twice",
            new(IndexField::tag("a")).field(IndexField::text("a")),
        ),
        (
            "a default score above 1",
            new(IndexField::tag("a")).default_score(2.0),
        ),
        ("a language", new(IndexField::tag("a")).language("klingon")),
        ("a filter", new(IndexField::tag("a")).filter("@a >")),
        (
            "a filter with a function",
            new(IndexField::tag("a")).filter("nope(@a)"),
        ),
        (
            "a separator of two bytes",
            new(IndexField::tag("a").separator('é')),
        ),
        ("a weight of 0", new(IndexField::text("a").weight(0.0))),
        (
            "no_index with index_missing",
            new(IndexField::tag("a").no_index().index_missing()),
        ),
        ("weight on a tag", new(IndexField::tag("a").weight(2.0))),
        (
            "weight on a number",
            new(IndexField::numeric("a").weight(2.0)),
        ),
        ("no_stem on a tag", new(IndexField::tag("a").no_stem())),
        (
            "no_stem on a number",
            new(IndexField::numeric("a").no_stem()),
        ),
        (
            "separator on a text",
            new(IndexField::text("a").separator('|')),
        ),
        (
            "separator on a number",
            new(IndexField::numeric("a").separator('|')),
        ),
        (
            "case_sensitive on a text",
            new(IndexField::text("a").case_sensitive()),
        ),
        (
            "case_sensitive on a number",
            new(IndexField::numeric("a").case_sensitive()),
        ),
        (
            "index_empty on a number",
            new(IndexField::numeric("a").index_empty()),
        ),
        (
            "with_suffix_trie on a number",
            new(IndexField::numeric("a").with_suffix_trie()),
        ),
        (
            "an analyzer on a tag",
            new(IndexField::tag("a").analyzer("english")),
        ),
        (
            "an analyzer on a number",
            new(IndexField::numeric("a").analyzer("english")),
        ),
        (
            "an unknown analyzer",
            new(IndexField::text("a").analyzer("klingon")),
        ),
        (
            "no_stem and an analyzer",
            new(IndexField::text("a").no_stem().analyzer("english")),
        ),
        (
            "languages on a tag",
            new(IndexField::tag("a").languages(&[("en", "english")])),
        ),
        (
            "languages on a number",
            new(IndexField::numeric("a").languages(&[("en", "english")])),
        ),
        (
            "a language with another form",
            new(IndexField::text("a").languages(&[("english", "english")])),
        ),
        (
            "a language twice",
            new(IndexField::text("a").languages(&[("en", "english"), ("en", "standard")])),
        ),
        (
            "languages and an analyzer",
            new(IndexField::text("a")
                .languages(&[("en", "english")])
                .analyzer("english")),
        ),
        (
            "languages and no_stem",
            new(IndexField::text("a")
                .languages(&[("en", "english")])
                .no_stem()),
        ),
        (
            "a language with an unknown analyzer",
            new(IndexField::text("a").languages(&[("en", "klingon")])),
        ),
        (
            "an analyzer with the name of a built-in one",
            with_analyzer("english", Tokenizer::Keyword),
        ),
        (
            "an analyzer defined twice",
            with_analyzer("k", Tokenizer::Keyword).analyzer("k", analyzer(Tokenizer::Keyword)),
        ),
        (
            "an analyzer without a name",
            with_analyzer("", Tokenizer::Keyword),
        ),
        (
            "an analyzer with ngrams of no length",
            with_analyzer("k", Tokenizer::Ngram { min: 0, max: 3 }),
        ),
        (
            "an analyzer with a broken pattern",
            with_analyzer(
                "k",
                Tokenizer::RegexSplit {
                    pattern: "(".to_owned(),
                },
            ),
        ),
        (
            "a hash that does not fit",
            new(IndexField::numeric("title")).prefix("d:"),
        ),
    ] {
        refused.add(what, engine.create_index(&definition));
    }
    let tag = [IndexField::tag("more")];
    for (what, index, fields) in [
        ("alter no index", "none", &tag[..]),
        ("alter by an alias", "shown", &tag[..]),
        ("alter with no field", "ix", &[]),
        (
            "alter with a known field",
            "ix",
            &[IndexField::tag("cat")][..],
        ),
        (
            "alter with a hash that does not fit",
            "ix",
            &[IndexField::numeric("title").alias("t")][..],
        ),
        (
            "alter with separator on a number",
            "ix",
            &[IndexField::numeric("a").separator('|')][..],
        ),
    ] {
        refused.add(what, engine.alter_index(index, fields));
    }
    refused.add("drop no index", engine.drop_index("none", false));
    refused.add("drop by an alias", engine.drop_index("shown", false));
    refused.add("describe no index", engine.index_info("none"));
    refused.add("an alias that is taken", engine.add_alias("shown", "ix"));
    refused.add("an alias of no index", engine.add_alias("other", "none"));
    refused.add(
        "an alias named like an index",
        engine.add_alias("bare", "ix"),
    );
    refused.add(
        "update an alias to no index",
        engine.update_alias("shown", "none"),
    );
    refused.add("delete no alias", engine.delete_alias("none"));
    refused.add("tags of no index", engine.tag_values("none", "cat"));
    refused.add("tags of no field", engine.tag_values("ix", "none"));
    refused.add("tags of a number", engine.tag_values("ix", "price"));
}

/// Search options and query strings.
fn refused_searches(engine: &Rations, refused: &mut Refused) {
    let new = SearchOptions::new;
    refused.add("search no index", engine.search("none", "*", &new()));
    for (what, options) in [
        ("limit past the last count", new().limit(0, 1_000_001)),
        ("limit past 2^63", new().limit(usize::MAX, 1)),
        (
            "sort_by an unknown field",
            new().sort_by("none", Order::Asc),
        ),
        ("an unknown scorer", new().scorer("nope")),
        ("another scorer", new().scorer("TFIDF")),
        ("a filter bound", new().filter("price", "x", "1")),
        ("a filter range", new().filter("price", "2", "1")),
        ("no params", new().params(&[])),
        (
            "params twice",
            new().params(&[("a", "1")]).params(&[("b", "1")]),
        ),
        ("one param twice", new().params(&[("a", "1"), ("a", "2")])),
        ("dialect 0", new().dialect(0)),
        ("dialect 9", new().dialect(9)),
        ("a language", new().language("klingon")),
        ("a timeout past 2^63", new().timeout_ms(u64::MAX)),
    ] {
        refused.add(what, engine.search("ix", "*", &options));
    }
    for query in [
        "",
        "@",
        "(",
        "@cat:{",
        "@cat:{a",
        "@none:{a}",
        "@price:{a}",
        "@price:{a*}",
        "@cat:[1 2]",
        "@title:[1 2]",
        "@price:[2 1]",
        "@price:[a b]",
        "@price:[$x 2]",
        "@price:a",
        "@price:(a b)",
        "@price:[1 2 3 km]",
        "@cat:[1 2 3 km]",
        "@price:[1 2 3 parsec]",
        "@price:[vector_range 1 $x]",
        "@cat:{\"\"}",
        "@title:\"\"",
        "ismissing(@cat)",
        "ismissing(@none)",
        "h*",
        "%the%",
        "~red",
        "(@cat:{a})=>{$weight: 2}",
        "red=>[KNN 2 @v $b]",
        "$x",
    ] {
        for dialect in [1, 2] {
            // A few of them are a query in one of the two dialects.
            if let Err(error) = engine.search("ix", query, &new().dialect(dialect)) {
                refused
                    .0
                    .push((format!("{query} dialect {dialect}"), error.to_string()));
            }
        }
    }
    let tag = |field: &str, values: &[&str]| {
        new().filters(vec![FieldFilter::Tag {
            field: field.to_owned(),
            values: values.iter().map(|v| (*v).to_owned()).collect(),
        }])
    };
    let range = |field: &str, min: &str, max: &str| {
        new().filters(vec![FieldFilter::Range {
            field: field.to_owned(),
            min: min.to_owned(),
            max: max.to_owned(),
        }])
    };
    let text = |fields: &[&str], analyzer: Option<AnalyzerRef>| {
        new().text(TextQuery {
            words: "red shoe".to_owned(),
            fields: fields.iter().map(|f| (*f).to_owned()).collect(),
            analyzer,
            language: None,
        })
    };
    for (what, options) in [
        ("a tag filter on no field", tag("none", &["a"])),
        ("a tag filter on a number", tag("price", &["1"])),
        ("a tag filter without values", tag("cat", &[])),
        ("a tag filter on an empty value", tag("cat", &[""])),
        ("a range filter on no field", range("none", "1", "2")),
        ("a range filter on a tag", range("cat", "1", "2")),
        ("a range filter bound", range("price", "x", "2")),
        ("a range filter range", range("price", "2", "1")),
        ("a text in no field", text(&["none"], None)),
        ("a text in a tag", text(&["cat"], None)),
        (
            "a text with no analyzer",
            text(&["title"], Some(AnalyzerRef::Builtin("none".to_owned()))),
        ),
        ("a text with slop", text(&["title"], None).slop(1)),
        (
            "should words in a tag",
            new().should(TextQuery {
                words: "red".to_owned(),
                fields: vec!["cat".to_owned()],
                ..TextQuery::default()
            }),
        ),
        (
            "too many should words",
            new().should(TextQuery {
                words: "a".repeat(4097),
                ..TextQuery::default()
            }),
        ),
    ] {
        refused.add(what, engine.search("ix", "", &options));
    }
    let page = new().limit(0, 1).with_page_token();
    let token = engine.search("ix", "*", &page).unwrap().page_token.unwrap();
    let after = || new().after(&token);
    refused.add(
        "a token of another index",
        engine.search("bare", "*", &after()),
    );
    refused.add(
        "a token of another search",
        engine.search("ix", "red", &after()),
    );
    refused.add(
        "a token with an offset",
        engine.search("ix", "*", &after().limit(1, 1)),
    );
    let bytes = token.as_bytes();
    refused.add("a cut token", PageToken::from_bytes(&bytes[1..]));
    refused.add(
        "a token of another version",
        PageToken::from_bytes(&[&bytes[..3], b"\xff", &bytes[4..]].concat()),
    );
    refused.add(
        "slop with a field",
        engine.search("ix", "@title:red shoe", &new().slop(1)),
    );
    refused.add(
        "slop without offsets",
        engine.search("bare", "red shoe", &new().slop(1)),
    );
    refused.add(
        "in_order without offsets",
        engine.search("bare", "red shoe", &new().in_order()),
    );
    refused.add(
        "a phrase without offsets",
        engine.search("bare", "\"red shoe\"", &new()),
    );
}

/// Aggregation steps, reducers and expressions.
fn refused_aggregations(engine: &Rations, refused: &mut Refused) {
    let new = AggregateOptions::new;
    let by = |function: &str, args: &[&str]| {
        AggregateOptions::new().group_by(&["cat"], &[Reduce::new(function, args)])
    };
    let price = [("price", Order::Asc)];
    refused.add("aggregate no index", engine.aggregate("none", "*", &new()));
    refused.add(
        "aggregate a wrong query",
        engine.aggregate("ix", "(", &new()),
    );
    for (what, options) in [
        ("group_by an unknown field", new().group_by(&["none"], &[])),
        (
            "group_by a field that is not indexed",
            new().group_by(&["hidden"], &[]),
        ),
        (
            "group_by one field twice",
            new().group_by(&["cat", "cat"], &[]),
        ),
        ("load after group_by", by("COUNT", &[]).load(&["price"])),
        ("load_all after group_by", by("COUNT", &[]).load_all()),
        ("verbatim after group_by", by("COUNT", &[]).verbatim()),
        (
            "in_fields after group_by",
            by("COUNT", &[]).in_fields(&["title"]),
        ),
        ("add_scores after apply", new().apply("1", "x").add_scores()),
        (
            "sort_by twice",
            new().sort_by(&price, None).sort_by(&price, None),
        ),
        (
            "sort_by an unknown field",
            new().sort_by(&[("none", Order::Asc)], None),
        ),
        (
            "sort_by with a max past 2^63",
            new().sort_by(&price, Some(usize::MAX)),
        ),
        ("limit past 2^63", new().limit(usize::MAX, 1)),
        ("no params", new().params(&[])),
        (
            "params twice",
            new().params(&[("a", "1")]).params(&[("b", "1")]),
        ),
        ("dialect 0", new().dialect(0)),
        ("a timeout past 2^63", new().timeout_ms(u64::MAX)),
        ("an unknown reducer", by("nope", &[])),
        ("a reducer without a field", by("SUM", &[])),
        ("a count with a field", by("COUNT", &["@price"])),
        ("a reducer of an unknown field", by("SUM", &["@none"])),
        ("a quantile without a number", by("QUANTILE", &["@price"])),
        ("a quantile above 1", by("QUANTILE", &["@price", "2"])),
        ("a sample without a size", by("RANDOM_SAMPLE", &["@price"])),
        (
            "a sample that is too large",
            by("RANDOM_SAMPLE", &["@price", "5000"]),
        ),
        ("a sample below 0", by("RANDOM_SAMPLE", &["@price", "-1"])),
        (
            "a first value by nothing",
            by("FIRST_VALUE", &["@price", "by"]),
        ),
        (
            "a first value by more",
            by("FIRST_VALUE", &["@price", "by", "@cat", "up"]),
        ),
        ("an expression", new().apply("1 +", "x")),
        ("an unknown function", new().apply("nope(1)", "x")),
        ("a function without arguments", new().apply("floor()", "x")),
        ("an unknown field", new().apply("@none + 1", "x")),
        ("a filter", new().filter("@price >")),
        (
            "a text as a number",
            new()
                .load(&["title"])
                .apply("@title + 1", "x")
                .sort_by(&[("x", Order::Asc)], None),
        ),
        (
            "a value no row has",
            new()
                .load_all()
                .apply("@nope + 1", "x")
                .sort_by(&[("x", Order::Asc)], None),
        ),
        ("a number as a text", new().apply("strlen(1)", "x")),
    ] {
        refused.add(what, engine.aggregate("ix", "*", &options));
    }
    refused.add(
        "a cursor on no index",
        engine.aggregate_cursor("none", "*", &new(), None, None),
    );
    refused.add(
        "a cursor of a wrong query",
        engine.aggregate_cursor("ix", "(", &new(), None, None),
    );
    let options = new().load(&["price"]);
    let id = engine
        .aggregate_cursor("ix", "*", &options, Some(1), None)
        .unwrap()
        .id;
    refused.add("read no cursor", engine.cursor_read("ix", 4, None));
    refused.add("delete no cursor", engine.cursor_delete("ix", 4));
    refused.add(
        "read by another index",
        engine.cursor_read("bare", id, None),
    );
    refused.add("delete by another index", engine.cursor_delete("bare", id));
    for _ in 1..128 {
        engine
            .aggregate_cursor("ix", "*", &options, Some(1), None)
            .unwrap();
    }
    refused.add(
        "too many cursors",
        engine.aggregate_cursor("ix", "*", &options, Some(1), None),
    );
}

/// Hashes and suggestions.
fn refused_hashes(engine: &Rations, refused: &mut Refused) {
    engine
        .hash_set(
            "h",
            &[
                ("word", &b"x"[..]),
                ("big", i64::MAX.to_string().as_bytes()),
                ("float", b"1e308"),
            ],
        )
        .unwrap();
    refused.add(
        "a number that is none",
        engine.hash_set("d:9", &[("price", b"x")]),
    );
    refused.add(
        "absent, a number that is none",
        engine.hash_set_if_absent("d:9", "price", b"x"),
    );
    refused.add("increment a word", engine.hash_increment("h", "word", 1));
    refused.add("increment past 2^63", engine.hash_increment("h", "big", 1));
    refused.add(
        "increment a word by a float",
        engine.hash_increment_float("h", "word", 1.0),
    );
    refused.add(
        "increment by no number",
        engine.hash_increment_float("h", "float", f64::NAN),
    );
    refused.add(
        "increment past the floats",
        engine.hash_increment_float("h", "float", f64::MAX),
    );
    refused.add(
        "random fields past the range",
        engine.hash_random_fields("h", Some(i64::MIN)),
    );
    refused.add(
        "too many random fields",
        engine.hash_random_fields("h", Some(-2_000_000)),
    );

    refused.add(
        "a score that is no number",
        engine.suggest_add("s", "red", f64::NAN, false, None),
    );
    refused.add(
        "a short prefix",
        engine.suggest_get("s", "r", &GetOptions::default()),
    );
    refused.add(
        "a long prefix",
        engine.suggest_get("s", &"r".repeat(300), &GetOptions::default()),
    );
}

/// Texts to analyze.
fn refused_analyses(engine: &Rations, refused: &mut Refused) {
    let builtin = |name: &str| AnalyzerRef::Builtin(name.to_owned());
    let of_index = |index: &str, name: &str| AnalyzerRef::Index {
        index: index.to_owned(),
        name: name.to_owned(),
    };
    let wide = AnalyzerDef {
        tokenizer: Tokenizer::Ngram { min: 1, max: 16 },
        filters: vec![],
    };
    for (what, analyzer) in [
        ("an unknown built-in analyzer", builtin("klingon")),
        ("an analyzer the index lacks", of_index("ix", "klingon")),
        ("an analyzer of no index", of_index("nowhere", "english")),
        ("a wide analyzer in place", AnalyzerRef::Inline(wide)),
    ] {
        refused.add(what, engine.analyze(analyzer, b"red"));
    }
    refused.add(
        "a long text to analyze",
        engine.analyze(builtin("english"), &vec![b'a'; MAX_ANALYZE_LEN + 1]),
    );
}

#[test]
fn library_errors_name_no_command_words() {
    // The check sees what it must refuse.
    for text in [
        "ERR invalid score",
        "wrong number of arguments for 'hset' command",
        "FT.AGGREGATE over more than 1 documents",
        "'INDEXMISSING' at offset 1",
    ] {
        assert!(!command_words(text).is_empty(), "{text}");
    }
    assert!(command_words("Missing arguments for FIRST_VALUE, not valid UTF-8").is_empty());

    let engine = engine_with_indexes();
    let mut refused = Refused::default();
    refused_definitions(&engine, &mut refused);
    refused_searches(&engine, &mut refused);
    refused_aggregations(&engine, &mut refused);
    refused_hashes(&engine, &mut refused);
    refused_analyses(&engine, &mut refused);
    refused.check();
}

// ------------------------------------------------------------------ documents

/// Words in capitals a document may hold besides [`CAPITALS`]: the other reducer names, logic,
/// the name of the scorer and abbreviations.
const DOCUMENT_CAPITALS: [&str; 14] = [
    "AVG",
    "MIN",
    "MAX",
    "STDDEV",
    "TOLIST",
    "COUNT_DISTINCT",
    "COUNT_DISTINCTISH",
    "AND",
    "OR",
    "NOT",
    "BM25",
    "BM25STD",
    "API",
    "TTL",
];

/// Command and option words written together in small letters. The typed names have other
/// spellings (`sort_by`, `SortBy`), so none of these is one.
const SMALL_WORDS: [&str; 56] = [
    "ft",
    "hset",
    "hmset",
    "hget",
    "hmget",
    "hgetall",
    "hdel",
    "hsetnx",
    "hexists",
    "hlen",
    "hkeys",
    "hvals",
    "hstrlen",
    "hincrby",
    "hincrbyfloat",
    "hrandfield",
    "hscan",
    "del",
    "expireat",
    "pexpire",
    "pttl",
    "sugadd",
    "sugget",
    "sugdel",
    "suglen",
    "dropindex",
    "tagvals",
    "aliasadd",
    "aliasupdate",
    "aliasdel",
    "dd",
    "gc",
    "withcursor",
    "maxidle",
    "sortby",
    "groupby",
    "nocontent",
    "withscores",
    "withpayloads",
    "withsortkeys",
    "explainscore",
    "inkeys",
    "infields",
    "inorder",
    "noindex",
    "nostem",
    "indexempty",
    "indexmissing",
    "casesensitive",
    "withsuffixtrie",
    "maxtextfields",
    "nooffsets",
    "nohl",
    "nofields",
    "nofreqs",
    "addscores",
];

/// The command or option words of a line of a document. The parts of a name are read one by one,
/// so a test called `hset_...` is found too.
fn document_words(line: &str) -> Vec<String> {
    let mut found: Vec<String> = command_words(line)
        .into_iter()
        .filter(|word| !DOCUMENT_CAPITALS.contains(&word.as_str()))
        .collect();
    found.extend(
        line.split(|c: char| !c.is_alphanumeric())
            .filter(|part| SMALL_WORDS.contains(part))
            .map(str::to_owned),
    );
    // `keys` is an English word, so only the command in backticks is found.
    if line.contains("`keys`") {
        found.push("keys".to_owned());
    }
    found
}

#[test]
fn features_and_guide_have_no_command_words() {
    // The scan sees what it must refuse, and nothing in the typed names.
    for line in [
        "| `FT.CREATE` | Partial | Options in section 2. |",
        "features_index::ft_create_makes_an_index_and_ft_list_names_it",
        "features_hashes::hset_hget_hgetall_hmget_and_hdel_read_and_write_fields",
        "`WITHCURSOR [COUNT n]`",
        "`SORTBY f` and `GROUPBY 1 @f REDUCE`",
        "`del`, `exists`",
        "`keys` takes a glob",
        "features_search::nocontent_returns_keys_only",
        "`FT.SUGADD` or `sugadd`",
        "a `NUMERIC` field",
    ] {
        assert!(!document_words(line).is_empty(), "{line}");
    }
    for line in [
        "`hash_set`, `sort_by`, `group_by`, `no_content`, `suggest_add`, `list_keys`",
        "`SortBy`, `GroupBy`, `NoContent`, `InKeys`, `HashSet`, `NoHL`, `TTL`",
        "Reducers `COUNT`, `SUM`, `TOLIST`: AND (space), BM25STD scores",
    ] {
        assert_eq!(document_words(line), Vec::<String>::new(), "{line}");
    }

    let docs = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs");
    let mut found = Vec::new();
    for name in ["FEATURES.md", "GUIDE.md"] {
        let text = fs::read_to_string(docs.join(name)).unwrap();
        let mut credits = 0;
        for (number, line) in text.lines().enumerate() {
            // The line that credits the origin of the query syntax is exempt.
            if line.contains("RediSearch") {
                credits += 1;
                continue;
            }
            let words = document_words(line);
            if !words.is_empty() {
                found.push(format!("{name}:{}: {words:?}", number + 1));
            }
        }
        if credits != 1 {
            found.push(format!(
                "{name}: {credits} lines credit RediSearch, 1 expected"
            ));
        }
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

/// Command and option words whose small form is an English word, a typed name or part of one, so
/// only the word in capitals is found. `STOPWORDS` is not here, because it is a constant of the
/// library, and neither are `GET` and `DELETE`, which are HTTP methods. `MAX` and `COUNT` name a
/// reducer too: see [`REDUCER_WORDS`].
const CAPITAL_WORDS: [&str; 76] = [
    "ADD",
    "APPLY",
    "AS",
    "ASC",
    "BY",
    "DBSIZE",
    "DESC",
    "DIALECT",
    "EXISTS",
    "EXPANDER",
    "EXPIRE",
    "FIELDS",
    "FILTER",
    "FLUSHALL",
    "FRAGS",
    "FUZZY",
    "GEO",
    "GEOFILTER",
    "HASH",
    "HIGHLIGHT",
    "INCR",
    "INCRBY",
    "INCRBYFLOAT",
    "INFO",
    "KEYS",
    "LANGUAGE",
    "LANGUAGE_FIELD",
    "LEN",
    "LIMIT",
    "LOAD",
    "MATCH",
    "MAXSEARCHRESULTS",
    "MINPREFIX",
    "NOSTOPWORDS",
    "NOVALUES",
    "NUMERIC",
    "NX",
    "ON",
    "OPTIMIZE",
    "PARAMS",
    "PAYLOAD",
    "PAYLOAD_FIELD",
    "PERSIST",
    "PEXPIREAT",
    "PREFIX",
    "READ",
    "READONLY",
    "REDUCE",
    "RESP",
    "RESP2",
    "RESP3",
    "RETURN",
    "SCAN",
    "SCHEMA",
    "SCORE",
    "SCORER",
    "SCORE_FIELD",
    "SEPARATOR",
    "SKIPINITIALSCAN",
    "SLOP",
    "SORTABLE",
    "SUMMARIZE",
    "TAG",
    "TAGS",
    "TEMPORARY",
    "TEXT",
    "TIMEOUT",
    "TRYAGAIN",
    "UNF",
    "VERBATIM",
    "WEIGHT",
    "WITHCOUNT",
    "WITHOUTCOUNT",
    "WITHVALUES",
    "WRONGTYPE",
    "XX",
];

/// The command and option words of a line of any document or comment. Other words in capitals
/// (`S3`, `LEADER`, `RATIONS_LISTEN`) are fine there, so this looks for the known words only.
fn known_words(line: &str) -> Vec<String> {
    // A constant of the code (`op::EXISTS`) and the shape of a date are no command words.
    let text: Vec<&str> = line
        .split("::")
        .enumerate()
        .map(|(i, part)| match i {
            0 => part,
            _ => part.trim_start_matches(|c: char| c.is_ascii_uppercase() || c == '_'),
        })
        .collect();
    let text = text.join(" ").replace("YYYY-MM-DD", "");
    let mut found = Vec::new();
    if text.contains("FT.") {
        found.push("FT.".to_owned());
    }
    for word in text.split(|c: char| !(c.is_alphanumeric() || c == '_')) {
        let small = word.to_lowercase();
        let in_capitals = word == word.to_uppercase() && word != "FT";
        if in_capitals && (CAPITAL_WORDS.contains(&word) || SMALL_WORDS.contains(&small.as_str())) {
            found.push(word.to_owned());
        }
        // Two letters (`dd`) are a command word in capitals only, but `ft_` starts an old name.
        let old_name = |part: &&str| part.len() > 2 && SMALL_WORDS.contains(part);
        if word.starts_with("ft_") || word.split('_').any(|part| old_name(&part)) {
            found.push(word.to_owned());
        }
    }
    found
}

/// Option words that are also names of reducers. They are found unless the line speaks of reducers.
const REDUCER_WORDS: [&str; 2] = ["COUNT", "MAX"];

/// The [`REDUCER_WORDS`] of a line that names no other reducer and has no word for one. The
/// largest number of a type (`u32::MAX`) is not one.
fn option_words(line: &str) -> Vec<String> {
    let of_reducers = ["SUM", "AVG", "MIN", "TOLIST", "QUANTILE", "educe"];
    if of_reducers.iter().any(|sign| line.contains(sign)) {
        return Vec::new();
    }
    line.replace("::MAX", "")
        .split(|c: char| !(c.is_alphanumeric() || c == '_'))
        .filter(|word| REDUCER_WORDS.contains(word))
        .map(str::to_owned)
        .collect()
}

/// The repository's root.
fn repository() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// Files whose doc comments describe the private word wire between pods, which keeps its words
/// (`docs/DECISIONS.md`, "API names"). None of them is in the public documentation: the module
/// `wire` is `#[doc(hidden)]`, and `commands` is `pub(crate)`.
const WIRE_SOURCES: [&str; 2] = [
    "crates/rations/src/wire.rs",
    "crates/rations-server/src/commands/",
];

/// Every file under `dir` with the extension, at any depth.
fn files_with(dir: &Path, extension: &str, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap_or_else(|e| panic!("read {}: {e}", dir.display())) {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files_with(&path, extension, out);
        } else if path.extension().is_some_and(|e| e == extension) {
            out.push(path);
        }
    }
}

/// The lines of `path` that name a command word, as `file:line: words`. `is_text` picks the lines
/// that are read. A line that credits RediSearch may not name one either.
fn lines_with_words(path: &Path, is_text: impl Fn(&str) -> bool) -> Vec<String> {
    let root = repository();
    let name = path.strip_prefix(&root).unwrap_or(path).display();
    let source = fs::read_to_string(path).unwrap_or_else(|e| panic!("read {name}: {e}"));
    let mut found = Vec::new();
    for (number, line) in source.lines().enumerate() {
        if !is_text(line) {
            continue;
        }
        let mut words = known_words(line);
        words.extend(option_words(line));
        if !words.is_empty() {
            found.push(format!("{name}:{}: {words:?}", number + 1));
        }
    }
    found
}

/// Whether a line of Rust is a doc comment.
fn is_doc_comment(line: &str) -> bool {
    let line = line.trim_start();
    line.starts_with("///") || line.starts_with("//!")
}

#[test]
fn no_document_names_a_redis_command() {
    // The scan sees what it must refuse, and nothing in the typed names or in other capitals.
    for line in [
        "// Creates an index over the hashes under its prefixes (`FT.CREATE`).",
        "/// `LIMIT offset count`.",
        "`hset`, `hget`, `del`",
        "counting writes such as `HINCRBY`",
        "a `TEXT` field, `TAG` or NUMERIC",
        "// `PTTL`: what is left of a key's time to live.",
        "features_index::ft_create_makes_an_index",
        "| `TRYAGAIN \u{2026}` | `UNAVAILABLE` |",
        "cursors (`WITHCURSOR`), freed after `MAXIDLE`",
        "drops the hashes too (`DD`)",
    ] {
        assert!(!known_words(line).is_empty(), "{line}");
    }
    for line in [
        "`hash_set`, `sort_by`, `add_scores`, `NoOffsets`, `NoHL`, `delete`, `list_keys`",
        "`ALL` writes, `S3`, `RATIONS_LISTEN`, `GET /api/x`, `MAX`, `COUNT`, the LSN, a TTL",
        "assert_eq!(run(&engine, op::EXISTS, &request)?, [1]);",
        "`**Decided (owner, YYYY-MM-DD):**`",
        "timefmt(seconds, format = \"%FT%TZ\")",
    ] {
        assert_eq!(known_words(line), Vec::<String>::new(), "{line}");
    }
    for (line, words) in [
        ("/// `MAX`: at most this many strings.", 1),
        ("a batch holds `COUNT` rows", 1),
        ("the reducers `COUNT` and `MAX`", 0),
        ("`SUM`, `COUNT`", 0),
        ("saturating at `u64::MAX`", 0),
    ] {
        assert_eq!(option_words(line).len(), words, "{line}");
    }

    let root = repository();
    let proto = root.join("crates/rations-proto/proto/rations/v1/rations.proto");
    let mut documents: Vec<PathBuf> = ["README.md", "go/README.md", "go/client/README.md"]
        .iter()
        .map(|name| root.join(name))
        .collect();
    documents.push(proto.clone());
    for entry in fs::read_dir(root.join("docs")).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|e| e == "md") {
            documents.push(path);
        }
    }
    assert!(documents.len() >= 12, "found only {documents:?}");
    let mut found: Vec<String> = documents
        .iter()
        .flat_map(|path| lines_with_words(path, |_| true))
        .collect();
    let proto = fs::read_to_string(proto).unwrap();
    if proto.contains("Redis") {
        found.push("the proto file names Redis".to_owned());
    }

    let mut sources = Vec::new();
    for entry in fs::read_dir(root.join("crates")).unwrap() {
        files_with(&entry.unwrap().path().join("src"), "rs", &mut sources);
    }
    let is_wire = |path: &Path| {
        let name = path.strip_prefix(&root).unwrap().to_string_lossy();
        WIRE_SOURCES.iter().any(|wire| name.starts_with(wire))
    };
    let (wire, public): (Vec<_>, Vec<_>) = sources.into_iter().partition(|path| is_wire(path));
    assert!(public.len() > 50, "found only {} sources", public.len());
    for path in &public {
        found.extend(lines_with_words(path, is_doc_comment));
    }
    // The exemption is there for files that need it.
    for exempt in WIRE_SOURCES {
        let used = wire.iter().any(|path| {
            path.strip_prefix(&root).unwrap().starts_with(exempt)
                && !lines_with_words(path, is_doc_comment).is_empty()
        });
        assert!(used, "{exempt} needs no exemption");
    }

    let mut go = Vec::new();
    files_with(&root.join("go"), "go", &mut go);
    go.retain(|path| !path.to_string_lossy().ends_with("_test.go"));
    assert!(go.len() > 10, "found only {} Go files", go.len());
    for path in &go {
        found.extend(lines_with_words(path, |line| line.contains("//")));
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[test]
fn the_docs_credit_redisearch_once() {
    let credits = |text: &str| -> Vec<String> {
        // A sentence ends at a full stop before a space, or at an empty line.
        text.split("\n\n")
            .map(|paragraph| paragraph.split_whitespace().collect::<Vec<_>>().join(" "))
            .flat_map(|p| p.split(". ").map(str::to_owned).collect::<Vec<_>>())
            .filter(|s| s.contains("RediSearch") || s.contains("Redis Search"))
            .collect()
    };
    let two = "The syntax is that of\nRedis Search. It is fast.\n\nThanks to RediSearch.";
    assert_eq!(credits(two).len(), 2);

    let found: Vec<String> = ["README.md", "docs/SPEC.md"]
        .iter()
        .flat_map(|name| credits(&fs::read_to_string(repository().join(name)).unwrap()))
        .collect();
    assert_eq!(found.len(), 1, "{found:#?}");
    assert!(found[0].contains("query syntax"), "{found:#?}");
}

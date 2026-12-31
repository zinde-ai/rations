//! The engine: one type that owns a database, its indexes and its hashes, with the usage of
//! Redis's search and hash commands.
//!
//! Queries are Redis-style strings; their options are a typed [`SearchOptions`]. Hashes live
//! under the indexes, so a hash is searchable as soon as `hash_set` returns.
//!
//! ```
//! use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
//! use rations::db::Config;
//! use rations::query::Order;
//!
//! let engine = Rations::new(Config::default());
//! engine.create_index(
//!     &IndexDefinition::new("shop")
//!         .prefix("item:")
//!         .field(IndexField::text("title"))
//!         .field(IndexField::tag("cat"))
//!         .field(IndexField::numeric("price").sortable()),
//! )?;
//! engine.hash_set("item:1", &[("title", &b"red shoes"[..]), ("cat", b"shoes"), ("price", b"30")])?;
//! engine.hash_set("item:2", &[("title", &b"blue shoes"[..]), ("cat", b"shoes"), ("price", b"20")])?;
//! engine.hash_set("item:3", &[("title", &b"red hat"[..]), ("cat", b"hats"), ("price", b"10")])?;
//!
//! let options = SearchOptions::new().sort_by("price", Order::Asc).limit(0, 10);
//! let found = engine.search("shop", "@cat:{shoes}", &options)?;
//! assert_eq!(found.total, 2);
//! assert_eq!(found.documents[0].key, "item:2");
//!
//! let found = engine.search("shop", "red", &SearchOptions::new().no_content())?;
//! assert_eq!(found.total, 2);
//!
//! // Aggregations take a typed pipeline.
//! use rations::engine::{AggregateOptions, Reduce};
//! use rations::expr::Val;
//! let options = AggregateOptions::new()
//!     .group_by(&["cat"], &[Reduce::count().alias("n"), Reduce::new("SUM", &["@price"]).alias("total")])
//!     .sort_by(&[("total", Order::Desc)], None);
//! let rows = engine.aggregate("shop", "*", &options)?;
//! assert_eq!(rows.total, 2);
//! assert_eq!(rows.rows[0][0], ("cat".to_owned(), Val::Text(b"shoes".to_vec())));
//! # Ok::<(), rations::Error>(())
//! ```

use std::sync::Arc;
use std::time::Duration;

use parking_lot::RwLock;

use crate::aggregate::cursors::{Batch, Cursors, Made, DEFAULT_COUNT, MAX_IDLE_MS};
use crate::aggregate::{self, Row, Totals};
use crate::analyzer::{
    Analyzer, AnalyzerDef, AnalyzerRef, CompiledAnalyzer, Term, MAX_ANALYZE_LEN,
};
use crate::choose;
use crate::collection::{Collection, RecordInput};
use crate::db::{Config, Database};
use crate::deadline::Deadline;
use crate::hash::{Fields, Hashes};
use crate::index::{encode_analyzer, parse_alter, parse_create, IndexDef, Kind};
use crate::query::Order;
use crate::query::Query;
use crate::querystring::TextRole;
use crate::registry;
use crate::schema::Schema;
use crate::search::{self, returned_words, PageToken, SearchResult};
use crate::suggest::{self, Addition, Candidate, GetOptions, Hit};
use crate::wire::{SHOULD_WORD, TEXT_WORD};
use crate::{Error, Result};

mod definition;

pub use crate::hash::HashSetManyReport;
pub use definition::{IndexDefinition, IndexField, StorageOption};

/// The collection that holds the hashes no index holds.
const PLAIN: &str = "__rations_hashes";

/// The options of a search: the page, the order, the fields to return and so on.
/// Build one with [`SearchOptions::new`] and the methods below.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SearchOptions {
    words: Vec<String>,
    text: Option<TextQuery>,
    should: Option<TextQuery>,
    summarize: Option<Summarize>,
    highlight: Option<Highlight>,
    language: String,
    timeout_ms: Option<u64>,
    with_page_token: bool,
    after: Option<PageToken>,
}

/// A condition on one field of a document, for [`SearchOptions::filters`].
///
/// The values are data, not query syntax: nothing in them is escaped, and `a b|c}` is one value.
///
/// ```
/// use rations::engine::{FieldFilter, SearchOptions};
///
/// let options = SearchOptions::new().filters(vec![
///     FieldFilter::Tag {
///         field: "color".to_owned(),
///         values: vec!["red".to_owned(), "dark blue".to_owned()],
///     },
///     FieldFilter::Range {
///         field: "price".to_owned(),
///         min: "10".to_owned(),
///         max: "+inf".to_owned(),
///     },
/// ]);
/// # let _ = options;
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FieldFilter {
    /// The field has one of the values, as `@field:{a | b}` in a query string: a tag of a tag
    /// field, or one word of a text field as it is written. At least one value is needed.
    Tag {
        /// The tag or text field.
        field: String,
        /// The values, any one of which is enough.
        values: Vec<String>,
    },
    /// The number of the field is from `min` to `max`, as `@field:[min max]` in a query string. A
    /// bound is written as [`SearchOptions::filter`] takes it: a number, `(5` for one that is left
    /// out, or `-inf` and `+inf`.
    Range {
        /// The numeric field.
        field: String,
        /// The smallest number.
        min: String,
        /// The largest number.
        max: String,
    },
}

/// A text looked for in chosen fields, for [`SearchOptions::text`] and [`SearchOptions::should`].
///
/// Every word of a `text` must be found, each in any of the fields, as with `@a|b:(w1 w2)` in a query
/// string. The words are data, not query syntax. They are split at white space, and each field then
/// reads a word as it reads a stored value: `red-hat` is two words for an `english` field and one
/// for a `keyword` field. A word that one of the fields drops as a stopword is left out.
///
/// ```
/// use rations::analyzer::AnalyzerRef;
/// use rations::db::Config;
/// use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions, TextQuery};
///
/// let engine = Rations::new(Config::default());
/// engine.create_index(
///     &IndexDefinition::new("shop")
///         .field(IndexField::text("title"))
///         .field(IndexField::text("category"))
///         .field(IndexField::text("description")),
/// )?;
/// engine.hash_set("1", &[("category", &b"shoes"[..]), ("description", b"red, for running")])?;
/// engine.hash_set("2", &[("title", &b"red shoes"[..])])?;
///
/// let text = TextQuery {
///     words: "red shoe".to_owned(),
///     fields: vec!["category".to_owned(), "description".to_owned()],
///     ..TextQuery::default()
/// };
/// let found = engine.search("shop", "", &SearchOptions::new().text(text.clone()))?;
/// assert_eq!((found.total, found.documents[0].key.as_str()), (1, "1"));
///
/// // Read by `standard`, `shoe` is not also looked for as a stem.
/// let text = TextQuery { analyzer: Some(AnalyzerRef::Builtin("standard".to_owned())), ..text };
/// assert_eq!(engine.search("shop", "", &SearchOptions::new().text(text))?.total, 0);
/// # Ok::<(), rations::Error>(())
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TextQuery {
    /// The words to look for, at most [`MAX_TEXT_LEN`](crate::analyzer::MAX_TEXT_LEN) bytes (4 KiB).
    pub words: String,
    /// The text fields to look in; none: every text field of the index.
    pub fields: Vec<String>,
    /// The analyzer that reads the words, in place of the analyzer of each field.
    pub analyzer: Option<AnalyzerRef>,
    /// The language to look in, by its code (`en`): of each of the `fields`, or of the whole index if
    /// none is named, only the version in this language is searched
    /// ([`IndexField::languages`]). A document without that version is not found. A field that does
    /// not have the language makes the search fail with the languages it has. `None`: all the
    /// versions are searched.
    ///
    /// [`SearchOptions::language`] is something else: the language of the stems of the query.
    pub language: Option<String>,
}

/// What a summary of the fields of a result asks for. A field left out takes its default.
///
/// ```
/// use rations::engine::{SearchOptions, Summarize};
///
/// let options = SearchOptions::new().summarize_with(Summarize {
///     fields: vec!["title".to_owned()],
///     frags: Some(2),
///     len: Some(10),
///     separator: Some(" | ".to_owned()),
/// });
/// # let _ = options;
/// ```
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Summarize {
    /// The fields to summarize; none: every text field the result shows.
    pub fields: Vec<String>,
    /// How many fragments a field is cut into.
    pub frags: Option<u32>,
    /// How many words a fragment has at most.
    pub len: Option<u32>,
    /// The text between two fragments.
    pub separator: Option<String>,
}

/// What highlighting the words of the query in the fields of a result asks for.
///
/// ```
/// use rations::engine::{Highlight, SearchOptions};
///
/// let options = SearchOptions::new().highlight_with(Highlight {
///     fields: vec!["title".to_owned()],
///     open: "<em>".to_owned(),
///     close: "</em>".to_owned(),
/// });
/// # let _ = options;
/// ```
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Highlight {
    /// The fields to highlight; none: every text field the result shows.
    pub fields: Vec<String>,
    /// The tag written before a word; empty with an empty `close`: `<b>`.
    pub open: String,
    /// The tag written after a word; empty with an empty `open`: `</b>`.
    pub close: String,
}

impl SearchOptions {
    /// No options: Redis's defaults (the first ten documents with all their fields).
    pub fn new() -> SearchOptions {
        SearchOptions::default()
    }

    fn with(mut self, words: impl IntoIterator<Item = String>) -> SearchOptions {
        self.words.extend(words);
        self
    }

    /// The page: skips the first `offset` matches and returns at most `count`.
    #[must_use]
    pub fn limit(self, offset: usize, count: usize) -> SearchOptions {
        self.with(["LIMIT".to_owned(), offset.to_string(), count.to_string()])
    }

    /// Sorts the documents by one field.
    #[must_use]
    pub fn sort_by(self, field: &str, order: Order) -> SearchOptions {
        let order = if order == Order::Desc { "DESC" } else { "ASC" };
        self.with(["SORTBY".to_owned(), field.to_owned(), order.to_owned()])
    }

    /// Returns only these fields of each document.
    #[must_use]
    pub fn return_fields(self, fields: &[&str]) -> SearchOptions {
        let fields: Vec<_> = fields.iter().map(|field| (*field, None)).collect();
        self.with(returned_words(&fields))
    }

    /// Returns only this field, under another name.
    #[must_use]
    pub fn return_as(self, field: &str, name: &str) -> SearchOptions {
        self.with(returned_words(&[(field, Some(name))]))
    }

    /// Returns the keys only.
    #[must_use]
    pub fn no_content(self) -> SearchOptions {
        self.with(["NOCONTENT".to_owned()])
    }

    /// Returns the score of each document.
    #[must_use]
    pub fn with_scores(self) -> SearchOptions {
        self.with(["WITHSCORES".to_owned()])
    }

    /// Returns the score of each document and how it came about.
    #[must_use]
    pub fn explain_score(self) -> SearchOptions {
        self.with(["WITHSCORES".to_owned(), "EXPLAINSCORE".to_owned()])
    }

    /// Returns the value each document was sorted by.
    #[must_use]
    pub fn with_sort_keys(self) -> SearchOptions {
        self.with(["WITHSORTKEYS".to_owned()])
    }

    /// The scorer, by name: `BM25STD` is the only one.
    #[must_use]
    pub fn scorer(self, name: &str) -> SearchOptions {
        self.with(["SCORER".to_owned(), name.to_owned()])
    }

    /// Words are looked for in these text fields only.
    #[must_use]
    pub fn in_fields(self, fields: &[&str]) -> SearchOptions {
        self.with(["INFIELDS".to_owned(), fields.len().to_string()])
            .with(fields.iter().map(|f| (*f).to_owned()))
    }

    /// Only the documents with these keys.
    #[must_use]
    pub fn in_keys(self, keys: &[&str]) -> SearchOptions {
        self.with(["INKEYS".to_owned(), keys.len().to_string()])
            .with(keys.iter().map(|k| (*k).to_owned()))
    }

    /// Only the documents whose numeric `field` is from `min` to `max`. A bound is a number, `(5`
    /// for one that is left out, or `-inf` and `+inf`.
    #[must_use]
    pub fn filter(self, field: &str, min: &str, max: &str) -> SearchOptions {
        self.with([
            "FILTER".to_owned(),
            field.to_owned(),
            min.to_owned(),
            max.to_owned(),
        ])
    }

    /// Only the documents that pass every one of `filters`, and the query string and the
    /// [`text`](SearchOptions::text) if they are given (an empty query string is not). A later call
    /// adds its filters. A field that the index does not have, or whose type does not fit the
    /// filter, makes the search fail.
    ///
    /// ```
    /// use rations::db::Config;
    /// use rations::engine::{FieldFilter, IndexDefinition, IndexField, Rations, SearchOptions};
    ///
    /// let engine = Rations::new(Config::default());
    /// engine.create_index(&IndexDefinition::new("shop").field(IndexField::tag("brand")))?;
    /// engine.hash_set("1", &[("brand", &b"a|b"[..])])?;
    /// engine.hash_set("2", &[("brand", &b"a"[..])])?;
    /// let brand = FieldFilter::Tag { field: "brand".to_owned(), values: vec!["a|b".to_owned()] };
    /// let found = engine.search("shop", "", &SearchOptions::new().filters(vec![brand]))?;
    /// assert_eq!((found.total, found.documents[0].key.as_str()), (1, "1"));
    /// # Ok::<(), rations::Error>(())
    /// ```
    #[must_use]
    pub fn filters(self, filters: Vec<FieldFilter>) -> SearchOptions {
        self.with(filters.into_iter().flat_map(|filter| match filter {
            FieldFilter::Tag { field, values } => {
                let mut words = vec!["TAGFILTER".to_owned(), field, values.len().to_string()];
                words.extend(values);
                words
            }
            FieldFilter::Range { field, min, max } => {
                vec!["RANGEFILTER".to_owned(), field, min, max]
            }
        }))
    }

    /// Only the documents that have the words of `text` in its fields, and that pass the
    /// [`filters`](SearchOptions::filters) and the query string if they are given (an empty query
    /// string is not). A later call replaces an earlier one. A field that is not a text field of the
    /// index makes the search fail, and so does an analyzer that is not known, or a language that a
    /// field does not have.
    #[must_use]
    pub fn text(mut self, text: TextQuery) -> SearchOptions {
        self.text = Some(text);
        self
    }

    /// Words that only raise the score: each document that has one of them in its fields scores
    /// higher, and one with several higher still. They never decide which documents are found, so
    /// next to a query string, [`filters`](SearchOptions::filters) or a [`text`](SearchOptions::text)
    /// `total` stays as it is, and alone they find every document.
    ///
    /// A word does what `~word` does in a query string, but it is data, not query syntax. The fields,
    /// the analyzer, the language, the limit and the errors are those of a `text`, and they may be
    /// others than the ones of the text next to it. With a `language`, a document without that
    /// version is still found. A later call replaces an earlier one.
    ///
    /// ```
    /// use rations::db::Config;
    /// use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions, TextQuery};
    ///
    /// let engine = Rations::new(Config::default());
    /// engine.create_index(&IndexDefinition::new("shop").field(IndexField::text("title")))?;
    /// engine.hash_set("1", &[("title", &b"blue shoes"[..])])?;
    /// engine.hash_set("2", &[("title", &b"red shoes"[..])])?;
    /// engine.hash_set("3", &[("title", &b"red hat"[..])])?;
    ///
    /// let words = |words: &str| TextQuery { words: words.to_owned(), ..TextQuery::default() };
    /// let options = SearchOptions::new().text(words("shoes")).should(words("red leather"));
    /// let found = engine.search("shop", "", &options)?;
    /// assert_eq!((found.total, found.documents[0].key.as_str()), (2, "2"));
    /// # Ok::<(), rations::Error>(())
    /// ```
    #[must_use]
    pub fn should(mut self, should: TextQuery) -> SearchOptions {
        self.should = Some(should);
        self
    }

    /// The values of the `$name` parameters of the query. Call it once with every parameter: a
    /// second call makes the search fail.
    #[must_use]
    pub fn params(self, params: &[(&str, &str)]) -> SearchOptions {
        self.with(["PARAMS".to_owned(), (params.len() * 2).to_string()])
            .with(
                params
                    .iter()
                    .flat_map(|(n, v)| [(*n).to_owned(), (*v).to_owned()]),
            )
    }

    /// The dialect of the query, 1 to 4.
    #[must_use]
    pub fn dialect(self, dialect: u8) -> SearchOptions {
        self.with(["DIALECT".to_owned(), dialect.to_string()])
    }

    /// Looks for the words as written, without stemming.
    #[must_use]
    pub fn verbatim(self) -> SearchOptions {
        self.with(["VERBATIM".to_owned()])
    }

    /// How far apart the words of a plain query may be.
    #[must_use]
    pub fn slop(self, slop: u32) -> SearchOptions {
        self.with(["SLOP".to_owned(), slop.to_string()])
    }

    /// The words of a plain query must come in the order of the query.
    #[must_use]
    pub fn in_order(self) -> SearchOptions {
        self.with(["INORDER".to_owned()])
    }

    /// Cuts the text fields down to the fragments around the query's words, with the defaults.
    #[must_use]
    pub fn summarize(self) -> SearchOptions {
        self.summarize_with(Summarize::default())
    }

    /// Summaries of the fields of a result: which fields, how many fragments, how long and what
    /// goes between them. A later call replaces an earlier one.
    #[must_use]
    pub fn summarize_with(mut self, summarize: Summarize) -> SearchOptions {
        self.summarize = Some(summarize);
        self
    }

    /// Wraps the query's words in `<b>` and `</b>`.
    #[must_use]
    pub fn highlight(self) -> SearchOptions {
        self.highlight_with(Highlight::default())
    }

    /// The words of the query highlighted in the fields of a result: which fields and which
    /// tags. A later call replaces an earlier one.
    #[must_use]
    pub fn highlight_with(mut self, highlight: Highlight) -> SearchOptions {
        self.highlight = Some(highlight);
        self
    }

    /// The language of the query's stems: `english` is the only one. It does not choose the
    /// language of the text that is searched: [`TextQuery::language`] does.
    #[must_use]
    pub fn language(mut self, language: &str) -> SearchOptions {
        self.language = language.to_owned();
        self
    }

    /// A time limit in milliseconds, including time spent waiting for shards. Zero is unlimited.
    /// If it expires, the library returns [Error::QueryTimeout] with no partial result.
    /// The current gRPC server validates this option only.
    #[must_use]
    pub fn timeout_ms(mut self, ms: u64) -> SearchOptions {
        self.timeout_ms = Some(ms);
        self
    }

    /// Asks for a [token](PageToken) with the page, to continue after its last document with
    /// [`after`](SearchOptions::after). A page that is not full has none: it is the last. If the
    /// last page is full it has one, and the page after it is empty.
    ///
    /// A search without a sort on an index without a text field then lists its documents by key;
    /// otherwise its order is unspecified.
    #[must_use]
    pub fn with_page_token(mut self) -> SearchOptions {
        self.with_page_token = true;
        self
    }

    /// Continues after the page that `token` came with, and asks for the token of this one. A
    /// later call replaces an earlier one.
    ///
    /// Give the query and the options of the first page again. The page size, what is returned of
    /// each document and the time limit may change. The search fails with
    /// [`Error::InvalidArgument`] if the token is of another index or search, if the definition of
    /// the index has changed since (as [`alter_index`](Rations::alter_index) changes it), or if
    /// [`limit`](SearchOptions::limit) has an offset above 0. `total` still counts every match.
    ///
    /// However deep the page, it costs no more rows than its size. What is written between the
    /// pages does not make a document that did not change come twice or go missing, but a document
    /// whose own sort value or words changed can move. Pages ordered by score are all scored with
    /// the word statistics of the first; with [`sort_by`](SearchOptions::sort_by) the scores shown
    /// are current. See [`PageToken`] for an example.
    #[must_use]
    pub fn after(mut self, token: &PageToken) -> SearchOptions {
        self.after = Some(token.clone());
        self
    }

    /// The words of the search for `query` on `index` with these options; `analyzers` are the
    /// definitions of those its texts name.
    fn command(&self, index: &str, query: &str, analyzers: &TextAnalyzers) -> Vec<Vec<u8>> {
        let mut words: Vec<String> = ["FT.SEARCH", index, query]
            .into_iter()
            .map(str::to_owned)
            .chain(self.words.iter().cloned())
            .collect();
        if !self.language.is_empty() {
            words.extend(["LANGUAGE".to_owned(), self.language.clone()]);
        }
        if let Some(ms) = self.timeout_ms {
            words.extend(["TIMEOUT".to_owned(), ms.to_string()]);
        }
        // The two clauses come last: each reads on until a word that is none of its own.
        if let Some(summarize) = &self.summarize {
            words.push("SUMMARIZE".to_owned());
            counted(&mut words, "FIELDS", &summarize.fields);
            if let Some(frags) = summarize.frags {
                words.extend(["FRAGS".to_owned(), frags.to_string()]);
            }
            if let Some(len) = summarize.len {
                words.extend(["LEN".to_owned(), len.to_string()]);
            }
            if let Some(separator) = &summarize.separator {
                words.extend(["SEPARATOR".to_owned(), separator.clone()]);
            }
        }
        if let Some(highlight) = &self.highlight {
            words.push("HIGHLIGHT".to_owned());
            counted(&mut words, "FIELDS", &highlight.fields);
            if !highlight.open.is_empty() || !highlight.close.is_empty() {
                words.extend([
                    "TAGS".to_owned(),
                    highlight.open.clone(),
                    highlight.close.clone(),
                ]);
            }
        }
        let mut words: Vec<Vec<u8>> = words.into_iter().map(String::into_bytes).collect();
        if let Some(text) = &self.text {
            text_words(&mut words, TEXT_WORD, text, analyzers.text.as_ref());
        }
        if let Some(should) = &self.should {
            let analyzer = analyzers.should.as_ref();
            text_words(&mut words, SHOULD_WORD, should, analyzer);
        }
        if self.with_page_token {
            words.push(b"PAGETOKEN".to_vec());
        }
        if let Some(token) = &self.after {
            words.extend([b"AFTERTOKEN".to_vec(), token.as_bytes().to_vec()]);
        }
        words
    }
}

/// The definitions of the analyzers that the texts of a search name.
#[derive(Default)]
struct TextAnalyzers {
    text: Option<AnalyzerDef>,
    should: Option<AnalyzerDef>,
}

/// Adds the `option` with the words of `text`, read by `analyzer` if it names one.
fn text_words(
    words: &mut Vec<Vec<u8>>,
    option: &str,
    text: &TextQuery,
    analyzer: Option<&AnalyzerDef>,
) {
    let mut add = |word: &str| words.push(word.as_bytes().to_vec());
    add(option);
    add(&text.words);
    add(&text.fields.len().to_string());
    text.fields.iter().for_each(|field| add(field));
    // How many words the options after it have: a name and a value each.
    let options = usize::from(analyzer.is_some()) + usize::from(text.language.is_some());
    add(&(options * 2).to_string());
    if let Some(language) = &text.language {
        add("LANGUAGE");
        add(language);
    }
    if let Some(analyzer) = analyzer {
        add("ANALYZER");
        words.push(encode_analyzer(analyzer));
    }
}

/// `word n item…`, or nothing when there are no items.
fn counted(words: &mut Vec<String>, word: &str, items: &[String]) {
    if !items.is_empty() {
        words.push(word.to_owned());
        words.push(items.len().to_string());
        words.extend(items.iter().cloned());
    }
}

/// A reducer of a `group_by`: a function, its arguments and the name of its result.
#[derive(Clone, Debug, PartialEq)]
pub struct Reduce {
    function: String,
    args: Vec<String>,
    alias: Option<String>,
}

impl Reduce {
    /// A reducer: `Reduce::new("SUM", &["@price"])`.
    pub fn new(function: &str, args: &[&str]) -> Reduce {
        Reduce {
            function: function.to_owned(),
            args: args.iter().map(|a| (*a).to_owned()).collect(),
            alias: None,
        }
    }

    /// The reducer `COUNT`: how many rows the group has.
    pub fn count() -> Reduce {
        Reduce::new("COUNT", &[])
    }

    /// The name the result is shown under.
    #[must_use]
    pub fn alias(mut self, alias: &str) -> Reduce {
        self.alias = Some(alias.to_owned());
        self
    }
}

/// `@name` for a field written with or without its `@`.
fn property(name: &str) -> String {
    if name.starts_with('@') {
        name.to_owned()
    } else {
        format!("@{name}")
    }
}

/// The pipeline of an aggregation: steps in the order they are added. Build one with
/// [`AggregateOptions::new`] and the methods below.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct AggregateOptions {
    words: Vec<String>,
    timeout_ms: Option<u64>,
}

impl AggregateOptions {
    /// No steps.
    pub fn new() -> AggregateOptions {
        AggregateOptions::default()
    }

    fn with(mut self, words: impl IntoIterator<Item = String>) -> AggregateOptions {
        self.words.extend(words);
        self
    }

    /// Loads these fields of the documents into the rows.
    #[must_use]
    pub fn load(self, fields: &[&str]) -> AggregateOptions {
        self.with(["LOAD".to_owned(), fields.len().to_string()])
            .with(fields.iter().map(|f| property(f)))
    }

    /// Loads a document field under another name.
    #[must_use]
    pub fn load_as(self, field: &str, name: &str) -> AggregateOptions {
        self.with(["LOAD".to_owned(), "3".to_owned(), property(field)])
            .with(["AS".to_owned(), name.to_owned()])
    }

    /// Loads every field of the document.
    #[must_use]
    pub fn load_all(self) -> AggregateOptions {
        self.with(["LOAD".to_owned(), "*".to_owned()])
    }

    /// Makes one row for each distinct value of the fields, with the results of the reducers.
    #[must_use]
    pub fn group_by(self, fields: &[&str], reducers: &[Reduce]) -> AggregateOptions {
        let mut out = self
            .with(["GROUPBY".to_owned(), fields.len().to_string()])
            .with(fields.iter().map(|f| property(f)));
        for reducer in reducers {
            out = out
                .with(["REDUCE".to_owned(), reducer.function.clone()])
                .with([reducer.args.len().to_string()])
                .with(reducer.args.iter().cloned());
            if let Some(alias) = &reducer.alias {
                out = out.with(["AS".to_owned(), alias.clone()]);
            }
        }
        out
    }

    /// Sets `name` on every row to the value of an expression.
    #[must_use]
    pub fn apply(self, expression: &str, name: &str) -> AggregateOptions {
        self.with([
            "APPLY".to_owned(),
            expression.to_owned(),
            "AS".to_owned(),
            name.to_owned(),
        ])
    }

    /// Keeps the rows for which an expression is true.
    #[must_use]
    pub fn filter(self, expression: &str) -> AggregateOptions {
        self.with(["FILTER".to_owned(), expression.to_owned()])
    }

    /// Sorts the rows by these fields. With `max` only that many rows are kept.
    #[must_use]
    pub fn sort_by(self, keys: &[(&str, Order)], max: Option<usize>) -> AggregateOptions {
        let mut out = self.with(["SORTBY".to_owned(), (keys.len() * 2).to_string()]);
        for (field, order) in keys {
            let order = if *order == Order::Desc { "DESC" } else { "ASC" };
            out = out.with([property(field), order.to_owned()]);
        }
        match max {
            Some(max) => out.with(["MAX".to_owned(), max.to_string()]),
            None => out,
        }
    }

    /// Skips the first `offset` rows and keeps at most `count`.
    #[must_use]
    pub fn limit(self, offset: usize, count: usize) -> AggregateOptions {
        self.with(["LIMIT".to_owned(), offset.to_string(), count.to_string()])
    }

    /// The values of the `$name` parameters of the query, all in one call.
    #[must_use]
    pub fn params(self, params: &[(&str, &str)]) -> AggregateOptions {
        self.with(["PARAMS".to_owned(), (params.len() * 2).to_string()])
            .with(
                params
                    .iter()
                    .flat_map(|(n, v)| [(*n).to_owned(), (*v).to_owned()]),
            )
    }

    /// The dialect of the query, 1 to 4.
    #[must_use]
    pub fn dialect(self, dialect: u8) -> AggregateOptions {
        self.with(["DIALECT".to_owned(), dialect.to_string()])
    }

    /// Looks for the words as written, without stemming.
    #[must_use]
    pub fn verbatim(self) -> AggregateOptions {
        self.with(["VERBATIM".to_owned()])
    }

    /// Words are looked for in these text fields only, as with [`SearchOptions::in_fields`].
    /// Call it before the first step. A later call replaces an earlier one.
    #[must_use]
    pub fn in_fields(self, fields: &[&str]) -> AggregateOptions {
        self.with(["INFIELDS".to_owned(), fields.len().to_string()])
            .with(fields.iter().map(|f| (*f).to_owned()))
    }

    /// Each row starts with its document's score as `__score`.
    #[must_use]
    pub fn add_scores(self) -> AggregateOptions {
        self.with(["ADDSCORES".to_owned()])
    }

    /// A time limit in milliseconds, including time spent waiting for shards. Zero is unlimited.
    /// If it expires, the library returns [Error::QueryTimeout] without rows or a new cursor.
    /// Reads of an opened cursor have no query time limit.
    /// The current gRPC server validates this option only.
    #[must_use]
    pub fn timeout_ms(mut self, ms: u64) -> AggregateOptions {
        self.timeout_ms = Some(ms);
        self
    }

    /// The words of the aggregation for `query` on `index` with these steps.
    fn command(&self, index: &str, query: &str) -> Vec<Vec<u8>> {
        let mut words: Vec<String> = ["FT.AGGREGATE", index, query]
            .into_iter()
            .map(str::to_owned)
            .chain(self.words.iter().cloned())
            .collect();
        if let Some(ms) = self.timeout_ms {
            words.extend(["TIMEOUT".to_owned(), ms.to_string()]);
        }
        words.into_iter().map(String::into_bytes).collect()
    }
}

/// The rows of an aggregation.
#[derive(Debug)]
pub struct AggregateResult {
    /// The name of the index that answered. An alias is shown as the index it stands for.
    pub index: String,
    /// How many groups (or documents, once sorted) there are, as Redis counts them.
    pub total: u64,
    /// The rows: each a list of names and values.
    pub rows: Vec<Row>,
    /// Why the rows ended early: an `apply` or `filter` read a field that a document lacks, so
    /// the rows stop before it. Empty when nothing did; at most one text today.
    pub warnings: Vec<String>,
}

/// One batch of the rows of an aggregation read through a cursor.
#[derive(Debug)]
pub struct CursorBatch {
    /// The name of the index the cursor belongs to, which the next batch is read through. An alias
    /// is shown as the index it stands for.
    pub index: String,
    /// The id to read the next batch by; 0 when this is the last batch (the cursor is gone).
    pub id: i64,
    /// The total as Redis shows it in this batch: a count of groups in the first batch and 0
    /// after it.
    pub total: u64,
    /// The batch's rows.
    pub rows: Vec<Row>,
    /// Why the rows ended early, as [`AggregateResult::warnings`]. Only the last batch (id 0)
    /// has them, also when it has no row.
    pub warnings: Vec<String>,
}

/// A place held for a cursor, given up unless [`Place::keep`] says its rows were made.
struct Place<'a>(&'a Cursors, i64);

impl Place<'_> {
    fn keep(self) {
        std::mem::forget(self);
    }
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        self.0.cancel(self.1);
    }
}

/// What `index_info` tells of an index. There are no statistics beyond the count of documents.
#[derive(Clone, Debug, PartialEq)]
pub struct IndexInfo {
    /// The index's definition: name, prefixes, filter, default score, options, priority and
    /// schema.
    pub definition: IndexDef,
    /// How many hashes the index holds.
    pub num_docs: u64,
    /// About how many bytes of memory the index's own copy of its records takes: the keys, the
    /// values (each stored once per shard) and what finds a record or a value.
    ///
    /// This and [`index_bytes`](Self::index_bytes) are estimates from a sample, see
    /// [`Collection::memory_estimate`](crate::collection::Collection::memory_estimate). They
    /// leave out the write log, the field names and open cursors, and can be too low if a few
    /// values among many small ones are very large.
    pub data_bytes: u64,
    /// About how many bytes of memory only searches use: record sets, words, tags and number
    /// ranges.
    pub index_bytes: u64,
}

/// A random cursor id: below 2^53, so a client that reads it as a double keeps it whole, and
/// odd, so never 0.
fn random_id() -> i64 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u64(NEXT.fetch_add(1, Ordering::Relaxed));
    ((hasher.finish() & ((1 << 53) - 1)) | 1) as i64
}

/// A database with its indexes and hashes.
#[derive(Debug)]
pub struct Rations {
    db: Database,
    /// The cursors of `aggregate_cursor`.
    cursors: Cursors,
    /// The hashes over the current indexes; index changes take the write lock and rebuild it.
    hashes: RwLock<Arc<Hashes>>,
    /// Hash writes take it for reading, index changes for writing, so a hash is never moved
    /// between collections while a write works on it.
    gate: RwLock<()>,
}

impl Rations {
    /// An engine over a new database.
    pub fn new(config: Config) -> Rations {
        Rations::over(Database::new(config))
    }

    /// An engine over `db`, with the indexes it already holds.
    pub fn over(db: Database) -> Rations {
        let hashes = Self::build(&db).unwrap_or_else(|_| Hashes::new(None, Arc::new(Vec::new())));
        Rations {
            db,
            cursors: Cursors::default(),
            hashes: RwLock::new(Arc::new(hashes)),
            gate: RwLock::new(()),
        }
    }

    /// The database, for the collection API.
    ///
    /// The engine reads and writes by the index definitions it holds in memory, which its own calls
    /// ([`create_index`](Self::create_index), [`alter_index`](Self::alter_index),
    /// [`drop_index`](Self::drop_index)) keep up to date. An index that is created, altered or
    /// dropped past them, through this database (with [`crate::registry`], say), is not seen by
    /// searches, aggregations or hash writes.
    pub fn db(&self) -> &Database {
        &self.db
    }

    fn build(db: &Database) -> Result<Hashes> {
        let mut indexes = Vec::new();
        for def in registry::definitions(db)? {
            if let Ok(collection) = db.collection(&def.name) {
                indexes.push((def, collection));
            }
        }
        Hashes::open(db, PLAIN, Arc::new(indexes))
    }

    /// Runs an index change under the write lock, then rebuilds the hashes over the new
    /// indexes.
    fn change<T>(&self, run: impl FnOnce() -> Result<T>) -> Result<T> {
        let _gate = self.gate.write();
        let out = run();
        let mut hashes = self.hashes.write();
        *hashes = Arc::new(Self::build(&self.db)?);
        out
    }

    fn hashes(&self) -> Arc<Hashes> {
        Arc::clone(&self.hashes.read())
    }

    /// The hashes, for their index definitions. With no index there, the stored definitions are
    /// read once more: if they are damaged, that is the error.
    fn indexed(&self, deadline: Deadline) -> Result<Arc<Hashes>> {
        let hashes = Arc::clone(&*deadline.read(&self.hashes)?);
        if hashes.definitions().next().is_none() {
            registry::definitions_until(&self.db, deadline)?;
        }
        Ok(hashes)
    }

    /// The definition in `hashes` of the index `name` (its name or an alias).
    fn find<'a>(&self, hashes: &'a Hashes, name: &str, deadline: Deadline) -> Result<&'a IndexDef> {
        let target = registry::alias_target_until(&self.db, name, deadline)?;
        let name = target.as_deref().unwrap_or(name);
        hashes
            .definitions()
            .find(|def| def.name == name)
            .ok_or_else(|| registry::no_such_index(name))
    }

    /// Creates an index over the hashes under its prefixes; the hashes that exist under them
    /// move into the index. Fails if the name is taken or the definition is not valid (a
    /// filter that does not parse, a score outside 0 to 1, a field type or option the engine
    /// does not support, two fields of one name, a custom analyzer that is not valid, or a field
    /// that names an analyzer the index does not have).
    ///
    /// ```
    /// use rations::db::Config;
    /// use rations::engine::{IndexDefinition, IndexField, Rations};
    ///
    /// let engine = Rations::new(Config::default());
    /// let shop = IndexDefinition::new("shop").prefix("item:").field(IndexField::tag("cat"));
    /// engine.create_index(&shop)?;
    /// assert!(engine.create_index(&shop).is_err(), "the name is taken");
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn create_index(&self, index: &IndexDefinition) -> Result<()> {
        definition::check_fields(index.fields())?;
        self.create_parsed(parse_create(&index.words())?)
    }

    fn create_parsed(&self, def: IndexDef) -> Result<()> {
        self.change(|| {
            registry::create(&self.db, &def, PLAIN, &|name| name.starts_with("__"))?;
            Ok(())
        })
    }

    /// Adds fields to an index (by name); it is rebuilt over its hashes. Fails if the index is
    /// missing, a field has the name or the alias of one the index has, a field names an analyzer
    /// the index does not have, or a hash does not fit a new field.
    ///
    /// A text field that has [`languages`](IndexField::languages) gets more of them when it is given
    /// again with the new ones only and with all its other options as they are. The records that
    /// hold such a version are found at once.
    ///
    /// ```
    /// use rations::db::Config;
    /// use rations::engine::{IndexDefinition, IndexField, Rations};
    ///
    /// let engine = Rations::new(Config::default());
    /// engine.create_index(&IndexDefinition::new("shop").field(IndexField::tag("cat")))?;
    /// engine.alter_index("shop", &[IndexField::numeric("price").sortable()])?;
    /// assert_eq!(engine.index_info("shop")?.definition.attributes.len(), 2);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn alter_index(&self, name: &str, add: &[IndexField]) -> Result<()> {
        definition::check_fields(add)?;
        let mut command: Vec<Vec<u8>> = ["FT.ALTER", name, "SCHEMA", "ADD"]
            .map(|word| word.as_bytes().to_vec())
            .into();
        command.extend(definition::schema_words(add));
        self.alter_parsed(parse_alter(&command)?)
    }

    fn alter_parsed(&self, (name, added): (String, Vec<crate::index::Attribute>)) -> Result<()> {
        self.change(|| {
            registry::alter(&self.db, &name, &added)?;
            Ok(())
        })
    }

    /// Sets the synonym group `group` of the index `index` (its name, not an alias) to `words`, in
    /// place of the words it had. A search or an aggregation for one of them then finds the others
    /// too, as `(car|auto)` does: see section 3 of `docs/SPEC.md`.
    ///
    /// Fails, and changes nothing, if the index is missing, there are no words, a word is empty or
    /// has white space, the group has more than 100 words, or it would be the 1,001st group.
    ///
    /// ```
    /// use rations::db::Config;
    /// use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
    ///
    /// let engine = Rations::new(Config::default());
    /// engine.create_index(&IndexDefinition::new("ads").field(IndexField::text("title")))?;
    /// engine.hash_set("1", &[("title", &b"used auto"[..])])?;
    /// engine.set_synonym_group("ads", "cars", &["car", "auto"])?;
    /// assert_eq!(engine.search("ads", "car", &SearchOptions::new())?.total, 1);
    /// assert_eq!(engine.synonym_groups("ads")?, [("cars".into(), vec!["car".into(), "auto".into()])]);
    /// engine.delete_synonym_group("ads", "cars")?;
    /// assert_eq!(engine.search("ads", "car", &SearchOptions::new())?.total, 0);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn set_synonym_group<S: AsRef<str>>(
        &self,
        index: &str,
        group: &str,
        words: &[S],
    ) -> Result<()> {
        let words = words.iter().map(|w| w.as_ref().to_owned()).collect();
        self.change(|| {
            registry::change_synonyms(&self.db, index, |synonyms| synonyms.set(group, words))
        })
    }

    /// Deletes the synonym group `group` of the index `index` (its name, not an alias). Fails if
    /// either is missing.
    pub fn delete_synonym_group(&self, index: &str, group: &str) -> Result<()> {
        self.change(|| {
            registry::change_synonyms(&self.db, index, |synonyms| synonyms.delete(group))
        })
    }

    /// The synonym groups of an index (by name or alias), each its name and its words as they were
    /// set, in the order of the names.
    pub fn synonym_groups(&self, index: &str) -> Result<Vec<(String, Vec<String>)>> {
        let _gate = self.gate.read();
        Ok(self.definition(index)?.synonyms.groups().to_vec())
    }

    /// Drops an index. Its hashes stay (as plain hashes) unless `delete_docs`.
    pub fn drop_index(&self, name: &str, delete_docs: bool) -> Result<()> {
        self.change(|| {
            registry::drop_index(&self.db, name, delete_docs, PLAIN, &mut |_| {})?;
            Ok(())
        })
    }

    /// The names of the indexes.
    pub fn list_indexes(&self) -> Result<Vec<String>> {
        Ok(registry::definitions(&self.db)?
            .into_iter()
            .map(|d| d.name)
            .collect())
    }

    /// The definition of an index (by name or alias), as it is stored: an index that
    /// [`list_indexes`](Self::list_indexes) names has one, also while it is still being created.
    pub fn definition(&self, name: &str) -> Result<IndexDef> {
        self.definition_until(name, Deadline::default())
    }

    fn definition_until(&self, name: &str, deadline: Deadline) -> Result<IndexDef> {
        let name = registry::alias_target_until(&self.db, name, deadline)?
            .unwrap_or_else(|| name.to_owned());
        registry::definitions_until(&self.db, deadline)?
            .into_iter()
            .find(|d| d.name == name)
            .ok_or_else(|| registry::no_such_index(&name))
    }

    /// The definition of an index (by name or alias), how many hashes it holds and about how much
    /// memory it takes.
    pub fn index_info(&self, name: &str) -> Result<IndexInfo> {
        let _gate = self.gate.read();
        let definition = self.definition(name)?;
        let num_docs = registry::count(&self.db, &definition.name)? as u64;
        let memory = registry::memory_estimate(&self.db, &definition.name);
        Ok(IndexInfo {
            definition,
            num_docs,
            data_bytes: memory.data_bytes,
            index_bytes: memory.index_bytes,
        })
    }

    /// Gives an index another name. Fails if the alias exists, is named like an index, or the
    /// index does not exist.
    pub fn add_alias(&self, alias: &str, index: &str) -> Result<()> {
        self.alias("aliasadd", alias, Some(index))
    }

    /// Points an alias, new or not, at an index.
    pub fn update_alias(&self, alias: &str, index: &str) -> Result<()> {
        self.alias("aliasupdate", alias, Some(index))
    }

    /// Removes an alias; fails if it does not exist.
    pub fn delete_alias(&self, alias: &str) -> Result<()> {
        self.alias("aliasdel", alias, None)
    }

    fn alias(&self, op: &str, alias: &str, index: Option<&str>) -> Result<()> {
        let _gate = self.gate.read();
        registry::alias(&self.db, op, alias, index).map(|_| ())
    }

    /// The distinct values of a tag field, in order. Exact: the value of a deleted hash
    /// leaves the list at once.
    pub fn tag_values(&self, index: &str, field: &str) -> Result<Vec<Vec<u8>>> {
        let _gate = self.gate.read();
        let def = self.definition(index)?;
        let attribute = def
            .fields_named(field)
            .first()
            .copied()
            .ok_or_else(|| Error::Syntax("No such field".into()))?;
        if attribute.kind != Kind::Tag {
            return Err(Error::Syntax("Not a tag field".into()));
        }
        if attribute.noindex {
            return Ok(Vec::new());
        }
        let collection = self.db.collection(&def.name)?;
        if attribute.library_tag().is_some() {
            return collection.tag_tokens(&attribute.identifier);
        }
        // A field of an index from before tag tokens holds whole values: its groups.
        let groups = collection.query(&Query::new().group_by([attribute.identifier.as_str()]))?;
        let mut values: Vec<Vec<u8>> = groups
            .groups
            .into_iter()
            .filter_map(|group| group.values.into_iter().next().flatten())
            .collect();
        values.sort();
        Ok(values)
    }

    /// The terms an analyzer makes of `text`, in the order they stand, with their positions and
    /// byte ranges. Nothing is stored.
    ///
    /// Fails if `text` is longer than [`MAX_ANALYZE_LEN`] bytes (64 KiB), if there is no built-in
    /// analyzer or no index of that name, if the index has no such analyzer, or if a definition
    /// given in place is not valid
    /// ([`AnalyzerDef::validate`](crate::analyzer::AnalyzerDef::validate)).
    ///
    /// ```
    /// use rations::analyzer::{AnalyzerDef, AnalyzerRef, Tokenizer};
    /// use rations::db::Config;
    /// use rations::engine::{IndexDefinition, IndexField, Rations};
    ///
    /// let engine = Rations::new(Config::default());
    /// let terms = engine.analyze(AnalyzerRef::Builtin("english".to_owned()), b"the shoes")?;
    /// assert_eq!(terms[0].text, b"shoes");
    /// assert_eq!(terms[1].text, b"+shoe");
    ///
    /// let prefixes = AnalyzerDef {
    ///     tokenizer: Tokenizer::EdgeNgram { min: 2, max: 3 },
    ///     filters: vec![],
    /// };
    /// engine.create_index(
    ///     &IndexDefinition::new("shop")
    ///         .analyzer("prefixes", prefixes)
    ///         .field(IndexField::text("title").analyzer("prefixes")),
    /// )?;
    /// let of_index = AnalyzerRef::Index { index: "shop".to_owned(), name: "prefixes".to_owned() };
    /// assert_eq!(engine.analyze(of_index, b"red")?.len(), 2);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn analyze(&self, analyzer: AnalyzerRef, text: &[u8]) -> Result<Vec<Term>> {
        if text.len() > MAX_ANALYZE_LEN {
            return Err(Error::InvalidArgument(format!(
                "the text to analyze has {} bytes, more than the limit of {MAX_ANALYZE_LEN} (64 KiB)",
                text.len()
            )));
        }
        let definition = self.analyzer_definition(&analyzer)?;
        Ok(CompiledAnalyzer::new_in(definition, self.db.features())?.analyze(text))
    }

    /// The definition of the analyzer a call names; one given in place is not checked.
    fn analyzer_definition(&self, analyzer: &AnalyzerRef) -> Result<AnalyzerDef> {
        self.analyzer_definition_until(analyzer, Deadline::default())
    }

    fn analyzer_definition_until(
        &self,
        analyzer: &AnalyzerRef,
        deadline: Deadline,
    ) -> Result<AnalyzerDef> {
        let features = self.db.features();
        let definition = match analyzer {
            AnalyzerRef::Builtin(name) => Analyzer::from_name_in(name, features)?.definition(),
            AnalyzerRef::Index { index, name } => {
                let _gate = deadline.read(&self.gate)?;
                self.definition_until(index, deadline)?
                    .analyzer_named(name)?
            }
            AnalyzerRef::Inline(definition) => definition.clone(),
        };
        features.check(&definition)?;
        Ok(definition)
    }

    /// The collection `name` of the suggestion dictionaries, made when `create` says so.
    fn suggestions(&self, name: &str, schema: Schema, create: bool) -> Result<Option<Collection>> {
        match self.db.collection(name) {
            Ok(collection) => Ok(Some(collection)),
            Err(_) if !create => Ok(None),
            Err(_) => self
                .db
                .create_collection(name, schema)
                .or_else(|_| self.db.collection(name))
                .map(Some),
        }
    }

    /// Adds a string to the dictionary `dict` (or changes it) and returns the dictionary's size.
    /// With `incr` the score is added to the string's score; `payload` is kept with the string.
    /// A string that is empty or longer
    /// than 255 characters is ignored. A dictionary has its own name space: it is not a hash.
    pub fn suggest_add(
        &self,
        dict: &str,
        text: &str,
        score: f64,
        incr: bool,
        payload: Option<&[u8]>,
    ) -> Result<usize> {
        if score.is_nan() {
            return Err(Error::Syntax("invalid score".into()));
        }
        let suggestions = self.suggestions(suggest::SUGGESTIONS, suggest::schema(), true)?;
        let dicts = self.suggestions(suggest::DICTS, Schema::new(), true)?;
        let (Some(suggestions), Some(dicts)) = (suggestions, dicts) else {
            return Err(Error::InvalidArgument("no suggestion collection".into()));
        };
        let addition = Addition {
            text,
            score: score as f32,
            incr,
            payload,
        };
        suggest::add(&dicts, &suggestions, dict, &addition)?;
        suggest::size(Some(&suggestions), dict)
    }

    /// The strings of the dictionary that start with `prefix` (or are one edit from it with
    /// `fuzzy`), best first. The prefix takes at least 2 bytes and at most 100 characters.
    pub fn suggest_get(&self, dict: &str, prefix: &str, options: &GetOptions) -> Result<Vec<Hit>> {
        if let Some(error) = suggest::check_prefix(prefix.as_bytes()) {
            return Err(error);
        }
        let suggestions = self.suggestions(suggest::SUGGESTIONS, suggest::schema(), false)?;
        let folded = suggest::fold_prefix(prefix);
        let found: Vec<Candidate> = suggest::candidates(
            suggestions.as_ref(),
            dict,
            (!options.fuzzy).then_some(folded.as_str()),
        )?;
        suggest::rank(prefix, found, options).ok_or_else(|| Error::Syntax("Invalid query".into()))
    }

    /// Removes a string from the dictionary; whether it was there.
    pub fn suggest_delete(&self, dict: &str, text: &str) -> Result<bool> {
        let suggestions = self.suggestions(suggest::SUGGESTIONS, suggest::schema(), false)?;
        Ok(suggest::remove(suggestions.as_ref(), dict, text).0)
    }

    /// How many strings the dictionary holds.
    pub fn suggest_len(&self, dict: &str) -> Result<usize> {
        let suggestions = self.suggestions(suggest::SUGGESTIONS, suggest::schema(), false)?;
        suggest::size(suggestions.as_ref(), dict)
    }

    /// Sets fields and returns how many were new.
    pub fn hash_set(&self, key: &str, pairs: &[(&str, &[u8])]) -> Result<usize> {
        let _gate = self.gate.read();
        self.hashes().hash_set(key, pairs)
    }

    /// Sets the fields of many hashes in one call, each entry a key and its fields. The result is
    /// the same as calling [`hash_set`](Self::hash_set) for each entry in order, with
    /// fewer locks and each hash written once. With nothing else running it takes about as long as
    /// the calls one by one. The hashes are searchable when it returns.
    ///
    /// An entry that `hash_set` would refuse (for example a value that is not a number for a
    /// numeric field of an index) is left out and listed in
    /// [`rejected`](HashSetManyReport::rejected); the others are written. A key repeated in the
    /// call is applied in order, so the last value of a field wins. An entry with no fields
    /// changes nothing.
    ///
    /// The call is not atomic: a search that runs meanwhile may find some of the hashes and not
    /// others. There is no limit on the number of entries, but calls that change the
    /// fields of hashes wait until the call ends and searches wait while a shard is written, so give
    /// a very large load in parts.
    ///
    /// ```
    /// use rations::db::Config;
    /// use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
    ///
    /// let engine = Rations::new(Config::default());
    /// let shop = IndexDefinition::new("shop")
    ///     .prefix("item:")
    ///     .field(IndexField::tag("cat"))
    ///     .field(IndexField::numeric("price"));
    /// engine.create_index(&shop)?;
    ///
    /// let report = engine.hash_set_many(&[
    ///     ("item:1", &[("cat", b"red"), ("price", b"10")]),
    ///     ("item:2", &[("cat", b"red"), ("price", b"cheap")]),
    ///     ("item:3", &[("cat", b"red")]),
    /// ])?;
    /// assert_eq!((report.written, report.new_fields), (2, 3));
    /// assert_eq!(report.rejected[0].0, "item:2");
    /// assert_eq!(engine.search("shop", "@cat:{red}", &SearchOptions::new())?.total, 2);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn hash_set_many(&self, entries: &[RecordInput<'_>]) -> Result<HashSetManyReport> {
        let _gate = self.gate.read();
        let outcome = self.hashes().hash_set_many(entries);
        Ok(HashSetManyReport {
            written: outcome.written,
            new_fields: outcome.new_fields,
            rejected: outcome
                .rejected
                .into_iter()
                .map(|(i, error)| (entries[i].0.to_owned(), error))
                .collect(),
        })
    }

    /// The value of `field`, `None` if the hash or the field is missing.
    pub fn hash_get(&self, key: &str, field: &str) -> Result<Option<Vec<u8>>> {
        self.hashes().hash_get(key, field)
    }

    /// Every field in insertion order (none for a missing hash).
    pub fn hash_get_all(&self, key: &str) -> Result<Fields> {
        self.hashes().hash_get_all(key)
    }

    /// Removes the fields and returns how many existed; a hash left with none is deleted.
    pub fn hash_remove(&self, key: &str, names: &[&str]) -> Result<usize> {
        let _gate = self.gate.read();
        self.hashes().hash_remove(key, names)
    }

    /// Adds `by` to the integer in `field` (0 if missing) and returns the result.
    pub fn hash_increment(&self, key: &str, field: &str, by: i64) -> Result<i64> {
        let _gate = self.gate.read();
        self.hashes().hash_increment(key, field, by)
    }

    /// Deletes a hash; whether there was one.
    pub fn delete(&self, key: &str) -> bool {
        let _gate = self.gate.read();
        self.hashes().delete(key).0
    }

    /// Deletes the hash `ttl` from now; whether there is one.
    pub fn expire(&self, key: &str, ttl: Duration) -> bool {
        let _gate = self.gate.read();
        self.hashes().expire(key, ttl)
    }

    /// The time left of a hash, `None` if it is missing or does not expire.
    pub fn ttl(&self, key: &str) -> Option<Duration> {
        self.hashes().ttl(key)
    }

    /// Sets `field` only if it does not exist; whether it was set.
    pub fn hash_set_if_absent(&self, key: &str, field: &str, value: &[u8]) -> Result<bool> {
        let _gate = self.gate.read();
        self.hashes().hash_set_if_absent(key, field, value)
    }

    /// The values of `names`, `None` for each that is missing.
    pub fn hash_get_many(&self, key: &str, names: &[&str]) -> Result<Vec<Option<Vec<u8>>>> {
        self.hashes().hash_get_many(key, names)
    }

    /// Whether `field` exists in the hash.
    pub fn hash_has(&self, key: &str, field: &str) -> Result<bool> {
        self.hashes().hash_has(key, field)
    }

    /// The number of fields.
    pub fn hash_len(&self, key: &str) -> Result<usize> {
        self.hashes().hash_len(key)
    }

    /// The field names in insertion order.
    pub fn hash_field_names(&self, key: &str) -> Result<Vec<Vec<u8>>> {
        self.hashes().hash_field_names(key)
    }

    /// The values in insertion order.
    pub fn hash_field_values(&self, key: &str) -> Result<Vec<Vec<u8>>> {
        self.hashes().hash_field_values(key)
    }

    /// The length of a field's value (0 when missing).
    pub fn hash_field_len(&self, key: &str, field: &str) -> Result<usize> {
        self.hashes().hash_field_len(key, field)
    }

    /// Adds `by` to the float in `field` (0 if missing); the new value as text.
    pub fn hash_increment_float(&self, key: &str, field: &str, by: f64) -> Result<String> {
        let _gate = self.gate.read();
        self.hashes().hash_increment_float(key, field, by)
    }

    /// Random fields of a hash (see [`Hashes::hash_random_fields`]).
    pub fn hash_random_fields(&self, key: &str, count: Option<i64>) -> Result<Fields> {
        self.hashes().hash_random_fields(key, count)
    }

    /// The fields whose names match the glob `pattern` (all when `None`).
    pub fn hash_fields_matching(&self, key: &str, pattern: Option<&[u8]>) -> Result<Fields> {
        self.hashes().hash_fields_matching(key, pattern)
    }

    /// Whether a hash exists.
    pub fn exists(&self, key: &str) -> bool {
        self.hashes().exists(key)
    }

    /// Removes the expiry; whether there was one.
    pub fn persist(&self, key: &str) -> bool {
        let _gate = self.gate.read();
        self.hashes().persist(key)
    }

    /// Deletes the hash at `at`; whether there is one.
    pub fn expire_at(&self, key: &str, at: std::time::SystemTime) -> bool {
        let _gate = self.gate.read();
        self.hashes().expire_at(key, at)
    }

    /// The keys of the hashes matching the glob, sorted.
    pub fn list_keys(&self, pattern: &str) -> Result<Vec<String>> {
        self.hashes().list_keys(pattern.as_bytes())
    }

    /// Searches `index` (its name or an alias) with a query string and options. The options may
    /// hold [`filters`](SearchOptions::filters) and a [`text`](SearchOptions::text), which need no
    /// query string: with one of them an empty `query` adds nothing, without them it finds nothing.
    pub fn search(
        &self,
        index: &str,
        query: &str,
        options: &SearchOptions,
    ) -> Result<SearchResult> {
        let deadline = Deadline::new(options.timeout_ms);
        let analyzers = self.text_analyzers(options, deadline)?;
        let command = options.command(index, query, &analyzers);
        let _gate = deadline.read(&self.gate)?;
        let hashes = self.indexed(deadline)?;
        self.run_search(self.find(&hashes, index, deadline)?, command, deadline)
    }

    /// [`search`](Self::search) over the hashes whose key starts with `prefix`, on an index that
    /// Rations picks; [`SearchResult::index`] names it.
    ///
    /// The pick never leaves documents out. An index can answer if `prefix` is its one key prefix,
    /// it has no `filter`, and it has every field that the query, its filters, its text and its sort
    /// name, all the languages of such a field included. A word without a field needs an index with
    /// all the text fields that the indexes over the prefix have. Of those that can answer it is the
    /// one with the highest [`priority`](IndexDefinition::priority), then with the fewest indexed
    /// fields, then the first by name. The next page of a search
    /// ([`after`](SearchOptions::after)) comes from the index of the page before it.
    ///
    /// Fails if no index has that one prefix, or if none has all the fields; the error names them.
    ///
    /// ```
    /// use rations::db::Config;
    /// use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
    ///
    /// let engine = Rations::new(Config::default());
    /// let shop = IndexDefinition::new("shop").prefix("item:").field(IndexField::tag("cat"));
    /// engine.create_index(&shop)?;
    /// let prices = IndexDefinition::new("prices")
    ///     .prefix("item:")
    ///     .priority(1)
    ///     .field(IndexField::numeric("price"));
    /// engine.create_index(&prices)?;
    /// engine.hash_set("item:1", &[("cat", &b"hats"[..]), ("price", b"10")])?;
    ///
    /// let options = SearchOptions::new();
    /// assert_eq!(engine.search_prefix("item:", "@cat:{hats}", &options)?.index, "shop");
    /// assert_eq!(engine.search_prefix("item:", "*", &options)?.index, "prices");
    /// assert!(engine.search_prefix("item:", "@cat:{hats} @price:[1 20]", &options).is_err());
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn search_prefix(
        &self,
        prefix: &str,
        query: &str,
        options: &SearchOptions,
    ) -> Result<SearchResult> {
        let deadline = Deadline::new(options.timeout_ms);
        let analyzers = self.text_analyzers(options, deadline)?;
        let command = options.command("", query, &analyzers);
        let _gate = deadline.read(&self.gate)?;
        let hashes = self.indexed(deadline)?;
        self.run_search(
            choose::for_search(hashes.definitions(), prefix, &command)?,
            command,
            deadline,
        )
    }

    /// The definitions of the analyzers that the texts of a search name.
    fn text_analyzers(&self, options: &SearchOptions, deadline: Deadline) -> Result<TextAnalyzers> {
        let named = |text: &Option<TextQuery>| {
            let analyzer = text.as_ref().and_then(|text| text.analyzer.as_ref());
            analyzer
                .map(|a| self.analyzer_definition_until(a, deadline))
                .transpose()
        };
        Ok(TextAnalyzers {
            text: named(&options.text)?,
            should: named(&options.should).map_err(|e| TextRole::Should.name_in(e))?,
        })
    }

    /// Runs an aggregation over the documents of `index` (its name or an alias) that `query`
    /// matches.
    pub fn aggregate(
        &self,
        index: &str,
        query: &str,
        options: &AggregateOptions,
    ) -> Result<AggregateResult> {
        let deadline = Deadline::new(options.timeout_ms);
        let _gate = deadline.read(&self.gate)?;
        let hashes = self.indexed(deadline)?;
        self.run_aggregate(
            self.find(&hashes, index, deadline)?,
            options.command(index, query),
            deadline,
        )
    }

    /// [`aggregate`](Self::aggregate) over the hashes whose key starts with `prefix`, on an index
    /// that Rations picks as [`search_prefix`](Self::search_prefix) does; [`AggregateResult::index`]
    /// names it. The index has every field that a step reads from the documents.
    ///
    /// ```
    /// use rations::db::Config;
    /// use rations::engine::{AggregateOptions, IndexDefinition, IndexField, Rations, Reduce};
    ///
    /// let engine = Rations::new(Config::default());
    /// let shop = IndexDefinition::new("shop").prefix("item:").field(IndexField::tag("cat"));
    /// engine.create_index(&shop)?;
    /// engine.hash_set("item:1", &[("cat", &b"hats"[..])])?;
    /// let options = AggregateOptions::new().group_by(&["cat"], &[Reduce::count().alias("n")]);
    /// let found = engine.aggregate_prefix("item:", "*", &options)?;
    /// assert_eq!((found.index.as_str(), found.rows.len()), ("shop", 1));
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn aggregate_prefix(
        &self,
        prefix: &str,
        query: &str,
        options: &AggregateOptions,
    ) -> Result<AggregateResult> {
        let deadline = Deadline::new(options.timeout_ms);
        let command = options.command("", query);
        let _gate = deadline.read(&self.gate)?;
        let hashes = self.indexed(deadline)?;
        self.run_aggregate(
            choose::for_aggregation(hashes.definitions(), prefix, &command)?,
            command,
            deadline,
        )
    }

    /// Runs an aggregation and opens a cursor on it: the first batch of the rows (`count`
    /// rows, 1000 without it) and the cursor id to read the rest by, which the engine keeps
    /// for `max_idle` (at most and by default 300 s) after each read. An index has at most 128
    /// cursors open; a read of a cursor whose index was dropped fails.
    ///
    /// ```
    /// use rations::db::Config;
    /// use rations::engine::{AggregateOptions, IndexDefinition, IndexField, Rations};
    ///
    /// let engine = Rations::new(Config::default());
    /// engine.create_index(
    ///     &IndexDefinition::new("shop")
    ///         .prefix("item:")
    ///         .field(IndexField::numeric("price").sortable()),
    /// )?;
    /// for i in 0..5 {
    ///     engine.hash_set(&format!("item:{i}"), &[("price", i.to_string().as_bytes())])?;
    /// }
    /// let options = AggregateOptions::new().load(&["price"]);
    /// let first = engine.aggregate_cursor("shop", "*", &options, Some(3), None)?;
    /// assert_eq!(first.rows.len(), 3);
    /// let rest = engine.cursor_read("shop", first.id, None)?;
    /// assert_eq!(rest.rows.len(), 2);
    /// assert_eq!(rest.id, 0, "the last batch ends the cursor");
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn aggregate_cursor(
        &self,
        index: &str,
        query: &str,
        options: &AggregateOptions,
        count: Option<usize>,
        max_idle: Option<Duration>,
    ) -> Result<CursorBatch> {
        let deadline = Deadline::new(options.timeout_ms);
        let _gate = deadline.read(&self.gate)?;
        let command = options.command(index, query);
        let hashes = self.indexed(deadline)?;
        self.start_cursor(
            self.find(&hashes, index, deadline)?,
            command,
            count,
            max_idle,
            deadline,
        )
    }

    /// [`aggregate_cursor`](Self::aggregate_cursor) over the hashes whose key starts with `prefix`,
    /// on an index that Rations picks as [`aggregate_prefix`](Self::aggregate_prefix) does. The rest
    /// is read through that index, which [`CursorBatch::index`] names.
    ///
    /// ```
    /// use rations::db::Config;
    /// use rations::engine::{AggregateOptions, IndexDefinition, IndexField, Rations};
    ///
    /// let engine = Rations::new(Config::default());
    /// let shop = IndexDefinition::new("shop").prefix("item:").field(IndexField::numeric("price"));
    /// engine.create_index(&shop)?;
    /// for key in ["item:1", "item:2", "item:3"] {
    ///     engine.hash_set(key, &[("price", &b"5"[..])])?;
    /// }
    /// let options = AggregateOptions::new().load(&["price"]);
    /// let first = engine.aggregate_prefix_cursor("item:", "*", &options, Some(2), None)?;
    /// let rest = engine.cursor_read(&first.index, first.id, None)?;
    /// assert_eq!((first.rows.len(), rest.rows.len()), (2, 1));
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn aggregate_prefix_cursor(
        &self,
        prefix: &str,
        query: &str,
        options: &AggregateOptions,
        count: Option<usize>,
        max_idle: Option<Duration>,
    ) -> Result<CursorBatch> {
        let deadline = Deadline::new(options.timeout_ms);
        let command = options.command("", query);
        let _gate = deadline.read(&self.gate)?;
        let hashes = self.indexed(deadline)?;
        let def = choose::for_aggregation(hashes.definitions(), prefix, &command)?;
        self.start_cursor(def, command, count, max_idle, deadline)
    }

    /// Holds a cursor's place, makes its rows with `command` on the index `def` and starts it. The
    /// caller holds the gate.
    fn start_cursor(
        &self,
        def: &IndexDef,
        mut command: Vec<Vec<u8>>,
        count: Option<usize>,
        max_idle: Option<Duration>,
        deadline: Deadline,
    ) -> Result<CursorBatch> {
        deadline.check()?;
        command[1] = def.name.clone().into_bytes();
        let made_of: Made<'_> = &|name| registry::made(&self.db, name);
        let made = registry::made_until(&self.db, &def.name, deadline)?;
        let id = self.cursors.reserve_until(
            &def.name,
            made,
            &mut || Ok(random_id()),
            made_of,
            deadline,
        )?;
        // Gives the place up if the rows fail.
        let place = Place(&self.cursors, id);
        let collection = self.db.collection_until(&def.name, deadline)?;
        let outcome = aggregate::execute(def, &collection, &command, deadline)?;
        deadline.check()?;
        let count = count.unwrap_or(DEFAULT_COUNT as usize);
        let max_idle = max_idle
            .unwrap_or(Duration::from_millis(u64::from(MAX_IDLE_MS)))
            .min(Duration::from_millis(u64::from(MAX_IDLE_MS)));
        let (id, batch) = self
            .cursors
            .start_until(id, outcome, count, max_idle, made_of, deadline)?;
        place.keep();
        Ok(Self::cursor_batch(def.name.clone(), id, batch))
    }

    /// The next batch of cursor `id` through `index` (a name or an alias of
    /// the index that opened the cursor), `count` rows (`None`: as many as the last batch). A
    /// cursor that was read to the end, deleted, idle for longer than its idle limit or never
    /// there fails with `Cursor not found`. So does a read through another index than
    /// the one that opened the cursor: the error names the cursor's own index, and the cursor
    /// keeps all its rows.
    pub fn cursor_read(&self, index: &str, id: i64, count: Option<usize>) -> Result<CursorBatch> {
        let index = self.cursor_index(index);
        let count = count.map_or(0, |n| i64::try_from(n).unwrap_or(i64::MAX).max(1));
        let (id, batch) = self
            .cursors
            .read(&index, id, count, &|name| registry::made(&self.db, name))?;
        Ok(Self::cursor_batch(index, id, batch))
    }

    /// Forgets cursor `id` through `index` (a name or an alias of the index
    /// that opened the cursor), or fails with `Cursor does not exist`. So does a
    /// delete through another index than the one that opened the cursor: the error names the
    /// cursor's own index, and the cursor stays.
    pub fn cursor_delete(&self, index: &str, id: i64) -> Result<()> {
        let index = self.cursor_index(index);
        self.cursors.delete(&index, id)
    }

    /// The index a cursor call through `name` goes through: the index an alias stands for, or
    /// `name` itself (an index that was dropped is still the one its cursors name).
    fn cursor_index(&self, name: &str) -> String {
        registry::alias_target(&self.db, name).unwrap_or_else(|| name.to_owned())
    }

    /// Frees the cursors that went idle for too long and the rows of those
    /// whose index was dropped, and says how many cursors went. Every cursor call also frees
    /// the idle ones when it makes room.
    pub fn cursor_sweep(&self) -> usize {
        self.cursors.sweep(&|name| registry::made(&self.db, name))
    }

    fn cursor_batch(index: String, id: i64, batch: Batch) -> CursorBatch {
        CursorBatch {
            index,
            id,
            total: batch.total,
            rows: batch.rows,
            warnings: batch.warnings,
        }
    }

    /// Runs the aggregation `command` on the index `def`. The caller holds the gate.
    fn run_aggregate(
        &self,
        def: &IndexDef,
        mut command: Vec<Vec<u8>>,
        deadline: Deadline,
    ) -> Result<AggregateResult> {
        let collection = self.db.collection_until(&def.name, deadline)?;
        // The alias is read as the index it stands for.
        command[1] = def.name.clone().into_bytes();
        let outcome = aggregate::execute(def, &collection, &command, deadline)?;
        let total = match outcome.totals {
            Totals::Whole(total) => total,
            Totals::Read { at, end } => at.first().copied().unwrap_or(end),
        };
        Ok(AggregateResult {
            index: def.name.clone(),
            total,
            rows: outcome.rows,
            warnings: outcome.warnings,
        })
    }

    /// Runs the search `command` on the index `def`. The caller holds the gate.
    fn run_search(
        &self,
        def: &IndexDef,
        mut command: Vec<Vec<u8>>,
        deadline: Deadline,
    ) -> Result<SearchResult> {
        let collection = self.db.collection_until(&def.name, deadline)?;
        // The alias is read as the index it stands for.
        command[1] = def.name.clone().into_bytes();
        search::execute(def, &collection, &command, deadline)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::Val;

    fn shop() -> Rations {
        let engine = Rations::new(Config::default());
        engine
            .create_index(
                &IndexDefinition::new("shop")
                    .prefix("item:")
                    .field(IndexField::text("title"))
                    .field(IndexField::tag("cat"))
                    .field(IndexField::numeric("price").sortable()),
            )
            .unwrap();
        engine
    }

    #[test]
    fn damaged_definitions_are_the_error_of_a_search() {
        let db = Database::new(Config::default());
        let stored = db
            .create_collection(registry::INDEXES, Schema::new())
            .unwrap();
        stored.insert("shop", &[("def", b"damaged")]).unwrap();
        let expected = registry::definitions(&db).unwrap_err().to_string();
        let engine = Rations::over(db);
        let options = SearchOptions::new();
        let named = engine.search("shop", "*", &options).unwrap_err();
        assert_eq!(named.to_string(), expected);
        let by_prefix = engine.search_prefix("item:", "*", &options).unwrap_err();
        assert_eq!(by_prefix.to_string(), expected);
    }

    #[test]
    fn options_become_the_words_of_an_ft_search() {
        let engine = shop();
        for (key, price) in [("item:1", "10"), ("item:2", "20"), ("item:3", "30")] {
            engine
                .hash_set(key, &[("price", price.as_bytes()), ("cat", b"a")])
                .unwrap();
        }
        // The documents with a price of at least `x`, best price first, the second one only.
        let options = SearchOptions::new()
            .limit(1, 1)
            .sort_by("price", Order::Desc)
            .return_fields(&["price"])
            .params(&[("x", "20")])
            .dialect(2);
        let found = engine.search("shop", "@price:[$x +inf]", &options).unwrap();
        assert_eq!(found.total, 2);
        assert_eq!(found.documents.len(), 1);
        assert_eq!(found.documents[0].key, "item:2");
        assert_eq!(
            found.documents[0].fields,
            vec![(b"price".to_vec(), b"20".to_vec())]
        );
    }

    #[test]
    fn hashes_made_before_the_index_move_in_and_come_back_when_it_is_dropped() {
        let engine = Rations::new(Config::default());
        engine.hash_set("item:1", &[("cat", b"red")]).unwrap();
        engine
            .create_index(
                &IndexDefinition::new("shop")
                    .prefix("item:")
                    .field(IndexField::tag("cat")),
            )
            .unwrap();
        let found = engine
            .search("shop", "@cat:{red}", &SearchOptions::new())
            .unwrap();
        assert_eq!(found.total, 1);
        engine.drop_index("shop", false).unwrap();
        assert_eq!(
            engine.hash_get("item:1", "cat").unwrap(),
            Some(b"red".to_vec())
        );
        engine
            .create_index(
                &IndexDefinition::new("shop")
                    .prefix("item:")
                    .field(IndexField::tag("cat")),
            )
            .unwrap();
        engine.drop_index("shop", true).unwrap();
        assert!(engine.hash_get_all("item:1").unwrap().is_empty());
    }

    #[test]
    fn scores_sort_keys_and_returned_fields_are_typed() {
        let engine = shop();
        engine
            .hash_set("item:1", &[("title", b"red shoes"), ("price", b"30")])
            .unwrap();
        let options = SearchOptions::new()
            .with_scores()
            .with_sort_keys()
            .sort_by("price", Order::Asc)
            .return_fields(&["price"]);
        let found = engine.search("shop", "red", &options).unwrap();
        let doc = &found.documents[0];
        assert!(doc.score.is_some());
        assert_eq!(doc.sort_key, Some(search::SortKey::Number(30.0)));
        assert_eq!(doc.fields, vec![(b"price".to_vec(), b"30".to_vec())]);
    }

    #[test]
    fn an_aggregation_groups_applies_and_sorts_typed_rows() {
        let engine = shop();
        for (key, cat, price) in [
            ("item:1", "a", "1"),
            ("item:2", "a", "2"),
            ("item:3", "b", "5"),
        ] {
            engine
                .hash_set(key, &[("cat", cat.as_bytes()), ("price", price.as_bytes())])
                .unwrap();
        }
        let options = AggregateOptions::new()
            .group_by(&["cat"], &[Reduce::new("SUM", &["@price"]).alias("total")])
            .apply("@total * 2", "double")
            .filter("@double > 4")
            .sort_by(&[("double", Order::Desc)], None);
        let found = engine.aggregate("shop", "*", &options).unwrap();
        let shown: Vec<String> = found
            .rows
            .iter()
            .map(|row| {
                row.iter()
                    .map(|(n, v)| match v {
                        Val::Num(x) => format!("{n}={x}"),
                        Val::Text(t) => format!("{n}={}", String::from_utf8_lossy(t)),
                        other => format!("{n}={other:?}"),
                    })
                    .collect::<Vec<_>>()
                    .join(",")
            })
            .collect();
        assert_eq!(shown, ["cat=b,total=5,double=10", "cat=a,total=3,double=6"]);
    }

    #[test]
    fn steps_before_a_groupby_run_on_the_documents_and_a_cursor_is_refused() {
        let engine = shop();
        engine.hash_set("item:1", &[("price", b"4")]).unwrap();
        let options = AggregateOptions::new()
            .load(&["price"])
            .apply("@price + 1", "next")
            .sort_by(&[("next", Order::Asc)], None);
        let found = engine.aggregate("shop", "*", &options).unwrap();
        assert_eq!(found.rows.len(), 1);
        let mut words = options.command("shop", "*");
        words.extend(["WITHCURSOR"].map(|w| w.as_bytes().to_vec()));
        let def = engine.definition("shop").unwrap();
        let collection = engine.db().collection("shop").unwrap();
        assert!(matches!(
            aggregate::execute(&def, &collection, &words, Deadline::default()),
            Err(Error::Unsupported(_))
        ));
    }

    /// The words of `command` with `args` after it, as pods send them to each other.
    fn words(command: &str, args: &[&str]) -> Vec<Vec<u8>> {
        std::iter::once(command)
            .chain(args.iter().copied())
            .map(|w| w.as_bytes().to_vec())
            .collect()
    }

    /// Creates an index from the words of the wire, as a pod does for another.
    fn create_by_words(engine: &Rations, args: &[&str]) -> Result<()> {
        engine.create_parsed(parse_create(&words("FT.CREATE", args))?)
    }

    /// Alters an index from the words of the wire.
    fn alter_by_words(engine: &Rations, args: &[&str]) -> Result<()> {
        engine.alter_parsed(parse_alter(&words("FT.ALTER", args))?)
    }

    /// Searches from the words of the wire.
    fn search_by_words(engine: &Rations, args: &[&str]) -> Result<SearchResult> {
        engine.run_search(
            &engine.definition(args[0])?,
            words("FT.SEARCH", args),
            Deadline::default(),
        )
    }

    /// The definition `words` make on a new engine.
    fn made_by_words(words: &[&str]) -> IndexDef {
        let engine = Rations::new(Config::default());
        create_by_words(&engine, words).unwrap();
        engine.index_info(words[0]).unwrap().definition
    }

    /// The definition `definition` makes on a new engine.
    fn made_by_type(name: &str, definition: &IndexDefinition) -> IndexDef {
        let engine = Rations::new(Config::default());
        engine.create_index(definition).unwrap();
        engine.index_info(name).unwrap().definition
    }

    #[test]
    fn a_typed_definition_equals_the_one_the_words_make() {
        // Every index option and every field option, once, the words in their own order.
        let typed = IndexDefinition::new("full")
            .prefix("a:")
            .prefix("b:")
            .filter("@n > 1")
            .default_score(0.25)
            .language("english")
            .storage_option(StorageOption::MaxTextFields)
            .storage_option(StorageOption::NoOffsets)
            .storage_option(StorageOption::NoHl)
            .storage_option(StorageOption::NoFields)
            .storage_option(StorageOption::NoFreqs)
            .field(
                IndexField::text("title")
                    .alias("name")
                    .weight(2.5)
                    .no_stem()
                    .with_suffix_trie()
                    .index_missing()
                    .index_empty()
                    .sortable()
                    .unf(),
            )
            .field(IndexField::text("note").no_index())
            .field(IndexField::text("body"))
            .field(
                IndexField::tag("cat")
                    .separator('|')
                    .case_sensitive()
                    .with_suffix_trie()
                    .sortable(),
            )
            .field(
                IndexField::numeric("n")
                    .alias("count")
                    .index_missing()
                    .sortable(),
            );
        let words = made_by_words(&[
            "full",
            "ON",
            "HASH",
            "PREFIX",
            "2",
            "a:",
            "b:",
            "FILTER",
            "@n > 1",
            "SCORE",
            "0.25",
            "LANGUAGE",
            "english",
            "MAXTEXTFIELDS",
            "NOOFFSETS",
            "NOHL",
            "NOFIELDS",
            "NOFREQS",
            "SCHEMA",
            "title",
            "AS",
            "name",
            "TEXT",
            "NOSTEM",
            "WEIGHT",
            "2.5",
            "WITHSUFFIXTRIE",
            "INDEXMISSING",
            "INDEXEMPTY",
            "SORTABLE",
            "UNF",
            "note",
            "TEXT",
            "NOINDEX",
            "body",
            "TEXT",
            "cat",
            "TAG",
            "SORTABLE",
            "SEPARATOR",
            "|",
            "CASESENSITIVE",
            "WITHSUFFIXTRIE",
            "n",
            "AS",
            "count",
            "NUMERIC",
            "INDEXMISSING",
            "SORTABLE",
        ]);
        assert_eq!(made_by_type("full", &typed), words);
        assert_eq!(words.options, 31);

        // The defaults: no prefix, no filter, score 1.
        assert_eq!(
            made_by_type(
                "plain",
                &IndexDefinition::new("plain").field(IndexField::tag("t"))
            ),
            made_by_words(&["plain", "SCHEMA", "t", "TAG"])
        );
    }

    #[test]
    fn every_field_option_is_kept_in_the_definition() {
        let engine = Rations::new(Config::default());
        engine
            .create_index(
                &IndexDefinition::new("ix")
                    .field(IndexField::text("a").alias("A").weight(3.0))
                    .field(IndexField::text("b").no_stem())
                    .field(IndexField::text("c").with_suffix_trie().index_empty())
                    .field(IndexField::text("d").no_index())
                    .field(IndexField::text("e").sortable().unf())
                    .field(IndexField::tag("f").separator(';').case_sensitive())
                    .field(IndexField::tag("g").index_missing().index_empty())
                    .field(IndexField::numeric("h").sortable()),
            )
            .unwrap();
        let attributes = engine.index_info("ix").unwrap().definition.attributes;
        let by = |name: &str| attributes.iter().find(|a| a.identifier == name).unwrap();
        assert_eq!((by("a").alias.as_str(), by("a").weight), ("A", 3.0));
        assert!(by("b").nostem && !by("b").stems);
        assert!(by("c").suffixtrie && by("c").indexempty);
        assert!(by("d").noindex);
        assert!(by("e").sortable && by("e").unf);
        assert_eq!((by("f").separator, by("f").casesensitive), (b';', true));
        assert!(by("g").indexmissing && by("g").indexempty);
        assert!(by("h").sortable && by("h").kind == Kind::Numeric);
        assert!(!by("h").noindex && !by("h").casesensitive && !by("h").suffixtrie);
    }

    #[test]
    fn create_and_alter_refuse_what_the_words_refuse() {
        let typed = Rations::new(Config::default());
        let words = Rations::new(Config::default());
        let shop = IndexDefinition::new("shop").field(IndexField::tag("cat"));
        typed.create_index(&shop).unwrap();
        create_by_words(&words, &["shop", "SCHEMA", "cat", "TAG"]).unwrap();
        let again = typed.create_index(&shop).unwrap_err().to_string();
        assert!(again.contains("already exists"), "{again}");
        assert_eq!(
            again,
            create_by_words(&words, &["shop", "SCHEMA", "cat", "TAG"])
                .unwrap_err()
                .to_string()
        );

        typed.add_alias("alias", "shop").unwrap();
        words.add_alias("alias", "shop").unwrap();
        let duplicate = typed
            .alter_index("shop", &[IndexField::tag("other").alias("cat")])
            .unwrap_err()
            .to_string();
        assert_eq!(
            duplicate,
            alter_by_words(
                &words,
                &["shop", "SCHEMA", "ADD", "other", "AS", "cat", "TAG"]
            )
            .unwrap_err()
            .to_string()
        );
        // An alias is not an index to add fields to.
        let target = typed
            .alter_index("alias", &[IndexField::tag("more")])
            .unwrap_err()
            .to_string();
        assert_eq!(
            target,
            alter_by_words(&words, &["alias", "SCHEMA", "ADD", "more", "TAG"])
                .unwrap_err()
                .to_string()
        );
        assert!(typed.alter_index("shop", &[]).is_err());
        // What the words refuse in a definition, the typed call refuses.
        for bad in [
            IndexDefinition::new("x")
                .default_score(2.0)
                .field(IndexField::tag("t")),
            IndexDefinition::new("x")
                .language("french")
                .field(IndexField::tag("t")),
            IndexDefinition::new("x")
                .filter("@n >")
                .field(IndexField::numeric("n")),
            IndexDefinition::new("x"),
            IndexDefinition::new("x").field(IndexField::numeric("n").weight(1.0)),
            IndexDefinition::new("x").field(IndexField::tag("t").no_index().index_missing()),
        ] {
            assert!(typed.create_index(&bad).is_err(), "{bad:?}");
        }
        assert_eq!(typed.list_indexes().unwrap(), ["shop"]);
    }

    /// The documents of a search, with everything they show.
    fn shown(found: &SearchResult) -> String {
        let mut out = format!("{}", found.total);
        for doc in &found.documents {
            out += &format!(" {}", doc.key);
            for (name, value) in &doc.fields {
                out += &format!(
                    " {}={}",
                    String::from_utf8_lossy(name),
                    String::from_utf8_lossy(value)
                );
            }
        }
        out
    }

    #[test]
    fn search_options_with_arguments_match_the_words() {
        let engine = shop();
        engine
            .hash_set(
                "item:1",
                &[("title", b"red shoes for a long red walk in the red hills")],
            )
            .unwrap();
        engine
            .hash_set("item:2", &[("title", b"blue shoes")])
            .unwrap();
        let typed = SearchOptions::new()
            .summarize_with(Summarize {
                fields: vec!["title".to_owned()],
                frags: Some(2),
                len: Some(3),
                separator: Some("~".to_owned()),
            })
            .highlight_with(Highlight {
                fields: vec!["title".to_owned()],
                open: "<em>".to_owned(),
                close: "</em>".to_owned(),
            })
            .language("english")
            .timeout_ms(500)
            .sort_by("price", Order::Asc);
        let by_type = engine.search("shop", "red", &typed).unwrap();
        let by_words = search_by_words(
            &engine,
            &[
                "shop",
                "red",
                "SORTBY",
                "price",
                "ASC",
                "LANGUAGE",
                "english",
                "TIMEOUT",
                "500",
                "SUMMARIZE",
                "FIELDS",
                "1",
                "title",
                "FRAGS",
                "2",
                "LEN",
                "3",
                "SEPARATOR",
                "~",
                "HIGHLIGHT",
                "FIELDS",
                "1",
                "title",
                "TAGS",
                "<em>",
                "</em>",
            ],
        )
        .unwrap();
        assert_eq!(shown(&by_type), shown(&by_words));
        let text = shown(&by_type);
        assert!(text.contains("<em>") && text.contains('~'), "{text}");

        // The defaults.
        let by_type = engine
            .search("shop", "red", &SearchOptions::new().summarize().highlight())
            .unwrap();
        let by_words =
            search_by_words(&engine, &["shop", "red", "SUMMARIZE", "HIGHLIGHT"]).unwrap();
        assert_eq!(shown(&by_type), shown(&by_words));
        assert!(shown(&by_type).contains("<b>"));

        // A later call replaces an earlier one; a language that is not there is refused.
        let later = SearchOptions::new()
            .highlight_with(Highlight {
                open: "[".to_owned(),
                close: "]".to_owned(),
                ..Highlight::default()
            })
            .highlight();
        assert_eq!(
            shown(&engine.search("shop", "red", &later).unwrap()),
            shown(&search_by_words(&engine, &["shop", "red", "HIGHLIGHT"]).unwrap())
        );
        assert!(engine
            .search("shop", "red", &SearchOptions::new().language("french"))
            .is_err());
    }

    #[test]
    fn another_pod_reads_the_same_filters_and_text() {
        let engine = shop();
        let options = SearchOptions::new()
            .filters(vec![
                FieldFilter::Tag {
                    field: "cat".to_owned(),
                    values: vec!["a b|c}".to_owned(), "LIMIT".to_owned()],
                },
                FieldFilter::Range {
                    field: "price".to_owned(),
                    min: "(1".to_owned(),
                    max: "+inf".to_owned(),
                },
            ])
            .text(TextQuery {
                words: "HIGHLIGHT -shoes".to_owned(),
                fields: vec!["title".to_owned()],
                analyzer: Some(AnalyzerRef::Builtin("standard".to_owned())),
                language: None,
            })
            .should(TextQuery {
                words: "~red AFTERTOKEN".to_owned(),
                analyzer: Some(AnalyzerRef::Builtin("standard".to_owned())),
                ..TextQuery::default()
            })
            .highlight()
            .limit(0, 5);
        let def = engine.definition("shop").unwrap();
        let analyzers = TextAnalyzers {
            text: Some(Analyzer::Standard.definition()),
            should: Some(Analyzer::Standard.definition()),
        };
        let words = options.command("shop", "", &analyzers);
        let query =
            r"@cat:{a\ b\|c\} | LIMIT} @price:[(1 +inf] @title:(highlight shoes) ~red ~aftertoken";
        let same = SearchOptions::new()
            .verbatim()
            .highlight()
            .limit(0, 5)
            .command("shop", query, &TextAnalyzers::default());
        // A pod of another partition reads the words with the statistics of all of them.
        let sent = crate::wire::parse_search_scored(&def, &words, None).unwrap();
        let by_query = crate::wire::parse_search_scored(&def, &same, None).unwrap();
        assert_eq!(
            format!("{:?}", sent.query.filter),
            format!("{:?}", by_query.query.filter)
        );
        // Words cut short on the way are an error, never a different search.
        let at = words.iter().position(|w| w == b"TEXTQUERY").unwrap();
        let should = words.iter().position(|w| w == b"SHOULDQUERY").unwrap();
        // Between the two the first one is whole.
        for end in (at + 1..words.len()).filter(|end| *end != should) {
            assert!(crate::wire::parse_search(&def, &words[..end]).is_err());
        }
    }

    /// A pod that reads the words of a page after a token runs the same query: the position, the
    /// order and the statistics are in the words.
    #[test]
    fn another_pod_reads_the_same_page_token() {
        let engine = shop();
        engine
            .create_index(
                &IndexDefinition::new("tags")
                    .prefix("tag:")
                    .field(IndexField::tag("cat")),
            )
            .unwrap();
        for i in 0..5 {
            for (key, field) in [(format!("item:{i}"), "title"), (format!("tag:{i}"), "cat")] {
                engine.hash_set(&key, &[(field, &b"red"[..])]).unwrap();
            }
        }
        let new = SearchOptions::new;
        for (index, options) in [
            ("shop", new()),
            ("shop", new().sort_by("price", Order::Asc)),
            ("tags", new()),
        ] {
            let def = engine.definition(index).unwrap();
            let read = |options: &SearchOptions| {
                let words = options.command(index, "*", &TextAnalyzers::default());
                let client = crate::wire::parse_search(&def, &words).unwrap();
                let sent = crate::wire::parse_search_scored(&def, &words, None).unwrap();
                assert_eq!(format!("{:?}", sent.query), format!("{:?}", client.query));
                sent
            };
            let options = options.limit(0, 2);
            let first = read(&options.clone().with_page_token());
            assert!(first.query.after.is_none());
            let collection = engine.db().collection(&def.name).unwrap();
            let page = collection.query(&first.query).unwrap();
            if index == "tags" {
                assert!(first.query.is_by_key() && !read(&options).query.is_by_key());
            }
            let token = first.page_token(&page).unwrap();
            assert_eq!(token.index(), index);
            let next = read(&options.clone().after(&token));
            assert_eq!(next.query.after, page.position);
            assert_eq!(
                next.query.given_stats().is_some(),
                index == "shop" && next.query.sort.is_empty()
            );
            // Without its bytes the token is refused, not ignored.
            let mut words = options
                .after(&token)
                .command(index, "*", &TextAnalyzers::default());
            words.pop();
            assert!(crate::wire::parse_search(&def, &words).is_err());
        }
    }

    #[test]
    fn another_pod_looks_in_the_same_language() {
        let engine = Rations::new(Config::default());
        let field = IndexField::text("text").languages(&[("en", "english"), ("es", "standard")]);
        engine
            .create_index(&IndexDefinition::new("i").field(field))
            .unwrap();
        let def = engine.definition("i").unwrap();
        let filter = |words: &[Vec<u8>]| {
            let search = crate::wire::parse_search_scored(&def, words, None).unwrap();
            format!("{:?}", search.query.filter)
        };
        let english = Analyzer::English.definition();
        for (language, analyzer, query) in [
            (Some("en"), None, "@text.en:shoes"),
            (Some("es"), None, "@text.es:shoes"),
            (Some("en"), Some(&english), "@text.en:shoes"),
            (None, None, "@text:shoes"),
        ] {
            let words = SearchOptions::new()
                .text(TextQuery {
                    words: "shoes".to_owned(),
                    fields: vec!["text".to_owned()],
                    language: language.map(str::to_owned),
                    ..TextQuery::default()
                })
                .command(
                    "i",
                    "",
                    &TextAnalyzers {
                        text: analyzer.cloned(),
                        should: None,
                    },
                );
            let equal = SearchOptions::new().command("i", query, &TextAnalyzers::default());
            assert_eq!(filter(&words), filter(&equal), "{query}");
            let at = words.iter().position(|w| w == b"TEXTQUERY").unwrap();
            for end in at + 1..words.len() {
                assert!(crate::wire::parse_search(&def, &words[..end]).is_err());
            }
        }
    }

    #[test]
    fn aggregate_load_options_match_the_words() {
        let engine = shop();
        engine
            .hash_set(
                "item:1",
                &[("title", b"red shoes"), ("cat", b"a"), ("price", b"3")],
            )
            .unwrap();
        engine
            .hash_set("item:2", &[("title", b"blue hat"), ("extra", b"x")])
            .unwrap();
        let rows = |found: AggregateResult| format!("{} {:?}", found.total, found.rows);
        let sorted = |options: AggregateOptions| options.sort_by(&[("price", Order::Desc)], None);

        let as_name = engine
            .aggregate(
                "shop",
                "*",
                &sorted(AggregateOptions::new().load_as("title", "t")),
            )
            .unwrap();
        let red = ("t".to_owned(), Val::Text(b"red shoes".to_vec()));
        assert!(as_name.rows.iter().any(|row| row.contains(&red)));
        assert!(as_name
            .rows
            .iter()
            .all(|row| row.iter().all(|(n, _)| n != "title")));

        let all = engine
            .aggregate("shop", "*", &sorted(AggregateOptions::new().load_all()))
            .unwrap();
        let all = rows(all);
        assert!(all.contains("extra"), "{all}");

        // A time limit is checked and not enforced.
        let plain = engine
            .aggregate("shop", "*", &AggregateOptions::new().load_all())
            .unwrap();
        let timed = engine
            .aggregate(
                "shop",
                "*",
                &AggregateOptions::new().load_all().timeout_ms(100),
            )
            .unwrap();
        assert_eq!(rows(timed), rows(plain));
    }

    #[test]
    fn a_search_on_a_missing_index_fails() {
        let engine = shop();
        assert!(engine.search("nope", "*", &SearchOptions::new()).is_err());
    }
}

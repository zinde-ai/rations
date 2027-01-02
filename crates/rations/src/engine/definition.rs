//! The typed definition of an index: [`IndexDefinition`] and its fields, [`IndexField`].
//!
//! A definition is built with methods, handed to `Rations::create_index`, and kept as an
//! `IndexDef` that `Rations::index_info` shows. The same builders have the same names and
//! meaning in the Rust client.
//!
//! ```
//! use rations::db::Config;
//! use rations::engine::{IndexDefinition, IndexField, Rations};
//!
//! let engine = Rations::new(Config::default());
//! engine.create_index(
//!     &IndexDefinition::new("shop")
//!         .prefix("item:")
//!         .field(IndexField::text("title").weight(2.0).no_stem())
//!         .field(IndexField::tag("cat").separator('|').case_sensitive())
//!         .field(IndexField::numeric("price").sortable()),
//! )?;
//! assert_eq!(engine.list_indexes()?, ["shop"]);
//! # Ok::<(), rations::Error>(())
//! ```

use crate::analyzer::AnalyzerDef;
use crate::index::{analyzer_words, check_field_option, field_name_word, Kind, LANGUAGES_WORD};
use crate::Result;

/// A storage option of an index. `index_info` shows it. `NoOffsets` and `NoHl` also change what a
/// search of the index can do. The others change nothing.
///
/// ```
/// use rations::engine::{IndexDefinition, StorageOption};
///
/// let definition = IndexDefinition::new("shop").storage_option(StorageOption::NoHl);
/// # let _ = definition;
/// ```
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StorageOption {
    /// Kept and shown; changes nothing.
    MaxTextFields,
    /// The index refuses phrases, `slop` and `in_order`, and `highlight` marks no word.
    NoOffsets,
    /// `highlight` marks no word.
    NoHl,
    /// Kept and shown; changes nothing.
    NoFields,
    /// Kept and shown; changes nothing.
    NoFreqs,
}

impl StorageOption {
    /// The word the definition parser reads for it.
    fn word(self) -> &'static str {
        match self {
            StorageOption::MaxTextFields => "MAXTEXTFIELDS",
            StorageOption::NoOffsets => "NOOFFSETS",
            StorageOption::NoHl => "NOHL",
            StorageOption::NoFields => "NOFIELDS",
            StorageOption::NoFreqs => "NOFREQS",
        }
    }
}

/// The type of an [`IndexField`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FieldType {
    Text,
    Tag,
    Numeric,
}

/// A field of an index schema, built with [`IndexField::text`], [`IndexField::tag`] or
/// [`IndexField::numeric`] and the methods below.
///
/// ```
/// use rations::engine::IndexField;
///
/// let title = IndexField::text("title").alias("name").weight(2.0).no_stem();
/// let cat = IndexField::tag("cat").separator('|').case_sensitive().sortable();
/// let price = IndexField::numeric("price").sortable();
/// # let _ = (title, cat, price);
/// ```
#[derive(Clone, Debug, PartialEq)]
pub struct IndexField {
    name: String,
    alias: String,
    kind: FieldType,
    sortable: bool,
    unf: bool,
    no_index: bool,
    separator: Option<char>,
    case_sensitive: bool,
    index_empty: bool,
    index_missing: bool,
    no_stem: bool,
    weight: Option<f64>,
    with_suffix_trie: bool,
    analyzer: Option<String>,
    languages: Vec<(String, String)>,
}

impl IndexField {
    fn new(name: &str, kind: FieldType) -> IndexField {
        IndexField {
            name: name.to_owned(),
            alias: String::new(),
            kind,
            sortable: false,
            unf: false,
            no_index: false,
            separator: None,
            case_sensitive: false,
            index_empty: false,
            index_missing: false,
            no_stem: false,
            weight: None,
            with_suffix_trie: false,
            analyzer: None,
            languages: Vec::new(),
        }
    }

    /// A text field: matched by its words.
    pub fn text(name: &str) -> IndexField {
        IndexField::new(name, FieldType::Text)
    }

    /// A tag field: a list of tags.
    pub fn tag(name: &str) -> IndexField {
        IndexField::new(name, FieldType::Tag)
    }

    /// A numeric field.
    pub fn numeric(name: &str) -> IndexField {
        IndexField::new(name, FieldType::Numeric)
    }

    /// The name queries use for the field.
    #[must_use]
    pub fn alias(mut self, alias: &str) -> IndexField {
        self.alias = alias.to_owned();
        self
    }

    /// The field can be sorted by.
    #[must_use]
    pub fn sortable(mut self) -> IndexField {
        self.sortable = true;
        self
    }

    /// A sortable field keeps its values as they are written (no case folding).
    #[must_use]
    pub fn unf(mut self) -> IndexField {
        self.unf = true;
        self
    }

    /// The field is stored, not indexed.
    #[must_use]
    pub fn no_index(mut self) -> IndexField {
        self.no_index = true;
        self
    }

    /// The character that separates the tags of a tag field.
    #[must_use]
    pub fn separator(mut self, separator: char) -> IndexField {
        self.separator = Some(separator);
        self
    }

    /// The tags of a tag field are matched with their case.
    #[must_use]
    pub fn case_sensitive(mut self) -> IndexField {
        self.case_sensitive = true;
        self
    }

    /// Hashes whose value of the field is empty are indexed and can be searched for.
    #[must_use]
    pub fn index_empty(mut self) -> IndexField {
        self.index_empty = true;
        self
    }

    /// Hashes without the field are indexed and can be searched for.
    #[must_use]
    pub fn index_missing(mut self) -> IndexField {
        self.index_missing = true;
        self
    }

    /// The words of a text field are not stemmed.
    #[must_use]
    pub fn no_stem(mut self) -> IndexField {
        self.no_stem = true;
        self
    }

    /// The analyzer of a text field: a built-in one (`english`, `standard`, `keyword`, another
    /// [language](crate::analyzer::Language), such as `spanish`, or a
    /// [dictionary](crate::analyzer::Dictionary), such as `chinese`, which needs the Cargo feature
    /// of its name) or a custom analyzer of the index
    /// ([`IndexDefinition::analyzer`]). Without it a field has the analyzer of the
    /// [language of the index](IndexDefinition::language), which is `english` if it names none, or
    /// `standard` with [`no_stem`](Self::no_stem); the two cannot be given together.
    #[must_use]
    pub fn analyzer(mut self, name: &str) -> IndexField {
        self.analyzer = Some(name.to_owned());
        self
    }

    /// The languages of a text field, each a code (`en`, `pt-br`) and the analyzer of its text: a
    /// built-in one or a custom analyzer of the index. A later call adds its languages; without any
    /// the field is a plain one. A field may have at most 64.
    ///
    /// Each language is a version of the field: a text field of its own that reads the hash field
    /// `name.code` and has the other options given here. The hash field `name` itself is not
    /// indexed. A query reaches one version by its full name (`@description.en:(shoes)`) or with
    /// [`TextQuery::language`](super::TextQuery::language), and all of them by the name of the field.
    /// An [`analyzer`](Self::analyzer) or [`no_stem`](Self::no_stem) cannot be given with it.
    ///
    /// This is not [`IndexDefinition::language`], which names the analyzer of the plain text fields of the index.
    ///
    /// ```
    /// use rations::db::Config;
    /// use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions, TextQuery};
    ///
    /// let engine = Rations::new(Config::default());
    /// engine.create_index(&IndexDefinition::new("shop").field(
    ///     IndexField::text("description").languages(&[("en", "english"), ("es", "standard")]),
    /// ))?;
    /// engine.hash_set("1", &[("description.en", &b"running shoes"[..])])?;
    /// engine.hash_set("2", &[("description.es", &b"shoes para correr"[..])])?;
    /// let text = TextQuery {
    ///     words: "shoes".to_owned(),
    ///     fields: vec!["description".to_owned()],
    ///     language: Some("en".to_owned()),
    ///     ..TextQuery::default()
    /// };
    /// let found = engine.search("shop", "", &SearchOptions::new().text(text))?;
    /// assert_eq!((found.total, found.documents[0].key.as_str()), (1, "1"));
    /// assert_eq!(engine.search("shop", "@description:shoes", &SearchOptions::new())?.total, 2);
    /// # Ok::<(), rations::Error>(())
    /// ```
    #[must_use]
    pub fn languages(mut self, languages: &[(&str, &str)]) -> IndexField {
        self.languages.extend(
            languages
                .iter()
                .map(|(code, analyzer)| ((*code).to_owned(), (*analyzer).to_owned())),
        );
        self
    }

    /// What an occurrence of a word of a text field counts in a score (1 by default).
    #[must_use]
    pub fn weight(mut self, weight: f64) -> IndexField {
        self.weight = Some(weight);
        self
    }

    /// Keep a suffix trie for the field. It is stored and shown, nothing more.
    #[must_use]
    pub fn with_suffix_trie(mut self) -> IndexField {
        self.with_suffix_trie = true;
        self
    }

    /// The schema words of the field after its name, in the order the definition parser reads the
    /// options: those that must come before `sortable`, `unf` and `no_index` come first.
    fn words_after_name(&self) -> Vec<String> {
        let mut out = Vec::new();
        if !self.alias.is_empty() {
            out.push("AS".to_owned());
            out.push(self.alias.clone());
        }
        out.push(
            match self.kind {
                FieldType::Text => "TEXT",
                FieldType::Tag => "TAG",
                FieldType::Numeric => "NUMERIC",
            }
            .to_owned(),
        );
        if let Some(separator) = self.separator {
            out.push("SEPARATOR".to_owned());
            out.push(separator.to_string());
        }
        if let Some(weight) = self.weight {
            out.push("WEIGHT".to_owned());
            out.push(weight.to_string());
        }
        if let Some(analyzer) = &self.analyzer {
            out.push("ANALYZER".to_owned());
            out.push(analyzer.clone());
        }
        if !self.languages.is_empty() {
            out.push(LANGUAGES_WORD.to_owned());
            out.push(self.languages.len().to_string());
            for (code, analyzer) in &self.languages {
                out.extend([code.clone(), analyzer.clone()]);
            }
        }
        for (on, word) in [
            (self.case_sensitive, "CASESENSITIVE"),
            (self.no_stem, "NOSTEM"),
            (self.with_suffix_trie, "WITHSUFFIXTRIE"),
            (self.index_missing, "INDEXMISSING"),
            (self.index_empty, "INDEXEMPTY"),
            (self.sortable, "SORTABLE"),
            (self.unf, "UNF"),
            (self.no_index, "NOINDEX"),
        ] {
            if on {
                out.push(word.to_owned());
            }
        }
        out
    }
}

/// Refuses an option that a field of its type does not have.
pub(super) fn check_fields(fields: &[IndexField]) -> Result<()> {
    for field in fields {
        let kind = match field.kind {
            FieldType::Text => Kind::Text,
            FieldType::Tag => Kind::Tag,
            FieldType::Numeric => Kind::Numeric,
        };
        for (given, option) in [
            (field.separator.is_some(), "separator"),
            (field.weight.is_some(), "weight"),
            (field.case_sensitive, "case_sensitive"),
            (field.no_stem, "no_stem"),
            (field.with_suffix_trie, "with_suffix_trie"),
            (field.index_empty, "index_empty"),
            (field.analyzer.is_some(), "analyzer"),
            (!field.languages.is_empty(), "languages"),
        ] {
            if given {
                check_field_option(&field.name, kind, option)?;
            }
        }
    }
    Ok(())
}

/// The schema words of `fields`.
pub(super) fn schema_words(fields: &[IndexField]) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    for field in fields {
        out.push(field_name_word(&field.name, out.is_empty()));
        out.extend(field.words_after_name().into_iter().map(String::into_bytes));
    }
    out
}

/// An index to create: its name, the hashes it holds and its schema.
///
/// ```
/// use rations::engine::{IndexDefinition, IndexField};
///
/// let shop = IndexDefinition::new("shop")
///     .prefix("item:")
///     .field(IndexField::text("title"))
///     .field(IndexField::tag("cat"))
///     .field(IndexField::numeric("price").sortable());
/// # let _ = shop;
/// ```
#[derive(Clone, Debug, PartialEq)]
pub struct IndexDefinition {
    name: String,
    prefixes: Vec<String>,
    filter: String,
    default_score: Option<f64>,
    priority: i32,
    language: String,
    storage_options: Vec<StorageOption>,
    analyzers: Vec<(String, AnalyzerDef)>,
    fields: Vec<IndexField>,
}

impl IndexDefinition {
    /// An index with no fields yet; it holds every hash until a [`prefix`](Self::prefix) is
    /// given.
    pub fn new(name: &str) -> IndexDefinition {
        IndexDefinition {
            name: name.to_owned(),
            prefixes: Vec::new(),
            filter: String::new(),
            default_score: None,
            priority: 0,
            language: String::new(),
            storage_options: Vec::new(),
            analyzers: Vec::new(),
            fields: Vec::new(),
        }
    }

    /// Adds a key prefix: the index holds the hashes whose key starts with one of them.
    #[must_use]
    pub fn prefix(mut self, prefix: &str) -> IndexDefinition {
        self.prefixes.push(prefix.to_owned());
        self
    }

    /// A filter expression: only the hashes it is true for are indexed.
    #[must_use]
    pub fn filter(mut self, expression: &str) -> IndexDefinition {
        self.filter = expression.to_owned();
        self
    }

    /// The default score of the index's documents, from 0 to 1.
    #[must_use]
    pub fn default_score(mut self, score: f64) -> IndexDefinition {
        self.default_score = Some(score);
        self
    }

    /// The priority of the index, 0 without one: where a call names a key prefix
    /// ([`Rations::search_prefix`](super::Rations::search_prefix)) and several indexes can answer,
    /// the one with the highest priority does. It cannot be changed later.
    #[must_use]
    pub fn priority(mut self, priority: i32) -> IndexDefinition {
        self.priority = priority;
        self
    }

    /// The language of the index, `english` without one: the built-in analyzer of each text field that
    /// has no [`analyzer`](IndexField::analyzer), [`no_stem`](IndexField::no_stem) or
    /// [`languages`](IndexField::languages), also of a field that is added later. It is the name of a
    /// [language](crate::analyzer::Language) or a [dictionary](crate::analyzer::Dictionary), in any
    /// case; creating the index refuses any other. It cannot be changed later.
    ///
    /// ```
    /// use rations::db::Config;
    /// use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
    ///
    /// let engine = Rations::new(Config::default());
    /// let shop = IndexDefinition::new("shop").language("spanish").field(IndexField::text("title"));
    /// engine.create_index(&shop)?;
    /// engine.hash_set("item:1", &[("title", &b"zapatos rojos"[..])])?;
    /// assert_eq!(engine.search("shop", "zapato", &SearchOptions::new())?.total, 1);
    /// # Ok::<(), rations::Error>(())
    /// ```
    #[must_use]
    pub fn language(mut self, language: &str) -> IndexDefinition {
        self.language = language.to_owned();
        self
    }

    /// Adds a storage option, which Rations keeps and shows and does nothing else with.
    #[must_use]
    pub fn storage_option(mut self, option: StorageOption) -> IndexDefinition {
        self.storage_options.push(option);
        self
    }

    /// Defines a custom analyzer, which text fields name with [`IndexField::analyzer`]. Its name
    /// may not be a built-in's and may not be used twice; creating the index refuses an analyzer
    /// that [`AnalyzerDef::validate`] refuses.
    ///
    /// ```
    /// use rations::analyzer::{AnalyzerDef, Tokenizer};
    /// use rations::engine::{IndexDefinition, IndexField};
    ///
    /// let prefixes = AnalyzerDef { tokenizer: Tokenizer::EdgeNgram { min: 2, max: 5 }, filters: vec![] };
    /// let shop = IndexDefinition::new("shop")
    ///     .analyzer("prefixes", prefixes)
    ///     .field(IndexField::text("title").analyzer("prefixes"));
    /// # let _ = shop;
    /// ```
    #[must_use]
    pub fn analyzer(mut self, name: &str, definition: AnalyzerDef) -> IndexDefinition {
        self.analyzers.push((name.to_owned(), definition));
        self
    }

    /// Adds a field to the schema.
    #[must_use]
    pub fn field(mut self, field: IndexField) -> IndexDefinition {
        self.fields.push(field);
        self
    }

    /// The fields of the schema.
    pub(super) fn fields(&self) -> &[IndexField] {
        &self.fields
    }

    /// The words the definition parser reads for this definition. Creating an index from words
    /// and from a typed definition run the same parser, so they cannot differ.
    pub(super) fn words(&self) -> Vec<Vec<u8>> {
        let mut out = vec![
            "FT.CREATE".to_owned(),
            self.name.clone(),
            "ON".to_owned(),
            "HASH".to_owned(),
        ];
        if !self.prefixes.is_empty() {
            out.push("PREFIX".to_owned());
            out.push(self.prefixes.len().to_string());
            out.extend(self.prefixes.iter().cloned());
        }
        if !self.filter.is_empty() {
            out.push("FILTER".to_owned());
            out.push(self.filter.clone());
        }
        if !self.language.is_empty() {
            out.push("LANGUAGE".to_owned());
            out.push(self.language.clone());
        }
        if let Some(score) = self.default_score {
            out.push("SCORE".to_owned());
            out.push(score.to_string());
        }
        if self.priority != 0 {
            out.push("PRIORITY".to_owned());
            out.push(self.priority.to_string());
        }
        out.extend(self.storage_options.iter().map(|o| o.word().to_owned()));
        if !self.analyzers.is_empty() {
            out.push("ANALYZERS".to_owned());
            out.extend(analyzer_words(&self.analyzers));
        }
        out.push("SCHEMA".to_owned());
        let mut out: Vec<Vec<u8>> = out.into_iter().map(String::into_bytes).collect();
        out.extend(schema_words(&self.fields));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(words: Vec<Vec<u8>>) -> String {
        words
            .into_iter()
            .map(|w| String::from_utf8_lossy(&w).into_owned())
            .collect::<Vec<_>>()
            .join(" ")
    }

    #[test]
    fn a_definition_is_written_in_the_order_the_parser_reads() {
        let definition = IndexDefinition::new("shop")
            .prefix("a:")
            .prefix("b:")
            .filter("@n > 1")
            .language("english")
            .default_score(0.5)
            .storage_option(StorageOption::NoHl)
            .field(
                IndexField::text("title")
                    .alias("t")
                    .sortable()
                    .index_missing()
                    .weight(2.0),
            )
            .field(IndexField::tag("cat").separator('|'));
        assert_eq!(
            text(definition.words()),
            "FT.CREATE shop ON HASH PREFIX 2 a: b: FILTER @n > 1 LANGUAGE english SCORE 0.5 NOHL \
             SCHEMA title AS t TEXT WEIGHT 2 INDEXMISSING SORTABLE cat TAG SEPARATOR |"
        );
    }

    #[test]
    fn a_definition_with_analyzers_is_the_same_after_its_words_and_its_bytes() {
        use crate::analyzer::{AnalyzerDef, Filter, Tokenizer};
        use crate::index::{decode, encode, parse_create};

        let custom = |tokenizer, filters| AnalyzerDef { tokenizer, filters };
        let analyzers = vec![
            ("plain".to_owned(), custom(Tokenizer::Standard, vec![])),
            (
                "whole".to_owned(),
                custom(Tokenizer::Keyword, vec![Filter::Lowercase]),
            ),
            (
                "grams".to_owned(),
                custom(Tokenizer::Ngram { min: 2, max: 3 }, vec![Filter::Lowercase]),
            ),
            (
                "edges".to_owned(),
                custom(
                    Tokenizer::EdgeNgram { min: 1, max: 15 },
                    vec![
                        Filter::Lowercase,
                        Filter::EnglishStopwords,
                        Filter::EnglishStem,
                    ],
                ),
            ),
            (
                "split".to_owned(),
                custom(
                    Tokenizer::RegexSplit {
                        pattern: "[ -_]+ é".to_owned(),
                    },
                    vec![],
                ),
            ),
            (
                "caps".to_owned(),
                custom(
                    Tokenizer::RegexCapture {
                        pattern: "(\\w+)@(\\w+)".to_owned(),
                        group: 2,
                    },
                    vec![Filter::EnglishStem, Filter::EnglishStem],
                ),
            ),
        ];
        let mut definition = IndexDefinition::new("docs")
            .prefix("d:")
            .filter("@n > 1")
            .language("english")
            .default_score(0.5)
            .storage_option(StorageOption::NoHl)
            .field(IndexField::text("a").analyzer("grams").weight(2.0))
            .field(IndexField::text("b").no_stem())
            .field(IndexField::text("c").analyzer("english").sortable())
            .field(IndexField::text("d"))
            .field(IndexField::tag("t"))
            .field(IndexField::numeric("n"));
        for (name, analyzer) in &analyzers {
            definition = definition.analyzer(name, analyzer.clone());
        }
        let words = definition.words();
        let parsed = parse_create(&words).expect("the words parse");
        assert_eq!(parsed.analyzers, analyzers);
        let named: Vec<_> = parsed
            .attributes
            .iter()
            .map(|a| a.analyzer.as_deref())
            .collect();
        assert_eq!(
            named,
            [Some("grams"), None, Some("english"), None, None, None]
        );
        // The bytes a snapshot keeps read back to the same definition.
        assert_eq!(decode("docs", &encode(&parsed)), Some(parsed.clone()));
        // And the words are the same ones every time.
        assert_eq!(parse_create(&definition.words()).expect("again"), parsed);
        // A definition without a filter, or with none of the other options, round trips too.
        for (filter, extra) in [("", true), ("@n > 1", false), ("", false)] {
            let mut smaller = IndexDefinition::new("s")
                .analyzer("split", analyzers[4].1.clone())
                .field(IndexField::text("a").analyzer("split"));
            if !filter.is_empty() {
                smaller = smaller.filter(filter);
            }
            if extra {
                smaller = smaller
                    .default_score(0.25)
                    .storage_option(StorageOption::NoFreqs);
            }
            let parsed = parse_create(&smaller.words()).expect("parses");
            assert_eq!(parsed.analyzers.len(), 1);
            assert_eq!(
                decode("s", &encode(&parsed)),
                Some(parsed),
                "{filter:?} {extra}"
            );
        }
    }
}

//! Analyzers: the chain that turns a text into the terms an index stores and matches.
//!
//! An [`Analyzer`] is a built-in one: a [`Language`] by its name, such as `english` (split, lower
//! case, English [stopwords](crate::schema::STOPWORDS), and each word's English stem as an extra
//! term), `standard` (the same without the stem) or `keyword` (the whole value is one term). The
//! splitting and lower-casing are those of [`crate::schema`]; what differs from language to
//! language is in [`Language`]. [`Analyzer::analyze`] gives the [`Term`]s with their positions and
//! byte offsets.
//!
//! A **custom analyzer** is an [`AnalyzerDef`]: one [`Tokenizer`] and a list of [`Filter`]s that
//! run in the order listed. The built-ins are named definitions ([`Analyzer::definition`]), so
//! `english` is the `standard` tokenizer with `lowercase`, `english_stopwords`,
//! `fold_accents` and `english_stem`. The `regex_split` and `regex_capture` tokenizers take a pattern in the syntax
//! of the Rust `regex` crate.
//!
//! A [`CompiledAnalyzer`] is a definition ready to run on the values and the query words of a
//! field: it keeps its compiled pattern.
//!
//! ```
//! use rations::analyzer::Analyzer;
//!
//! let analyzer = Analyzer::from_name("english")?;
//! let texts: Vec<_> = analyzer.analyze(b"Running Shoes").into_iter().map(|t| t.text).collect();
//! assert_eq!(texts, [&b"running"[..], b"+run", b"shoes", b"+shoe"]);
//! # Ok::<(), rations::Error>(())
//! ```

mod accents;
mod dictionary;
#[cfg(any(feature = "japanese", feature = "korean"))]
mod files;
mod language;

use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;
use regex::bytes::{Regex, RegexBuilder};
use regex_syntax::ParserBuilder;

use crate::error::{Error, Result};
use crate::word_counts::{CountedToken, Occurrences};
pub(crate) use accents::fold_accents;
use dictionary::Files;

pub use dictionary::Dictionary;
#[doc(hidden)]
pub use dictionary::Features;
pub(crate) use language::mark_len;
pub use language::Language;

/// The names of the built-in analyzers, as [`Analyzer::from_name`] accepts them: `standard`,
/// `keyword` and the name of every [`Language`] and [`Dictionary`], also of one this build lacks.
pub const BUILTIN_NAMES: &[&str] = &[
    "english",
    "standard",
    "keyword",
    "spanish",
    "german",
    "french",
    "italian",
    "portuguese",
    "russian",
    "turkish",
    "arabic",
    "danish",
    "dutch",
    "finnish",
    "hungarian",
    "norwegian",
    "romanian",
    "swedish",
    "tamil",
    "chinese",
    "japanese",
    "korean",
];

/// The built-in names there were from the start. An index made before one of the others was added may
/// have a custom analyzer of that name, which it keeps.
const FIRST_NAMES: [&str; 3] = ["english", "standard", "keyword"];

/// A built-in analyzer: how a text becomes terms.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Analyzer {
    /// Split into words, lower case, drop the stopwords of the language, and add each word's stem in
    /// it (`+run` for `running`) as an extra term at the same position.
    Stemmed(Language),
    /// The same as [`English`](Analyzer::English) without the stems.
    Standard,
    /// The whole value is one term, unchanged.
    Keyword,
    /// Cut into words with a dictionary, in lower case.
    Dictionary(Dictionary),
}

/// One term an [`Analyzer`] makes of a text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Term {
    /// The term as it is stored: a lower-cased word, a `+stem`, or the whole value.
    pub text: Vec<u8>,
    /// The term's position among the words kept (a stopword takes none). A stem has the
    /// position of its word.
    pub position: u32,
    /// Where the term starts in the original text, in bytes.
    pub start: usize,
    /// Where the term ends in the original text (after its last byte).
    pub end: usize,
}

impl Analyzer {
    /// The words of an English text and their stems.
    #[allow(non_upper_case_globals)] // Read as the variants of the enum are.
    pub const English: Analyzer = Analyzer::Stemmed(Language::English);

    /// The built-in analyzer called `name`, one of [`BUILTIN_NAMES`].
    ///
    /// An unknown name is an [`Error::InvalidArgument`] that lists the built-in names. So is the name
    /// of an analyzer whose Cargo feature this build lacks, and of one whose dictionary is read from
    /// files (`japanese`, `korean`), with an error that says so: a database runs those, with the
    /// directory in its [`Config`](crate::db::Config::dictionary_dir).
    ///
    /// ```
    /// use rations::analyzer::Analyzer;
    ///
    /// assert_eq!(Analyzer::from_name("keyword")?, Analyzer::Keyword);
    /// let error = Analyzer::from_name("klingon").unwrap_err().to_string();
    /// assert!(error.contains("english") && error.contains("standard") && error.contains("keyword"));
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn from_name(name: &str) -> Result<Analyzer> {
        Analyzer::from_name_in(name, &Features::default())
    }

    /// [`from_name`](Analyzer::from_name) where only `features` can be used.
    #[doc(hidden)]
    pub fn from_name_in(name: &str, features: &Features) -> Result<Analyzer> {
        let analyzer = Analyzer::known(name).ok_or_else(|| {
            Error::InvalidArgument(format!(
                "unknown analyzer {name:?}; the built-in analyzers are {}",
                BUILTIN_NAMES.join(", ")
            ))
        })?;
        features.check(&analyzer.definition())?;
        Ok(analyzer)
    }

    /// The built-in analyzer called `name`, also one that this build lacks.
    pub(crate) fn known(name: &str) -> Option<Analyzer> {
        match name {
            "standard" => Some(Analyzer::Standard),
            "keyword" => Some(Analyzer::Keyword),
            _ => Language::from_name(name)
                .map(Analyzer::Stemmed)
                .or_else(|| Dictionary::from_name(name).map(Analyzer::Dictionary)),
        }
    }

    /// The analyzer's name, as [`from_name`](Analyzer::from_name) takes it.
    pub fn name(&self) -> &'static str {
        match self {
            Analyzer::Stemmed(language) => language.name(),
            Analyzer::Standard => "standard",
            Analyzer::Keyword => "keyword",
            Analyzer::Dictionary(dictionary) => dictionary.name(),
        }
    }

    /// The terms of `text`, in the order they stand.
    ///
    /// `standard` and the languages give each word kept (lower-cased, stopwords dropped) with its
    /// position, counted from 0 over the words kept, and its byte range in `text`; a language
    /// follows a word that has a stem in it with the `+stem` term at the same position and range.
    /// `keyword` gives one term, the whole value at position 0, and none for an empty
    /// value. A dictionary gives the shorter words inside a long one before it, at its position and
    /// each with its own byte range; one that is read from files gives none here, where no directory is
    /// named: [`Rations::analyze`](crate::engine::Rations::analyze) runs it.
    ///
    /// ```
    /// use rations::analyzer::Analyzer;
    ///
    /// let terms = Analyzer::Standard.analyze(b"The Quick fox");
    /// assert_eq!(terms.len(), 2);
    /// assert_eq!((terms[0].text.as_slice(), terms[0].position, terms[0].start, terms[0].end),
    ///            (&b"quick"[..], 0, 4, 9));
    /// assert_eq!(terms[1].position, 1);
    /// ```
    pub fn analyze(&self, text: &[u8]) -> Vec<Term> {
        self.definition().run(text)
    }

    /// The built-in analyzer as a named definition: the tokenizer and filters it is.
    ///
    /// A language is the `standard` tokenizer with `lowercase` and its own stopwords and stems;
    /// English also folds accents after stopwords and before stemming.
    /// `standard` is `english` without the stem; `keyword` is the `keyword` tokenizer with no
    /// filters. A dictionary is a tokenizer with `lowercase`.
    ///
    /// ```
    /// use rations::analyzer::{Analyzer, Filter, Tokenizer};
    ///
    /// let definition = Analyzer::Standard.definition();
    /// assert_eq!(definition.tokenizer, Tokenizer::Standard);
    /// assert_eq!(definition.filters, [Filter::Lowercase, Filter::EnglishStopwords, Filter::FoldAccents]);
    /// ```
    pub fn definition(&self) -> AnalyzerDef {
        match self {
            Analyzer::Stemmed(language) => {
                let mut filters = vec![Filter::Lowercase, Filter::Stopwords(*language)];
                if *language == Language::English {
                    filters.push(Filter::FoldAccents);
                }
                filters.push(Filter::Stem(*language));
                AnalyzerDef {
                    tokenizer: Tokenizer::Standard,
                    filters,
                }
            }
            Analyzer::Standard => AnalyzerDef {
                tokenizer: Tokenizer::Standard,
                filters: vec![
                    Filter::Lowercase,
                    Filter::EnglishStopwords,
                    Filter::FoldAccents,
                ],
            },
            Analyzer::Keyword => AnalyzerDef {
                tokenizer: Tokenizer::Keyword,
                filters: Vec::new(),
            },
            Analyzer::Dictionary(dictionary) => AnalyzerDef {
                tokenizer: Tokenizer::Dictionary(*dictionary),
                filters: vec![Filter::Lowercase],
            },
        }
    }
}

/// The largest `max` of an [`Tokenizer::Ngram`] or [`Tokenizer::EdgeNgram`]: a wider range
/// multiplies the size of the index.
pub const MAX_GRAM_SIZE: u32 = 15;

/// The characters of one word that a [`Tokenizer::Ngram`] or [`Tokenizer::EdgeNgram`] cuts into
/// grams; the rest of a longer word gives none. It bounds the terms, and with them the time and
/// memory, that one long word costs.
pub const MAX_GRAM_WORD_LEN: usize = 256;

/// The longest pattern of a [`Tokenizer::RegexSplit`] or [`Tokenizer::RegexCapture`], in bytes.
pub const MAX_PATTERN_LEN: usize = 1000;

/// The longest text [`Rations::analyze`](crate::engine::Rations::analyze) takes, in bytes (64 KiB).
pub const MAX_ANALYZE_LEN: usize = 64 * 1024;

/// The longest `words` a [`TextQuery`](crate::engine::TextQuery) takes, in bytes (4 KiB): a gram
/// analyzer makes many terms of each letter, and a search looks for every one of them.
pub const MAX_TEXT_LEN: usize = 4 * 1024;

/// What cuts a text into terms, the first step of an [`AnalyzerDef`].
///
/// A tokenizer is plain data (it keeps a regex pattern as text, not compiled), so an
/// [`AnalyzerDef`] can be cloned, compared and hashed. The compiled pattern is kept in a small
/// process-wide cache keyed by the pattern text.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Tokenizer {
    /// Split into words at white space, the punctuation separators and the marks (an escaped separator
    /// stays in its word). Case is kept and no stopword is dropped: the filters do that.
    Standard,
    /// The whole value is one term.
    Keyword,
    /// Every run of `min` to `max` characters inside each word: `se, ea, ar, rc, ch, sea,
    /// ear, arc, rch` for `search` with `min` 2 and `max` 3 (all grams of one size, then the
    /// next size). A word shorter than `min` characters gives nothing. A word that is not
    /// valid UTF-8 cannot be cut by characters and gives nothing.
    ///
    /// Only the first [`MAX_GRAM_WORD_LEN`] characters of a word are cut, counted before the
    /// filters run, in a stored value and in a query word alike: no gram holds a later
    /// character, and a longer query word finds what its first characters find. The grams of a
    /// cut word still have the byte range of the whole word.
    ///
    /// ```
    /// use rations::analyzer::{AnalyzerDef, Tokenizer, MAX_GRAM_WORD_LEN};
    ///
    /// let definition = AnalyzerDef { tokenizer: Tokenizer::Ngram { min: 1, max: 1 }, filters: vec![] };
    /// let terms = definition.analyze("a".repeat(1000).as_bytes())?;
    /// assert_eq!(terms.len(), MAX_GRAM_WORD_LEN);
    /// assert_eq!(terms[0].end, 1000);
    /// # Ok::<(), rations::Error>(())
    /// ```
    Ngram {
        /// The shortest gram, in characters; at least 1.
        min: u32,
        /// The longest gram, in characters; at least `min` and at most [`MAX_GRAM_SIZE`].
        max: u32,
    },
    /// The same as [`Ngram`](Tokenizer::Ngram) but only the grams that start at the start of
    /// the word: `se, sea, sear` for `search` with `min` 2 and `max` 4.
    EdgeNgram {
        /// The shortest gram, in characters; at least 1.
        min: u32,
        /// The longest gram, in characters; at least `min` and at most [`MAX_GRAM_SIZE`].
        max: u32,
    },
    /// The text between the matches of `pattern` are the terms: `[-_/]+` cuts `a-b_c/d` into
    /// `a, b, c, d`. An empty piece (a match at the start or end of the text, or two matches
    /// side by side) is no term.
    ///
    /// `pattern` is in the syntax of the Rust [`regex`](https://docs.rs/regex) crate (no
    /// look-around, no back-references; Unicode on). It is at most [`MAX_PATTERN_LEN`]
    /// bytes, must compile, and must not match the empty string: [`AnalyzerDef::validate`]
    /// refuses every pattern whose shortest match is empty, such as `a*`, `^`, `\b` or
    /// `(?-u:\b)`.
    ///
    /// **Cost:** the time has no limit. One match takes time linear in the text, but the tokenizer
    /// finds all the matches, which takes at worst time quadratic in the text: `a[^b]*b|a` on a
    /// long run of `a` reads to the end of the text for every `a`, which takes seconds on 64 KiB.
    /// Keep patterns simple where values are long.
    RegexSplit {
        /// The pattern whose matches separate the terms.
        pattern: String,
    },
    /// Each match of `group` of `pattern` is a term: `(\w+)@(\w+)\.com` with `group` 2 gives the
    /// domain of every address. Group 0 is the whole match. A match where the group took no part
    /// or took an empty text gives no term.
    ///
    /// The pattern follows the rules of [`RegexSplit`](Tokenizer::RegexSplit); `group` must be
    /// a group the pattern has. The cost is the same too: at worst time quadratic in the text.
    RegexCapture {
        /// The pattern to find.
        pattern: String,
        /// The capture group whose text is the term; 0 is the whole match.
        group: u32,
    },
    /// The words that a dictionary finds in the text, and the shorter words inside a long one, each
    /// with its own byte range and those with the position of the long word.
    Dictionary(Dictionary),
}

/// A step that rewrites or drops the terms the tokenizer made, in the order listed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Filter {
    /// Lower-case every term (Unicode for valid UTF-8, ASCII otherwise). `I` becomes `ı` and `İ`
    /// becomes `i` when the first language other than English that the filters name is Turkish.
    Lowercase,
    /// Drop every term that is a stopword of the language, in any case.
    Stopwords(Language),
    /// After every term that has a stem in the language, add the stem as a term `+stem` with the
    /// position and byte range of that term (a term too short for the language, for English under 4
    /// bytes, or not valid UTF-8 has none). The stemmer expects lower case, so list `lowercase`
    /// before it. A second stem filter adds nothing: a term that has its stem is not stemmed again.
    Stem(Language),
    /// Remove Latin accents and expand letters such as `ß` to `ss`, preserving case and byte ranges.
    FoldAccents,
}

#[allow(non_upper_case_globals)] // Read as the variants of the enum are.
impl Filter {
    /// Drop every term that is an English [stopword](crate::schema::STOPWORDS), in any case.
    pub const EnglishStopwords: Filter = Filter::Stopwords(Language::English);
    /// Add the English stem of every term that has one.
    pub const EnglishStem: Filter = Filter::Stem(Language::English);
}

/// A custom analyzer: a [`Tokenizer`] and the [`Filter`]s that run on its terms in order.
///
/// The positions of the terms that are left count from 0 over the words that still have a
/// term: a word whose terms were all dropped takes no position, so `english` gives no
/// position to a stopword. All grams of a word, and a stem, have the position and the byte
/// range of their word. With [`Tokenizer::Dictionary`], a word inside a longer one has the position
/// of the long one, and the second reading of a Korean word (`오다`, a noun or a verb) that of the first.
///
/// ```
/// use rations::analyzer::{AnalyzerDef, Filter, Tokenizer};
///
/// let definition = AnalyzerDef {
///     tokenizer: Tokenizer::EdgeNgram { min: 2, max: 4 },
///     filters: vec![Filter::Lowercase],
/// };
/// let terms: Vec<_> = definition.analyze(b"Search")?.into_iter().map(|t| t.text).collect();
/// assert_eq!(terms, [&b"se"[..], b"sea", b"sear"]);
/// // A gram size the index cannot afford is refused.
/// let wide = AnalyzerDef { tokenizer: Tokenizer::Ngram { min: 1, max: 16 }, filters: vec![] };
/// assert!(wide.validate().is_err());
/// # Ok::<(), rations::Error>(())
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AnalyzerDef {
    /// The tokenizer that makes the first terms.
    pub tokenizer: Tokenizer,
    /// The filters, applied to the terms one after the other in this order.
    pub filters: Vec<Filter>,
}

/// Which analyzer a call runs, as [`Rations::analyze`](crate::engine::Rations::analyze) takes it.
///
/// ```
/// use rations::analyzer::{AnalyzerDef, AnalyzerRef, Filter, Tokenizer};
///
/// let builtin = AnalyzerRef::Builtin("english".to_owned());
/// let of_index = AnalyzerRef::Index { index: "shop".to_owned(), name: "prefixes".to_owned() };
/// let inline = AnalyzerRef::Inline(AnalyzerDef {
///     tokenizer: Tokenizer::EdgeNgram { min: 2, max: 4 },
///     filters: vec![Filter::Lowercase],
/// });
/// # let _ = (builtin, of_index, inline);
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum AnalyzerRef {
    /// A built-in analyzer by its name, one of [`BUILTIN_NAMES`].
    Builtin(String),
    /// An analyzer by the name a text field of an index gives it: a custom analyzer of the
    /// index or a built-in one.
    Index {
        /// The index, by name or alias.
        index: String,
        /// The name of the analyzer.
        name: String,
    },
    /// A definition given in place; no index needs to have it.
    Inline(AnalyzerDef),
}

/// A term while the filters run.
struct Raw {
    text: Vec<u8>,
    position: u32,
    start: usize,
    end: usize,
    /// A `+stem` added by [`Filter::Stem`].
    stem: bool,
    /// The term is all of its word; `false` for a gram or a shorter word that is a part of it.
    whole: bool,
    /// The number of the tokenizer's term it comes from: a stem has the one of its word.
    source: usize,
    /// What the text has where a gram was cut from a word whose accents were already folded, as
    /// long as [`Filter::FoldAccents`] has not run: the stopwords before it are looked up by this.
    written: Option<Vec<u8>>,
    /// A stopword filter kept it only for its accent: without one it would have been dropped.
    kept_by_accent: bool,
}

impl From<Raw> for Term {
    fn from(term: Raw) -> Term {
        Term {
            text: term.text,
            position: term.position,
            start: term.start,
            end: term.end,
        }
    }
}

/// A word whose accents were folded before its grams are cut.
struct FoldedWord<'a> {
    /// The word as the text has it.
    word: &'a [u8],
    /// The word with its accents folded.
    text: Vec<u8>,
    /// Where each letter of the word, with its marks, ends in `text` and in `word`.
    ends: Vec<(usize, usize)>,
}

impl FoldedWord<'_> {
    /// The letters of the word that the bytes `start..end` of the folded text come from, if they
    /// are written differently. A half of a letter that was folded to two has all of it.
    fn written(&self, start: usize, end: usize) -> Option<Vec<u8>> {
        let first = self.ends.partition_point(|(folded, _)| *folded <= start);
        let last = self.ends.partition_point(|(folded, _)| *folded < end);
        let from = match first {
            0 => 0,
            _ => self.ends.get(first - 1)?.1,
        };
        let to = self.ends.get(last).map_or(self.word.len(), |ends| ends.1);
        let written = self.word.get(from..to)?;
        (self.text.get(start..end) != Some(written)).then(|| written.to_vec())
    }
}

/// What a tokenizer reads: a stored value, or one word of a query.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Input {
    /// A value: the tokenizers that work on words split it first.
    Value,
    /// One word of a query, its escapes undone: only the marks of a language split it again.
    Word,
}

impl AnalyzerDef {
    /// Checks the definition: a gram tokenizer needs `1 <= min <= max <=` [`MAX_GRAM_SIZE`]; a
    /// regex tokenizer needs a pattern of at most [`MAX_PATTERN_LEN`] bytes that compiles, does
    /// not match the empty string (see [`Tokenizer::RegexSplit`]) and, for a capture, has the
    /// `group`; and this build must have the [dictionary](Tokenizer::Dictionary) in it. One that is read
    /// from files is refused: only a database knows where they are.
    ///
    /// The error is an [`Error::InvalidArgument`] that says what is wrong.
    ///
    /// ```
    /// use rations::analyzer::{AnalyzerDef, Tokenizer};
    ///
    /// let bad = AnalyzerDef { tokenizer: Tokenizer::Ngram { min: 3, max: 2 }, filters: vec![] };
    /// assert!(bad.validate().unwrap_err().to_string().contains("smaller than"));
    ///
    /// let empty = AnalyzerDef {
    ///     tokenizer: Tokenizer::RegexSplit { pattern: "a*".to_string() },
    ///     filters: vec![],
    /// };
    /// assert!(empty.validate().unwrap_err().to_string().contains("empty string"));
    /// ```
    pub fn validate(&self) -> Result<()> {
        Features::default().check(self)?;
        self.check_rules()
    }

    /// The checks of [`validate`](AnalyzerDef::validate) that do not depend on the build.
    pub(crate) fn check_rules(&self) -> Result<()> {
        self.check_limits()?;
        match &self.tokenizer {
            Tokenizer::RegexSplit { pattern } => {
                checked_regex("regex_split", pattern, None).map(|_| ())
            }
            Tokenizer::RegexCapture { pattern, group } => {
                checked_regex("regex_capture", pattern, Some(*group)).map(|_| ())
            }
            Tokenizer::Standard
            | Tokenizer::Keyword
            | Tokenizer::Ngram { .. }
            | Tokenizer::EdgeNgram { .. }
            | Tokenizer::Dictionary(_) => Ok(()),
        }
    }

    /// The checks of [`validate`](AnalyzerDef::validate) that compile no pattern: the gram
    /// sizes and the length of a pattern.
    pub(crate) fn check_limits(&self) -> Result<()> {
        let (kind, min, max) = match &self.tokenizer {
            Tokenizer::Ngram { min, max } => ("ngram", *min, *max),
            Tokenizer::EdgeNgram { min, max } => ("edge_ngram", *min, *max),
            Tokenizer::RegexSplit { pattern } => {
                return check_pattern_len("regex_split", pattern);
            }
            Tokenizer::RegexCapture { pattern, .. } => {
                return check_pattern_len("regex_capture", pattern);
            }
            Tokenizer::Standard | Tokenizer::Keyword | Tokenizer::Dictionary(_) => return Ok(()),
        };
        if min < 1 {
            return Err(Error::InvalidArgument(format!(
                "{kind} min must be at least 1, got {min}"
            )));
        }
        if max < min {
            return Err(Error::InvalidArgument(format!(
                "{kind} max {max} is smaller than min {min}"
            )));
        }
        if max > MAX_GRAM_SIZE {
            return Err(Error::InvalidArgument(format!(
                "{kind} max {max} is larger than the limit of {MAX_GRAM_SIZE}"
            )));
        }
        Ok(())
    }

    /// Checks the name of a custom analyzer: it may not be the name of a built-in analyzer.
    ///
    /// ```
    /// use rations::analyzer::AnalyzerDef;
    ///
    /// assert!(AnalyzerDef::check_name("titles").is_ok());
    /// assert!(AnalyzerDef::check_name("english").unwrap_err().to_string().contains("built-in"));
    /// ```
    pub fn check_name(name: &str) -> Result<()> {
        Self::check_name_in(BUILTIN_NAMES, name)
    }

    /// [`check_name`](AnalyzerDef::check_name) for an analyzer of an index that exists: a name that
    /// became a built-in one later is still its own.
    pub(crate) fn check_stored_name(name: &str) -> Result<()> {
        Self::check_name_in(&FIRST_NAMES, name)
    }

    fn check_name_in(taken: &[&str], name: &str) -> Result<()> {
        if taken.contains(&name) {
            return Err(Error::InvalidArgument(format!(
                "custom analyzer name {name:?} is a built-in analyzer ({}); choose another name",
                BUILTIN_NAMES.join(", ")
            )));
        }
        Ok(())
    }

    /// The terms of `text`: the tokenizer's terms after every filter, in the order they stand,
    /// with their positions and byte ranges (see [`AnalyzerDef`]).
    ///
    /// A definition that [`validate`](AnalyzerDef::validate) refuses is an error here too.
    ///
    /// ```
    /// use rations::analyzer::{AnalyzerDef, Filter, Tokenizer};
    ///
    /// let definition = AnalyzerDef {
    ///     tokenizer: Tokenizer::Ngram { min: 2, max: 3 },
    ///     filters: vec![],
    /// };
    /// assert_eq!(definition.analyze(b"search")?.len(), 9);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn analyze(&self, text: &[u8]) -> Result<Vec<Term>> {
        self.validate()?;
        Ok(self.run(text))
    }

    /// Runs the definition on `text`; a gram size that [`validate`](AnalyzerDef::validate)
    /// would refuse gives no grams.
    fn run(&self, text: &[u8]) -> Vec<Term> {
        self.filtered(self.tokenize(self.regex().as_deref(), None, text, Input::Value))
            .into_iter()
            .map(Term::from)
            .collect()
    }

    /// `terms` after every filter, with positions that count the words that still have a term.
    fn filtered(&self, mut terms: Vec<Raw>) -> Vec<Raw> {
        for filter in &self.filters {
            terms = filter.apply(terms, self.language());
        }
        let mut dense = 0u32;
        let mut last: Option<u32> = None;
        for term in &mut terms {
            if last.is_some_and(|p| p != term.position) {
                dense = dense.saturating_add(1);
            }
            last = Some(term.position);
            term.position = dense;
        }
        terms
    }

    /// Whether the filters make the same of a gram whatever grams stand next to it, so that a
    /// repeated one adds nothing. Not so when a term is stemmed again after a filter rewrote it: it
    /// is left as it is if the next term is a stem ([`Filter::Stem`]), even that of a gram
    /// that was dropped.
    fn reads_each_term_alone(&self) -> bool {
        let mut stemmed_again = self
            .filters
            .iter()
            .skip_while(|filter| !matches!(filter, Filter::Stem(_)))
            .skip_while(|filter| !matches!(filter, Filter::Lowercase | Filter::FoldAccents));
        !stemmed_again.any(|filter| matches!(filter, Filter::Stem(_)))
    }

    /// The language whose words the tokenizer cuts and whose lower case is used: the first one the
    /// filters name that is not English, else English. English cuts as the indexes made before
    /// there were others expect.
    fn language(&self) -> Language {
        self.filters
            .iter()
            .filter_map(|filter| match filter {
                Filter::Lowercase | Filter::FoldAccents => None,
                Filter::Stopwords(language) | Filter::Stem(language) => Some(*language),
            })
            .find(|language| *language != Language::English)
            .unwrap_or(Language::English)
    }

    /// `word` as a gram tokenizer cuts it when the chain folds an accent in it, else `None`.
    /// A letter may be folded to two, so it is folded before the grams are cut: `straße` has
    /// the grams of `strasse`. The lower case is applied too where its filter stands first.
    fn folded_before_cutting<'a>(&self, word: &'a [u8]) -> Option<FoldedWord<'a>> {
        if word.is_ascii() || !self.filters.contains(&Filter::FoldAccents) {
            return None;
        }
        let word = std::str::from_utf8(word).ok()?;
        let text = self.rewritten(word.as_bytes(), true);
        if text == self.rewritten(word.as_bytes(), false) {
            return None;
        }
        let mut ends = Vec::new();
        let (mut folded, mut written) = (0, 0);
        for letter in accents::letters(word) {
            folded += self.rewritten(letter.as_bytes(), true).len();
            written += letter.len();
            ends.push((folded, written));
        }
        Some(FoldedWord {
            word: word.as_bytes(),
            text,
            ends,
        })
    }

    /// `text` after the filters that rewrite letters, those that fold accents only with `fold`.
    fn rewritten(&self, text: &[u8], fold: bool) -> Vec<u8> {
        let language = self.language();
        let mut text = text.to_vec();
        for filter in &self.filters {
            match filter {
                Filter::Lowercase => text = language.lower(&text),
                Filter::FoldAccents if fold => fold_accents(&mut text),
                Filter::FoldAccents | Filter::Stopwords(_) | Filter::Stem(_) => {}
            }
        }
        text
    }

    /// Whether the tokenizer works on words, and not on the whole text.
    fn cuts_words(&self) -> bool {
        matches!(
            self.tokenizer,
            Tokenizer::Standard | Tokenizer::Ngram { .. } | Tokenizer::EdgeNgram { .. }
        )
    }

    /// Whether the tokenizer works on words, and makes none of `word`, which is not empty: it has
    /// only marks that separate words in the [language](AnalyzerDef::language), or nothing that a
    /// dictionary keeps.
    fn only_marks(&self, files: Option<&Files>, word: &[u8]) -> bool {
        if let Tokenizer::Dictionary(dictionary) = self.tokenizer {
            return dictionary.drops(files, word);
        }
        self.cuts_words() && !word.is_empty() && self.language().cut_word(word).is_empty()
    }

    /// The compiled pattern of a regex tokenizer, from the cache; `None` for any other
    /// tokenizer and for a pattern that [`validate`](AnalyzerDef::validate) would refuse.
    fn regex(&self) -> Option<Arc<Regex>> {
        match &self.tokenizer {
            Tokenizer::RegexSplit { pattern } => checked_regex("regex_split", pattern, None).ok(),
            Tokenizer::RegexCapture { pattern, group } => {
                checked_regex("regex_capture", pattern, Some(*group)).ok()
            }
            Tokenizer::Standard
            | Tokenizer::Keyword
            | Tokenizer::Ngram { .. }
            | Tokenizer::EdgeNgram { .. }
            | Tokenizer::Dictionary(_) => None,
        }
    }

    /// The terms the tokenizer makes, before any filter; `regex` is what
    /// [`regex`](AnalyzerDef::regex) gives, and `files` the dictionary if it is read from files.
    fn tokenize(
        &self,
        regex: Option<&Regex>,
        files: Option<&Files>,
        text: &[u8],
        input: Input,
    ) -> Vec<Raw> {
        let raw = |text: Vec<u8>, position, start, end| Raw {
            text,
            position,
            start,
            end,
            stem: false,
            whole: true,
            source: 0,
            written: None,
            kept_by_accent: false,
        };
        let words = || match input {
            Input::Value => self.language().cut(text),
            Input::Word => self.language().cut_word(text),
        };
        let mut terms = match &self.tokenizer {
            Tokenizer::Keyword => {
                if text.is_empty() {
                    Vec::new()
                } else {
                    vec![raw(text.to_vec(), 0, 0, text.len())]
                }
            }
            Tokenizer::Standard => words()
                .into_iter()
                .map(|span| raw(span.word, span.position, span.start, span.end))
                .collect(),
            Tokenizer::Ngram { min, max } | Tokenizer::EdgeNgram { min, max } => {
                let edge = matches!(self.tokenizer, Tokenizer::EdgeNgram { .. });
                let (min, max) = ((*min).max(1) as usize, (*max).min(MAX_GRAM_SIZE) as usize);
                let mut grams = Vec::new();
                for span in words() {
                    let folded = self.folded_before_cutting(&span.word);
                    let word = folded.as_ref().map_or(&span.word, |folded| &folded.text);
                    let Ok(word) = std::str::from_utf8(word) else {
                        continue;
                    };
                    // Byte offsets of the characters, and the end: a gram is a slice of
                    // them, so it never cuts a character. Those past the limit are left out;
                    // a gram of a cut word is never `whole`, as the limit is above any size.
                    let cuts: Vec<usize> = word
                        .char_indices()
                        .map(|(at, _)| at)
                        .chain(std::iter::once(word.len()))
                        .take(MAX_GRAM_WORD_LEN + 1)
                        .collect();
                    let chars = cuts.len() - 1;
                    // A long word has few distinct grams next to all of them (`abab…` has two of
                    // each size), and a query asks for each once.
                    let once = input == Input::Word && self.reads_each_term_alone();
                    let mut seen = HashSet::new();
                    for size in min..=max.min(chars) {
                        let firsts = if edge { 1 } else { chars - size + 1 };
                        for from in 0..firsts {
                            let (start, end) = (cuts[from], cuts[from + size]);
                            let gram = &word.as_bytes()[start..end];
                            let written = folded.as_ref().and_then(|f| f.written(start, end));
                            if once && !seen.insert((gram, written.clone())) {
                                continue;
                            }
                            grams.push(Raw {
                                written,
                                whole: size == chars,
                                ..raw(gram.to_vec(), span.position, span.start, span.end)
                            });
                        }
                    }
                }
                grams
            }
            Tokenizer::Dictionary(dictionary) => dictionary
                .cut(files, text)
                .into_iter()
                .map(|word| Raw {
                    whole: word.whole,
                    ..raw(word.text, word.position, word.start, word.end)
                })
                .collect(),
            // A pattern that `validate` would refuse gives no terms.
            Tokenizer::RegexSplit { .. } => {
                let Some(regex) = regex else {
                    return Vec::new();
                };
                let mut pieces = Vec::new();
                let mut from = 0;
                for found in regex.find_iter(text) {
                    pieces.push((from, found.start()));
                    from = found.end();
                }
                pieces.push((from, text.len()));
                pieces
                    .into_iter()
                    .filter(|(start, end)| start < end)
                    .enumerate()
                    .map(|(position, (start, end))| {
                        raw(text[start..end].to_vec(), position as u32, start, end)
                    })
                    .collect()
            }
            Tokenizer::RegexCapture { group, .. } => {
                let Some(regex) = regex else {
                    return Vec::new();
                };
                regex
                    .captures_iter(text)
                    .filter_map(|captures| captures.get(*group as usize))
                    .filter(|found| !found.is_empty())
                    .enumerate()
                    .map(|(position, found)| {
                        raw(
                            found.as_bytes().to_vec(),
                            position as u32,
                            found.start(),
                            found.end(),
                        )
                    })
                    .collect()
            }
        };
        for (source, term) in terms.iter_mut().enumerate() {
            term.source = source;
        }
        terms
    }
}

/// An [`AnalyzerDef`] ready to run on the values and the query words of a field.
///
/// It keeps its compiled pattern, so a field compiles its pattern once, however many values and
/// searches it runs on. Two are equal when their definitions are.
///
/// ```
/// use rations::analyzer::{AnalyzerDef, CompiledAnalyzer, Tokenizer};
///
/// let definition = AnalyzerDef {
///     tokenizer: Tokenizer::RegexSplit { pattern: "[-_]+".to_string() },
///     filters: vec![],
/// };
/// let analyzer = CompiledAnalyzer::new(definition.clone())?;
/// assert_eq!(analyzer.definition(), &definition);
/// assert_eq!(analyzer.analyze(b"abc-123_x").len(), 3);
/// # Ok::<(), rations::Error>(())
/// ```
#[derive(Clone, Debug)]
pub struct CompiledAnalyzer {
    definition: AnalyzerDef,
    /// What [`AnalyzerDef::regex`] gives, once asked for.
    regex: OnceLock<Option<Arc<Regex>>>,
    /// The dictionary, if it is read from files.
    files: Option<Arc<Files>>,
}

impl PartialEq for CompiledAnalyzer {
    fn eq(&self, other: &Self) -> bool {
        self.definition == other.definition
    }
}

impl Eq for CompiledAnalyzer {}

impl Hash for CompiledAnalyzer {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.definition.hash(state);
    }
}

/// One term of a query word: the documents that hold any of these tokens have it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct QueryTerm {
    /// The position of the part of the word it comes from (a regex tokenizer cuts a word into
    /// several).
    pub(crate) position: u32,
    /// The term, its other readings when a dictionary gives some, and its `+stem` when it has one.
    pub(crate) any: Vec<Vec<u8>>,
    /// How many of [`any`](QueryTerm::any) are no stems; they stand first. None if a filter dropped the
    /// term after it was stemmed.
    pub(crate) words: usize,
}

impl QueryTerm {
    /// Whether the form `i` of [`any`](QueryTerm::any) is a stem, and not the term as written.
    pub(crate) fn is_stem(&self, i: usize) -> bool {
        i >= self.words
    }
}

/// `terms`, each kept once, where it first stands.
fn distinct(terms: Vec<QueryTerm>) -> Vec<QueryTerm> {
    let mut seen = HashSet::new();
    let first: Vec<bool> = terms.iter().map(|term| seen.insert(term)).collect();
    terms
        .into_iter()
        .zip(first)
        .filter_map(|(term, first)| first.then_some(term))
        .collect()
}

/// What an analyzer makes of one word of a query.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum QueryWord {
    /// The filters dropped it, as a stopword, or it has no word at all, as `¿`: the query goes on
    /// without it.
    Dropped,
    /// The terms a document must have, every one of them; none at all (a word shorter than the
    /// smallest gram) is a word that no document has.
    Terms(Vec<QueryTerm>),
}

impl CompiledAnalyzer {
    /// Checks the definition ([`AnalyzerDef::validate`]) and makes it ready to run.
    pub fn new(definition: AnalyzerDef) -> Result<CompiledAnalyzer> {
        definition.validate()?;
        Ok(CompiledAnalyzer::unchecked(
            definition,
            &Features::default(),
        ))
    }

    /// [`new`](CompiledAnalyzer::new) with what `features` has.
    #[doc(hidden)]
    pub fn new_in(definition: AnalyzerDef, features: &Features) -> Result<CompiledAnalyzer> {
        definition.check_rules()?;
        features.check(&definition)?;
        Ok(CompiledAnalyzer::unchecked(definition, features))
    }

    /// A definition that was checked before: its pattern is compiled when it first runs.
    pub(crate) fn unchecked(definition: AnalyzerDef, features: &Features) -> CompiledAnalyzer {
        CompiledAnalyzer {
            files: features.files_of(&definition),
            definition,
            regex: OnceLock::new(),
        }
    }

    /// This analyzer with the dictionary that `features` has for it; `None` if it has what it needs.
    pub(crate) fn with_dictionary(&self, features: &Features) -> Option<CompiledAnalyzer> {
        let files = features.files_of(&self.definition)?;
        let same = |own: &Arc<Files>| Arc::ptr_eq(own, &files);
        (!self.files.as_ref().is_some_and(same)).then(|| CompiledAnalyzer {
            files: Some(files),
            ..self.clone()
        })
    }

    /// The definition it runs.
    pub fn definition(&self) -> &AnalyzerDef {
        &self.definition
    }

    /// The terms of a value, as [`AnalyzerDef::analyze`] gives them.
    pub fn analyze(&self, text: &[u8]) -> Vec<Term> {
        self.raw(text).into_iter().map(Term::from).collect()
    }

    fn tokenize(&self, text: &[u8], input: Input) -> Vec<Raw> {
        let regex = self.regex.get_or_init(|| self.definition.regex());
        self.definition
            .tokenize(regex.as_deref(), self.files.as_deref(), text, input)
    }

    fn raw(&self, text: &[u8]) -> Vec<Raw> {
        self.definition.filtered(self.tokenize(text, Input::Value))
    }

    /// The terms of a value at each position. With `verbatim` a position without a word as
    /// written (a filter dropped the word after it was stemmed) is left out and not counted.
    pub(crate) fn positions(&self, text: &[u8], verbatim: bool) -> Vec<(u32, Vec<Vec<u8>>)> {
        let terms = self.raw(text);
        terms
            .chunk_by(|a, b| a.position == b.position)
            .filter(|word| !verbatim || word.iter().any(|term| !term.stem))
            .zip(0u32..)
            .map(|(word, position)| (position, word.iter().map(|t| t.text.clone()).collect()))
            .collect()
    }

    /// How many words of a value have a term: its length in scores.
    pub(crate) fn word_count(&self, text: &[u8]) -> u64 {
        // The positions are dense and rise.
        self.raw(text)
            .last()
            .map_or(0, |term| u64::from(term.position) + 1)
    }

    /// The terms of a value as they stand, a repeated one each time, each as the word or the stem
    /// it is, and the value's length in scores: each position is one word.
    pub(crate) fn occurrences(&self, text: &[u8]) -> (Vec<CountedToken>, u32) {
        let terms = self.raw(text);
        let length = terms.last().map_or(0, |t| t.position.saturating_add(1));
        let occurs = |stem| match stem {
            true => Occurrences::STEM,
            false => Occurrences::WORD,
        };
        let terms = terms.into_iter().map(|t| (t.text, occurs(t.stem)));
        (terms.collect(), length)
    }

    /// What one word of a query (its escapes undone) looks for. A gram tokenizer looks for the
    /// gram the word equals: that gram holds every shorter gram of the word, so it alone says
    /// that they are all there, and so does a word of a dictionary for the shorter ones inside it. A word longer than the largest gram equals none: its
    /// [largest grams](CompiledAnalyzer::largest_grams) are looked for, or all of them. With
    /// `verbatim` a stem is not looked for.
    pub(crate) fn query_word(&self, word: &[u8], verbatim: bool) -> QueryWord {
        if self.definition.only_marks(self.files.as_deref(), word) {
            return QueryWord::Dropped;
        }
        match self.largest_grams(word, verbatim) {
            Some(terms) => QueryWord::Terms(terms),
            None => self.every_term(word, verbatim),
        }
    }

    /// For a word longer than the largest gram of a gram tokenizer: its distinct grams of that
    /// size. Every shorter gram lies inside one of them, so the documents that hold these are the
    /// ones that hold every gram. `None` where that does not follow from the terms the filters
    /// make, and for any other word:
    ///
    /// - a mark of the language cuts the word in parts, and one may be shorter than that size;
    /// - a dropped gram (a stopword) says nothing of the grams inside it;
    /// - a gram that is also found by its stem may be another gram in the document, and so may one
    ///   that starts with `+`, as a stem does;
    /// - lower case writes a `σ` by what stands next to it and makes two characters of `İ`, so a
    ///   gram with one of those may come from a word whose shorter grams are written differently;
    /// - accent folding can remove decomposed marks or expand letters across gram boundaries.
    fn largest_grams(&self, word: &[u8], verbatim: bool) -> Option<Vec<QueryTerm>> {
        let (tokenizer, max) = match self.definition.tokenizer {
            Tokenizer::Ngram { max, .. } => (Tokenizer::Ngram { min: max, max }, max),
            Tokenizer::EdgeNgram { max, .. } => (Tokenizer::EdgeNgram { min: max, max }, max),
            _ => return None,
        };
        // No longer than the largest gram, or no text to cut.
        std::str::from_utf8(word).ok()?.chars().nth(max as usize)?;
        let folds_accents = self.has(Filter::FoldAccents);
        if self.definition.language().has_mark(word) || (folds_accents && !word.is_ascii()) {
            return None;
        }
        let largest = AnalyzerDef {
            tokenizer,
            filters: self.definition.filters.clone(),
        };
        let made = largest.tokenize(None, None, word, Input::Word);
        let count = made.len();
        let mut terms = largest.filtered(made);
        if verbatim {
            terms.retain(|term| !term.stem);
        }
        let (lowers, stems) = (self.has(Filter::Lowercase), self.stems());
        let exact = |term: &Raw| {
            let text = String::from_utf8_lossy(&term.text);
            !(term.stem
                || (stems && text.starts_with('+'))
                || (folds_accents && accents::may_contain_expansion(&term.text))
                || (lowers && text.contains(['\u{307}', '\u{3c3}', '\u{3c2}'])))
        };
        if terms.len() != count || !terms.iter().all(exact) {
            return None;
        }
        let found = terms.into_iter().map(|term| QueryTerm {
            position: term.position,
            any: vec![term.text],
            words: 1,
        });
        Some(distinct(found.collect()))
    }

    /// Every term that [`query_word`](CompiledAnalyzer::query_word) may look for.
    fn every_term(&self, word: &[u8], verbatim: bool) -> QueryWord {
        self.terms_of(self.tokenize(word, Input::Word), verbatim)
    }

    /// Whether [`query_word`](CompiledAnalyzer::query_word) gives [`QueryWord::Dropped`].
    /// It makes the grams of one size after the other, up to the first that is left.
    pub(crate) fn drops(&self, word: &[u8], verbatim: bool) -> bool {
        if self.definition.only_marks(self.files.as_deref(), word) {
            return true;
        }
        let sizes = match self.definition.tokenizer {
            Tokenizer::Ngram { min, max } | Tokenizer::EdgeNgram { min, max }
                if self.definition.reads_each_term_alone() =>
            {
                min..=max
            }
            _ => return self.query_word(word, verbatim) == QueryWord::Dropped,
        };
        let mut any = false;
        for size in sizes {
            let tokenizer = match self.definition.tokenizer {
                Tokenizer::EdgeNgram { .. } => Tokenizer::EdgeNgram {
                    min: size,
                    max: size,
                },
                _ => Tokenizer::Ngram {
                    min: size,
                    max: size,
                },
            };
            let filters = self.definition.filters.clone();
            let grams = AnalyzerDef { tokenizer, filters };
            let made = grams.tokenize(None, None, word, Input::Word);
            any |= !made.is_empty();
            if grams
                .filtered(made)
                .iter()
                .any(|term| !(verbatim && term.stem))
            {
                return false;
            }
        }
        any
    }

    /// What to look for of a query word whose terms are `made`, before the filters.
    fn terms_of(&self, made: Vec<Raw>, verbatim: bool) -> QueryWord {
        if made.is_empty() {
            return QueryWord::Terms(Vec::new());
        }
        let terms = self.definition.filtered(made);
        if terms.is_empty() {
            return QueryWord::Dropped;
        }
        let equal: HashSet<u32> = terms
            .iter()
            .filter(|term| term.whole && !term.stem)
            .map(|term| term.position)
            .collect();
        // The parts of a longer word that the same word without accents has too. The others are
        // not looked for next to them, as `théatre` is to find `theatre`, which has no `the`.
        let shared: HashSet<u32> = terms
            .iter()
            .filter(|term| !term.kept_by_accent && !(verbatim && term.stem))
            .map(|term| term.position)
            .collect();
        let mut out: Vec<QueryTerm> = Vec::new();
        let mut source = None;
        for term in terms {
            if !term.whole
                && (equal.contains(&term.position)
                    || (term.kept_by_accent && shared.contains(&term.position)))
            {
                continue;
            }
            if term.stem {
                if verbatim {
                    continue;
                }
                // It follows its word, unless a filter dropped the word after it was stemmed.
                if let Some(word) = out.last_mut().filter(|_| source == Some(term.source)) {
                    word.any.push(term.text);
                    continue;
                }
            }
            source = Some(term.source);
            // A second whole term at one position is another reading of the word.
            let reading = |word: &&mut QueryTerm| word.position == term.position && word.words > 0;
            if let Some(word) = out
                .last_mut()
                .filter(reading)
                .filter(|_| term.whole && !term.stem)
            {
                word.any.insert(word.words, term.text);
                word.words += 1;
                continue;
            }
            out.push(QueryTerm {
                position: term.position,
                any: vec![term.text],
                words: usize::from(!term.stem),
            });
        }
        if out.is_empty() {
            return QueryWord::Dropped;
        }
        QueryWord::Terms(distinct(out))
    }

    /// The words of a phrase, in order and as written (not stemmed), each with its other readings, or
    /// `None` when the filters dropped them all. `text` is the text between the quotes; see
    /// [`keeps_word_order`](CompiledAnalyzer::keeps_word_order).
    pub(crate) fn phrase_words(&self, text: &[u8]) -> Option<Vec<Vec<Vec<u8>>>> {
        let made = self.tokenize(text, Input::Value);
        if made.is_empty() {
            return Some(Vec::new());
        }
        let mut terms = self.definition.filtered(made);
        // A shorter word inside a long one does not stand next to it.
        terms.retain(|term| !term.stem && term.whole);
        let words: Vec<Vec<Vec<u8>>> = terms
            .chunk_by(|a, b| a.position == b.position)
            .map(|word| word.iter().map(|term| term.text.clone()).collect())
            .collect();
        (!words.is_empty()).then_some(words)
    }

    /// Whether a value has one term after the other, so that a phrase can be looked for: not
    /// the `keyword` tokenizer (one term) nor the gram ones (many terms for each word).
    pub(crate) fn keeps_word_order(&self) -> bool {
        match self.definition.tokenizer {
            Tokenizer::Standard
            | Tokenizer::RegexSplit { .. }
            | Tokenizer::RegexCapture { .. }
            | Tokenizer::Dictionary(_) => true,
            Tokenizer::Keyword | Tokenizer::Ngram { .. } | Tokenizer::EdgeNgram { .. } => false,
        }
    }

    /// Whether a dictionary cuts the text, whose words may have no spaces between them.
    pub(crate) fn uses_dictionary(&self) -> bool {
        matches!(self.definition.tokenizer, Tokenizer::Dictionary(_))
    }

    /// Whether the tokenizer reads the escapes of a text itself, as the standard split does.
    pub(crate) fn reads_escapes(&self) -> bool {
        self.definition.cuts_words()
    }

    /// Whether the chain has `filter`.
    pub(crate) fn has(&self, filter: Filter) -> bool {
        self.definition.filters.contains(&filter)
    }

    /// The language of the stems the chain adds, the first if there are more.
    pub(crate) fn stemmer(&self) -> Option<Language> {
        self.definition
            .filters
            .iter()
            .find_map(|filter| match filter {
                Filter::Stem(language) => Some(*language),
                Filter::Lowercase | Filter::FoldAccents | Filter::Stopwords(_) => None,
            })
    }

    /// Whether the chain adds stems, in any language.
    pub(crate) fn stems(&self) -> bool {
        self.stemmer().is_some()
    }

    /// Whether `word` is a stopword of a language whose stopwords the chain drops, or one that a
    /// dictionary leaves out.
    pub(crate) fn has_stopword(&self, word: &[u8]) -> bool {
        if let Tokenizer::Dictionary(dictionary) = self.definition.tokenizer {
            return dictionary.drops(self.files.as_deref(), word);
        }
        self.definition.filters.iter().any(
            |filter| matches!(filter, Filter::Stopwords(language) if language.is_stopword(word)),
        )
    }

    /// The text of a prefix, suffix, infix or fuzzy term without the marks of the language at its
    /// ends. `None` when no stored term can match: it has only marks, or one inside.
    pub(crate) fn pattern_text<'a>(&self, text: &'a [u8]) -> Option<&'a [u8]> {
        if let Tokenizer::Dictionary(dictionary) = self.definition.tokenizer {
            return dictionary.within_marks(text);
        }
        if self.definition.cuts_words() && !text.is_empty() {
            self.definition.language().within_marks(text)
        } else {
            Some(text)
        }
    }

    /// The text of a prefix, suffix, infix or fuzzy term as the stored terms are written.
    pub(crate) fn fold(&self, text: &[u8]) -> Vec<u8> {
        let language = self.language();
        let mut folded = text.to_vec();
        for filter in &self.definition.filters {
            match filter {
                Filter::Lowercase => folded = language.lower(&folded),
                Filter::FoldAccents => fold_accents(&mut folded),
                Filter::Stopwords(_) | Filter::Stem(_) => {}
            }
        }
        folded
    }

    /// The case-insensitive spelling used for synonym group membership.
    pub(crate) fn synonym_key(&self, text: &[u8]) -> Vec<u8> {
        if !self.has(Filter::FoldAccents) {
            return self.lower(text);
        }
        let folded = self.fold(text);
        if self.has(Filter::Lowercase) {
            folded
        } else {
            self.lower(&folded)
        }
    }

    /// `text` in the lower case of the analyzer's language, whether the chain lower-cases or not.
    pub(crate) fn lower(&self, text: &[u8]) -> Vec<u8> {
        self.language().lower(text)
    }

    /// The language whose lower case and marks the chain uses.
    pub(crate) fn language(&self) -> Language {
        self.definition.language()
    }

    /// Whether the word at byte `at` of `text` is an [ending](Language::is_ending), which no value
    /// has a term for.
    pub(crate) fn is_ending(&self, text: &[u8], at: usize) -> bool {
        self.definition.cuts_words() && self.language().is_ending(text, at)
    }

    /// What is left of `word`, which starts with such an ending, without it.
    pub(crate) fn after_ending<'a>(&self, word: &'a [u8]) -> Option<&'a [u8]> {
        self.language().after_ending(word)
    }
}

/// Refuses a pattern of the tokenizer `kind` that is longer than [`MAX_PATTERN_LEN`].
fn check_pattern_len(kind: &str, pattern: &str) -> Result<()> {
    if pattern.len() > MAX_PATTERN_LEN {
        return Err(Error::InvalidArgument(format!(
            "{kind} pattern is {} bytes, longer than the limit of {MAX_PATTERN_LEN}",
            pattern.len()
        )));
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    /// How many patterns this thread has compiled (each test runs on its own thread).
    pub(crate) static COMPILED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// How many compiled patterns the cache keeps before it lets go of those no analyzer holds.
const REGEX_CACHE_SIZE: usize = 256;

/// The compiled `pattern` of the tokenizer `kind`, after every check of
/// [`AnalyzerDef::validate`]: its length, that it compiles, that it matches no empty string and
/// that it has `group`. The result is cached by pattern text; the checks that depend on the
/// group run on every call.
fn checked_regex(kind: &str, pattern: &str, group: Option<u32>) -> Result<Arc<Regex>> {
    static CACHE: OnceLock<Mutex<HashMap<String, Arc<Regex>>>> = OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    let cached = cache.lock().get(pattern).cloned();
    let regex = match cached {
        Some(regex) => regex,
        None => {
            check_pattern_len(kind, pattern)?;
            #[cfg(test)]
            COMPILED.with(|compiled| compiled.set(compiled.get() + 1));
            let regex = Arc::new(RegexBuilder::new(pattern).build().map_err(|error| {
                Error::InvalidArgument(format!("{kind} pattern does not compile: {error}"))
            })?);
            // The parser the bytes regex uses (Unicode on, invalid UTF-8 allowed): a pattern
            // whose shortest match is empty can match the empty string somewhere in a text.
            let shortest = ParserBuilder::new()
                .utf8(false)
                .build()
                .parse(pattern)
                .map_err(|error| {
                    Error::InvalidArgument(format!("{kind} pattern does not compile: {error}"))
                })?
                .properties()
                .minimum_len();
            if shortest == Some(0) {
                return Err(Error::InvalidArgument(format!(
                    "{kind} pattern {pattern:?} can match the empty string; it must match at \
                     least one byte"
                )));
            }
            let mut cache = cache.lock();
            if cache.len() >= REGEX_CACHE_SIZE {
                // The pattern of an index stays: its searches find it here.
                cache.retain(|_, regex| Arc::strong_count(regex) > 1);
            }
            cache.insert(pattern.to_string(), Arc::clone(&regex));
            regex
        }
    };
    if let Some(group) = group {
        // `captures_len` counts group 0, the whole match.
        let groups = regex.captures_len();
        if group as usize >= groups {
            return Err(Error::InvalidArgument(format!(
                "{kind} group {group} does not exist: the pattern has {} group(s) besides the \
                 whole match",
                groups - 1
            )));
        }
    }
    Ok(regex)
}

impl Filter {
    /// Applies the filter to every term, keeping their order. `language` is the one of the chain.
    fn apply(self, terms: Vec<Raw>, language: Language) -> Vec<Raw> {
        match self {
            Filter::Lowercase => terms
                .into_iter()
                .map(|term| Raw {
                    text: language.lower(&term.text),
                    written: term.written.map(|written| language.lower(&written)),
                    ..term
                })
                .collect(),
            Filter::FoldAccents => {
                let mut terms = terms;
                for term in &mut terms {
                    fold_accents(&mut term.text);
                    term.written = None;
                }
                terms
            }
            Filter::Stopwords(language) => terms
                .into_iter()
                .filter_map(|mut term| {
                    if !language.is_stopword(&term.text) {
                        // The whole word is looked up as written. A part of a longer word is
                        // kept, so that the word is found by its spelling without accents.
                        let written = term.written.as_ref().filter(|_| term.whole);
                        let dropped = written.is_some_and(|word| language.is_stopword(word));
                        return (!dropped).then_some(term);
                    }
                    let written = term.written.as_ref()?;
                    if language.is_stopword(written) {
                        return None;
                    }
                    term.kept_by_accent = true;
                    Some(term)
                })
                .collect(),
            Filter::Stem(language) => {
                let mut out = Vec::with_capacity(terms.len() * 2);
                let mut terms = terms.into_iter().peekable();
                while let Some(term) = terms.next() {
                    // A term already followed by its stem (from an earlier stem filter)
                    // gets no second one. The stem is the one of this word when it has the
                    // word's position and byte range: a filter may have dropped the word
                    // whose stem follows, and that stem is then no stem of this term.
                    let has_stem = terms.peek().is_some_and(|next| {
                        next.stem
                            && (next.position, next.start, next.end)
                                == (term.position, term.start, term.end)
                    });
                    let stemmed = if term.stem || has_stem {
                        None
                    } else {
                        language.stem_token(&term.text)
                    };
                    let (position, start, end) = (term.position, term.start, term.end);
                    let (whole, source) = (term.whole, term.source);
                    let kept_by_accent = term.kept_by_accent;
                    out.push(term);
                    if let Some(text) = stemmed {
                        out.push(Raw {
                            text,
                            position,
                            start,
                            end,
                            stem: true,
                            whole,
                            source,
                            written: None,
                            kept_by_accent,
                        });
                    }
                }
                out
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{raw_word_spans, words, TagOptions};

    fn spanish(text: &str) -> Vec<String> {
        made(Language::Spanish, text)
    }

    fn made(language: Language, text: &str) -> Vec<String> {
        strs(&Analyzer::Stemmed(language).analyze(text.as_bytes()))
    }

    #[test]
    fn each_language_leaves_out_its_stopwords() {
        for (language, text, kept) in [
            (
                Language::English,
                "The price of the TABLE",
                &["price", "table"][..],
            ),
            (
                Language::Spanish,
                "El precio de la MESA",
                &["precio", "mesa"],
            ),
            (
                Language::German,
                "Der Preis für den TISCH",
                &["preis", "tisch"],
            ),
            (Language::French, "Le prix de la TABLE", &["prix", "table"]),
            (
                Language::Italian,
                "Il prezzo della TAVOLA",
                &["prezzo", "tavola"],
            ),
            (Language::Portuguese, "O preço da MESA", &["preço", "mesa"]),
            (Language::Russian, "И цена на СТОЛ", &["цена", "стол"]),
            (
                Language::Turkish,
                "Bu MASA ve bir sandalye",
                &["masa", "sandalye"],
            ),
            (Language::Arabic, "الكتاب في البيت", &["الكتاب", "البيت"]),
            (Language::Danish, "Prisen på et BORD", &["prisen", "bord"]),
            (
                Language::Dutch,
                "De prijs van een TAFEL",
                &["prijs", "tafel"],
            ),
            (Language::Finnish, "Pöytä ja TUOLI", &["pöytä", "tuoli"]),
            (
                Language::Hungarian,
                "Az ASZTAL és a szék",
                &["asztal", "szék"],
            ),
            (
                Language::Norwegian,
                "Prisen på et BORD",
                &["prisen", "bord"],
            ),
            (Language::Romanian, "Masa și un SCAUN", &["masa", "scaun"]),
            (Language::Swedish, "Priset på ett BORD", &["priset", "bord"]),
            (Language::Tamil, "ஒரு வீடு மற்றும் மரம்", &["வீடு", "மரம்"]),
        ] {
            let mut words = made(language, text);
            words.retain(|word| !word.starts_with('+'));
            assert_eq!(words, kept, "{language:?}");
        }
    }

    #[test]
    fn french_and_italian_cut_the_article() {
        for (language, text, word) in [
            (Language::French, "l'homme", "homme"),
            (Language::French, "L’Homme", "homme"),
            (Language::Italian, "dell'acqua", "acqua"),
            (Language::Italian, "«Dell’Acqua»", "acqua"),
        ] {
            let terms = Analyzer::Stemmed(language).analyze(text.as_bytes());
            assert_eq!(terms[0].text, word.as_bytes(), "{text}");
            assert_eq!(terms.len(), 2, "the word and its stem: {text}");
            // A query for the word, and one with the article, find it.
            let analyzer = CompiledAnalyzer::new(Analyzer::Stemmed(language).definition()).unwrap();
            let wanted = analyzer.query_word(word.as_bytes(), false);
            assert_eq!(
                analyzer.query_word(text.replace('\'', "’").as_bytes(), false),
                wanted
            );
        }
    }

    /// Greek is not built in: its stemmer panics on some words.
    #[test]
    fn romanian_letters_are_unified() {
        for word in ["și", "şi", "ȘI", "ŞI"] {
            assert_eq!(made(Language::Romanian, word), Vec::<String>::new());
        }
        let stem = |word| made(Language::Romanian, word).pop();
        assert_eq!(stem("mașini"), Some("+maşin".to_owned()));
        for word in ["maşini", "MAȘINĂ", "maşină"] {
            assert_eq!(stem(word), stem("mașini"));
        }
        assert_eq!(stem("națiuni"), stem("naţiune"));
        // The word itself stays as it is written.
        assert_eq!(made(Language::Romanian, "Națiuni")[0], "națiuni");
    }

    #[test]
    fn turkish_lower_case_keeps_the_two_letters_apart() {
        let turkish = |text| made(Language::Turkish, text);
        assert_eq!(turkish("ISPARTA"), turkish("Isparta"));
        assert_eq!(turkish("ISPARTA")[0], "ısparta");
        assert_eq!(turkish("isparta")[0], "isparta");
        assert_ne!(turkish("ISPARTA").last(), turkish("isparta").last());
        assert_eq!(turkish("İZMİR"), turkish("izmir"));
        assert_eq!(turkish("İZMİR")[0], "izmir");
        // The other letters as everywhere, and no folding of them.
        assert_eq!(turkish("ŞİŞLİ")[0], "şişli");
        assert_eq!(turkish("SİSLİ")[0], "sisli");
        // A pattern, and a chain that names the language in one filter only.
        for filters in [
            Analyzer::Stemmed(Language::Turkish).definition().filters,
            vec![Filter::Lowercase, Filter::Stem(Language::Turkish)],
        ] {
            let analyzer = CompiledAnalyzer::new(def(Tokenizer::Standard, &filters)).unwrap();
            assert_eq!(analyzer.fold("IĞDIR İ".as_bytes()), "ığdır i".as_bytes());
        }
        let options = TagOptions::analyzed(Analyzer::Stemmed(Language::Turkish).definition());
        let options = options.unwrap();
        assert_eq!(options.fold("IĞDIR İ".as_bytes()), "ığdır i".as_bytes());
        assert_eq!(options.normalize("ILIK".as_bytes()), "ılık".as_bytes());
        assert_eq!(made(Language::German, "IST DAS EIN INSEKT")[0], "insekt");
    }

    #[test]
    fn turkish_cuts_at_the_apostrophe() {
        let ankara = made(Language::Turkish, "ankara");
        for text in ["Ankara'da", "Ankara’nın", "ANKARA'YA", r"Ankara\'da"] {
            assert_eq!(made(Language::Turkish, text), ankara, "{text}");
        }
        let terms = Analyzer::Stemmed(Language::Turkish).analyze("Ankara’nın kalesi".as_bytes());
        assert_eq!((terms[0].start, terms[0].end), (0, 6));
        assert_eq!(terms.last().unwrap().position, 1);
    }

    #[test]
    fn turkish_leaves_out_its_stopwords() {
        for text in ["ve bir bu", "VE BİR BU", "Bir'in"] {
            assert_eq!(
                made(Language::Turkish, text),
                Vec::<String>::new(),
                "{text}"
            );
        }
    }

    #[test]
    fn spanish_leaves_out_its_stopwords() {
        assert_eq!(
            spanish("El precio de la mesa"),
            ["precio", "+preci", "mesa", "+mes"]
        );
        // In any case, with accents, and an English stopword is a word.
        assert_eq!(spanish("ÉL ESTÁ TAMBIÉN"), Vec::<String>::new());
        assert_eq!(spanish("the"), ["the", "+the"]);
    }

    #[test]
    fn spanish_marks_separate_words() {
        // `están` is a stopword, the question word `dónde` is none.
        assert_eq!(spanish("¿Dónde están?"), ["dónde", "+dond"]);
        assert_eq!(
            spanish("«¡Zapatos!»¿nuevos"),
            ["zapatos", "+zapat", "nuevos", "+nuev"]
        );
        let terms = Analyzer::Stemmed(Language::Spanish).analyze("¿Dónde".as_bytes());
        assert_eq!((terms[0].start, terms[0].end), (2, 8));
        assert_eq!(
            strs(&Analyzer::Standard.analyze("¿Dónde «están»?".as_bytes())),
            ["donde", "estan"]
        );
    }

    /// A word of a query is cut as a stored one, by a gram tokenizer too.
    #[test]
    fn a_query_word_loses_the_marks_of_its_language() {
        let of = |tokenizer| {
            let filters = Analyzer::Stemmed(Language::Spanish).definition().filters;
            CompiledAnalyzer::new(def(tokenizer, &filters)).unwrap()
        };
        let found = |analyzer: &CompiledAnalyzer, word: &str| match analyzer
            .query_word(word.as_bytes(), true)
        {
            QueryWord::Dropped => None,
            QueryWord::Terms(terms) => Some(
                terms
                    .iter()
                    .map(|term| String::from_utf8(term.any[0].clone()).unwrap())
                    .collect::<Vec<_>>(),
            ),
        };
        let words = of(Tokenizer::Standard);
        let grams = of(Tokenizer::Ngram { min: 2, max: 4 });
        let some = |terms: &[&str]| Some(terms.iter().map(|t| (*t).to_owned()).collect());
        assert_eq!(found(&words, "¿Zapato»azul"), some(&["zapato", "azul"]));
        assert_eq!(found(&grams, "«ab»wxyz"), some(&["ab", "wxyz"]));
        for analyzer in [&words, &grams] {
            for (word, dropped) in [("¿", true), ("«el»", true), ("¿sol", false)] {
                assert_eq!(found(analyzer, word).is_none(), dropped, "{word}");
                assert_eq!(analyzer.drops(word.as_bytes(), true), dropped, "{word}");
            }
        }
    }

    /// A test may take the features away that this build has.
    #[test]
    fn a_name_without_its_feature_is_not_in_this_build() {
        let none = Features::none();
        for name in Dictionary::ALL.iter().map(|dictionary| dictionary.name()) {
            let error = Analyzer::from_name_in(name, &none).unwrap_err();
            assert!(matches!(error, Error::InvalidArgument(_)));
            let text = error.to_string();
            for part in [name, "not in this build", "Cargo feature"] {
                assert!(text.contains(part), "{part} is not in: {text}");
            }
            assert!(!text.contains("unknown analyzer"), "{text}");
            assert_eq!(
                Analyzer::from_name(name).is_ok(),
                Features::default()
                    .dictionaries()
                    .iter()
                    .any(|(built, _)| built.name() == name),
                "{name}"
            );
        }
        // The others need none, and an unknown name is still unknown.
        for name in ["english", "standard", "keyword", "spanish"] {
            assert!(Analyzer::from_name_in(name, &none).is_ok());
        }
        let error = Analyzer::from_name_in("klingon", &none).unwrap_err();
        assert!(error.to_string().contains("unknown analyzer"));
    }

    #[cfg(feature = "chinese")]
    const CHINESE: Analyzer = Analyzer::Dictionary(Dictionary::Chinese);

    /// The terms of a Chinese text, each with its position and the characters it covers.
    #[cfg(feature = "chinese")]
    fn chinese(text: &str) -> Vec<(u32, String)> {
        CHINESE
            .analyze(text.as_bytes())
            .into_iter()
            .map(|term| {
                let covered = text[term.start..term.end].to_lowercase();
                assert_eq!(covered.as_bytes(), term.text, "{text}");
                (term.position, covered)
            })
            .collect()
    }

    #[cfg(feature = "chinese")]
    fn at(terms: &[(u32, &str)]) -> Vec<(u32, String)> {
        terms.iter().map(|(n, t)| (*n, (*t).to_owned())).collect()
    }

    /// Simplified words are found, with the shorter ones inside. Of traditional text the dictionary
    /// knows the common words but few of the shorter ones, and it cuts some names wrongly. The two
    /// scripts do not find each other.
    #[cfg(feature = "chinese")]
    #[test]
    fn chinese_simplified_and_traditional() {
        assert_eq!(
            chinese("我们在台湾大学图书馆读书"),
            at(&[
                (0, "我们"),
                (1, "在"),
                (2, "台湾"),
                (2, "大学"),
                (2, "台湾大学"),
                (3, "图书"),
                (3, "书馆"),
                (3, "图书馆"),
                (4, "读书"),
            ])
        );
        assert_eq!(
            chinese("我們在臺灣大學圖書館讀書"),
            at(&[
                (0, "我們"),
                (1, "在"),
                (2, "臺"),
                (3, "灣大學"),
                (4, "圖書館"),
                (5, "讀書"),
            ])
        );
        // A name the dictionary lacks is one word.
        assert_eq!(
            chinese("李小福是专家"),
            at(&[(0, "李小福"), (1, "是"), (2, "专家")])
        );
    }

    #[cfg(feature = "chinese")]
    #[test]
    fn chinese_leaves_out_particles_and_punctuation() {
        assert_eq!(
            chinese("小明买了苹果的手机吗？（是！）…—😀"),
            at(&[(0, "小明"), (1, "买"), (2, "苹果"), (3, "手机"), (4, "是"),])
        );
        for text in ["的", "了", "吗", "？", "，。", "的了 吗", " ", ""] {
            assert_eq!(chinese(text), [], "{text}");
            let word = CompiledAnalyzer::new(CHINESE.definition()).unwrap();
            // Such a word of a query is left out, and does not find nothing.
            let dropped = word.query_word(text.as_bytes(), false) == QueryWord::Dropped;
            assert_eq!(dropped, !text.is_empty(), "{text}");
            assert_eq!(word.drops(text.as_bytes(), false), dropped, "{text}");
        }
        // The dictionary tags this verb (lost) like a particle.
        assert_eq!(chinese("丟了錢包"), at(&[(0, "丟了"), (1, "錢包")]));
        // Words and numbers in Latin letters, in lower case.
        assert_eq!(
            chinese("买iPhone 15，Wi-Fi、C++"),
            at(&[
                (0, "买"),
                (1, "iphone"),
                (2, "15"),
                (3, "wi"),
                (3, "fi"),
                (3, "wi-fi"),
                (4, "c++"),
            ])
        );
        // Bytes that are no text separate words, and the ranges after them are right.
        let terms = CHINESE.analyze(b"\xe5\x9b\xbe\xff\xfe\xe4\xb9\xa6\xe4");
        let places: Vec<_> = terms.iter().map(|t| (t.position, t.start, t.end)).collect();
        assert_eq!(places, [(0, 0, 3), (1, 5, 8)]);
        let word = CompiledAnalyzer::new(CHINESE.definition()).unwrap();
        assert_eq!(word.query_word(b"\xff", false), QueryWord::Terms(vec![]));
    }

    #[cfg(feature = "chinese")]
    #[test]
    fn chinese_short_words_take_the_position_of_the_long_word() {
        let text = "我来到北京清华大学图书馆";
        let terms = chinese(text);
        let long = [
            (0, "我"),
            (1, "来到"),
            (2, "北京"),
            (3, "清华大学"),
            (4, "图书馆"),
        ];
        for word in at(&long) {
            assert!(terms.contains(&word), "{word:?} in {terms:?}");
        }
        for word in at(&[(3, "清华"), (3, "华大"), (3, "大学"), (4, "图书")]) {
            assert!(terms.contains(&word), "{word:?} in {terms:?}");
        }
        let analyzer = CompiledAnalyzer::new(CHINESE.definition()).unwrap();
        assert_eq!(analyzer.word_count(text.as_bytes()), 5);
        // A query and a phrase look for the long words alone.
        let long = ["清华大学", "图书馆"].map(str::as_bytes);
        let asked = "清华大学图书馆".as_bytes();
        assert_eq!(analyzer.phrase_words(asked).unwrap().concat(), long);
        let QueryWord::Terms(found) = analyzer.query_word(asked, false) else {
            panic!("dropped");
        };
        let found: Vec<_> = found.into_iter().map(|t| (t.position, t.any)).collect();
        assert_eq!(
            found,
            [(0, vec![long[0].to_vec()]), (1, vec![long[1].to_vec()])]
        );
    }

    /// Splits `terms` into words and stems without looking at the text: a stem is the term
    /// that follows a term with the same position and byte range (its word). A word may
    /// itself start with `+` (an escaped `\+` stays in a word), so the text tells nothing.
    fn split_stems(terms: &[Term]) -> (Vec<&Term>, Vec<&Term>) {
        let (mut words, mut stems) = (Vec::new(), Vec::new());
        let mut previous: Option<&Term> = None;
        for term in terms {
            let is_stem = previous.is_some_and(|p| {
                (p.position, p.start, p.end) == (term.position, term.start, term.end)
            });
            if is_stem {
                stems.push(term);
                previous = None;
            } else {
                words.push(term);
                previous = Some(term);
            }
        }
        (words, stems)
    }

    fn sorted_texts(terms: &[Term]) -> Vec<Vec<u8>> {
        let mut texts: Vec<Vec<u8>> = terms.iter().map(|t| t.text.clone()).collect();
        texts.sort_unstable();
        texts.dedup();
        texts
    }

    const SAMPLES: [&[u8]; 4] = [
        b"Running Shoes",
        b"The Quick, brown-fox! (it's 2 FAST)",
        b"Red\\-ish walks the dogs",
        b"",
    ];

    #[test]
    fn english_matches_the_current_word_split() {
        let stemmed = TagOptions {
            words: true,
            stem: true,
            ..TagOptions::default()
        };
        let english = Analyzer::from_name("english").unwrap();
        for sample in SAMPLES {
            let terms = english.analyze(sample);
            assert_eq!(sorted_texts(&terms), stemmed.tokens(sample));
            let (kept, _) = split_stems(&terms);
            let mut plain: Vec<Vec<u8>> = kept.iter().map(|t| t.text.clone()).collect();
            plain.sort_unstable();
            plain.dedup();
            assert_eq!(plain, words(sample, false));
        }
        let texts: Vec<Vec<u8>> = english
            .analyze(b"Running Shoes")
            .into_iter()
            .map(|t| t.text)
            .collect();
        assert_eq!(
            texts,
            [
                b"running".to_vec(),
                b"+run".to_vec(),
                b"shoes".to_vec(),
                b"+shoe".to_vec()
            ]
        );
    }

    #[test]
    fn standard_has_no_stems() {
        let standard = Analyzer::from_name("standard").unwrap();
        for sample in SAMPLES {
            let terms = standard.analyze(sample);
            assert!(split_stems(&terms).1.is_empty());
            assert_eq!(sorted_texts(&terms), words(sample, false));
        }
        assert_eq!(standard.analyze(b"Running Shoes").len(), 2);
    }

    #[test]
    fn keyword_is_one_term() {
        let keyword = Analyzer::from_name("keyword").unwrap();
        let value = b"The Running Shoes, Size 9";
        assert_eq!(
            keyword.analyze(value),
            vec![Term {
                text: value.to_vec(),
                position: 0,
                start: 0,
                end: value.len()
            }]
        );
        assert!(keyword.analyze(b"").is_empty());
    }

    #[test]
    fn terms_have_positions_and_byte_offsets() {
        let text = "The Quick \u{e9}t\u{e9} fox".as_bytes();
        for name in ["english", "standard"] {
            let terms = Analyzer::from_name(name).unwrap().analyze(text);
            let (words, _) = split_stems(&terms);
            // "The" is a stopword: it takes no position.
            let positions: Vec<u32> = words.iter().map(|t| t.position).collect();
            assert_eq!(positions, [0, 1, 2]);
            let ranges: Vec<&[u8]> = words.iter().map(|t| &text[t.start..t.end]).collect();
            assert_eq!(ranges, [&b"Quick"[..], "\u{e9}t\u{e9}".as_bytes(), b"fox"]);
        }
        // A stem has the position and range of its word.
        let terms = Analyzer::English.analyze(b"the Running");
        assert_eq!(terms.len(), 2);
        assert_eq!(terms[1].text, b"+run");
        assert_eq!(
            (terms[1].position, terms[1].start, terms[1].end),
            (0, 4, 11)
        );
    }

    #[test]
    fn unknown_name_lists_the_builtins() {
        let error = Analyzer::from_name("klingon").unwrap_err();
        assert!(matches!(error, Error::InvalidArgument(_)));
        let message = error.to_string();
        for name in [
            "english", "standard", "keyword", "spanish", "turkish", "tamil",
        ] {
            assert!(message.contains(name), "{message}");
        }
        for &name in BUILTIN_NAMES {
            assert!(message.contains(name), "{message}");
            assert_eq!(Analyzer::known(name).unwrap().name(), name);
        }
    }

    fn texts(terms: &[Term]) -> Vec<Vec<u8>> {
        terms.iter().map(|t| t.text.clone()).collect()
    }

    #[test]
    fn empty_text_has_no_terms() {
        for analyzer in [Analyzer::English, Analyzer::Standard, Analyzer::Keyword] {
            assert!(analyzer.analyze(b"").is_empty(), "{}", analyzer.name());
        }
    }

    #[test]
    fn only_stopwords_have_no_words_but_keyword_keeps_the_value() {
        let text = b"The a IS of AND, to; Not";
        for analyzer in [Analyzer::English, Analyzer::Standard] {
            assert!(analyzer.analyze(text).is_empty(), "{}", analyzer.name());
        }
        let keyword = Analyzer::Keyword.analyze(text);
        assert_eq!(texts(&keyword), [text.to_vec()]);
    }

    #[test]
    fn punctuation_and_white_space_only_have_no_words() {
        let text = b" \t\n ,.<>{}[]\"':;!@#$%^&*()-+=~ ";
        for analyzer in [Analyzer::English, Analyzer::Standard] {
            assert!(analyzer.analyze(text).is_empty(), "{}", analyzer.name());
        }
        let keyword = Analyzer::Keyword.analyze(text);
        assert_eq!((keyword.len(), keyword[0].end), (1, text.len()));
    }

    #[test]
    fn uppercase_is_folded_except_by_keyword() {
        let text = b"THE RUNNING Shoes";
        let english = texts(&Analyzer::English.analyze(text));
        assert_eq!(
            english,
            [
                b"running".to_vec(),
                b"+run".to_vec(),
                b"shoes".to_vec(),
                b"+shoe".to_vec()
            ]
        );
        assert_eq!(
            texts(&Analyzer::Standard.analyze(text)),
            [b"running".to_vec(), b"shoes".to_vec()]
        );
        assert_eq!(texts(&Analyzer::Keyword.analyze(text)), [text.to_vec()]);
    }

    #[test]
    fn multi_byte_text_is_folded_and_offsets_are_byte_ranges() {
        let text = "\u{c9}T\u{c9} Na\u{ef}ve \u{65e5}\u{672c}\u{8a9e} \u{130}stanbul".as_bytes();
        let terms = Analyzer::Standard.analyze(text);
        let ranges: Vec<&[u8]> = terms.iter().map(|t| &text[t.start..t.end]).collect();
        assert_eq!(
            ranges,
            [
                "\u{c9}T\u{c9}".as_bytes(),
                "Na\u{ef}ve".as_bytes(),
                "\u{65e5}\u{672c}\u{8a9e}".as_bytes(),
                "\u{130}stanbul".as_bytes()
            ]
        );
        assert_eq!(terms[0].text, b"ete");
        assert_eq!(terms[1].text, b"naive");
        assert_eq!(terms[2].text, "\u{65e5}\u{672c}\u{8a9e}".as_bytes());
        // Every range starts and ends on a character boundary of the original text.
        let original = std::str::from_utf8(text).unwrap();
        for term in &terms {
            assert!(original.is_char_boundary(term.start) && original.is_char_boundary(term.end));
        }
        let keyword = Analyzer::Keyword.analyze(text);
        assert_eq!((keyword[0].start, keyword[0].end), (0, text.len()));
        assert_eq!(keyword[0].text, text);
    }

    #[test]
    fn an_escaped_plus_is_a_word_not_a_stem() {
        // The escaped plus stays in the word, so a word can start with `+`.
        let text = [92, 43, 32, 0];
        for analyzer in [Analyzer::English, Analyzer::Standard] {
            let terms = analyzer.analyze(&text);
            let (words, stems) = split_stems(&terms);
            assert!(stems.is_empty());
            assert!(!words.is_empty());
            for (expected, word) in words.iter().enumerate() {
                assert_eq!(word.position as usize, expected);
            }
        }
        let terms = Analyzer::English.analyze(b"\\+run running");
        let (words, stems) = split_stems(&terms);
        // The word `+run` and the stem `+run` of `running` have the same text.
        assert_eq!(words.len(), 2);
        assert_eq!(words[0].text, b"+run");
        assert_eq!(stems.len(), 2);
        assert_eq!(stems[0].text, b"++run");
        assert_eq!(stems[1].text, b"+run");
    }

    #[test]
    fn invalid_utf8_does_not_panic_and_has_no_stems() {
        let text = b"\xff\xfe running \xc3";
        let english = Analyzer::English.analyze(text);
        let standard = Analyzer::Standard.analyze(text);
        // Only valid UTF-8 words are stemmed.
        assert_eq!(split_stems(&english).1.len(), 1);
        assert_eq!(standard.len(), 3);
        assert_eq!(Analyzer::Keyword.analyze(text)[0].text, text);
    }

    #[test]
    fn a_very_long_word_is_one_term() {
        let word = "a".repeat(1_000_000);
        let text = format!("  {word} ");
        let standard = Analyzer::Standard.analyze(text.as_bytes());
        assert_eq!(standard.len(), 1);
        assert_eq!(standard[0].text.len(), word.len());
        assert_eq!((standard[0].start, standard[0].end), (2, 2 + word.len()));
        let english = Analyzer::English.analyze(text.as_bytes());
        assert_eq!(english[0].text, word.as_bytes());
        assert!(english.len() <= 2);
        assert_eq!(
            Analyzer::Keyword.analyze(text.as_bytes())[0].end,
            text.len()
        );
    }

    #[test]
    fn many_words_get_consecutive_positions() {
        let text = "word ".repeat(10_000);
        let terms = Analyzer::Standard.analyze(text.as_bytes());
        assert_eq!(terms.len(), 10_000);
        for (i, term) in terms.iter().enumerate() {
            assert_eq!(term.position, i as u32);
            assert_eq!(term.start, i * 5);
            assert_eq!(term.end, i * 5 + 4);
        }
    }

    #[test]
    fn repeated_words_are_not_collapsed() {
        let terms = Analyzer::Standard.analyze(b"run Run RUN");
        assert_eq!(texts(&terms), vec![b"run".to_vec(); 3]);
        let positions: Vec<u32> = terms.iter().map(|t| t.position).collect();
        assert_eq!(positions, [0, 1, 2]);
    }

    #[test]
    fn short_words_have_no_stem_and_stopwords_none_at_all() {
        let english = Analyzer::English.analyze(b"the cat running");
        assert_eq!(
            texts(&english),
            [b"cat".to_vec(), b"running".to_vec(), b"+run".to_vec()]
        );
    }

    #[test]
    fn an_escaped_separator_stays_in_the_word_and_in_its_range() {
        let text = b"Red\\-ish shoes";
        let terms = Analyzer::Standard.analyze(text);
        assert_eq!(texts(&terms), [b"red-ish".to_vec(), b"shoes".to_vec()]);
        assert_eq!(&text[terms[0].start..terms[0].end], b"Red\\-ish");
        assert_eq!(&text[terms[1].start..terms[1].end], b"shoes");
    }

    #[test]
    fn names_are_exact() {
        for name in ["", "English", "KEYWORD", " standard", "standard ", "porter"] {
            let error = Analyzer::from_name(name).unwrap_err();
            assert!(matches!(error, Error::InvalidArgument(_)), "{name:?}");
            let message = error.to_string();
            for builtin in BUILTIN_NAMES {
                assert!(message.contains(builtin), "{message}");
            }
        }
    }

    #[test]
    fn analyzing_is_deterministic_and_the_analyzer_is_plain_data() {
        let first = Analyzer::English.analyze(b"Running shoes, walking dogs");
        let second = Analyzer::English.analyze(b"Running shoes, walking dogs");
        assert_eq!(first, second);
        fn assert_send_sync<T: Send + Sync + Copy>() {}
        assert_send_sync::<Analyzer>();
    }

    fn def(tokenizer: Tokenizer, filters: &[Filter]) -> AnalyzerDef {
        AnalyzerDef {
            tokenizer,
            filters: filters.to_vec(),
        }
    }

    fn strs(terms: &[Term]) -> Vec<String> {
        terms
            .iter()
            .map(|t| String::from_utf8_lossy(&t.text).into_owned())
            .collect()
    }

    #[test]
    fn builtins_are_named_definitions() {
        for analyzer in [Analyzer::English, Analyzer::Standard, Analyzer::Keyword] {
            let definition = analyzer.definition();
            for sample in SAMPLES {
                assert_eq!(
                    definition.analyze(sample).unwrap(),
                    analyzer.analyze(sample),
                    "{}",
                    analyzer.name()
                );
            }
            definition.validate().unwrap();
        }
        assert_eq!(Analyzer::Keyword.definition().tokenizer, Tokenizer::Keyword);
        assert_eq!(
            Analyzer::English.definition().filters,
            [
                Filter::Lowercase,
                Filter::EnglishStopwords,
                Filter::FoldAccents,
                Filter::EnglishStem
            ]
        );
    }

    #[test]
    fn ngram_cuts_every_window() {
        let terms = def(Tokenizer::Ngram { min: 2, max: 3 }, &[])
            .analyze(b"search")
            .unwrap();
        assert_eq!(
            strs(&terms),
            ["se", "ea", "ar", "rc", "ch", "sea", "ear", "arc", "rch"]
        );
        assert!(terms.iter().all(|t| t.position == 0));
        // Every gram of a word has the byte range of its word, and each word has a position.
        let text = b"  search  Fox ";
        let terms = def(Tokenizer::Ngram { min: 2, max: 3 }, &[])
            .analyze(text)
            .unwrap();
        let (first, second): (Vec<&Term>, Vec<&Term>) = terms.iter().partition(|t| t.position == 0);
        assert_eq!(first.len(), 9);
        assert!(first.iter().all(|t| (t.start, t.end) == (2, 8)));
        assert_eq!(
            strs(&second.iter().map(|t| (*t).clone()).collect::<Vec<_>>()),
            ["Fo", "ox", "Fox"]
        );
        assert!(second
            .iter()
            .all(|t| t.position == 1 && (t.start, t.end) == (10, 13)));
        // A size 1 gram is a single character; a word shorter than min gives nothing.
        let ones = def(Tokenizer::Ngram { min: 1, max: 1 }, &[])
            .analyze(b"ab c")
            .unwrap();
        assert_eq!(strs(&ones), ["a", "b", "c"]);
        let none = def(Tokenizer::Ngram { min: 4, max: 6 }, &[])
            .analyze(b"abc de")
            .unwrap();
        assert!(none.is_empty());
        // A max longer than the word stops at the word.
        let all = def(Tokenizer::Ngram { min: 2, max: 15 }, &[])
            .analyze(b"abc")
            .unwrap();
        assert_eq!(strs(&all), ["ab", "bc", "abc"]);
    }

    #[test]
    fn edge_ngram_grows_from_the_start() {
        let terms = def(Tokenizer::EdgeNgram { min: 2, max: 4 }, &[])
            .analyze(b"search")
            .unwrap();
        assert_eq!(strs(&terms), ["se", "sea", "sear"]);
        for middle in ["ea", "ar", "rc", "ch", "earc", "rch", "arch", "search"] {
            assert!(!strs(&terms).contains(&middle.to_owned()));
        }
        // Each word grows from its own start; a word shorter than min gives nothing.
        let terms = def(Tokenizer::EdgeNgram { min: 2, max: 3 }, &[])
            .analyze(b"red x shoes")
            .unwrap();
        assert_eq!(strs(&terms), ["re", "red", "sh", "sho"]);
        assert_eq!(
            terms.iter().map(|t| t.position).collect::<Vec<_>>(),
            [0, 0, 1, 1]
        );
        assert_eq!((terms[2].start, terms[2].end), (6, 11));
        let one = def(Tokenizer::EdgeNgram { min: 1, max: 3 }, &[])
            .analyze(b"ab")
            .unwrap();
        assert_eq!(strs(&one), ["a", "ab"]);
    }

    #[test]
    fn grams_do_not_split_a_character() {
        let word = "\u{e9}t\u{e9}\u{65e5}\u{672c}\u{1f600}x";
        let ngram = def(Tokenizer::Ngram { min: 2, max: 2 }, &[])
            .analyze(word.as_bytes())
            .unwrap();
        assert_eq!(
            strs(&ngram),
            [
                "\u{e9}t",
                "t\u{e9}",
                "\u{e9}\u{65e5}",
                "\u{65e5}\u{672c}",
                "\u{672c}\u{1f600}",
                "\u{1f600}x"
            ]
        );
        let edge = def(Tokenizer::EdgeNgram { min: 1, max: 3 }, &[])
            .analyze(word.as_bytes())
            .unwrap();
        assert_eq!(strs(&edge), ["\u{e9}", "\u{e9}t", "\u{e9}t\u{e9}"]);
        // Every gram is valid UTF-8 and has the characters it should.
        for tokenizer in [
            Tokenizer::Ngram { min: 1, max: 4 },
            Tokenizer::EdgeNgram { min: 1, max: 4 },
        ] {
            for term in def(tokenizer, &[]).analyze(word.as_bytes()).unwrap() {
                let gram = std::str::from_utf8(&term.text).unwrap();
                assert!((1..=4).contains(&gram.chars().count()));
                assert!(word.contains(gram));
            }
        }
        // Two bytes per character: a gram of 2 characters is 4 bytes.
        assert_eq!(ngram[0].text.len(), 3);
        // A word that is not UTF-8 cannot be cut by characters: no grams from it.
        let mixed = def(Tokenizer::Ngram { min: 1, max: 2 }, &[])
            .analyze(b"\xff\xfe ab")
            .unwrap();
        assert_eq!(strs(&mixed), ["a", "b", "ab"]);
        assert_eq!(mixed[0].position, 0);
    }

    #[test]
    fn bad_gram_sizes_and_reused_names_are_refused() {
        let message = |min: u32, max: u32, edge: bool| {
            let tokenizer = if edge {
                Tokenizer::EdgeNgram { min, max }
            } else {
                Tokenizer::Ngram { min, max }
            };
            let definition = def(tokenizer, &[]);
            let error = definition.validate().unwrap_err();
            assert!(matches!(error, Error::InvalidArgument(_)));
            // Analyzing refuses it too.
            assert_eq!(
                definition.analyze(b"search").unwrap_err().to_string(),
                error.to_string()
            );
            error.to_string()
        };
        for edge in [false, true] {
            assert!(message(0, 3, edge).contains("min must be at least 1"));
            assert!(message(0, 0, edge).contains("min must be at least 1"));
            assert!(message(3, 2, edge).contains("max 2 is smaller than min 3"));
            assert!(message(2, 16, edge).contains("max 16 is larger than the limit of 15"));
            assert!(message(16, 20, edge).contains("larger than the limit of 15"));
        }
        assert!(message(0, 3, true).starts_with("edge_ngram"));
        assert!(message(0, 3, false).starts_with("ngram"));
        // The limits themselves are allowed.
        for tokenizer in [
            Tokenizer::Ngram { min: 1, max: 15 },
            Tokenizer::EdgeNgram { min: 15, max: 15 },
            Tokenizer::Ngram { min: 3, max: 3 },
        ] {
            def(tokenizer, &[]).validate().unwrap();
        }
        // The other tokenizers have no sizes.
        def(Tokenizer::Standard, &[]).validate().unwrap();
        def(Tokenizer::Keyword, &[]).validate().unwrap();
        // A custom name may not be a built-in name; the others, even look-alikes, may.
        for &name in BUILTIN_NAMES {
            let error = AnalyzerDef::check_name(name).unwrap_err();
            assert!(matches!(error, Error::InvalidArgument(_)));
            let text = error.to_string();
            assert!(text.contains(name) && text.contains("built-in"), "{text}");
        }
        for name in ["English", "titles", "english2", ""] {
            AnalyzerDef::check_name(name).unwrap();
        }
    }

    fn regex_split(pattern: &str) -> AnalyzerDef {
        def(
            Tokenizer::RegexSplit {
                pattern: pattern.to_string(),
            },
            &[],
        )
    }

    fn regex_capture(pattern: &str, group: u32) -> AnalyzerDef {
        def(
            Tokenizer::RegexCapture {
                pattern: pattern.to_string(),
                group,
            },
            &[],
        )
    }

    #[test]
    fn regex_split_cuts_at_matches() {
        let terms = regex_split("[-_/]+").analyze(b"a-b_c/d").unwrap();
        assert_eq!(strs(&terms), ["a", "b", "c", "d"]);
        let ranges: Vec<(u32, usize, usize)> =
            terms.iter().map(|t| (t.position, t.start, t.end)).collect();
        assert_eq!(ranges, [(0, 0, 1), (1, 2, 3), (2, 4, 5), (3, 6, 7)]);
        // Matches at the ends and side by side make no empty term; positions stay dense.
        let edges = regex_split("[-_]").analyze(b"--ab__cd-").unwrap();
        assert_eq!(strs(&edges), ["ab", "cd"]);
        assert_eq!(
            edges
                .iter()
                .map(|t| (t.position, t.start, t.end))
                .collect::<Vec<_>>(),
            [(0, 2, 4), (1, 6, 8)]
        );
        // No match is one term; an empty text or only separators has none.
        assert_eq!(strs(&regex_split(",").analyze(b"abc").unwrap()), ["abc"]);
        assert!(regex_split(",").analyze(b"").unwrap().is_empty());
        assert!(regex_split(",").analyze(b",,,").unwrap().is_empty());
        // Byte ranges of non-ASCII text, and invalid UTF-8 does not panic.
        let text = "\u{e9}t\u{e9}-fox".as_bytes();
        let terms = regex_split("-").analyze(text).unwrap();
        assert_eq!((terms[1].start, terms[1].end), (6, 9));
        assert_eq!(regex_split("-").analyze(b"\xff-\xfe").unwrap().len(), 2);
        // Filters apply after the tokenizer.
        let filtered = AnalyzerDef {
            tokenizer: Tokenizer::RegexSplit {
                pattern: "[-_]".to_string(),
            },
            filters: vec![Filter::Lowercase, Filter::EnglishStopwords],
        };
        let terms = filtered.analyze(b"The-Red_Shoes").unwrap();
        assert_eq!(strs(&terms), ["red", "shoes"]);
        assert_eq!(terms.iter().map(|t| t.position).collect::<Vec<_>>(), [0, 1]);
    }

    #[test]
    fn regex_capture_returns_the_group() {
        let text = b"mail ann@acme.com or bob@globex.com now";
        let terms = regex_capture(r"(\w+)@(\w+)\.com", 2).analyze(text).unwrap();
        assert_eq!(strs(&terms), ["acme", "globex"]);
        assert_eq!(
            terms
                .iter()
                .map(|t| (t.position, t.start, t.end))
                .collect::<Vec<_>>(),
            [(0, 9, 13), (1, 25, 31)]
        );
        for term in &terms {
            assert_eq!(&text[term.start..term.end], term.text.as_slice());
        }
        // Group 0 is the whole match, group 1 the first group.
        let whole = regex_capture(r"(\w+)@(\w+)\.com", 0).analyze(text).unwrap();
        assert_eq!(strs(&whole), ["ann@acme.com", "bob@globex.com"]);
        let first = regex_capture(r"(\w+)@(\w+)\.com", 1).analyze(text).unwrap();
        assert_eq!(strs(&first), ["ann", "bob"]);
        // A group that took no part or took nothing gives no term.
        assert_eq!(
            strs(&regex_capture("(a)|(b)", 2).analyze(b"a b a b").unwrap()),
            ["b", "b"]
        );
        assert!(regex_capture("(a*)b", 1).analyze(b"bb").unwrap().is_empty());
        assert!(regex_capture("(a)", 1).analyze(b"").unwrap().is_empty());
        // Filters apply after the tokenizer.
        let lowered = AnalyzerDef {
            tokenizer: Tokenizer::RegexCapture {
                pattern: r"#(\w+)".to_string(),
                group: 1,
            },
            filters: vec![Filter::Lowercase],
        };
        assert_eq!(
            strs(&lowered.analyze(b"#Red #Shoes").unwrap()),
            ["red", "shoes"]
        );
    }

    #[test]
    fn bad_patterns_are_refused() {
        let refused = |definition: AnalyzerDef| {
            let error = definition.validate().unwrap_err();
            assert!(matches!(error, Error::InvalidArgument(_)));
            // Analyzing refuses it too, with the same message.
            assert_eq!(
                definition.analyze(b"text").unwrap_err().to_string(),
                error.to_string()
            );
            error.to_string()
        };
        // Too long: 1,000 bytes is allowed, 1,001 is not.
        regex_split(&"a".repeat(MAX_PATTERN_LEN))
            .validate()
            .unwrap();
        let long = refused(regex_split(&"a".repeat(MAX_PATTERN_LEN + 1)));
        assert!(long.contains("longer than the limit of 1000"), "{long}");
        let long = refused(regex_capture(&"(a)".repeat(400), 1));
        assert!(
            long.starts_with("regex_capture") && long.contains("limit of 1000"),
            "{long}"
        );
        // Does not compile (look-around and back-references are not supported).
        for pattern in ["(", "[a-", "(?=a)b", r"(a)\1", "*a"] {
            let message = refused(regex_split(pattern));
            assert!(message.contains("does not compile"), "{pattern}: {message}");
        }
        // Can match the empty string.
        for pattern in [
            "", "a*", "^", "$", r"\b", r"\B", "(?m)^", "x?", "a|", "(a|b)*", r"\w*",
        ] {
            let message = refused(regex_split(pattern));
            assert!(message.contains("empty string"), "{pattern}: {message}");
            let message = refused(regex_capture(pattern, 0));
            assert!(message.contains("empty string"), "{pattern}: {message}");
        }
        // A group the pattern does not have.
        let message = refused(regex_capture("(a)(b)", 3));
        assert!(message.contains("group 3 does not exist"), "{message}");
        assert!(message.contains("2 group"), "{message}");
        assert!(refused(regex_capture("ab", 1)).contains("group 1 does not exist"));
        // The same pattern is fine for another group, and after a refusal (the cache).
        regex_capture("(a)(b)", 2).validate().unwrap();
        regex_capture("(a)(b)", 0).validate().unwrap();
        // The three refusals have their own message.
        let kinds = [
            refused(regex_split(&"a".repeat(2000))),
            refused(regex_split("(")),
            refused(regex_split("a*")),
            refused(regex_capture("(a)", 2)),
        ];
        for (i, a) in kinds.iter().enumerate() {
            for b in &kinds[i + 1..] {
                assert_ne!(a, b);
            }
        }
    }

    #[test]
    fn a_pattern_cannot_run_away() {
        let text = "a".repeat(100_000);
        let started = std::time::Instant::now();
        let split = regex_split("(a+)+$").analyze(text.as_bytes()).unwrap();
        let capture = regex_capture("(a+)+$", 1).analyze(text.as_bytes()).unwrap();
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
        assert!(split.is_empty());
        assert_eq!(capture.len(), 1);
        assert_eq!(capture[0].end, 100_000);
    }

    /// The pattern of a field is compiled when its index is created, and never again: not for
    /// a value, not for a search (which reads the stored definition), and not once the cache has
    /// seen more patterns than it keeps.
    #[test]
    fn an_index_compiles_its_pattern_once() {
        use crate::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
        let engine = Rations::new(crate::db::Config::default());
        let codes = regex_split("[-_/]once+");
        let before = COMPILED.get();
        engine
            .create_index(
                &IndexDefinition::new("i")
                    .analyzer("codes", codes)
                    .field(IndexField::text("t").analyzer("codes")),
            )
            .unwrap();
        let use_it = |round: usize| {
            for n in 0..20 {
                let value = format!("a{n}-once{round}");
                engine
                    .hash_set(&format!("d:{n}"), &[("t", value.as_bytes())])
                    .unwrap();
            }
            for options in [SearchOptions::new(), SearchOptions::new().highlight()] {
                assert_eq!(engine.search("i", "a7", &options).unwrap().total, 1);
            }
        };
        use_it(0);
        assert_eq!(COMPILED.get() - before, 1);
        for n in 0..(REGEX_CACHE_SIZE * 2) {
            regex_split(&format!("other{n}")).validate().unwrap();
        }
        let before = COMPILED.get();
        use_it(1);
        assert_eq!(COMPILED.get(), before);
    }

    #[test]
    fn a_query_word_is_the_gram_it_equals_or_all_its_grams() {
        let run = |definition: AnalyzerDef, word: &str, verbatim| {
            let analyzer = CompiledAnalyzer::new(definition).unwrap();
            match analyzer.query_word(word.as_bytes(), verbatim) {
                QueryWord::Dropped => None,
                QueryWord::Terms(terms) => Some(
                    terms
                        .iter()
                        .map(|term| {
                            let any: Vec<_> = term
                                .any
                                .iter()
                                .map(|t| String::from_utf8_lossy(t))
                                .collect();
                            format!("{}:{}", term.position, any.join("|"))
                        })
                        .collect::<Vec<_>>()
                        .join(" "),
                ),
            }
        };
        let some = |text: &str| Some(text.to_owned());
        let edge = |filters: &[Filter]| def(Tokenizer::EdgeNgram { min: 2, max: 5 }, filters);
        assert_eq!(run(edge(&[Filter::Lowercase]), "SEA", false), some("0:sea"));
        assert_eq!(run(edge(&[]), "s", false), some(""));
        assert_eq!(
            run(edge(&[]), "search", false),
            some("0:searc"),
            "the longest prefix holds the shorter ones"
        );
        let grams = |filters: &[Filter]| def(Tokenizer::Ngram { min: 1, max: 2 }, filters);
        assert_eq!(
            run(grams(&[]), "aaaa", false),
            some("0:aa"),
            "a gram that comes twice is looked for once"
        );
        // All the grams where the largest do not hold the shorter ones: one of them is dropped,
        // or is also found by its stem, or by another spelling of its letters.
        assert_eq!(run(grams(&[]), "axis", false), some("0:ax 0:xi 0:is"));
        assert_eq!(
            run(grams(&[Filter::EnglishStopwords]), "xis", false),
            some("0:x 0:i 0:s 0:xi")
        );
        assert_eq!(
            run(edge(&[Filter::EnglishStem]), "search", false),
            some("0:se 0:sea 0:sear|+sear 0:searc|+searc")
        );
        assert_eq!(
            run(edge(&[Filter::EnglishStem]), "search", true),
            some("0:searc")
        );
        assert_eq!(
            run(grams(&[Filter::Lowercase]), "\u{3b1}\u{3c2}x", false),
            some("0:\u{3b1} 0:\u{3c2} 0:x 0:\u{3b1}\u{3c2} 0:\u{3c2}x")
        );
        // A stem is another form of its word, and VERBATIM leaves it out.
        let stemmed = || edge(&[Filter::EnglishStem]);
        assert_eq!(run(stemmed(), "walks", false), some("0:walks|+walk"));
        assert_eq!(run(stemmed(), "walks", true), some("0:walks"));
        // A filter may drop the word, but not a shorter gram or a stem made before.
        let stop = [Filter::EnglishStopwords];
        assert_eq!(run(edge(&stop), "into", false), some("0:int"));
        assert_eq!(
            run(
                edge(&[Filter::EnglishStem, Filter::EnglishStopwords]),
                "into",
                false
            ),
            some("0:int 0:+into")
        );
        let words = |filters: &[Filter]| def(Tokenizer::Standard, filters);
        assert_eq!(run(words(&stop), "The", false), None);
        assert_eq!(
            run(
                words(&[Filter::EnglishStem, Filter::EnglishStopwords]),
                "there",
                true
            ),
            None
        );
        // A word is not split again: its escapes are undone.
        assert_eq!(run(words(&[]), "red-ish", false), some("0:red-ish"));
        // A pattern cuts it into parts, each at its position.
        assert_eq!(
            run(regex_split("[-_]"), "ab-1_ab", false),
            some("0:ab 1:1 2:ab")
        );
        assert_eq!(run(regex_split("[-_]"), "--", false), some(""));
    }

    /// A word of any length asks for at most one term for each of its letters.
    #[test]
    fn a_long_query_word_asks_for_one_gram_for_each_letter() {
        let count = |tokenizer, filters: &[Filter], word: &str, verbatim| {
            let analyzer = CompiledAnalyzer::new(def(tokenizer, filters)).unwrap();
            match analyzer.query_word(word.as_bytes(), verbatim) {
                QueryWord::Terms(terms) => {
                    assert!(terms.iter().all(|term| term.any.len() == 1));
                    terms.len()
                }
                QueryWord::Dropped => panic!("dropped"),
            }
        };
        // `zyxwvu` ends at character 256, the last one that is cut into grams.
        let letters = |count| (0..count).map(|n: u32| char::from(b'a' + (n * n % 23) as u8));
        let word: String = letters(250)
            .chain("zyxwvu".chars())
            .chain(letters(10_000))
            .collect();
        let (ngram, edge) = (
            Tokenizer::Ngram { min: 1, max: 15 },
            Tokenizer::EdgeNgram { min: 1, max: 15 },
        );
        // The letters repeat every 23, and so do the grams of 15.
        assert_eq!(count(ngram.clone(), &[], &word, false), 23 + 6);
        let mut state = 1u64;
        let mixed: String = (0..10_000)
            .map(|_| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1);
                char::from(b'a' + (state >> 60) as u8)
            })
            .collect();
        let steps = [Filter::Lowercase, Filter::EnglishStopwords];
        let largest = MAX_GRAM_WORD_LEN - 14;
        assert_eq!(count(ngram.clone(), &steps, &mixed, false), largest);
        assert_eq!(count(edge, &steps, &mixed, false), 1);
        let stemmed = [Filter::Lowercase, Filter::EnglishStem];
        assert_eq!(count(ngram, &stemmed, &mixed, true), largest);
    }

    /// Lower case writes each letter alone, as [`CompiledAnalyzer::largest_grams`] counts on: only
    /// `\u{130}` gives two characters, and only a sigma looks at the letters next to it.
    #[test]
    fn lower_case_changes_letters_one_by_one() {
        for letter in '\0'..=char::MAX {
            let alone = letter.to_string().to_lowercase();
            assert_eq!(
                alone.chars().count() == 1,
                letter != '\u{130}',
                "{letter:?}"
            );
            for text in [
                format!("a{letter}"),
                format!("{letter}a"),
                format!("a{letter}a"),
            ] {
                let whole = text.to_lowercase();
                let each: String = text.chars().map(|c| c.to_string().to_lowercase()).collect();
                assert!(whole == each || letter == '\u{3a3}', "{letter:?}");
            }
            let sigma = alone.contains(['\u{3c3}', '\u{3c2}']);
            let known = ['\u{3a3}', '\u{3c3}', '\u{3c2}'].contains(&letter);
            assert_eq!(sigma, known, "{letter:?}");
        }
    }

    #[test]
    fn regex_definitions_are_plain_data() {
        let a = regex_split("-");
        assert_eq!(a, a.clone());
        assert_ne!(a, regex_split("_"));
        assert_ne!(regex_capture("(a)", 0), regex_capture("(a)", 1));
        let mut set = std::collections::HashSet::new();
        set.insert(a.clone());
        assert!(set.contains(&regex_split("-")));
        // More patterns than the cache holds still work.
        for n in 0..(REGEX_CACHE_SIZE * 2) {
            let pattern = format!("x{n}");
            assert_eq!(regex_split(&pattern).analyze(b"axb").unwrap().len(), 1);
        }
        assert_eq!(a.analyze(b"a-b").unwrap().len(), 2);
    }

    #[test]
    fn filters_run_in_order() {
        let upper = b"RUNNING";
        // Lower case first: the stemmer sees `running`.
        let lower_first = def(
            Tokenizer::Standard,
            &[Filter::Lowercase, Filter::EnglishStem],
        )
        .analyze(upper)
        .unwrap();
        assert_eq!(strs(&lower_first), ["running", "+run"]);
        // Stem first: the stemmer sees `RUNNING`, so the stem is not the same.
        let stem_first = def(
            Tokenizer::Standard,
            &[Filter::EnglishStem, Filter::Lowercase],
        )
        .analyze(upper)
        .unwrap();
        assert_ne!(strs(&stem_first), strs(&lower_first));
        assert_eq!(stem_first.len(), 2);
        // A stem made before the stopword filter is a term of its own: `there` is dropped,
        // `+there` is not; with the stopwords first no stem is made of it.
        let stem_then_stop = def(
            Tokenizer::Standard,
            &[Filter::EnglishStem, Filter::EnglishStopwords],
        )
        .analyze(b"there")
        .unwrap();
        assert_eq!(strs(&stem_then_stop), ["+there"]);
        let stop_then_stem = def(
            Tokenizer::Standard,
            &[Filter::EnglishStopwords, Filter::EnglishStem],
        )
        .analyze(b"there")
        .unwrap();
        assert!(stop_then_stem.is_empty());
        // The list order is the run order, and a filter listed twice runs twice.
        let twice = def(Tokenizer::Keyword, &[Filter::Lowercase, Filter::Lowercase])
            .analyze(b"AbC")
            .unwrap();
        assert_eq!(strs(&twice), ["abc"]);
        // No filters: the tokenizer's terms as they are.
        let plain = def(Tokenizer::Standard, &[]).analyze(b"The Fox").unwrap();
        assert_eq!(strs(&plain), ["The", "Fox"]);
        assert_eq!(plain[1].position, 1);
    }

    #[test]
    fn a_stem_is_not_stemmed_again_and_positions_follow_the_words_left() {
        let twice = def(
            Tokenizer::Standard,
            &[Filter::Lowercase, Filter::EnglishStem, Filter::EnglishStem],
        )
        .analyze(b"running")
        .unwrap();
        assert_eq!(strs(&twice), ["running", "+run"]);
        // Stopwords take no position, as in the built-ins, also under gram tokenizers.
        let grams = def(
            Tokenizer::EdgeNgram { min: 2, max: 2 },
            &[Filter::Lowercase, Filter::EnglishStopwords],
        )
        .analyze(b"The Fox of it IS Red")
        .unwrap();
        // The grams `of`, `it` and `is` are stopwords: those words are left with no term and
        // take no position; `th` is not a stopword, so `The` stays.
        assert_eq!(strs(&grams), ["th", "fo", "re"]);
        assert_eq!(
            grams.iter().map(|t| t.position).collect::<Vec<_>>(),
            [0, 1, 2]
        );
        // Keyword with filters.
        let keyword = def(
            Tokenizer::Keyword,
            &[Filter::Lowercase, Filter::EnglishStem],
        )
        .analyze(b"Walks")
        .unwrap();
        assert_eq!(strs(&keyword), ["walks", "+walk"]);
        assert!(def(Tokenizer::Keyword, &[Filter::EnglishStopwords])
            .analyze(b"The")
            .unwrap()
            .is_empty());
    }

    #[test]
    fn a_very_long_word_has_a_bounded_number_of_grams() {
        // 256 characters that are all different: a query word makes a repeated gram only once, so
        // one repeated letter would give it the same few grams with or without the limit.
        let at: String = ('\u{4e00}'..).take(MAX_GRAM_WORD_LEN).collect();
        // The shorter one first, so that a missing limit fails before 1 MB is cut.
        for chars in [MAX_GRAM_WORD_LEN + 1, 1_000_000] {
            let word = at.clone() + &"z".repeat(chars - MAX_GRAM_WORD_LEN);
            for (tokenizer, count) in [
                (Tokenizer::Ngram { min: 1, max: 15 }, 3_735),
                (Tokenizer::EdgeNgram { min: 1, max: 15 }, 15),
            ] {
                // With a stem filter and without `verbatim`, a query looks for every gram.
                for filters in [vec![], vec![Filter::EnglishStem]] {
                    let analyzer = CompiledAnalyzer::new(def(tokenizer.clone(), &filters)).unwrap();
                    for input in [Input::Word, Input::Value] {
                        assert_eq!(analyzer.tokenize(at.as_bytes(), input).len(), count);
                        assert_eq!(analyzer.tokenize(word.as_bytes(), input).len(), count);
                    }
                    for verbatim in [false, true] {
                        assert_eq!(
                            analyzer.query_word(word.as_bytes(), verbatim),
                            analyzer.query_word(at.as_bytes(), verbatim),
                        );
                    }
                }
                let value = def(tokenizer, &[]).analyze(word.as_bytes()).unwrap();
                assert_eq!(value.len(), count);
            }
        }
        let word = "a".repeat(100_000);
        let terms = def(Tokenizer::Ngram { min: 15, max: 15 }, &[])
            .analyze(word.as_bytes())
            .unwrap();
        assert_eq!(terms.len(), MAX_GRAM_WORD_LEN - 14);
        let edge = def(Tokenizer::EdgeNgram { min: 1, max: 15 }, &[])
            .analyze(word.as_bytes())
            .unwrap();
        assert_eq!(edge.len(), 15);
        assert!(def(Tokenizer::Ngram { min: 1, max: 3 }, &[])
            .analyze(b"")
            .unwrap()
            .is_empty());
    }

    /// Definitions of gram analyzers: small sizes, any filters in any order.
    fn any_grams() -> impl proptest::strategy::Strategy<Value = AnalyzerDef> {
        use proptest::prelude::*;
        let filter = prop_oneof![
            Just(Filter::Lowercase),
            Just(Filter::EnglishStopwords),
            Just(Filter::EnglishStem),
        ];
        let filters = proptest::collection::vec(filter, 0..4);
        (1u32..4, 0u32..4, any::<bool>(), filters).prop_map(|(min, more, edge, filters)| {
            let max = min + more;
            let tokenizer = if edge {
                Tokenizer::EdgeNgram { min, max }
            } else {
                Tokenizer::Ngram { min, max }
            };
            AnalyzerDef { tokenizer, filters }
        })
    }

    /// A few letters, and a word of the query and the words of a document made of them, so that
    /// many of the documents have many of the grams.
    fn word_and_document() -> impl proptest::strategy::Strategy<Value = (String, String)> {
        use proptest::prelude::*;
        let letters = vec![
            "a", "A", "x", "th", "the", "The", "ey", "is", "at", "\\+", "s", "ed", "ing", "k",
            "\u{212a}", "\u{e9}", "\u{c9}", "i", "I", "\u{130}", "\u{307}", "\u{3b1}", "\u{391}",
            "\u{3a3}", "\u{3c3}", "\u{3c2}",
        ];
        proptest::sample::subsequence(letters, 1..5).prop_flat_map(|letters| {
            let word = |most| {
                proptest::collection::vec(proptest::sample::select(letters.clone()), 1..most)
                    .prop_map(|parts| parts.concat())
            };
            let document = proptest::collection::vec(word(9), 1..4).prop_map(|w| w.join(" "));
            (word(7), document)
        })
    }

    /// Whether `document`, and then each word of it, has what `word` asks for, by
    /// [`CompiledAnalyzer::query_word`] and by every gram of the word; `None` for a dropped word.
    fn short_and_long(
        definition: AnalyzerDef,
        word: &str,
        document: &str,
        verbatim: bool,
    ) -> Vec<(Option<bool>, Option<bool>)> {
        let analyzer = CompiledAnalyzer::new(definition).unwrap();
        let asked = analyzer.query_word(word.as_bytes(), verbatim);
        let every = analyzer.every_term(word.as_bytes(), verbatim);
        let has = |asked: &QueryWord, held: &[Vec<u8>]| match asked {
            QueryWord::Dropped => None,
            QueryWord::Terms(terms) => Some(
                !terms.is_empty()
                    && terms
                        .iter()
                        .all(|term| term.any.iter().any(|form| held.contains(form))),
            ),
        };
        let words = analyzer.positions(document.as_bytes(), false);
        let all = words.iter().flat_map(|(_, terms)| terms.clone()).collect();
        std::iter::once(&all)
            .chain(words.iter().map(|(_, terms)| terms))
            .map(|held| (has(&asked, held), has(&every, held)))
            .collect()
    }

    /// The documents that have the largest grams of the word, but not all the shorter ones.
    #[test]
    fn a_long_word_asks_for_all_its_grams_where_the_largest_are_not_enough() {
        use Filter::Lowercase;
        const STEM: Filter = Filter::EnglishStem;
        const STOP: Filter = Filter::EnglishStopwords;
        let edge = |max| Tokenizer::EdgeNgram { min: 1, max };
        let ngram = |max| Tokenizer::Ngram { min: 1, max };
        for (tokenizer, filters, word, document, verbatim) in [
            // `is` is dropped, and with it the `s`.
            (ngram(2), vec![STOP], "xis", "xi", false),
            // The stem of `axed` is that of `axes`, and the stem of `axes` is no word `+axe`.
            (ngram(4), vec![STEM], "xaxed", "xaxes", false),
            (edge(4), vec![STEM], "+axex", "axes", true),
            // A sigma at the end of a gram, and a character that becomes two.
            (
                edge(3),
                vec![Lowercase],
                "\u{391}\u{3a3}\u{391}x",
                "\u{3b1}\u{3c3}\u{3b1}",
                false,
            ),
            (edge(3), vec![Lowercase], "i\u{307}xy", "\u{130}x", false),
        ] {
            let definition = def(tokenizer, &filters);
            for (asked, every) in short_and_long(definition, word, document, verbatim) {
                assert_eq!(
                    (asked, every),
                    (Some(false), Some(false)),
                    "{word}: {document}"
                );
            }
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(4096))]

        /// What a word asks of a document, and of one word of it for a highlight, is the same as
        /// if every gram of the word were asked for.
        #[test]
        fn a_long_word_finds_what_all_its_grams_find(
            definition in any_grams(),
            (word, document) in word_and_document(),
            verbatim in proptest::prelude::any::<bool>(),
        ) {
            let word = word.replace('\\', "");
            for (asked, every) in short_and_long(definition, &word, &document, verbatim) {
                proptest::prop_assert_eq!(asked, every);
            }
        }
    }

    /// A gram that comes again adds no term: a long word costs what its distinct grams do.
    #[test]
    fn a_repeated_gram_of_a_query_word_is_made_once() {
        let word = "abcdefghij".repeat(1000);
        let ngram = Tokenizer::Ngram { min: 1, max: 15 };
        for filters in [
            vec![Filter::EnglishStem],
            vec![Filter::EnglishStem, Filter::EnglishStem],
            vec![
                Filter::Lowercase,
                Filter::EnglishStopwords,
                Filter::EnglishStem,
            ],
        ] {
            let analyzer = CompiledAnalyzer::new(def(ngram.clone(), &filters)).unwrap();
            // Ten of each size.
            assert_eq!(analyzer.tokenize(word.as_bytes(), Input::Word).len(), 150);
            // A value keeps all of its first 256 characters: scores count them.
            assert_eq!(
                analyzer.tokenize(word.as_bytes(), Input::Value).len(),
                3_735
            );
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(4096))]

        /// Making a repeated gram once changes no term of a query word, nor whether it is dropped.
        #[test]
        fn a_query_word_has_the_terms_of_all_its_grams(
            definition in any_grams(),
            (word, _) in word_and_document(),
            verbatim in proptest::prelude::any::<bool>(),
        ) {
            let word = word.replace('\\', "");
            let analyzer = CompiledAnalyzer::new(definition).unwrap();
            // A text of this one word is cut into all its grams, the repeated ones too.
            let spans = raw_word_spans(word.as_bytes());
            proptest::prop_assume!(spans.len() == 1 && spans[0].word == word.as_bytes());
            let all = analyzer.tokenize(word.as_bytes(), Input::Value);
            proptest::prop_assert_eq!(
                analyzer.every_term(word.as_bytes(), verbatim),
                analyzer.terms_of(all, verbatim)
            );
            proptest::prop_assert_eq!(
                analyzer.drops(word.as_bytes(), verbatim),
                analyzer.query_word(word.as_bytes(), verbatim) == QueryWord::Dropped
            );
        }
    }

    proptest::proptest! {
        #[test]
        fn any_bytes_give_ordered_terms_inside_the_text(
            text in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..200)
        ) {
            for analyzer in [Analyzer::English, Analyzer::Standard, Analyzer::Keyword] {
                let terms = analyzer.analyze(&text);
                let mut last = (0u32, 0usize);
                for term in &terms {
                    proptest::prop_assert!(term.start <= term.end && term.end <= text.len());
                    proptest::prop_assert!(!term.text.is_empty());
                    proptest::prop_assert!((term.position, term.start) >= last);
                    last = (term.position, term.start);
                }
                // Positions are consecutive from 0 over the words.
                let (kept, stems) = split_stems(&terms);
                for (expected, term) in kept.iter().enumerate() {
                    proptest::prop_assert_eq!(term.position as usize, expected);
                }
                if analyzer != Analyzer::English {
                    proptest::prop_assert!(stems.is_empty());
                }
                if analyzer == Analyzer::English {
                    let stemmed = TagOptions { words: true, stem: true, ..TagOptions::default() };
                    proptest::prop_assert_eq!(sorted_texts(&terms), stemmed.tokens(&text));
                }
            }
        }
    }
}

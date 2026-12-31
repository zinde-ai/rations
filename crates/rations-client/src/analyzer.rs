//! Analyzers, what cuts a text into the terms an index stores: the types of the embedded
//! library's `rations::analyzer`, and [`Client::analyze`].

use rations_proto::pb;

use crate::client::{Client, Kind};
use crate::error::{Error, Result};

/// What an analyzer does first: it cuts a text into terms.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Tokenizer {
    /// Words, split at white space and punctuation. Case is kept.
    Standard,
    /// The whole value is one term.
    Keyword,
    /// Every run of `min` to `max` characters inside each word.
    Ngram {
        /// The shortest gram, in characters; at least 1.
        min: u32,
        /// The longest gram, in characters; at least `min` and at most 15.
        max: u32,
    },
    /// As [`Ngram`](Tokenizer::Ngram), but only the runs from the start of the word: `se, sea,
    /// sear` for `search` with `min` 2 and `max` 4.
    EdgeNgram {
        /// The shortest gram, in characters; at least 1.
        min: u32,
        /// The longest gram, in characters; at least `min` and at most 15.
        max: u32,
    },
    /// The text between the matches of `pattern` are the terms: `[-_/]+` cuts `a-b_c/d` into
    /// `a, b, c, d`.
    ///
    /// The pattern is in the syntax of the Rust `regex` crate and has at most 1000 bytes. It may
    /// not match the empty string. Finding all the matches of a text takes at worst time that is
    /// quadratic in the length of the text (`a[^b]*b|a` on many `a`), and nothing limits it: keep
    /// patterns simple where values are long.
    RegexSplit {
        /// The pattern whose matches separate the terms.
        pattern: String,
    },
    /// Each match of `group` of `pattern` is a term: `(\w+)@(\w+)\.com` with `group` 2 gives the
    /// domain of every address. The rules and the worst-case time, quadratic in the length of the
    /// text, are those of [`RegexSplit`](Tokenizer::RegexSplit).
    RegexCapture {
        /// The pattern to find.
        pattern: String,
        /// The group whose text is the term; 0 is the whole match.
        group: u32,
    },
}

/// A step that rewrites, drops or adds terms, in the order listed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Filter {
    /// Writes every term in lower case.
    Lowercase,
    /// Drops the English stopwords.
    EnglishStopwords,
    /// Adds the English stem of a term, written `+stem`, after it. The stemmer reads lower case, so
    /// list [`Lowercase`](Filter::Lowercase) before it.
    EnglishStem,
    /// Folds Latin accents and expands letters such as `ß` to `ss`, preserving case.
    FoldAccents,
}

/// A custom analyzer: a [`Tokenizer`] and the [`Filter`]s that run on its terms in order. The
/// server checks it when it is used.
///
/// ```
/// use rations_client::analyzer::{AnalyzerDef, Filter, Tokenizer};
/// use rations_client::{IndexDefinition, IndexField};
///
/// let prefixes = AnalyzerDef {
///     tokenizer: Tokenizer::EdgeNgram { min: 2, max: 4 },
///     filters: vec![Filter::Lowercase],
/// };
/// let shop = IndexDefinition::new("shop")
///     .analyzer("prefixes", prefixes)
///     .field(IndexField::text("title").analyzer("prefixes"));
/// # let _ = shop;
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AnalyzerDef {
    /// The tokenizer that makes the first terms.
    pub tokenizer: Tokenizer,
    /// The filters, at most 16, applied one after the other in this order.
    pub filters: Vec<Filter>,
}

/// Which analyzer a call uses, for [`Client::analyze`] and
/// [`TextQuery::analyzer`](crate::TextQuery::analyzer).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum AnalyzerRef {
    /// A built-in analyzer by its name: `english`, `standard`, `keyword` or another language, such as
    /// `spanish` or `chinese`.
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

/// One term an analyzer makes of a text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Term {
    /// The term as an index stores it: a word, a gram, a `+stem` or the whole value.
    pub text: Vec<u8>,
    /// Which of the words that are kept it comes from, counted from 0. The grams and the stem of a
    /// word have the position of the word.
    pub position: u32,
    /// Where its word starts in the text, in bytes.
    pub start: usize,
    /// Where its word ends in the text (after its last byte).
    pub end: usize,
}

impl From<AnalyzerDef> for pb::AnalyzerDefinition {
    fn from(definition: AnalyzerDef) -> Self {
        use pb::analyzer_tokenizer::Kind as Cut;
        let sizes = |min, max| pb::GramSizes { min, max };
        let kind = match definition.tokenizer {
            Tokenizer::Standard => Cut::Standard(true),
            Tokenizer::Keyword => Cut::Keyword(true),
            Tokenizer::Ngram { min, max } => Cut::Ngram(sizes(min, max)),
            Tokenizer::EdgeNgram { min, max } => Cut::EdgeNgram(sizes(min, max)),
            Tokenizer::RegexSplit { pattern } => Cut::RegexSplit(pb::RegexSplit { pattern }),
            Tokenizer::RegexCapture { pattern, group } => {
                Cut::RegexCapture(pb::RegexCapture { pattern, group })
            }
        };
        let filter = |filter: &Filter| match filter {
            Filter::Lowercase => pb::AnalyzerFilter::Lowercase as i32,
            Filter::FoldAccents => pb::AnalyzerFilter::FoldAccents as i32,
            Filter::EnglishStopwords => pb::AnalyzerFilter::EnglishStopwords as i32,
            Filter::EnglishStem => pb::AnalyzerFilter::EnglishStem as i32,
        };
        pb::AnalyzerDefinition {
            tokenizer: Some(pb::AnalyzerTokenizer { kind: Some(kind) }),
            filters: definition.filters.iter().map(filter).collect(),
        }
    }
}

impl From<AnalyzerRef> for pb::AnalyzerRef {
    fn from(analyzer: AnalyzerRef) -> Self {
        use pb::analyzer_ref::Kind as Ref;
        let kind = match analyzer {
            AnalyzerRef::Builtin(name) => Ref::Builtin(name),
            AnalyzerRef::Index { index, name } => Ref::Index(pb::IndexAnalyzer { index, name }),
            AnalyzerRef::Inline(definition) => Ref::Inline(definition.into()),
        };
        pb::AnalyzerRef { kind: Some(kind) }
    }
}

impl TryFrom<pb::AnalyzerTerm> for Term {
    type Error = Error;

    fn try_from(term: pb::AnalyzerTerm) -> Result<Term> {
        let place = |at: u64| {
            usize::try_from(at).map_err(|_| {
                Error::new(
                    tonic::Code::Internal,
                    "a term ends past the longest text".to_owned(),
                )
            })
        };
        Ok(Term {
            position: term.position,
            start: place(term.start)?,
            end: place(term.end)?,
            text: term.text,
        })
    }
}

/// `Analyze` stores nothing, so it is as safe to send again as any read.
pub(crate) const ANALYZE_KIND: Kind = Kind::Read;

impl Client {
    /// The terms an analyzer makes of a text, in the order they stand in it; nothing is stored. A
    /// text over 64 KiB, or one whose terms take more than 4 MiB, fails with `INVALID_ARGUMENT`,
    /// and so does an unknown analyzer. An unknown index is `NOT_FOUND`.
    ///
    /// ```no_run
    /// use rations_client::analyzer::AnalyzerRef;
    ///
    /// # async fn demo(client: rations_client::Client) -> rations_client::Result<()> {
    /// let english = AnalyzerRef::Builtin("english".to_owned());
    /// let terms = client.analyze(english, b"the shoes").await?;
    /// assert_eq!(terms[0].text, b"shoes");
    /// assert_eq!(terms[1].text, b"+shoe");
    /// # Ok(())
    /// # }
    /// ```
    pub async fn analyze(&self, analyzer: AnalyzerRef, text: &[u8]) -> Result<Vec<Term>> {
        let message = pb::AnalyzeRequest {
            analyzer: Some(analyzer.into()),
            text: text.to_vec(),
        };
        self.call(ANALYZE_KIND, |mut c| {
            let request = message.clone();
            async move { c.analyze(request).await }
        })
        .await?
        .terms
        .into_iter()
        .map(Term::try_from)
        .collect()
    }
}

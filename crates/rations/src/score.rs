//! Scores of full-text matches (T167): Redis's default scorer, BM25STD, over the words of a
//! document.
//!
//! A score is the sum, over the terms of a query a document matches, of
//! `weight * idf * f * (k1 + 1) / (f + k1 * (1 - b + b * length / average length))`, with
//! `k1` 1.2 and `b` 0.75, where `f` is how often the term occurs in the document, `length`
//! the document's word count and `idf = ln(1 + (N - n + 0.5) / (n + 0.5))` for `N` documents
//! in the index and `n` that hold the term, times the index's default document score. This
//! module holds the arithmetic, the shape of a query as the score sees it ([`ScoreNode`]), what is
//! counted in a document ([`DocTerms`]) and in the index ([`ScoreStats`]), and Redis's
//! explanation of a score ([`Explain`]). It does not run queries: the statistics of the
//! partitions of an index are added up with [`ScoreStats::merge`] before any document is scored.
//!
//! ```
//! use rations::schema::TagOptions;
//! use rations::score::{score, DocTerms, ScoreNode, ScoreStats};
//!
//! let field = TagOptions { words: true, ..TagOptions::default() };
//! let mut doc = DocTerms::new();
//! doc.add_field(&field, b"quick brown fox", 1.0);
//! // Three documents of three words, one of them holding `fox`.
//! let mut stats = ScoreStats::new();
//! stats.add_document(3);
//! stats.add_document(3);
//! stats.add_document(3);
//! stats.add_term(b"fox", 1);
//!
//! let scored = score(&ScoreNode::term("fox"), &doc, &stats, 1.0).expect("it matches");
//! // idf = ln(1 + 2.5 / 1.5), and the length is the average, so the rest is 1.
//! assert!((scored.score - (1.0f64 + 2.5 / 1.5).ln()).abs() < 1e-6);
//! assert_eq!(scored.explain.text, "Final BM25 : words BM25 0.98 * document score 1.00");
//! ```

use std::collections::BTreeMap;

use crate::schema::TagOptions;

/// BM25's `k1`, a `float` in Redis.
const K1: f32 = 1.2;
/// BM25's `b`, a `float` in Redis.
const B: f32 = 0.75;

/// The inverse document frequency of a term held by `term_docs` of `total_docs` documents:
/// `ln(1 + (N - n + 0.5) / (n + 0.5))`, with `N` raised to `n` if it is below (as it can be
/// for a moment while documents are removed).
///
/// ```
/// use rations::score::idf;
///
/// assert!(idf(1000, 1) > idf(1000, 500));
/// assert_eq!(idf(5, 10), idf(10, 10));
/// ```
pub fn idf(total_docs: u64, term_docs: u64) -> f64 {
    let total = total_docs.max(term_docs) as f64;
    let term = term_docs as f64;
    (1.0 + (total - term + 0.5) / (term + 0.5)).ln()
}

/// One term's part of a score: `weight * idf * f * (k1 + 1) / (f + k1 * (1 - b + b * length /
/// average_length))`, with Redis's mix of `float` and `double` arithmetic so that the last digits
/// agree.
///
/// An average length of 0 (every text of the index is empty) has no ratio to it: the document
/// then counts as one of average length, so the score is always a number.
///
/// ```
/// use rations::score::term_score;
///
/// // A document of average length: the denominator is f + k1, and the score idf * f * 2.2 / (f + 1.2).
/// let s = term_score(1.0, 2.0, 1.0, 10, 10.0);
/// assert!((s - 2.0 * 2.2 / 2.2).abs() < 1e-6);
/// // Only empty texts: the same as a document of average length.
/// assert_eq!(term_score(1.0, 2.0, 1.0, 0, 0.0), s);
/// ```
pub fn term_score(weight: f64, idf: f64, f: f64, length: u32, average_length: f64) -> f64 {
    let ratio = if average_length == 0.0 {
        f64::from(B)
    } else {
        f64::from(B * length as f32) / average_length
    };
    let denominator = f + f64::from(K1) * (f64::from(1.0f32 - B) + ratio);
    weight * idf * f * f64::from(K1 + 1.0f32) / denominator
}

/// What a query asks of a document's score, as a tree (T167): which words it looks for and
/// how they combine.
#[derive(Clone, Debug, PartialEq)]
pub enum ScoreNode {
    /// A word of the index, a stem (`+run`) included.
    Term {
        /// The token as the index holds it.
        token: Vec<u8>,
        /// The weight of the term, 1 unless the query says otherwise.
        weight: f64,
    },
    /// Terms joined by AND (`all`) or OR (a prefix, a stem and its word, `|`): the sum of the
    /// children that match the document, times `weight`. An AND matches when every child does,
    /// an OR when one does.
    Sum {
        /// Whether every child must match.
        all: bool,
        /// The weight of the node, 1 unless the query says otherwise.
        weight: f64,
        /// The children.
        children: Vec<ScoreNode>,
    },
    /// `*`: it scores by the length of the document alone.
    Wildcard {
        /// The weight of the node.
        weight: f64,
    },
    /// A should part: it matches every document, and adds what the child scores where that matches.
    Optional(Box<ScoreNode>),
    /// A tag, a number or a negation: it matches whatever the filter decides and adds nothing.
    Flat,
}

impl ScoreNode {
    /// A term of weight 1.
    pub fn term(token: impl AsRef<[u8]>) -> Self {
        Self::Term {
            token: token.as_ref().to_vec(),
            weight: 1.0,
        }
    }

    /// An AND of `children`, of weight 1.
    pub fn all(children: Vec<ScoreNode>) -> Self {
        Self::Sum {
            all: true,
            weight: 1.0,
            children,
        }
    }

    /// An OR of `children`, of weight 1.
    pub fn any(children: Vec<ScoreNode>) -> Self {
        Self::Sum {
            all: false,
            weight: 1.0,
            children,
        }
    }

    /// Whether it holds neither a word nor `*`, so that no document's words count in the score.
    pub(crate) fn scores_nothing(&self) -> bool {
        match self {
            Self::Term { .. } | Self::Wildcard { .. } => false,
            Self::Sum { children, .. } => children.iter().all(Self::scores_nothing),
            Self::Optional(child) => child.scores_nothing(),
            Self::Flat => true,
        }
    }

    /// Every token the node names, for the statistics of a query.
    pub fn tokens(&self, out: &mut Vec<Vec<u8>>) {
        match self {
            Self::Term { token, .. } => out.push(token.clone()),
            Self::Sum { children, .. } => children.iter().for_each(|c| c.tokens(out)),
            Self::Optional(child) => child.tokens(out),
            Self::Wildcard { .. } | Self::Flat => {}
        }
    }
}

/// The words of one document, counted as Redis counts them: over every word field, each
/// occurrence adds the field's weight (cut to an integer, at least 1) to its word, a fifth of
/// it to the word's `+stem`, and the weight to the document's length.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DocTerms {
    counts: BTreeMap<Vec<u8>, u32>,
    length: u32,
}

impl DocTerms {
    /// A document without words.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds the value of a word field of weight `weight` (`options` are the field's).
    pub fn add_field(&mut self, options: &TagOptions, value: &[u8], weight: f64) {
        let (counts, length) = options.frequencies(value, weight);
        for (token, count) in counts {
            let sum = self.counts.entry(token).or_default();
            *sum = sum.saturating_add(count);
        }
        self.length = self.length.saturating_add(length);
    }

    /// How often the token occurs (its count), 0 if it does not.
    pub fn freq(&self, token: &[u8]) -> u32 {
        self.counts.get(token).copied().unwrap_or(0)
    }

    /// The document's length: the weighted number of its words.
    pub fn length(&self) -> u32 {
        self.length
    }
}

/// The words of a document as a score asks for them.
pub(crate) trait DocWords {
    /// How often the token occurs, as [`DocTerms::freq`] gives it.
    fn freq(&self, token: &[u8]) -> u32;
    /// The document's length, as [`DocTerms::length`] gives it.
    fn length(&self) -> u32;
}

impl DocWords for DocTerms {
    fn freq(&self, token: &[u8]) -> u32 {
        DocTerms::freq(self, token)
    }

    fn length(&self) -> u32 {
        DocTerms::length(self)
    }
}

/// What the index holds, to score against: how many documents, how long they are together, and
/// how many hold each term the query names. Statistics of several partitions add up with
/// [`merge`](Self::merge).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScoreStats {
    docs: u64,
    total_length: u64,
    term_docs: BTreeMap<Vec<u8>, u64>,
}

impl ScoreStats {
    /// Statistics of an empty index.
    pub fn new() -> Self {
        Self::default()
    }

    /// Counts a document of `length`.
    pub fn add_document(&mut self, length: u32) {
        self.docs += 1;
        self.total_length += u64::from(length);
    }

    /// Counts `docs` documents of `length` words together.
    pub fn add_documents(&mut self, docs: u64, length: u64) {
        self.docs += docs;
        self.total_length += length;
    }

    /// Counts `docs` documents holding `token` more.
    pub fn add_term(&mut self, token: &[u8], docs: u64) {
        *self.term_docs.entry(token.to_vec()).or_default() += docs;
    }

    /// Adds the statistics of another partition of the same index.
    pub fn merge(&mut self, other: &ScoreStats) {
        self.docs += other.docs;
        self.total_length += other.total_length;
        for (token, docs) in &other.term_docs {
            *self.term_docs.entry(token.clone()).or_default() += docs;
        }
    }

    /// The documents of the index.
    pub fn docs(&self) -> u64 {
        self.docs
    }

    /// The documents' lengths added up.
    pub fn total_length(&self) -> u64 {
        self.total_length
    }

    /// The documents that hold `token`.
    pub fn term_docs(&self, token: &[u8]) -> u64 {
        self.term_docs.get(token).copied().unwrap_or(0)
    }

    /// The average length of a document, 0 for an empty index.
    pub fn average_length(&self) -> f64 {
        if self.docs == 0 {
            0.0
        } else {
            self.total_length as f64 / self.docs as f64
        }
    }

    /// The statistics as bytes, for sending between partitions; [`decode`](Self::decode) reads
    /// them back.
    ///
    /// ```
    /// use rations::score::ScoreStats;
    /// let mut stats = ScoreStats::new();
    /// stats.add_document(3);
    /// stats.add_term(b"fox", 1);
    /// assert_eq!(ScoreStats::decode(&stats.encode()), Some(stats));
    /// assert_eq!(ScoreStats::decode(b"no"), None);
    /// ```
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&self.docs.to_le_bytes());
        out.extend_from_slice(&self.total_length.to_le_bytes());
        out.extend_from_slice(&(self.term_docs.len() as u64).to_le_bytes());
        for (token, docs) in &self.term_docs {
            out.extend_from_slice(&(token.len() as u64).to_le_bytes());
            out.extend_from_slice(token);
            out.extend_from_slice(&docs.to_le_bytes());
        }
        out
    }

    /// Reads statistics written by [`encode`](Self::encode); `None` for bytes that are not.
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        fn take<'a>(rest: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
            let (head, tail) = rest.split_at_checked(n)?;
            *rest = tail;
            Some(head)
        }
        fn number(rest: &mut &[u8]) -> Option<u64> {
            Some(u64::from_le_bytes(take(rest, 8)?.try_into().ok()?))
        }
        let mut rest = bytes;
        let docs = number(&mut rest)?;
        let total_length = number(&mut rest)?;
        let count = number(&mut rest)?;
        let mut term_docs = BTreeMap::new();
        for _ in 0..count {
            let len = usize::try_from(number(&mut rest)?).ok()?;
            let token = take(&mut rest, len)?.to_vec();
            term_docs.insert(token, number(&mut rest)?);
        }
        rest.is_empty().then_some(Self {
            docs,
            total_length,
            term_docs,
        })
    }

    /// The tokens counted, with the documents that hold each.
    pub fn terms(&self) -> impl Iterator<Item = (&[u8], u64)> {
        self.term_docs.iter().map(|(t, &n)| (t.as_slice(), n))
    }
}

/// Redis's account of a score (`explain_score`): a line of text and what it was made of.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Explain {
    /// The line, as Redis words it.
    pub text: String,
    /// The explanations of the parts, in the order of the query.
    pub children: Vec<Explain>,
}

impl Explain {
    fn leaf(text: String) -> Self {
        Self {
            text,
            children: Vec::new(),
        }
    }
}

/// A document's score, with the account of it.
#[derive(Clone, Debug, PartialEq)]
pub struct Scored {
    /// The score.
    pub score: f64,
    /// How it came about.
    pub explain: Explain,
}

/// The score of a document that matches a query, or `None` when the document does not match the
/// tree. `default_score` is the index's (`default_score`, §15.3), the document's score in Redis.
pub fn score(
    node: &ScoreNode,
    doc: &DocTerms,
    stats: &ScoreStats,
    default_score: f64,
) -> Option<Scored> {
    score_of(node, doc, stats, default_score)
}

/// [`score`] of a document whose words are read from anywhere.
pub(crate) fn score_of(
    node: &ScoreNode,
    doc: &impl DocWords,
    stats: &ScoreStats,
    default_score: f64,
) -> Option<Scored> {
    let (sum, explain) = node_score(node, doc, stats)?;
    let total = default_score * sum;
    Some(Scored {
        score: total,
        explain: Explain {
            text: format!("Final BM25 : words BM25 {sum:.2} * document score {default_score:.2}"),
            children: vec![explain],
        },
    })
}

/// The score of a document that matches a query, as [`score`] gives it, without the account of
/// it: cheaper, for ranking many documents.
pub fn score_value(
    node: &ScoreNode,
    doc: &DocTerms,
    stats: &ScoreStats,
    default_score: f64,
) -> Option<f64> {
    value_of(node, doc, stats, default_score)
}

/// [`score_value`] of a document whose words are read from anywhere.
pub(crate) fn value_of(
    node: &ScoreNode,
    doc: &impl DocWords,
    stats: &ScoreStats,
    default_score: f64,
) -> Option<f64> {
    node_value(node, doc, stats).map(|sum| default_score * sum)
}

fn node_value(node: &ScoreNode, doc: &impl DocWords, stats: &ScoreStats) -> Option<f64> {
    match node {
        ScoreNode::Term { token, weight } => {
            let f = f64::from(doc.freq(token));
            if f == 0.0 {
                return None;
            }
            let idf = idf(stats.docs(), stats.term_docs(token));
            Some(term_score(
                *weight,
                idf,
                f,
                doc.length(),
                stats.average_length(),
            ))
        }
        ScoreNode::Sum {
            all,
            weight,
            children,
        } => {
            let mut sum = 0.0;
            let mut matched = 0usize;
            for value in children.iter().filter_map(|c| node_value(c, doc, stats)) {
                sum += value;
                matched += 1;
            }
            let matches = if *all {
                matched == children.len()
            } else {
                matched > 0
            };
            matches.then_some(sum * weight)
        }
        ScoreNode::Wildcard { weight } => Some(term_score(
            *weight,
            1.0,
            1.0,
            doc.length(),
            stats.average_length(),
        )),
        ScoreNode::Optional(child) => Some(node_value(child, doc, stats).unwrap_or(0.0)),
        ScoreNode::Flat => Some(0.0),
    }
}

fn term_line(
    token: &[u8],
    value: f64,
    weight: f64,
    idf: f64,
    f: f64,
    length: u32,
    average: f64,
) -> Explain {
    Explain::leaf(format!(
        "{}: ({value:.2} = Weight {weight:.2} * IDF {idf:.2} * (F {f:.2} * (k1 1.2 + 1)) / \
         (F {f:.2} + k1 1.2 * (1 - b 0.75 + b 0.75 * Doc Len {length} / Average Doc Len {average:.2})))",
        String::from_utf8_lossy(token)
    ))
}

fn node_score(node: &ScoreNode, doc: &impl DocWords, stats: &ScoreStats) -> Option<(f64, Explain)> {
    let average = stats.average_length();
    match node {
        ScoreNode::Term { token, weight } => {
            let f = f64::from(doc.freq(token));
            if f == 0.0 {
                return None;
            }
            let idf = idf(stats.docs(), stats.term_docs(token));
            let value = term_score(*weight, idf, f, doc.length(), average);
            Some((
                value,
                term_line(token, value, *weight, idf, f, doc.length(), average),
            ))
        }
        ScoreNode::Sum {
            all,
            weight,
            children,
        } => {
            let matched: Vec<(f64, Explain)> = children
                .iter()
                .filter_map(|child| node_score(child, doc, stats))
                .collect();
            let matches = if *all {
                matched.len() == children.len()
            } else {
                !matched.is_empty()
            };
            if !matches {
                return None;
            }
            let sum: f64 = matched.iter().map(|(value, _)| value).sum();
            Some((
                sum * weight,
                Explain {
                    text: format!("(Weight {weight:.2} * children BM25 {sum:.2})"),
                    children: matched.into_iter().map(|(_, e)| e).collect(),
                },
            ))
        }
        ScoreNode::Wildcard { weight } => {
            let value = term_score(*weight, 1.0, 1.0, doc.length(), average);
            Some((
                value,
                term_line(b"*", value, *weight, 1.0, 1.0, doc.length(), average),
            ))
        }
        ScoreNode::Optional(child) => {
            node_score(child, doc, stats).or_else(|| node_score(&ScoreNode::Flat, doc, stats))
        }
        ScoreNode::Flat => Some((
            0.0,
            Explain::leaf("Irrelevant token -> score is 0".to_owned()),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn field() -> TagOptions {
        TagOptions {
            words: true,
            stem: true,
            ..TagOptions::default()
        }
    }

    /// Three documents of 4 words each, `run` in two and `fox` in one.
    fn stats() -> ScoreStats {
        let mut stats = ScoreStats::new();
        for _ in 0..3 {
            stats.add_document(4);
        }
        stats.add_term(b"fox", 1);
        stats.add_term(b"run", 2);
        stats.add_term(b"+run", 2);
        stats
    }

    #[test]
    fn the_value_alone_equals_the_score() {
        let mut doc = DocTerms::new();
        doc.add_field(&field(), b"quick fox fox runs run", 2.0);
        let stats = stats();
        let tree = ScoreNode::any(vec![
            ScoreNode::all(vec![ScoreNode::term("fox"), ScoreNode::term("+run")]),
            ScoreNode::Wildcard { weight: 1.0 },
            ScoreNode::Flat,
        ]);
        let full = score(&tree, &doc, &stats, 0.5).expect("matches");
        assert_eq!(score_value(&tree, &doc, &stats, 0.5), Some(full.score));
        assert_eq!(
            score_value(&ScoreNode::term("nope"), &doc, &stats, 1.0),
            None
        );
    }

    #[test]
    fn the_idf_follows_the_documents_that_hold_the_term() {
        assert!((idf(3, 1) - (1.0f64 + 2.5 / 1.5).ln()).abs() < 1e-12);
        assert!((idf(3, 3) - (1.0f64 + 0.5 / 3.5).ln()).abs() < 1e-12);
        // Never below zero, even when the counts disagree for a moment.
        assert!(idf(2, 5) > 0.0);
        assert!(idf(1000, 1) > idf(1000, 2));
    }

    #[test]
    fn the_formula_keeps_spec_float_rounding() {
        // idf 1, f 1, length 4 of an average 4: 2.2f32 / (1 + 1.2f32 * 1) = 1.0000000...
        let s = term_score(1.0, 1.0, 1.0, 4, 4.0);
        assert_eq!(s, f64::from(1.2f32 + 1.0f32) / (1.0 + f64::from(1.2f32)));
        // A longer document scores less, a repeated word more, a heavier term more.
        assert!(term_score(1.0, 1.0, 1.0, 8, 4.0) < s);
        assert!(term_score(1.0, 1.0, 2.0, 4, 4.0) > s);
        assert!(term_score(2.0, 1.0, 1.0, 4, 4.0) > s);
        // Without an average length, a document of any length counts as an average one.
        assert_eq!(term_score(1.0, 1.0, 1.0, 0, 0.0), s);
        assert_eq!(term_score(1.0, 1.0, 1.0, 9, 0.0), s);
    }

    #[test]
    fn everything_scores_a_number_when_every_text_is_empty() {
        let mut stats = ScoreStats::new();
        stats.add_document(0);
        let star = ScoreNode::Wildcard { weight: 1.0 };
        let scored = score(&star, &DocTerms::new(), &stats, 1.0).expect("matches");
        assert_eq!(scored.score, term_score(1.0, 1.0, 1.0, 4, 4.0));
        assert_eq!(
            score_value(&star, &DocTerms::new(), &stats, 1.0),
            Some(scored.score)
        );
        assert!(!scored.explain.children[0].text.contains("NaN"));
    }

    #[test]
    fn a_term_scores_by_its_count_and_the_length() {
        let mut doc = DocTerms::new();
        doc.add_field(&field(), b"quick fox fox jumps", 1.0);
        assert_eq!((doc.freq(b"fox"), doc.length()), (2, 4));
        let stats = stats();
        let want = term_score(1.0, idf(3, 1), 2.0, 4, 4.0);
        let scored = score(&ScoreNode::term("fox"), &doc, &stats, 1.0).expect("matches");
        assert_eq!(scored.score, want);
        // The index's default score multiplies it.
        let half = score(&ScoreNode::term("fox"), &doc, &stats, 0.5).expect("matches");
        assert_eq!(half.score, 0.5 * want);
        // A word the document lacks is no match.
        assert_eq!(score(&ScoreNode::term("dog"), &doc, &stats, 1.0), None);
    }

    #[test]
    fn and_and_or_add_the_children_that_match() {
        let mut doc = DocTerms::new();
        doc.add_field(&field(), b"quick fox runs now", 1.0);
        let stats = stats();
        let fox = term_score(1.0, idf(3, 1), 1.0, 4, 4.0);
        let run = term_score(1.0, idf(3, 2), 1.0, 4, 4.0);
        let both = ScoreNode::all(vec![ScoreNode::term("fox"), ScoreNode::term("+run")]);
        assert_eq!(
            score(&both, &doc, &stats, 1.0).map(|s| s.score),
            Some(fox + run)
        );
        // `dog` is missing: an AND does not match, an OR scores what is there.
        let and = ScoreNode::all(vec![ScoreNode::term("fox"), ScoreNode::term("dog")]);
        assert_eq!(score(&and, &doc, &stats, 1.0), None);
        let or = ScoreNode::any(vec![ScoreNode::term("fox"), ScoreNode::term("dog")]);
        assert_eq!(score(&or, &doc, &stats, 1.0).map(|s| s.score), Some(fox));
        // A weight multiplies the sum of its children.
        let heavy = ScoreNode::Sum {
            all: false,
            weight: 3.0,
            children: vec![ScoreNode::term("fox")],
        };
        assert_eq!(
            score(&heavy, &doc, &stats, 1.0).map(|s| s.score),
            Some(3.0 * fox)
        );
        // An AND inside an OR counts only when whole.
        let nested = ScoreNode::any(vec![and, ScoreNode::term("+run")]);
        assert_eq!(
            score(&nested, &doc, &stats, 1.0).map(|s| s.score),
            Some(run)
        );
    }

    #[test]
    fn a_wildcard_scores_by_length_and_a_flat_node_by_nothing() {
        let mut doc = DocTerms::new();
        doc.add_field(&field(), b"quick fox runs now", 1.0);
        let stats = stats();
        let star = score(&ScoreNode::Wildcard { weight: 1.0 }, &doc, &stats, 1.0).expect("matches");
        assert_eq!(star.score, term_score(1.0, 1.0, 1.0, 4, 4.0));
        let flat = score(&ScoreNode::Flat, &doc, &stats, 1.0).expect("matches");
        assert_eq!(flat.score, 0.0);
        let with_fox = ScoreNode::all(vec![ScoreNode::Flat, ScoreNode::term("fox")]);
        assert_eq!(
            score(&with_fox, &doc, &stats, 1.0).map(|s| s.score),
            Some(term_score(1.0, idf(3, 1), 1.0, 4, 4.0))
        );
    }

    #[test]
    fn the_explanation_is_worded_as_specified() {
        let mut doc = DocTerms::new();
        doc.add_field(&field(), b"quick fox runs now", 1.0);
        let stats = stats();
        let tree = ScoreNode::all(vec![ScoreNode::term("fox"), ScoreNode::Flat]);
        let scored = score(&tree, &doc, &stats, 1.0).expect("matches");
        assert_eq!(
            scored.explain.text,
            "Final BM25 : words BM25 0.98 * document score 1.00"
        );
        let [root] = &scored.explain.children[..] else {
            panic!("one child: {:?}", scored.explain)
        };
        assert_eq!(root.text, "(Weight 1.00 * children BM25 0.98)");
        assert_eq!(
            root.children[0].text,
            "fox: (0.98 = Weight 1.00 * IDF 0.98 * (F 1.00 * (k1 1.2 + 1)) / (F 1.00 + k1 1.2 * \
             (1 - b 0.75 + b 0.75 * Doc Len 4 / Average Doc Len 4.00)))"
        );
        assert_eq!(root.children[1].text, "Irrelevant token -> score is 0");
    }

    #[test]
    fn statistics_add_up_across_partitions() {
        let (mut a, mut b) = (ScoreStats::new(), ScoreStats::new());
        a.add_document(2);
        a.add_term(b"x", 1);
        b.add_document(4);
        b.add_document(6);
        b.add_term(b"x", 2);
        b.add_term(b"y", 1);
        a.merge(&b);
        assert_eq!(
            (a.docs(), a.total_length(), a.average_length()),
            (3, 12, 4.0)
        );
        assert_eq!(
            (a.term_docs(b"x"), a.term_docs(b"y"), a.term_docs(b"z")),
            (3, 1, 0)
        );
        assert_eq!(ScoreStats::new().average_length(), 0.0);
    }

    #[test]
    fn counts_follow_field_weights_and_stems() {
        let mut doc = DocTerms::new();
        doc.add_field(&field(), b"running runs", 1.0);
        doc.add_field(&field(), b"running", 2.0);
        // `running`: 1 + 2; the stem `+run` once per occurrence at weight 1 and once at weight 2
        // (a fifth of 2 is under 1, so 1): 1 + 1 + 1; the length is 1 + 1 + 2.
        assert_eq!(doc.freq(b"running"), 3);
        assert_eq!(doc.freq(b"+run"), 3);
        assert_eq!(doc.length(), 4);
        let mut nodes = Vec::new();
        ScoreNode::all(vec![
            ScoreNode::term("a"),
            ScoreNode::any(vec![ScoreNode::term("b")]),
        ])
        .tokens(&mut nodes);
        assert_eq!(nodes, [b"a".to_vec(), b"b".to_vec()]);
    }
}

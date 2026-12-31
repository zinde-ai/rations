//! Collection schemas: which fields are indexed and whether each is `Text` or `Numeric`.
//!
//! Field names are interned in [`FieldNames`], a thread-safe table owned by the database
//! that maps each name to a small [`FieldId`] and stores the name once for all of the
//! database's collections. A [`Schema`] holds field names until it is
//! [resolved](Schema::resolve) against that table into a [`ResolvedSchema`].

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::RwLock;

use crate::analyzer::{mark_len, AnalyzerDef, CompiledAnalyzer, Features, Filter, Language};
use crate::error::{Error, Result};
use crate::value::FieldId;
use crate::word_counts::{CountedToken, Occurrences};

/// How an indexed field is compared and sorted.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum FieldType {
    /// Compared byte for byte and sorted byte-wise.
    Text,
    /// Parsed as a number on write, compared and sorted by number value.
    Numeric,
    /// Stored and sorted like [`Text`](FieldType::Text), but matched by its tokens: the
    /// value split on a separator, trimmed and, unless case-sensitive, case-folded
    /// ([`TagOptions::tokens`]). One record can match several tags.
    Tag(TagOptions),
}

/// How a [`FieldType::Tag`] value is split into the tokens that filters match.
///
/// ```
/// use rations::schema::TagOptions;
///
/// let tags = TagOptions::default(); // `,`, case-insensitive
/// assert_eq!(tags.tokens(b" Red ,blue,,red"), vec![b"blue".to_vec(), b"red".to_vec()]);
/// assert_eq!(tags.normalize(b" RED "), b"red".to_vec());
///
/// let exact = TagOptions { separator: b';', case_sensitive: true, ..TagOptions::default() };
/// assert_eq!(exact.tokens(b"Red;red"), vec![b"Red".to_vec(), b"red".to_vec()]);
///
/// // A whole-value tag is one token, the value as stored: a Redis `sortable` text field.
/// let text = TagOptions { case_sensitive: true, fold_sort: true, whole: true, ..TagOptions::default() };
/// assert_eq!(text.tokens(b" The, End"), vec![b" The, End".to_vec()]);
/// assert_eq!(text.fold(b" The, End"), b" the, end".to_vec());
///
/// // A Redis `sortable` tag sorts and groups by its lower-cased whole value.
/// let sortable = TagOptions { fold_sort: true, ..TagOptions::default() };
/// assert_eq!(sortable.fold(b"Red , Blue"), b"red , blue".to_vec());
///
/// // A Redis `index_empty` tag keeps its empty tags: an empty value, or one with an empty part.
/// let empty = TagOptions { keep_empty: true, ..TagOptions::default() };
/// assert_eq!(empty.tokens(b"a, ,b"), vec![b"".to_vec(), b"a".to_vec(), b"b".to_vec()]);
/// assert_eq!(empty.tokens(b""), vec![b"".to_vec()]);
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TagOptions {
    /// The byte between tags in a stored value.
    pub separator: u8,
    /// `false`: tags and query values are compared in lower case.
    pub case_sensitive: bool,
    /// `true`: sorting and grouping use the [folded](TagOptions::fold) whole value, and a
    /// group shows it; `false`: they use the stored value, as for a text field.
    pub fold_sort: bool,
    /// `true`: the whole value is the one token, neither split nor trimmed (lower-cased
    /// unless case-sensitive), so filters match the whole value like a text field's.
    pub whole: bool,
    /// `true`: an empty part of the value (after trimming) is a token too, the empty tag,
    /// so filters can find it (Redis's `index_empty`, T113); `false`: empty parts are dropped.
    pub keep_empty: bool,
    /// `true`: the value is split into its [`words`] (T160), as Redis splits a text
    /// field: on white space and punctuation, lower-cased unless case-sensitive, without the
    /// [stopwords](STOPWORDS). The separator is not used and `whole` must be `false`;
    /// `keep_empty` makes an empty value (no byte at all) the one empty token.
    pub words: bool,
    /// `true` (with [`words`](TagOptions::words)): each word of four bytes or more is also
    /// indexed under its English [stem](stem_token), so a query for `running` finds `runs`
    /// (T164), as Redis does unless a field is `no_stem`.
    pub stem: bool,
    /// With [`words`](TagOptions::words): the analyzer that makes the terms of a value, in
    /// place of the split into words above. `None` for a field of the built-in analyzers
    /// `english` (`words` and `stem`) and `standard` (`words`), which need no definition.
    /// [`TagOptions::analyzed`] gives the options that go with an analyzer.
    pub analyzer: Option<Arc<CompiledAnalyzer>>,
}

impl Default for TagOptions {
    /// Comma-separated and case-insensitive, like a tag field of Redis.
    fn default() -> Self {
        TagOptions {
            separator: b',',
            case_sensitive: false,
            fold_sort: false,
            whole: false,
            keep_empty: false,
            words: false,
            stem: false,
            analyzer: None,
        }
    }
}

/// Redis 8.2.3's default stopwords: words that a full-text index leaves out (T135, T160).
pub const STOPWORDS: [&str; 33] = [
    "a", "is", "the", "an", "and", "are", "as", "at", "be", "but", "by", "for", "if", "in", "into",
    "it", "no", "not", "of", "on", "or", "such", "that", "their", "then", "there", "these", "they",
    "this", "to", "was", "will", "with",
];

/// Whether `byte` ends a word (T160): white space and Redis's default punctuation separators
/// `, . < > { } [ ] " ' : ; ! @ # $ % ^ & * ( ) - + = ~`. Of the other bytes only those of a
/// [mark](mark_len) end one; `_` is part of a word.
pub(crate) fn separates_words(byte: u8) -> bool {
    byte.is_ascii_whitespace() || b",.<>{}[]\"':;!@#$%^&*()-+=~".contains(&byte)
}

/// The distinct words of a stored value, sorted byte-wise (T160): the value is split where
/// white space, one of Redis's punctuation separators or a mark (`?`, `…`, a typographic quotation mark, a dash,
/// a no-break space) stands; a `\` before a separator or another `\` makes it
/// part of the word, and a `\` before anything else ends the word, like a separator; each
/// word is lower-cased (Unicode for valid UTF-8, ASCII otherwise) unless `case_sensitive`;
/// the [stopwords](STOPWORDS) are dropped, in any case.
///
/// ```
/// use rations::schema::words;
///
/// assert_eq!(words(b"The Quick, brown-fox! (it's 2 FAST)", false),
///            vec![b"2".to_vec(), b"brown".to_vec(), b"fast".to_vec(), b"fox".to_vec(),
///                 b"quick".to_vec(), b"s".to_vec()]);
/// assert_eq!(words(b"Red\\-ish red", true), vec![b"Red-ish".to_vec(), b"red".to_vec()]);
/// assert_eq!(words("“Shoes”—red?".as_bytes(), false), vec![b"red".to_vec(), b"shoes".to_vec()]);
/// assert!(words(b"the, a; IS", false).is_empty());
/// ```
pub fn words(value: &[u8], case_sensitive: bool) -> Vec<Vec<u8>> {
    let mut found: Vec<Vec<u8>> = split_words(value, case_sensitive)
        .into_iter()
        .map(|(_, word)| word)
        .collect();
    found.sort_unstable();
    found.dedup();
    found
}

/// The words of a stored value in the order they stand, each with its position (T165): the
/// splitting, folding and stopwords of [`words`], and the positions count the words kept from
/// 0, so a stopword takes none (not compared with Redis, `docs/DECISIONS.md`).
///
/// ```
/// use rations::schema::word_positions;
///
/// assert_eq!(word_positions(b"The quick brown fox", false),
///            vec![(0, b"quick".to_vec()), (1, b"brown".to_vec()), (2, b"fox".to_vec())]);
/// ```
pub fn word_positions(value: &[u8], case_sensitive: bool) -> Vec<(u32, Vec<u8>)> {
    split_words(value, case_sensitive)
}

/// A word of a stored value with the bytes it covers (T168): what a highlight wraps.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WordSpan {
    /// The word's position among the words kept, as [`word_positions`] counts it.
    pub position: u32,
    /// The word as indexed: lower-cased unless the field is case-sensitive, escapes removed.
    pub word: Vec<u8>,
    /// Where the word starts in the value, in bytes.
    pub start: usize,
    /// Where the word ends in the value (after its last byte, an escape included).
    pub end: usize,
}

/// The words of a stored value with the bytes each covers (T168): the splitting, folding,
/// stopwords and positions of [`word_positions`], and where each word stands in `value`.
///
/// ```
/// use rations::schema::word_spans;
///
/// let spans = word_spans(b"The Quick fox", false);
/// assert_eq!((spans[0].start, spans[0].end), (4, 9));
/// assert_eq!(spans[0].word, b"quick");
/// assert_eq!(spans[1].position, 1);
/// ```
pub fn word_spans(value: &[u8], case_sensitive: bool) -> Vec<WordSpan> {
    split_spans(value, case_sensitive, true)
}

/// English and standard word spans, with accents folded after stopwords.
pub(crate) fn english_word_spans(value: &[u8], case_sensitive: bool) -> Vec<WordSpan> {
    let mut spans = word_spans(value, case_sensitive);
    for span in &mut spans {
        crate::analyzer::fold_accents(&mut span.word);
    }
    spans
}

/// The words of [`english_word_spans`] without their bytes, for indexing.
fn english_words(value: &[u8], case_sensitive: bool) -> Vec<(u32, Vec<u8>)> {
    let mut words = split_words(value, case_sensitive);
    for (_, word) in &mut words {
        crate::analyzer::fold_accents(word);
    }
    words
}

/// Every word of `value` with its bytes, unfolded and stopwords kept, positions counting all
/// the words: what an analyzer's standard tokenizer cuts before its filters run.
pub(crate) fn raw_word_spans(value: &[u8]) -> Vec<WordSpan> {
    split_spans(value, true, false)
}

/// The splitting behind [`word_spans`] and [`raw_word_spans`]: with `drop_stopwords` a
/// stopword (in any case) is left out and takes no position.
fn split_spans(value: &[u8], case_sensitive: bool, drop_stopwords: bool) -> Vec<WordSpan> {
    let mut found: Vec<WordSpan> = Vec::new();
    let mut word: Vec<u8> = Vec::new();
    let mut start = 0usize;
    let mut end = |word: &mut Vec<u8>, start: usize, stop: usize| {
        if !word.is_empty() {
            let finished = std::mem::take(word);
            let folded = if case_sensitive {
                finished
            } else {
                lower(&finished)
            };
            let stop_word = drop_stopwords && is_stopword(&folded);
            if !stop_word {
                let position = u32::try_from(found.len()).unwrap_or(u32::MAX);
                found.push(WordSpan {
                    position,
                    word: folded,
                    start,
                    end: stop,
                });
            }
        }
    };
    let mut i = 0usize;
    while i < value.len() {
        let byte = value[i];
        if byte == b'\\' {
            match value.get(i + 1) {
                Some(&next) if separates_words(next) || next == b'\\' => {
                    if word.is_empty() {
                        start = i;
                    }
                    word.push(next);
                    i += 2;
                }
                _ => {
                    end(&mut word, start, i);
                    i += 1;
                }
            }
        } else if separates_words(byte) {
            end(&mut word, start, i);
            i += 1;
        } else if let Some(len) = mark_len(&value[i..]) {
            end(&mut word, start, i);
            i += len;
        } else {
            if word.is_empty() {
                start = i;
            }
            word.push(byte);
            i += 1;
        }
    }
    end(&mut word, start, value.len());
    found
}

/// Splits a value into its words with their positions, as [`words`] and [`word_positions`] do.
fn split_words(value: &[u8], case_sensitive: bool) -> Vec<(u32, Vec<u8>)> {
    word_spans(value, case_sensitive)
        .into_iter()
        .map(|span| (span.position, span.word))
        .collect()
}

/// Whether one position can be picked from each list of `terms` (the positions of each term of
/// a query in a value, ascending) so that the terms stand within `slop` words of each other
/// (T165): the words between the first and the last picked, the terms themselves not counted;
/// `None` is no limit. With `in_order` the positions must rise from term to term; otherwise the
/// terms may stand in any order, each at a position of its own.
///
/// ```
/// use rations::schema::within_slop;
///
/// // "a b" with a at 0 and 5, b at 1: next to each other, in order.
/// assert!(within_slop(&[vec![0, 5], vec![1]], Some(0), true));
/// // b before a is out of order, and one word apart from the other a.
/// assert!(!within_slop(&[vec![5], vec![1]], Some(0), true));
/// assert!(within_slop(&[vec![5], vec![1]], None, false));
/// assert!(within_slop(&[vec![3], vec![1]], Some(1), false));
/// assert!(!within_slop(&[vec![3], vec![1]], Some(0), false));
/// ```
pub fn within_slop(terms: &[Vec<u32>], slop: Option<u32>, in_order: bool) -> bool {
    if terms.is_empty() || terms.iter().any(Vec::is_empty) {
        return false;
    }
    let spare = |first: u32, last: u32| {
        // The words strictly between the first and the last, less the other terms' own.
        let others = u32::try_from(terms.len() - 1).unwrap_or(u32::MAX);
        last.saturating_sub(first).saturating_sub(others)
    };
    let fits = |first: u32, last: u32| slop.is_none_or(|slop| spare(first, last) <= slop);
    if in_order {
        return terms[0].iter().any(|&first| {
            let mut at = first;
            for term in &terms[1..] {
                match term.iter().find(|&&p| p > at) {
                    Some(&p) => at = p,
                    None => return false,
                }
            }
            fits(first, at)
        });
    }
    // Any order: the narrowest window of positions that holds every term at a position of its
    // own. Events are (position, term), read in position order.
    let mut events: Vec<(u32, usize)> = terms
        .iter()
        .enumerate()
        .flat_map(|(i, term)| term.iter().map(move |&p| (p, i)))
        .collect();
    events.sort_unstable();
    let mut start = 0;
    for end in 0..events.len() {
        // Shrink from the left while the window still holds every term.
        while start <= end && distinct_cover(&events[start..=end], terms.len()) {
            if fits(events[start].0, events[end].0) {
                return true;
            }
            start += 1;
        }
    }
    false
}

/// Whether the events `(position, term)` of a window pick a different position for each of
/// `count` terms.
fn distinct_cover(window: &[(u32, usize)], count: usize) -> bool {
    fn pick(window: &[(u32, usize)], term: usize, count: usize, used: &mut Vec<u32>) -> bool {
        if term == count {
            return true;
        }
        for &(position, owner) in window {
            if owner == term && !used.contains(&position) {
                used.push(position);
                if pick(window, term + 1, count, used) {
                    return true;
                }
                used.pop();
            }
        }
        false
    }
    pick(window, 0, count, &mut Vec::new())
}

/// What one occurrence of a word of a field of weight `weight` adds to the word's count and to
/// the length of the document, in Redis's scores (T167): the weight cut to an integer, and at
/// least 1.
///
/// ```
/// use rations::schema::word_increment;
///
/// assert_eq!((word_increment(1.0), word_increment(2.9), word_increment(0.5)), (1, 2, 1));
/// ```
pub fn word_increment(weight: f64) -> u32 {
    // Redis keeps the weight in a `float`.
    (weight as f32).max(1.0) as u32
}

/// What one occurrence of a word adds to the count of its stem (T167): a fifth of the field's
/// weight, cut to an integer, and at least 1.
///
/// ```
/// use rations::schema::stem_increment;
///
/// assert_eq!((stem_increment(1.0), stem_increment(5.0), stem_increment(10.0)), (1, 1, 2));
/// ```
pub fn stem_increment(weight: f64) -> u32 {
    // Redis multiplies the float weight by 0.2 (a double) and keeps it in a float.
    ((f64::from(weight as f32) * 0.2) as f32).max(1.0) as u32
}

/// What the index keeps of a value of a tag or word field.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Analysis {
    /// The distinct tokens, sorted byte-wise, with how often each occurs.
    pub(crate) tokens: Vec<CountedToken>,
    /// The number of words.
    pub(crate) length: u32,
}

/// `tokens` sorted, each once with all its occurrences.
fn summed(mut tokens: Vec<CountedToken>) -> Vec<CountedToken> {
    tokens.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    tokens.dedup_by(|next, kept| {
        let same = next.0 == kept.0;
        if same {
            kept.1.add(next.1);
        }
        same
    });
    tokens
}

impl TagOptions {
    /// The options of a field whose terms `definition` makes: matched by those terms, in lower
    /// case if the definition lower-cases.
    ///
    /// Fails if [`AnalyzerDef::validate`] refuses the definition.
    ///
    /// ```
    /// use rations::analyzer::{AnalyzerDef, Filter, Tokenizer};
    /// use rations::schema::TagOptions;
    ///
    /// let field = TagOptions::analyzed(AnalyzerDef {
    ///     tokenizer: Tokenizer::EdgeNgram { min: 2, max: 3 },
    ///     filters: vec![Filter::Lowercase],
    /// })?;
    /// assert_eq!(field.tokens(b"Search"), vec![b"se".to_vec(), b"sea".to_vec()]);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn analyzed(definition: AnalyzerDef) -> Result<TagOptions> {
        CompiledAnalyzer::new(definition)
            .map(|analyzer| TagOptions::with_analyzer(Arc::new(analyzer)))
    }

    /// [`analyzed`](TagOptions::analyzed) for an analyzer that is ready.
    pub(crate) fn with_analyzer(analyzer: Arc<CompiledAnalyzer>) -> TagOptions {
        TagOptions {
            case_sensitive: !analyzer.has(Filter::Lowercase),
            words: true,
            analyzer: Some(analyzer),
            ..TagOptions::default()
        }
    }

    /// These options with the dictionary that `features` has for the analyzer, if that is a file.
    pub(crate) fn with_dictionary(self, features: &Features) -> TagOptions {
        let analyzer = self.analyzer.as_ref();
        match analyzer.and_then(|analyzer| analyzer.with_dictionary(features)) {
            Some(analyzer) => TagOptions {
                analyzer: Some(Arc::new(analyzer)),
                ..self
            },
            None => self,
        }
    }

    /// The distinct tokens of a stored value, sorted byte-wise: the value split on the
    /// separator, each part trimmed of ASCII spaces, empty parts dropped unless
    /// [`keep_empty`](TagOptions::keep_empty), and each [normalized](TagOptions::normalize).
    /// For a word field the words and their stems, or the terms of its
    /// [`analyzer`](TagOptions::analyzer).
    pub fn tokens(&self, value: &[u8]) -> Vec<Vec<u8>> {
        if self.words {
            let tokens = self.word_tokens(value).tokens.into_iter();
            return tokens.map(|(token, _)| token).collect();
        }
        if self.whole {
            return vec![self.normalize(value)];
        }
        let mut tokens: Vec<Vec<u8>> = value
            .split(|&b| b == self.separator)
            .map(|part| self.normalize(part))
            .filter(|token| self.keep_empty || !token.is_empty())
            .collect();
        tokens.sort_unstable();
        tokens.dedup();
        tokens
    }

    /// The tokens of a word field's value at each position (T165): a word and, when the field
    /// [stems](TagOptions::stem), its `+stem`; positions as [`word_positions`] gives them. With
    /// an [`analyzer`](TagOptions::analyzer), all its terms of each position.
    pub fn positions(&self, value: &[u8]) -> Vec<(u32, Vec<Vec<u8>>)> {
        self.positions_for(value, false)
    }

    /// [`positions`](TagOptions::positions); with `verbatim` a position that holds only the stem
    /// of a word its analyzer dropped is left out and not counted.
    pub(crate) fn positions_for(&self, value: &[u8], verbatim: bool) -> Vec<(u32, Vec<Vec<u8>>)> {
        if let Some(analyzer) = &self.analyzer {
            return analyzer.positions(value, verbatim);
        }
        english_words(value, self.case_sensitive)
            .into_iter()
            .map(|(position, word)| {
                let mut tokens = vec![word];
                if self.stem {
                    tokens.extend(stem_token(&tokens[0]));
                }
                (position, tokens)
            })
            .collect()
    }

    /// The occurrences of the tokens of a word field's value, as Redis counts them for its
    /// scores (T167), and the value's length: each word adds `increment` (the
    /// [field's weight](word_increment)) to its own count and to the length, and, when the field
    /// [stems](TagOptions::stem), the increment of a stem to the count of its `+stem` token (the
    /// stem adds nothing to the length). Tokens are sorted byte-wise, as [`tokens`](Self::tokens) gives
    /// them. With an [`analyzer`](TagOptions::analyzer) every term but a stem counts as a word
    /// does, and the length is the number of positions: the grams of one word add one word to it.
    ///
    /// ```
    /// use rations::schema::TagOptions;
    ///
    /// let field = TagOptions { words: true, stem: true, ..TagOptions::default() };
    /// let (counts, length) = field.frequencies(b"Running, running home", 1.0);
    /// assert_eq!(length, 3);
    /// assert_eq!(counts, vec![(b"+home".to_vec(), 1), (b"+run".to_vec(), 2),
    ///                         (b"home".to_vec(), 1), (b"running".to_vec(), 2)]);
    /// // A weight of 2 counts each word twice, and a stem once.
    /// assert_eq!(field.frequencies(b"home", 2.0), (vec![(b"+home".to_vec(), 1),
    ///                                                   (b"home".to_vec(), 2)], 2));
    /// ```
    pub fn frequencies(&self, value: &[u8], weight: f64) -> (Vec<(Vec<u8>, u32)>, u32) {
        let found = self.word_tokens(value);
        let counts = found
            .tokens
            .into_iter()
            .filter(|(_, occurs)| *occurs != Occurrences::default())
            .map(|(token, occurs)| (token, occurs.weighted(weight)));
        let length = found.length.saturating_mul(word_increment(weight));
        (counts.collect(), length)
    }

    /// All that the index keeps of a value, from one analysis: the [`tokens`](Self::tokens), how
    /// often each occurs, and the [`word_count`](Self::word_count). In a field that is not matched
    /// by words every token occurs once and the length is 0.
    pub(crate) fn analysis(&self, value: &[u8]) -> Analysis {
        if self.words {
            return self.word_tokens(value);
        }
        let once = |token: Vec<u8>| {
            let occurs = Occurrences::once(&token);
            (token, occurs)
        };
        Analysis {
            tokens: self.tokens(value).into_iter().map(once).collect(),
            length: 0,
        }
    }

    /// The [`analysis`](Self::analysis) of a value by words.
    fn word_tokens(&self, value: &[u8]) -> Analysis {
        if self.words && self.keep_empty && value.is_empty() {
            // An empty value has a token to be found by, and no word.
            return Analysis {
                tokens: vec![(Vec::new(), Occurrences::default())],
                length: 0,
            };
        }
        if let Some(analyzer) = &self.analyzer {
            let (terms, length) = analyzer.occurrences(value);
            return Analysis {
                tokens: summed(terms),
                length,
            };
        }
        let words = english_words(value, self.case_sensitive);
        let length = u32::try_from(words.len()).unwrap_or(u32::MAX);
        let words = words.into_iter().map(|(_, word)| (word, Occurrences::WORD));
        let mut tokens = summed(words.collect());
        if self.stem {
            let stems: Vec<_> = tokens
                .iter()
                .filter_map(|(word, occurs)| {
                    let stems = occurs.words;
                    Some((stem_token(word)?, Occurrences { words: 0, stems }))
                })
                .collect();
            tokens.extend(stems);
            tokens = summed(tokens);
        }
        Analysis { tokens, length }
    }

    /// The words of a word field's value that count for its length in scores: those with a
    /// position. 0 for any other field.
    pub(crate) fn word_count(&self, value: &[u8]) -> u64 {
        match &self.analyzer {
            _ if !self.words => 0,
            Some(analyzer) => analyzer.word_count(value),
            None => word_positions(value, self.case_sensitive).len() as u64,
        }
    }

    /// One tag as filters compare it: trimmed of ASCII spaces and, unless
    /// case-sensitive, lower-cased (Unicode for valid UTF-8, ASCII otherwise). A term of an
    /// [`analyzer`](TagOptions::analyzer) is not trimmed, as a space may be part of it.
    pub fn normalize(&self, tag: &[u8]) -> Vec<u8> {
        let trimmed = if self.whole || self.analyzer.is_some() {
            tag
        } else {
            tag.trim_ascii()
        };
        self.query_form(trimmed)
    }

    /// Whether the field is a word field that writes its words without accents (`english`,
    /// `standard`, or an analyzer with that filter).
    pub(crate) fn folds_accents(&self) -> bool {
        let folds = |analyzer: &Arc<CompiledAnalyzer>| analyzer.has(Filter::FoldAccents);
        self.words && self.analyzer.as_ref().is_none_or(folds)
    }

    /// `text` of a query as the field's tokens are written: lower-cased unless case-sensitive,
    /// and without accents in a word field that folds them (`english`, `standard`, or an
    /// analyzer with that filter).
    pub(crate) fn query_form(&self, text: &[u8]) -> Vec<u8> {
        let mut form = if self.case_sensitive {
            text.to_vec()
        } else {
            self.lower(text)
        };
        if self.folds_accents() {
            crate::analyzer::fold_accents(&mut form);
        }
        form
    }

    /// Lower case as the language of the [`analyzer`](TagOptions::analyzer) has it.
    fn lower(&self, value: &[u8]) -> Vec<u8> {
        match &self.analyzer {
            Some(analyzer) => analyzer.lower(value),
            None => lower(value),
        }
    }

    /// The whole value lower-cased, untrimmed: what a [`fold_sort`](TagOptions::fold_sort)
    /// field sorts and groups by.
    pub fn fold(&self, value: &[u8]) -> Vec<u8> {
        self.lower(value)
    }

    /// The options as one byte: bit 0 `case_sensitive`, bit 1 `fold_sort`, bit 2 `whole`,
    /// bit 3 `keep_empty`, bit 4 `words`, bit 5 `stem` (the write log and snapshots store it after
    /// the separator; files written before T113 never set bit 3, before T160 bit 4, before T164
    /// bit 5). The [`analyzer`](TagOptions::analyzer) is not in it: they store it after the byte.
    pub fn flags(&self) -> u8 {
        u8::from(self.case_sensitive)
            | u8::from(self.fold_sort) << 1
            | u8::from(self.whole) << 2
            | u8::from(self.keep_empty) << 3
            | u8::from(self.words) << 4
            | u8::from(self.stem) << 5
    }

    /// The options of `separator` and a [`flags`](TagOptions::flags) byte, or `None` if the
    /// byte has an unknown bit.
    pub fn from_flags(separator: u8, flags: u8) -> Option<TagOptions> {
        // A word field is neither whole-value nor split on a separator.
        let words = flags & 16 != 0;
        // Stems are the words', and a word field is not a whole value.
        let stem = flags & 32 != 0;
        (flags & !0b11_1111 == 0 && !(words && flags & 4 != 0) && (words || !stem)).then_some(
            TagOptions {
                separator,
                case_sensitive: flags & 1 != 0,
                fold_sort: flags & 2 != 0,
                whole: flags & 4 != 0,
                keep_empty: flags & 8 != 0,
                words,
                stem,
                analyzer: None,
            },
        )
    }

    /// The analyzer as the write log and snapshots store it after the flags, if there is one.
    pub(crate) fn analyzer_bytes(&self) -> Option<Vec<u8>> {
        self.analyzer
            .as_ref()
            .map(|analyzer| crate::index::encode_analyzer(analyzer.definition()))
    }

    /// The options of a separator, a [`flags`](TagOptions::flags) byte and what
    /// [`analyzer_bytes`](TagOptions::analyzer_bytes) gave, or `None` for damaged ones.
    pub(crate) fn from_analyzer_bytes(
        separator: u8,
        flags: u8,
        bytes: &[u8],
    ) -> Option<TagOptions> {
        let options = TagOptions::from_flags(separator, flags).filter(|options| options.words)?;
        let definition = crate::index::decode_analyzer(bytes)?;
        // Not whether it can run here: the database says that, with an error of its own.
        definition.check_rules().ok()?;
        // The database gives it its dictionary, if that is a file.
        let analyzer = CompiledAnalyzer::unchecked(definition, &Features::default());
        Some(TagOptions {
            analyzer: Some(Arc::new(analyzer)),
            ..options
        })
    }
}

/// The token a lower-cased `word` is also indexed under when its field is stemmed: `+` and its
/// English (Snowball, `rust-stemmers`) stem, as Redis names it (T164). `None` for a word under
/// four bytes, or one that is not valid UTF-8.
///
/// ```
/// use rations::schema::stem_token;
/// assert_eq!(stem_token(b"running"), Some(b"+run".to_vec()));
/// assert_eq!(stem_token(b"walks"), Some(b"+walk".to_vec()));
/// assert_eq!(stem_token(b"run"), None);
/// ```
pub fn stem_token(word: &[u8]) -> Option<Vec<u8>> {
    Language::English.stem_token(word)
}

/// Whether `word` is one of the [stopwords](STOPWORDS), in any case (valid UTF-8 only).
pub(crate) fn is_stopword(word: &[u8]) -> bool {
    std::str::from_utf8(word)
        .ok()
        .is_some_and(|w| STOPWORDS.iter().any(|s| s.eq_ignore_ascii_case(w)))
}

/// Lower case: Unicode for valid UTF-8, ASCII otherwise.
pub(crate) fn lower(bytes: &[u8]) -> Vec<u8> {
    Language::English.lower(bytes)
}

/// A thread-safe table mapping field names to [`FieldId`]s and back.
///
/// Each name is stored once, however many schemas or records use it. Ids are handed out
/// in order (`0`, `1`, …) and never change or get reused. Looking up a name that is
/// already interned only takes a read lock: lookups never wait for each other, only
/// (briefly) for a thread that is adding a new name.
///
/// # Cap
///
/// Names are never removed or reclaimed, not even when the last collection or record
/// using them is gone. To keep the table from growing without bound, it holds at most
/// [`max`](FieldNames::max) names: [`FieldNames::new`] uses
/// [`DEFAULT_MAX_FIELD_NAMES`] (65 536), [`FieldNames::with_max`] sets another limit,
/// and a database sets it from `Config::max_field_names`. Interning a *new* name when
/// the table is full fails with [`Error::TooManyFields`]; names already in the table
/// always resolve. Ids are `u32`, so a cap larger than the id space is lowered to it.
///
/// Each database owns one table; a [`Schema`] is resolved against it with
/// [`Schema::resolve`].
///
/// ```
/// use rations::schema::FieldNames;
/// use rations::Error;
///
/// let names = FieldNames::new();
/// let color = names.intern("color")?;
/// assert_eq!(names.intern("color")?, color);
/// assert_eq!(names.get("color"), Some(color));
/// assert_eq!(names.name(color).as_deref(), Some("color"));
/// assert_eq!(names.get("price"), None);
///
/// let small = FieldNames::with_max(1);
/// small.intern("a")?;
/// assert!(matches!(small.intern("b"), Err(Error::TooManyFields(name)) if name == "b"));
/// assert_eq!(small.intern("a")?, small.get("a").unwrap()); // known names still work
/// # Ok::<(), rations::Error>(())
/// ```
#[derive(Debug)]
pub struct FieldNames {
    inner: RwLock<Inner>,
    max: usize,
}

/// The default cap on distinct field names per database: 65 536.
pub const DEFAULT_MAX_FIELD_NAMES: usize = 65_536;

impl Default for FieldNames {
    fn default() -> FieldNames {
        FieldNames::with_max(DEFAULT_MAX_FIELD_NAMES)
    }
}

#[derive(Debug, Default)]
struct Inner {
    ids: HashMap<Arc<str>, FieldId>,
    names: Vec<Arc<str>>,
}

impl FieldNames {
    /// Creates an empty table capped at [`DEFAULT_MAX_FIELD_NAMES`] names.
    pub fn new() -> FieldNames {
        FieldNames::default()
    }

    /// Creates an empty table that holds at most `max` names. A `max` larger than the
    /// `u32` id space is lowered to it (`u32::MAX + 1` names; `usize::MAX` on targets
    /// where `usize` cannot hold that); a `max` of `0` accepts no name.
    pub fn with_max(max: usize) -> FieldNames {
        let id_space = usize::try_from(u32::MAX).map_or(usize::MAX, |m| m.saturating_add(1));
        FieldNames {
            inner: RwLock::default(),
            max: max.min(id_space),
        }
    }

    /// The most names this table holds: the cap given to
    /// [`with_max`](FieldNames::with_max), lowered to the id space if it was larger.
    pub fn max(&self) -> usize {
        self.max
    }

    /// Returns the id of `name`, adding it to the table if it is new.
    ///
    /// Fails with [`Error::TooManyFields`] holding `name`, and changes nothing, if `name`
    /// is new and the table already holds [`max`](FieldNames::max) names. A name already
    /// in the table always resolves.
    pub fn intern(&self, name: &str) -> Result<FieldId> {
        if let Some(id) = self.get(name) {
            return Ok(id);
        }
        // `intern_all` returns exactly one id per input name, so `ids` has one element.
        let mut ids = self.intern_all(&[name])?;
        Ok(ids.swap_remove(0))
    }

    /// Returns the ids of `names` (one per input, in order), adding the new ones as a
    /// unit: either every new name fits under the cap and all are added, or the call
    /// fails with [`Error::TooManyFields`] holding the first new name (in input order)
    /// that did not fit, and nothing is added. A name repeated in `names` counts once.
    pub(crate) fn intern_all(&self, names: &[&str]) -> Result<Vec<FieldId>> {
        {
            let inner = self.inner.read();
            let known: Option<Vec<FieldId>> =
                names.iter().map(|n| inner.ids.get(*n).copied()).collect();
            if let Some(known) = known {
                return Ok(known);
            }
        }
        let mut inner = self.inner.write();
        // Other threads may have added some names between the read and the write lock,
        // so resolve everything again, and check the cap, before adding anything.
        let len = inner.names.len();
        let mut new: HashMap<&str, FieldId> = HashMap::new();
        let mut order: Vec<(&str, FieldId)> = Vec::new();
        let mut ids = Vec::with_capacity(names.len());
        for &name in names {
            let id = match inner.ids.get(name).or_else(|| new.get(name)) {
                Some(&id) => id,
                None => {
                    let index = len.saturating_add(order.len());
                    if index >= self.max {
                        return Err(Error::TooManyFields(name.to_owned()));
                    }
                    let id = next_id(index, name)?;
                    new.insert(name, id);
                    order.push((name, id));
                    id
                }
            };
            ids.push(id);
        }
        // Ids were handed out as `len`, `len + 1`, … in `order`, matching push order.
        for (name, id) in order {
            let name: Arc<str> = Arc::from(name);
            inner.names.push(Arc::clone(&name));
            inner.ids.insert(name, id);
        }
        Ok(ids)
    }

    /// The id of `name`, or `None` if it was never interned. Takes only a read lock.
    pub fn get(&self, name: &str) -> Option<FieldId> {
        self.inner.read().ids.get(name).copied()
    }

    /// The name with this id, or `None` if no name has it. Takes only a read lock.
    pub fn name(&self, id: FieldId) -> Option<Arc<str>> {
        let index = usize::try_from(id.0).ok()?;
        self.inner.read().names.get(index).cloned()
    }

    /// The number of interned names.
    pub fn len(&self) -> usize {
        self.inner.read().names.len()
    }

    /// `true` if no name has been interned.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// The id for the name added to a table that holds `len` names.
fn next_id(len: usize, name: &str) -> Result<FieldId> {
    u32::try_from(len)
        .map(FieldId)
        .map_err(|_| Error::TooManyFields(name.to_owned()))
}

/// The indexed fields of a collection and their types.
///
/// Built by chaining [`text`](Schema::text) and [`numeric`](Schema::numeric). A schema
/// holds field names; [`resolve`](Schema::resolve) interns them in a database's
/// [`FieldNames`] table and gives a [`ResolvedSchema`] that works with [`FieldId`]s.
///
/// Declaring a name twice makes the schema invalid; [`validate`](Schema::validate) (and
/// therefore [`resolve`](Schema::resolve)) reports it with [`Error::DuplicateField`].
///
/// ```
/// use rations::schema::{FieldNames, FieldType, Schema};
///
/// let schema = Schema::new().text("color").numeric("price");
/// schema.validate()?;
///
/// let names = FieldNames::new();
/// let resolved = schema.resolve(&names)?;
/// let price = names.get("price").unwrap();
/// assert_eq!(resolved.field_type(price), Some(FieldType::Numeric));
///
/// assert!(Schema::new().text("a").numeric("a").validate().is_err());
/// # Ok::<(), rations::Error>(())
/// ```
#[derive(Clone, Debug, Default)]
pub struct Schema {
    fields: Vec<(String, FieldType)>,
    duplicate: Option<String>,
}

impl Schema {
    /// An empty schema: no field is indexed.
    pub fn new() -> Schema {
        Schema::default()
    }

    /// Declares `name` as an indexed [`FieldType::Text`] field.
    #[must_use]
    pub fn text(self, name: &str) -> Schema {
        self.field(name, FieldType::Text)
    }

    /// Declares `name` as an indexed [`FieldType::Numeric`] field.
    #[must_use]
    pub fn numeric(self, name: &str) -> Schema {
        self.field(name, FieldType::Numeric)
    }

    /// Declares `name` as an indexed [`FieldType::Tag`] field with these options.
    #[must_use]
    pub fn tag(self, name: &str, options: TagOptions) -> Schema {
        self.field(name, FieldType::Tag(options))
    }

    /// Declares `name` as an indexed field of `field_type`: the same as
    /// [`text`](Schema::text), [`numeric`](Schema::numeric) or [`tag`](Schema::tag).
    #[must_use]
    pub fn typed(self, name: &str, field_type: FieldType) -> Schema {
        self.field(name, field_type)
    }

    fn field(mut self, name: &str, field_type: FieldType) -> Schema {
        if self.fields.iter().any(|(f, _)| f == name) {
            // Keep the first declaration; remember only the first repeated name.
            if self.duplicate.is_none() {
                self.duplicate = Some(name.to_owned());
            }
        } else {
            self.fields.push((name.to_owned(), field_type));
        }
        self
    }

    /// Checks that no field name was declared twice.
    ///
    /// Fails with [`Error::DuplicateField`] naming the first repeated field.
    pub fn validate(&self) -> Result<()> {
        match &self.duplicate {
            None => Ok(()),
            Some(name) => Err(Error::DuplicateField(name.clone())),
        }
    }

    /// Validates the schema and interns its field names in `names`.
    ///
    /// Fails with [`Error::DuplicateField`] if a name was declared twice, or with
    /// [`Error::TooManyFields`] if its new names do not all fit under the table's
    /// [cap](FieldNames::max). Either way nothing is interned.
    pub fn resolve(&self, names: &FieldNames) -> Result<ResolvedSchema> {
        self.validate()?;
        let list: Vec<&str> = self.fields.iter().map(|(name, _)| name.as_str()).collect();
        let ids = names.intern_all(&list)?;
        let fields = ids
            .into_iter()
            .zip(self.fields.iter().map(|(_, field_type)| field_type.clone()))
            .collect();
        Ok(ResolvedSchema { fields })
    }

    /// The declared fields in declaration order.
    ///
    /// Only meaningful for a valid schema: if a name was declared twice, only its first
    /// declaration is listed (see [`validate`](Schema::validate)).
    pub fn fields(&self) -> impl Iterator<Item = (&str, FieldType)> + '_ {
        self.fields
            .iter()
            .map(|(name, t)| (name.as_str(), t.clone()))
    }

    /// This schema with the dictionaries that `features` has for its analyzers, if they are files.
    pub(crate) fn with_dictionaries(mut self, features: &Features) -> Schema {
        for (_, field_type) in &mut self.fields {
            if let FieldType::Tag(options) = field_type {
                *options = std::mem::take(options).with_dictionary(features);
            }
        }
        self
    }

    /// The number of distinct declared fields. Only meaningful for a valid schema.
    pub fn len(&self) -> usize {
        self.fields.len()
    }

    /// `true` if no field is declared.
    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }
}

/// A [`Schema`] whose field names are resolved to [`FieldId`]s in one [`FieldNames`] table.
///
/// Ids are only meaningful for the table the schema was resolved against.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedSchema {
    fields: Vec<(FieldId, FieldType)>,
}

impl ResolvedSchema {
    /// The type of an indexed field, or `None` if the field is not indexed (it is still
    /// stored).
    ///
    /// ```
    /// use rations::schema::{FieldNames, FieldType, Schema};
    ///
    /// let names = FieldNames::new();
    /// let schema = Schema::new().text("color").resolve(&names)?;
    /// let note = names.intern("note")?;
    /// assert_eq!(schema.field_type(names.intern("color")?), Some(FieldType::Text));
    /// assert_eq!(schema.field_type(note), None);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn field_type(&self, id: FieldId) -> Option<FieldType> {
        self.fields
            .iter()
            .find(|(f, _)| *f == id)
            .map(|(_, field_type)| field_type.clone())
    }

    /// The indexed fields in declaration order.
    pub fn fields(&self) -> impl Iterator<Item = (FieldId, FieldType)> + '_ {
        self.fields.iter().cloned()
    }

    /// The number of indexed fields.
    pub fn len(&self) -> usize {
        self.fields.len()
    }

    /// `true` if no field is indexed.
    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Barrier;
    use std::thread;

    use super::*;
    use crate::analyzer::Tokenizer;

    /// Another stem of a common word would change what the indexes that exist match, so a new version
    /// of the stemming library, or another library, must keep these. The list holds words that newer
    /// Snowball rules stem differently (`added`, `evening`, `university`).
    #[test]
    fn english_stems_are_unchanged() {
        let expected = [
            ("running", "run"),
            ("walks", "walk"),
            ("added", "ad"),
            ("evening", "even"),
            ("pasted", "past"),
            ("paste", "past"),
            ("university", "univers"),
            ("universities", "univers"),
            ("organization", "organ"),
            ("organizations", "organ"),
            ("international", "intern"),
            ("general", "general"),
            ("generally", "general"),
            ("happiness", "happi"),
            ("relational", "relat"),
            ("conditional", "condit"),
            ("flies", "fli"),
            ("dying", "die"),
            ("skies", "sky"),
            ("news", "news"),
            ("proceed", "proceed"),
            ("exceed", "exceed"),
            ("shoes", "shoe"),
            ("boats", "boat"),
            ("quickly", "quick"),
            ("hopping", "hop"),
            ("national", "nation"),
        ];
        for (word, stem) in expected {
            let token = stem_token(word.as_bytes()).unwrap();
            assert_eq!(
                String::from_utf8(token).unwrap(),
                format!("+{stem}"),
                "{word}"
            );
        }
    }

    /// One analysis has the tokens, the counts and the length that the separate ways give, and
    /// those are what a count by hand finds.
    #[test]
    fn one_analysis_gives_tokens_counts_and_length() {
        let words = TagOptions {
            words: true,
            ..TagOptions::default()
        };
        let stems = TagOptions {
            stem: true,
            ..words.clone()
        };
        let mut fields = vec![
            TagOptions {
                keep_empty: true,
                ..stems.clone()
            },
            TagOptions {
                case_sensitive: true,
                ..stems.clone()
            },
            TagOptions::default(),
            words,
            stems,
        ];
        for name in ["english", "standard", "keyword"] {
            let analyzer = crate::analyzer::Analyzer::from_name(name).unwrap();
            fields.push(TagOptions::analyzed(analyzer.definition()).unwrap());
        }
        for tokenizer in [
            Tokenizer::Ngram { min: 2, max: 3 },
            Tokenizer::EdgeNgram { min: 1, max: 4 },
        ] {
            let filters = vec![Filter::Lowercase];
            fields.push(TagOptions::analyzed(AnalyzerDef { tokenizer, filters }).unwrap());
        }
        for field in &fields {
            let stems = field.stem || field.analyzer.as_ref().is_some_and(|a| a.stems());
            for text in [
                "",
                " the ",
                "fox",
                "Fox fox runs running run, the end",
                "banana ananas",
                r"\+run run runs \+run",
                "\u{e9}t\u{e9} \u{c9}T\u{c9} a,b,a",
            ] {
                let text = text.as_bytes();
                let analysis = field.analysis(text);
                let tokens: Vec<_> = analysis.tokens.iter().map(|(t, _)| t.clone()).collect();
                assert_eq!(tokens, field.tokens(text), "{field:?}");
                assert_eq!(u64::from(analysis.length), field.word_count(text));
                if !field.words {
                    continue;
                }
                // By hand: at each position the words, and the stems, which start with a `+`. The
                // word `+run` is told from the stem by the place it has before the stems.
                let mut by_hand: BTreeMap<Vec<u8>, Occurrences> = BTreeMap::new();
                let positions = field.positions(text);
                assert_eq!(positions.len(), analysis.length as usize);
                for (_, tokens) in positions {
                    for (at, token) in tokens.into_iter().enumerate() {
                        let stem = stems && at > 0 && token.starts_with(b"+");
                        let occurs = if stem {
                            Occurrences::STEM
                        } else {
                            Occurrences::WORD
                        };
                        by_hand.entry(token).or_default().add(occurs);
                    }
                }
                for weight in [1.0, 10.0] {
                    let (counts, length) = field.frequencies(text, weight);
                    let weighted = by_hand.iter().map(|(t, n)| (t.clone(), n.weighted(weight)));
                    assert_eq!(counts, weighted.collect::<Vec<_>>(), "{field:?}");
                    assert_eq!(length, analysis.length * word_increment(weight));
                }
                let mut occurring = analysis.tokens;
                occurring.retain(|(_, occurs)| *occurs != Occurrences::default());
                assert_eq!(
                    occurring,
                    by_hand.into_iter().collect::<Vec<_>>(),
                    "{field:?}"
                );
            }
        }
    }

    /// A word's span covers its bytes in the value: escapes and multi-byte characters
    /// included, stopwords and separators left out (T168).
    #[test]
    fn word_spans_cover_the_bytes_of_each_word() {
        let value = "The red\\-ish Café, a fox\\\\ x".as_bytes();
        let spans = word_spans(value, false);
        let shown: Vec<(u32, String, &str)> = spans
            .iter()
            .map(|s| {
                (
                    s.position,
                    String::from_utf8(s.word.clone()).unwrap(),
                    std::str::from_utf8(&value[s.start..s.end]).unwrap(),
                )
            })
            .collect();
        assert_eq!(
            shown,
            [
                (0, "red-ish".to_owned(), "red\\-ish"),
                (1, "café".to_owned(), "Café"),
                (2, "fox\\".to_owned(), "fox\\\\"),
                (3, "x".to_owned(), "x"),
            ]
        );
        // The words and positions are those of the other functions.
        let plain: Vec<(u32, Vec<u8>)> = spans.into_iter().map(|s| (s.position, s.word)).collect();
        assert_eq!(plain, word_positions(value, false));
        assert!(word_spans(b"", false).is_empty());
        assert_eq!(word_spans(b"Case", true)[0].word, b"Case");
    }

    #[test]
    fn builder() {
        let schema = Schema::new().text("color").numeric("price");
        schema.validate().unwrap();
        assert_eq!(schema.len(), 2);
        assert!(!schema.is_empty());
        assert_eq!(
            schema.fields().collect::<Vec<_>>(),
            vec![("color", FieldType::Text), ("price", FieldType::Numeric)]
        );

        let names = FieldNames::new();
        let resolved = schema.resolve(&names).unwrap();
        let (color, price) = (names.get("color").unwrap(), names.get("price").unwrap());
        assert_eq!(resolved.len(), 2);
        assert!(!resolved.is_empty());
        assert_eq!(
            resolved.fields().collect::<Vec<_>>(),
            vec![(color, FieldType::Text), (price, FieldType::Numeric)]
        );
        assert_eq!(resolved.field_type(color), Some(FieldType::Text));
        assert_eq!(resolved.field_type(price), Some(FieldType::Numeric));
    }

    #[test]
    fn empty_schema() {
        let schema = Schema::new();
        schema.validate().unwrap();
        assert!(schema.is_empty());
        let resolved = schema.resolve(&FieldNames::new()).unwrap();
        assert!(resolved.is_empty());
        assert_eq!(resolved.len(), 0);
    }

    #[test]
    fn unindexed_field_has_no_type() {
        let names = FieldNames::new();
        let schema = Schema::new().text("indexed").resolve(&names).unwrap();
        let other = names.intern("not_indexed").unwrap();
        assert_eq!(schema.field_type(other), None);
        assert_eq!(schema.field_type(FieldId(u32::MAX)), None);
    }

    #[test]
    fn duplicates_rejected() {
        for schema in [
            Schema::new().text("dup").text("dup"),
            Schema::new().text("dup").numeric("dup"),
            Schema::new().numeric("dup").text("other").text("dup"),
        ] {
            match schema.validate() {
                Err(Error::DuplicateField(name)) => assert_eq!(name, "dup"),
                other => panic!("expected DuplicateField, got {other:?}"),
            }
            let names = FieldNames::new();
            assert!(matches!(
                schema.resolve(&names),
                Err(Error::DuplicateField(name)) if name == "dup"
            ));
            assert!(names.is_empty(), "a rejected schema interns nothing");
        }
    }

    #[test]
    fn duplicate_reports_first_repeat() {
        let schema = Schema::new().text("a").text("a").text("b").text("b");
        assert!(matches!(
            schema.validate(),
            Err(Error::DuplicateField(name)) if name == "a"
        ));
    }

    #[test]
    fn same_name_in_two_schemas_same_id() {
        let names = FieldNames::new();
        let a = Schema::new()
            .text("shared")
            .numeric("only_a")
            .resolve(&names)
            .unwrap();
        let b = Schema::new()
            .numeric("only_b")
            .numeric("shared")
            .resolve(&names)
            .unwrap();
        let a_ids: Vec<_> = a.fields().map(|(f, _)| f).collect();
        let b_ids: Vec<_> = b.fields().map(|(f, _)| f).collect();
        assert_eq!(a_ids[0], b_ids[1]);
        assert_ne!(a_ids[1], b_ids[0]);
        assert_eq!(names.len(), 3, "shared name stored once");
        // The type is per schema, the id is shared.
        let shared = names.get("shared").unwrap();
        assert_eq!(a.field_type(shared), Some(FieldType::Text));
        assert_eq!(b.field_type(shared), Some(FieldType::Numeric));
    }

    #[test]
    fn tables_are_independent() {
        let first = FieldNames::new();
        let second = FieldNames::new();
        first.intern("x").unwrap();
        assert_eq!(second.get("x"), None);
        assert_eq!(second.intern("y").unwrap(), FieldId(0));
    }

    #[test]
    fn id_space_exhausted() {
        assert_eq!(next_id(0, "a").unwrap(), FieldId(0));
        let last = usize::try_from(u32::MAX).unwrap();
        assert_eq!(next_id(last, "a").unwrap(), FieldId(u32::MAX));
        // On 32-bit targets a table cannot hold more than `u32::MAX` names anyway.
        if let Some(full) = last.checked_add(1) {
            assert!(matches!(
                next_id(full, "a"),
                Err(Error::TooManyFields(name)) if name == "a"
            ));
        }
    }

    #[test]
    fn default_cap() {
        assert_eq!(DEFAULT_MAX_FIELD_NAMES, 65_536);
        assert_eq!(FieldNames::new().max(), DEFAULT_MAX_FIELD_NAMES);
        assert_eq!(FieldNames::with_max(3).max(), 3);
        let id_space = usize::try_from(u32::MAX).map_or(usize::MAX, |m| m.saturating_add(1));
        assert_eq!(FieldNames::with_max(usize::MAX).max(), id_space);
    }

    #[test]
    fn cap_enforced_at_exactly_the_limit() {
        const MAX: usize = 4;
        let names = FieldNames::with_max(MAX);
        for i in 0..MAX {
            names.intern(&format!("f{i}")).unwrap();
        }
        assert_eq!(names.len(), MAX, "the table fills up to the cap");
        assert!(matches!(
            names.intern("one_more"),
            Err(Error::TooManyFields(name)) if name == "one_more"
        ));
        assert_eq!(names.len(), MAX);
        assert_eq!(names.get("one_more"), None);
        // Known names still resolve at the cap, through every path.
        for i in 0..MAX {
            let name = format!("f{i}");
            let id = FieldId(u32::try_from(i).unwrap());
            assert_eq!(names.intern(&name).unwrap(), id);
            assert_eq!(names.get(&name), Some(id));
            assert_eq!(names.name(id).as_deref(), Some(name.as_str()));
        }
        assert_eq!(
            names.intern_all(&["f3", "f0", "f3"]).unwrap(),
            vec![FieldId(3), FieldId(0), FieldId(3)]
        );
        let resolved = Schema::new().text("f1").numeric("f2").resolve(&names);
        assert_eq!(
            resolved.unwrap().fields().collect::<Vec<_>>(),
            vec![
                (FieldId(1), FieldType::Text),
                (FieldId(2), FieldType::Numeric)
            ]
        );
        assert_eq!(names.len(), MAX);
    }

    #[test]
    fn zero_cap_accepts_no_name() {
        let names = FieldNames::with_max(0);
        assert!(matches!(names.intern(""), Err(Error::TooManyFields(name)) if name.is_empty()));
        assert!(Schema::new().resolve(&names).unwrap().is_empty());
        assert_eq!(names.intern_all(&[]).unwrap(), vec![]);
        assert!(names.is_empty());
    }

    #[test]
    fn intern_all_is_all_or_nothing() {
        let names = FieldNames::with_max(3);
        names.intern("old").unwrap();
        // Two room left: three new names (one repeated) fit only if counted once.
        let ids = names.intern_all(&["a", "old", "b", "a"]).unwrap();
        assert_eq!(ids, vec![FieldId(1), FieldId(0), FieldId(2), FieldId(1)]);
        assert_eq!(names.len(), 3);

        let names = FieldNames::with_max(3);
        names.intern("old").unwrap();
        assert!(matches!(
            names.intern_all(&["a", "old", "b", "c", "d"]),
            Err(Error::TooManyFields(name)) if name == "c"
        ));
        assert_eq!(names.len(), 1, "no name of a rejected batch is added");
        assert_eq!(names.get("a"), None);
        assert_eq!(names.get("b"), None);
        // Room is still there for a batch that fits.
        names.intern_all(&["a", "b"]).unwrap();
        assert_eq!(names.len(), 3);
    }

    #[test]
    fn rejected_schema_interns_nothing() {
        let names = FieldNames::with_max(2);
        names.intern("x").unwrap();
        assert!(matches!(
            Schema::new().text("x").text("y").numeric("z").resolve(&names),
            Err(Error::TooManyFields(name)) if name == "z"
        ));
        assert_eq!(names.len(), 1);
        assert_eq!(names.get("y"), None);
        // A schema that adds exactly one name fits at the limit.
        Schema::new()
            .text("x")
            .numeric("y")
            .resolve(&names)
            .unwrap();
        assert_eq!(names.len(), 2);
    }

    #[test]
    fn concurrent_interning_respects_cap() {
        const MAX: usize = 100;
        let names = FieldNames::with_max(MAX);
        let accepted: usize = thread::scope(|s| {
            let handles: Vec<_> = (0..8)
                .map(|t| {
                    let names = &names;
                    s.spawn(move || {
                        (0..50)
                            .filter(|i| names.intern(&format!("t{t}_{i}")).is_ok())
                            .count()
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).sum()
        });
        assert_eq!(accepted, MAX);
        assert_eq!(names.len(), MAX);
    }

    #[test]
    fn concurrent_batches_are_all_or_nothing() {
        const MAX: usize = 41;
        const THREADS: usize = 8;
        const BATCHES: usize = 10;
        let names = FieldNames::with_max(MAX);
        let barrier = Barrier::new(THREADS);
        let outcomes: Vec<(String, String, bool)> = thread::scope(|s| {
            let handles: Vec<_> = (0..THREADS)
                .map(|t| {
                    let (names, barrier) = (&names, &barrier);
                    s.spawn(move || {
                        barrier.wait();
                        (0..BATCHES)
                            .map(|i| {
                                let (a, b) = (format!("t{t}_{i}_a"), format!("t{t}_{i}_b"));
                                let ok = names.intern_all(&["shared", &a, &b, &a]).is_ok();
                                (a, b, ok)
                            })
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            handles
                .into_iter()
                .flat_map(|h| h.join().unwrap())
                .collect()
        });
        let accepted = outcomes.iter().filter(|(_, _, ok)| *ok).count();
        for (a, b, ok) in &outcomes {
            assert_eq!(names.get(a).is_some(), *ok, "{a}");
            assert_eq!(names.get(b).is_some(), *ok, "{b}");
        }
        assert!(accepted > 0);
        assert!(names.len() <= MAX);
        assert_eq!(names.len(), 1 + 2 * accepted);
    }

    #[test]
    fn intern_get_name() {
        let names = FieldNames::new();
        assert!(names.is_empty());
        assert_eq!(names.get("a"), None);
        assert_eq!(names.name(FieldId(0)), None);

        let a = names.intern("a").unwrap();
        let b = names.intern("b").unwrap();
        assert_eq!((a, b), (FieldId(0), FieldId(1)));
        assert_eq!(names.intern("a").unwrap(), a);
        assert_eq!(names.get("b"), Some(b));
        assert_eq!(names.name(a).as_deref(), Some("a"));
        assert_eq!(names.name(b).as_deref(), Some("b"));
        assert_eq!(names.len(), 2);
    }

    #[test]
    fn name_stored_once() {
        let names = FieldNames::new();
        let id = names.intern("color").unwrap();
        names.intern("color").unwrap();
        let inner = names.inner.read();
        let index = usize::try_from(id.0).unwrap();
        // One `Arc` in `names`, one in `ids`, no other copy.
        assert_eq!(Arc::strong_count(&inner.names[index]), 2);
        assert!(inner
            .ids
            .keys()
            .any(|k| Arc::ptr_eq(k, &inner.names[index])));
    }

    #[test]
    fn concurrent_interning_is_consistent() {
        const THREADS: usize = 8;
        const NAMES: usize = 1_000;
        let names = FieldNames::new();
        let barrier = Barrier::new(THREADS);
        let results: Vec<Vec<FieldId>> = thread::scope(|s| {
            let handles: Vec<_> = (0..THREADS)
                .map(|t| {
                    let names = &names;
                    let barrier = &barrier;
                    s.spawn(move || {
                        barrier.wait();
                        // Each thread walks the names in a different order.
                        let mut ids = vec![FieldId(0); NAMES];
                        for step in 0..NAMES {
                            let i = (step + t * 125) % NAMES;
                            let i = if t % 2 == 0 { i } else { NAMES - 1 - i };
                            ids[i] = names.intern(&format!("field{i}")).unwrap();
                        }
                        ids
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });

        assert_eq!(names.len(), NAMES);
        for ids in &results {
            assert_eq!(ids, &results[0]);
        }
        let mut sorted = results[0].clone();
        sorted.sort();
        sorted.dedup();
        assert_eq!(sorted.len(), NAMES, "ids are distinct");
        for (i, &id) in results[0].iter().enumerate() {
            assert_eq!(
                names.name(id).as_deref(),
                Some(format!("field{i}").as_str())
            );
            assert_eq!(names.get(&format!("field{i}")), Some(id));
        }
    }

    #[test]
    fn concurrent_resolves_share_ids() {
        let names = FieldNames::new();
        let ids: Vec<Vec<FieldId>> = thread::scope(|s| {
            let handles: Vec<_> = (0..8)
                .map(|_| {
                    s.spawn(|| {
                        Schema::new()
                            .text("a")
                            .numeric("b")
                            .resolve(&names)
                            .unwrap()
                            .fields()
                            .map(|(f, _)| f)
                            .collect()
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        for v in &ids {
            assert_eq!(v, &ids[0]);
        }
        assert_eq!(names.len(), 2);
    }
}

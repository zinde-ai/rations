//! The query language of a search: the string `@title:hello @price:[10 20]`
//! parsed into a [`Filter`] over the fields of an index definition.
//!
//! Words, phrases, prefixes, suffixes, fuzzy words, tags, numeric ranges, `$param`
//! parameters and the dialects 1 and 2 are read; what Rations does not support fails with
//! [`Error::Unsupported`] rather than matching something else, and a malformed query fails
//! with [`Error::Syntax`], worded with the offset of the token it stopped at.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::Bound;
use std::sync::{Arc, LazyLock};

use crate::analyzer::{Analyzer, CompiledAnalyzer, Features, QueryTerm, QueryWord};
use crate::highlight::{Mark, Wanted};
use crate::index::{Attribute, IndexDef, Kind};
use crate::query::filter::{Filter, Glob, Pattern};
use crate::schema::TagOptions;
use crate::{Error, Number};

mod asked;
mod conditions;

pub(crate) use asked::{asked, Asked, Use};
pub(crate) use conditions::{Conditions, FieldCondition, TextCondition, TextRole};

/// The attribute a query or `sort_by` names: its alias (the field name when there is none).
pub fn attribute<'a>(def: &'a IndexDef, name: &str) -> Option<&'a Attribute> {
    def.attributes
        .iter()
        .find(|a| a.alias == name && !a.noindex)
}

fn syntax_err(message: impl Into<String>) -> Error {
    Error::Syntax(message.into())
}

fn unsupported(what: &str) -> Error {
    Error::Unsupported(what.to_owned())
}

/// The error for a query Rations cannot read: Redis's wording, the offset of the token it
/// stopped at, and the text from there to the next delimiter.
fn syntax(text: &[u8], at: usize) -> Error {
    if at >= text.len() {
        return syntax_at_end(text);
    }
    // A stray `}`, `)`, `]` or `(` has no text of its own: Redis names the last word before
    // it (T124, T130).
    if matches!(
        text[at],
        b'{' | b'}' | b')' | b']' | b'(' | b'[' | b'|' | b':' | b'-'
    ) {
        return syntax_near(at, last_word_before(text, at));
    }
    let near: Vec<u8> = text[at..]
        .iter()
        .copied()
        .take_while(|b| !b" \t{}[]()|:".contains(b))
        .collect();
    syntax_err(format!(
        "Syntax error at offset {at} near {}",
        String::from_utf8_lossy(&near)
    ))
}

/// Redis's syntax error for a query that ends where it needs more (`(`, `@n:`, `@n:[1 2`): its
/// parser stops at the last token it was given, so the error is at that token's offset and
/// names the last word, or the field name, up to it (T130).
fn syntax_at_end(text: &[u8]) -> Error {
    let mut end = text.len();
    // The lexer skips spaces and separators between tokens.
    while end > 0
        && (text[end - 1].is_ascii_whitespace() || separator(text[end - 1]))
        && !escaped_at(text, end - 1)
    {
        end -= 1;
    }
    let Some(&last) = end.checked_sub(1).and_then(|i| text.get(i)) else {
        return syntax_near(0, b"");
    };
    if word_byte(last) || escaped_at(text, end - 1) {
        let word = last_word_before(text, end);
        let start = end - word.len();
        // A name keeps the `@` or `$` before it in its token.
        let token = match start.checked_sub(1).map(|i| text[i]) {
            Some(b'@' | b'$') => start - 1,
            _ => start,
        };
        syntax_near(token, word)
    } else {
        syntax_near(end - 1, last_word_before(text, end - 1))
    }
}

/// Whether the byte of `text` at `i` is escaped: an odd run of `\\` stands before it.
fn escaped_at(text: &[u8], i: usize) -> bool {
    text[..i].iter().rev().take_while(|&&b| b == b'\\').count() % 2 == 1
}

/// `text` as Redis 8.2.3's lexer reads it: a `\` escapes ASCII punctuation (another `\` too)
/// or white space; before a letter, a digit or a non-ASCII byte it is a separator, not an
/// escape (T136). (Before a control byte it is one too, and so is a control byte alone; that is
/// not read here.) Such a `\` becomes a space, so offsets and the words errors name
/// stay as they are, except inside a quoted word (`"…"`, `'…'`) or a wildcard (`w'…'`), where a
/// `\` escapes any byte.
///
/// The dot before a language in a field name (`@description.en:`) is left as it is, where `def`
/// has a field of that name with languages; any other dot is a separator.
fn lexer_text(def: &IndexDef, text: &[u8]) -> Vec<u8> {
    let has_languages = def.attributes.iter().any(|a| a.language.is_some());
    let mut kept = Vec::new();
    let mut out = text.to_vec();
    let mut quote = None;
    let mut braces = 0usize;
    let mut brackets = 0usize;
    let mut i = 0;
    while i < text.len() {
        let next = text.get(i + 1).copied();
        match (text[i], quote) {
            (b'{', None) => braces += 1,
            (b'}', None) => braces = braces.saturating_sub(1),
            // A control byte (not white space) is a separator, wherever it stands (T141).
            (b, None) if b.is_ascii_control() && !b.is_ascii_whitespace() => out[i] = b' ',
            (b'[', None) if braces == 0 => brackets += 1,
            (b']', None) if braces == 0 => brackets = brackets.saturating_sub(1),
            // Punctuation between terms is skipped like a space (T140). Not in a tag, a range, a
            // parameter's name, or `=>`.
            (b'.', None) if kept.binary_search(&i).is_ok() => {}
            (b'@', None) if has_languages && next.is_some_and(|n| word_byte(n) || n == b'\\') => {
                if braces == 0 && brackets == 0 {
                    kept = language_dots(def, text, i + 1);
                }
            }
            (b, None)
                if braces == 0
                    && brackets == 0
                    && b != b'@'
                    && b != b'\''
                    && separator(b)
                    && !(b == b'$' && next.is_some_and(word_byte))
                    && !(b == b'=' && next == Some(b'>'))
                    && !(b == b'>' && i > 0 && text[i - 1] == b'=') =>
            {
                out[i] = b' ';
            }
            // An `@` that starts no name is a separator, as a space is (T139).
            (b'@', None)
                if braces == 0 && !text.get(i + 1).is_some_and(|&n| word_byte(n) || n == b'\\') =>
            {
                out[i] = b' ';
            }
            (b'\\', _) => {
                let next = text.get(i + 1).copied();
                let separates = |n: u8| {
                    n.is_ascii_alphanumeric()
                        || !n.is_ascii()
                        || (n.is_ascii_control() && !n.is_ascii_whitespace() && n != 0x0b)
                };
                if quote.is_none()
                    && (next.is_some_and(separates) || (next.is_none() && braces == 0))
                {
                    // A `\` that ends the query is one too (T140).
                    out[i] = b' ';
                } else {
                    i += 1;
                }
            }
            (b'"', None) => quote = Some(b'"'),
            // A single quote opens a quoted word at the start of a word, or after `w`.
            (b'\'', None)
                if i == 0
                    || !word_byte(text[i - 1])
                    || (text[i - 1] == b'w' && (i == 1 || !word_byte(text[i - 2]))) =>
            {
                if quote_closes(text, i + 1) {
                    quote = Some(b'\'');
                } else if braces == 0 && brackets == 0 {
                    // A quote that never closes is a separator (T140).
                    out[i] = b' ';
                }
            }
            // A word that is a lone `_` is skipped (T140).
            (b'_', None)
                if braces == 0
                    && brackets == 0
                    && !text.get(i + 1).is_some_and(|&n| word_byte(n) || n == b'\\')
                    && (i == 0 || !(word_byte(text[i - 1]) || b"\\@$".contains(&text[i - 1]))) =>
            {
                out[i] = b' ';
            }
            (q, Some(open)) if q == open => quote = None,
            _ => {}
        }
        i += 1;
    }
    out
}

/// The dots before a language in the field name at `at` and in those that follow it after a `|` each
/// (`@title|description.en:`), in ascending order.
fn language_dots(def: &IndexDef, text: &[u8], mut at: usize) -> Vec<usize> {
    let mut dots = Vec::new();
    loop {
        let mut name = Vec::new();
        while let Some(&b) = text.get(at) {
            match text.get(at + 1) {
                Some(&escaped) if b == b'\\' && escaped.is_ascii_punctuation() => {
                    name.push(escaped);
                    at += 2;
                }
                _ if word_byte(b) => {
                    name.push(b);
                    at += 1;
                }
                _ => break,
            }
        }
        if let Some(end) = language_end(def, &name, text, at) {
            dots.push(at);
            at = end;
        }
        while text.get(at).is_some_and(u8::is_ascii_whitespace) {
            at += 1;
        }
        if text.get(at) != Some(&b'|') {
            return dots;
        }
        at += 1;
    }
}

/// Where the language after the field name `name` ends, if the dot before one is at `at` and the
/// field has languages. The language may be one that it does not have: that is an error to tell.
fn language_end(def: &IndexDef, name: &[u8], text: &[u8], at: usize) -> Option<usize> {
    let code = text.get(at..)?.strip_prefix(b".")?;
    let len = code
        .iter()
        .take_while(|&&b| word_byte(b) || b == b'-')
        .count();
    let name = std::str::from_utf8(name).ok()?;
    (len > 0 && !def.versions(name).is_empty()).then_some(at + 1 + len)
}

/// Whether a single quote that opens a quoted word before `from` is closed later in `text`
/// (a `\` escapes the byte after it).
fn quote_closes(text: &[u8], from: usize) -> bool {
    let mut i = from;
    while i < text.len() {
        match text[i] {
            b'\'' => return true,
            b'\\' => i += 1,
            _ => {}
        }
        i += 1;
    }
    false
}

/// The word, or field name, of `text` at `at` as it is written (escapes kept), as Redis's
/// errors name it.
fn raw_word_at(text: &[u8], at: usize) -> &[u8] {
    let mut end = at.min(text.len());
    while let Some(&b) = text.get(end) {
        if word_byte(b) {
            end += 1;
        } else if b == b'\\' && end + 1 < text.len() {
            end += 2;
        } else {
            break;
        }
    }
    &text[at.min(end)..end]
}

/// The last word of `text` before `at`, as Redis's lexer last read it and its errors name it:
/// a word with its escapes as written, a parameter's name, a quoted word's text as written,
/// or nothing.
fn last_word_before(text: &[u8], at: usize) -> &[u8] {
    let quote = |i: usize| text[i] == b'"' && !escaped_at(text, i);
    let mut end = at;
    while end > 0 && !word_byte(text[end - 1]) && !escaped_at(text, end - 1) && !quote(end - 1) {
        end -= 1;
    }
    if end > 0 && quote(end - 1) {
        let close = end - 1;
        let open = (0..close).rev().find(|&i| quote(i)).unwrap_or(close);
        return &text[(open + 1).min(close)..close];
    }
    let mut start = end;
    while start > 0 {
        if escaped_at(text, start - 1) {
            start -= 2;
        } else if word_byte(text[start - 1]) {
            start -= 1;
        } else {
            break;
        }
    }
    &text[start..end]
}

/// Redis's syntax error at offset `at`, naming `near`: the last word or field name its lexer
/// read, which a `(` or `)` does not replace.
fn syntax_near(at: usize, near: &[u8]) -> Error {
    syntax_err(format!(
        "Syntax error at offset {at} near {}",
        String::from_utf8_lossy(near)
    ))
}

/// The function that finds the hashes lacking a field: `ismissing(@f)` (T112).
const ISMISSING: &[u8] = b"ismissing";

/// Whether `byte` continues a word or a field name of a query, as Redis's lexer reads them:
/// anything but ASCII punctuation, controls and spaces, and `_` (`\` escapes the next byte).
fn word_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_' || !byte.is_ascii()
}

/// The punctuation Redis's lexer skips like a space where it starts no token (T112, measured).
fn separator(byte: u8) -> bool {
    byte.is_ascii_whitespace() || b"!#$&'+,./<=>?@^`".contains(&byte)
}

/// Matches nothing: what Redis answers for a field the index does not have in dialect 1
/// (from dialect 2 on it fails, T121), or does not index.
fn nothing() -> Filter {
    Filter::All.negated()
}

/// A parsed term. `None` is what Redis's dialect 1 makes of a term on a field the index lacks:
/// no node at all, which is not the same as one that matches nothing (T129). An AND or a union
/// drops it (and is itself none when nothing else is left), and a negation of it is none too;
/// a query that is none finds nothing.
type Term = Option<Filter>;

/// Adds to `ids` those of `found` that it does not have, in their order. It never holds more than
/// the index has fields, however long the list of names in a query is.
pub(crate) fn add_new(ids: &mut Vec<String>, found: impl IntoIterator<Item = String>) {
    for id in found {
        if !ids.contains(&id) {
            ids.push(id);
        }
    }
}

/// Any one of `filters`, or nothing for none.
fn any_of(filters: Vec<Filter>) -> Filter {
    or_of(filters.into_iter().map(Some).collect()).unwrap_or_else(nothing)
}

/// The AND of the nodes Redis keeps: none when no node is left. Should parts say nothing about
/// what is found, so next to them alone a dropped node leaves none either.
fn and_of(items: Vec<Term>) -> Term {
    let dropped = items.iter().any(Option::is_none);
    let mut items: Vec<Filter> = items.into_iter().flatten().collect();
    if dropped && items.iter().all(Filter::only_optional) {
        return None;
    }
    match items.len() {
        0 => None,
        1 => items.pop(),
        _ => Some(Filter::and(items)),
    }
}

/// The union of the nodes Redis keeps: none when no node is left.
fn or_of(items: Vec<Term>) -> Term {
    let mut items: Vec<Filter> = items.into_iter().flatten().collect();
    match items.len() {
        0 => None,
        1 => items.pop(),
        _ => Some(Filter::or(items)),
    }
}

// ------------------------------------------------------------------ the query language

struct Parser<'a> {
    text: &'a [u8],
    at: usize,
    def: &'a IndexDef,
    /// Dialect 1 (Redis's default): `|` binds tighter than a space, so `a b | c` is
    /// `a AND (b OR c)`. From dialect 2 on the space binds tighter.
    or_first: bool,
    /// The query's dialect: `w'…'` wildcards and `$name` parameters need 2 or later.
    dialect: u8,
    /// The values of `$name` parameters (`params`, T084).
    params: &'a [(String, Vec<u8>)],
    /// An empty parameter value fails (as in a Redis search without a sort); otherwise
    /// the tag that holds it matches nothing.
    empty_param_fails: bool,
    /// How many parentheses are open: the parser recurses once per level.
    depth: usize,
    /// The first parameter that failed (missing, or not a number in a range): Redis reports
    /// it once the whole query has been read and its fields checked (T121).
    param_error: Option<Error>,
    /// The first value that failed (an empty value without `index_empty`, a range whose
    /// minimum is above its maximum): Redis reports it after the parameters (T121).
    value_error: Option<Error>,
    /// A `*` that is the whole query (T137) has been read: Redis accepts nothing after it but
    /// closing parentheses.
    star_read: bool,
    /// `verbatim`: a word is looked for as written, not also under its stem (T164).
    verbatim: bool,
    /// The first word that is full-text search, which Rations does not support: reported once
    /// the whole query has been read, so a syntax error after it comes first as in Redis (T137).
    unsupported: Option<Error>,
    /// The fields a word is looked for in inside `@f:` or `@a|b:` (T161). `None` is every text
    /// field matched by words.
    scope: Option<FieldScope>,
    /// The term just read inside a field's scope is no node (a stopword): set by
    /// [`Parser::scoped_term`], taken by [`Parser::primary`] (T161).
    dropped: bool,
    /// Whether a word, a stopword too, was read outside a negation: a should part needs one.
    word_read: bool,
    /// `in_fields`: the identifiers of the word fields a word may be found in; every other
    /// word field matches nothing (T168). `None` is no restriction.
    infields: Option<&'a [String]>,
    /// The `text` fields matched by words, in the order of the index.
    word_fields: Vec<WordField>,
    /// What the query looks for in the fields with a custom analyzer (or `keyword`), for a
    /// highlight; a negation adds nothing.
    marks: Vec<Mark>,
    /// The word fields that something is looked for in, for the score of a search with a language;
    /// a negation adds none. Not kept on an index without languages.
    looked_in: BTreeSet<String>,
    /// Those of them that the text or the should words look in.
    texts_look_in: BTreeSet<String>,
    /// The languages of the versions that words are looked for in by their full name.
    languages: BTreeSet<String>,
    /// Whether a field of the index has languages.
    has_languages: bool,
    /// What the query asks for, when it is read for that and not for a filter ([`asked`]): every
    /// field is then taken as there.
    asked: Option<Asked>,
}

/// The fields that `@f:` or `@a|b:` names for a word term.
struct FieldScope {
    /// Their identifiers.
    ids: Vec<String>,
    /// The [one language](Parser::one_language) their names pick.
    language: Option<String>,
}

impl FieldScope {
    /// Whether the field `id` is one of them.
    fn contains(&self, id: &String) -> bool {
        self.ids.contains(id)
    }
}

/// A `text` field matched by words, as a query word is looked for in it.
#[derive(Clone)]
struct WordField {
    /// The hash field.
    id: String,
    /// Without an analyzer: whether its words are stemmed (`english`) or not (`standard`).
    stems: bool,
    /// The analyzer of a field that is neither `english` nor `standard`.
    analyzer: Option<Arc<CompiledAnalyzer>>,
}

/// `english` and `standard`, which read the words of a query for the fields that name no other analyzer.
fn builtin(stems: bool) -> &'static CompiledAnalyzer {
    static BUILTIN: LazyLock<[CompiledAnalyzer; 2]> = LazyLock::new(|| {
        [Analyzer::Standard, Analyzer::English].map(|analyzer| {
            CompiledAnalyzer::unchecked(analyzer.definition(), &Features::default())
        })
    });
    &BUILTIN[usize::from(stems)]
}

impl WordField {
    /// What reads the words of a query for the field.
    fn reader(&self) -> &CompiledAnalyzer {
        match &self.analyzer {
            Some(analyzer) => analyzer,
            None => builtin(self.stems),
        }
    }

    /// Whether the field drops `word` (its escapes undone) as a stopword. It then says nothing
    /// about the documents, so the word is no node of the query, whatever other fields it is
    /// looked for in: a document with `the fox` in this field is found for `the fox`. `verbatim`
    /// is the query's: without it a stem that a filter left of the word is looked for.
    fn drops(&self, word: &[u8], verbatim: bool) -> bool {
        self.reader().drops(word, verbatim)
    }

    /// The text of a prefix, suffix, infix or fuzzy term without the marks of the field's language
    /// at its ends; `None` when no word of the field can match it.
    fn pattern_text<'t>(&self, text: &'t [u8]) -> Option<&'t [u8]> {
        self.reader().pattern_text(text)
    }

    /// Whether `word` is a stopword the field does not hold.
    fn is_stopword(&self, word: &[u8]) -> bool {
        self.reader().has_stopword(word)
    }

    /// The text of a prefix, suffix, infix or fuzzy term as the field's terms are written.
    fn fold(&self, text: &[u8]) -> Vec<u8> {
        self.reader().fold(text)
    }
}

/// The words that `field` looks for of a member of a synonym group: its parts, as the field reads
/// a word of a text.
fn member_words(
    field: &WordField,
    own: Option<&Arc<CompiledAnalyzer>>,
    member: &[u8],
) -> Vec<Vec<u8>> {
    if field.reads_parts(own) {
        conditions::parts_in(std::slice::from_ref(field), own, member)
    } else {
        vec![member.to_vec()]
    }
}

/// The documents whose field `id` has every one of `terms`, or `None` for no terms.
fn all_terms(id: &str, terms: &[QueryTerm]) -> Term {
    // A term twice, as in `aaaa` cut into grams, is looked for once.
    let mut seen = HashSet::new();
    let filters = terms
        .iter()
        .filter(|term| seen.insert(&term.any))
        .map(|term| Some(any_form(id, &term.any)))
        .collect();
    and_of(filters)
}

/// The documents whose field `id` has one of `forms`, those of one word.
fn any_form(id: &str, forms: &[Vec<u8>]) -> Filter {
    match forms {
        [one] => Filter::eq(id, one),
        many => Filter::or(many.iter().map(|form| Filter::eq(id, form))),
    }
}

/// Parentheses nested deeper than this are a syntax error, so a query cannot exhaust the stack.
const MAX_DEPTH: usize = 128;

/// The bit of `NoOffsets` in an index's options (T158): the index keeps no word positions, so
/// a phrase, `slop` and `in_order` are refused on it (T165).
pub const NOOFFSETS: u8 = 2;
/// The bit of `NoHl` in an index's options (T158): the index keeps no byte offsets, so a text
/// cannot be cut into fragments or marked (T168).
pub const NOHL: u8 = 4;

/// Whether `word`, lower-cased, is one of Redis's default stopwords.
fn is_stopword(word: &[u8]) -> bool {
    std::str::from_utf8(word).is_ok_and(|w| crate::schema::STOPWORDS.contains(&w))
}

/// Parses a search query into a filter over the index's fields.
///
/// ```
/// # use rations::querystring::parse_query;
/// # use rations::db::Config;
/// # use rations::engine::{IndexDefinition, IndexField, Rations};
/// let engine = Rations::new(Config::default());
/// engine.create_index(&IndexDefinition::new("i").field(IndexField::tag("c")).field(IndexField::numeric("p"))).unwrap();
/// let def = engine.definition("i").unwrap();
/// assert!(parse_query(&def, b"@c:{a|b} @p:[1 (5]", 2).is_ok());
/// assert!(parse_query(&def, b"hello", 2).is_err());
/// ```
pub fn parse_query(def: &IndexDef, text: &[u8], dialect: u8) -> Result<Filter, Error> {
    parse_query_with(def, text, dialect, &[], false)
}

/// [`parse_query`] with the values of the query's `$name` parameters (`params`, T084).
/// `empty_param_fails`: an empty value fails with Redis's text for a field without
/// `index_empty`, as in a Redis search unless it has a sort; otherwise the tag holding it matches
/// nothing.
///
/// ```
/// # use rations::querystring::parse_query_with;
/// # use rations::db::Config;
/// # use rations::engine::{IndexDefinition, IndexField, Rations};
/// let engine = Rations::new(Config::default());
/// engine.create_index(&IndexDefinition::new("i").field(IndexField::tag("c")).field(IndexField::numeric("p"))).unwrap();
/// let def = engine.definition("i").unwrap();
/// let params = [("c".to_owned(), b"red".to_vec()), ("lo".to_owned(), b"5".to_vec())];
/// assert!(parse_query_with(&def, b"@c:{$c} @p:[$lo +inf]", 2, &params, true).is_ok());
/// assert!(parse_query_with(&def, b"@c:{$missing}", 2, &params, true).is_err());
/// assert!(parse_query_with(&def, b"@c:{$c}", 1, &params, true).is_err()); // dialect 2 or later
/// ```
pub fn parse_query_with(
    def: &IndexDef,
    text: &[u8],
    dialect: u8,
    params: &[(String, Vec<u8>)],
    empty_param_fails: bool,
) -> Result<Filter, Error> {
    parse_query_verbatim(def, text, dialect, params, empty_param_fails, false)
}

/// [`parse_query_with`], and `verbatim` (T164): a word is looked for
/// as written and not also under its stem.
///
/// ```
/// # use rations::querystring::parse_query_verbatim;
/// # use rations::db::Config;
/// # use rations::engine::{IndexDefinition, IndexField, Rations};
/// let engine = Rations::new(Config::default());
/// engine.create_index(&IndexDefinition::new("i").field(IndexField::text("t"))).unwrap();
/// let def = engine.definition("i").unwrap();
/// let stemmed = parse_query_verbatim(&def, b"running", 2, &[], true, false).unwrap();
/// let verbatim = parse_query_verbatim(&def, b"running", 2, &[], true, true).unwrap();
/// assert_ne!(stemmed, verbatim);
/// ```
pub fn parse_query_verbatim(
    def: &IndexDef,
    text: &[u8],
    dialect: u8,
    params: &[(String, Vec<u8>)],
    empty_param_fails: bool,
    verbatim: bool,
) -> Result<Filter, Error> {
    parse_query_proximity(
        def,
        text,
        dialect,
        params,
        empty_param_fails,
        verbatim,
        Proximity::default(),
    )
}

/// How near the words of a query must stand to each other: a search's `slop` and `in_order`
/// (T165).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Proximity {
    /// `slop`: the most words allowed between the first and the last word.
    pub slop: Option<u32>,
    /// `in_order`: the words must stand in the order of the query.
    pub in_order: bool,
}

impl Proximity {
    fn is_set(self) -> bool {
        self.slop.is_some() || self.in_order
    }
}

/// [`parse_query_verbatim`], and `proximity`: the words of a query that is only words (no field,
/// operator, prefix or phrase) must stand near each other (T165). Any other query with two
/// terms or more and a `slop` or `in_order` is not supported.
///
/// ```
/// # use rations::querystring::{parse_query_proximity, Proximity};
/// # use rations::db::Config;
/// # use rations::engine::{IndexDefinition, IndexField, Rations};
/// let engine = Rations::new(Config::default());
/// engine.create_index(&IndexDefinition::new("i").field(IndexField::text("t"))).unwrap();
/// let def = engine.definition("i").unwrap();
/// let near = Proximity { slop: Some(1), in_order: true };
/// assert!(parse_query_proximity(&def, b"quick fox", 2, &[], true, false, near).is_ok());
/// assert!(parse_query_proximity(&def, b"quick | fox", 2, &[], true, false, near).is_err());
/// ```
pub fn parse_query_proximity(
    def: &IndexDef,
    text: &[u8],
    dialect: u8,
    params: &[(String, Vec<u8>)],
    empty_param_fails: bool,
    verbatim: bool,
    proximity: Proximity,
) -> Result<Filter, Error> {
    parse_query_in_fields(
        def,
        text,
        dialect,
        params,
        empty_param_fails,
        verbatim,
        proximity,
        None,
    )
}

/// [`parse_query_proximity`], and the fields of `in_fields` (T168): the identifiers of the word
/// fields a word may be found in; a word looked for in any other finds nothing. `None`
/// is no restriction.
///
/// ```
/// # use rations::querystring::{parse_query_in_fields, Proximity};
/// # use rations::db::Config;
/// # use rations::engine::{IndexDefinition, IndexField, Rations};
/// let engine = Rations::new(Config::default());
/// engine.create_index(&IndexDefinition::new("i").field(IndexField::text("a")).field(IndexField::text("b"))).unwrap();
/// let def = engine.definition("i").unwrap();
/// let only_a = ["a".to_owned()];
/// let both = parse_query_in_fields(&def, b"fox", 2, &[], true, false, Proximity::default(), None);
/// let one = parse_query_in_fields(
///     &def, b"fox", 2, &[], true, false, Proximity::default(), Some(&only_a));
/// assert_ne!(both.unwrap(), one.unwrap());
/// ```
#[allow(clippy::too_many_arguments)] // one parameter for each thing a query is read with
pub fn parse_query_in_fields(
    def: &IndexDef,
    text: &[u8],
    dialect: u8,
    params: &[(String, Vec<u8>)],
    empty_param_fails: bool,
    verbatim: bool,
    proximity: Proximity,
    infields: Option<&[String]>,
) -> Result<Filter, Error> {
    parse_query_marked(
        def,
        text,
        dialect,
        params,
        empty_param_fails,
        verbatim,
        proximity,
        infields,
        &Conditions::default(),
    )
    .map(|read| read.filter)
}

/// What a search asks for, read from its query string and its conditions.
pub(crate) struct ReadQuery {
    /// The documents it finds.
    pub(crate) filter: Filter,
    /// What a highlight marks in the fields with a custom analyzer.
    pub(crate) marks: Vec<Mark>,
    /// With a language, the identifiers of the only fields that the score counts.
    pub(crate) scored: Option<BTreeSet<String>>,
}

impl ReadQuery {
    /// A query without a language.
    fn new(filter: Filter, marks: Vec<Mark>) -> Self {
        Self {
            filter,
            marks,
            scored: None,
        }
    }
}

/// [`parse_query_in_fields`] ANDed with `conditions` (an empty query then asks for nothing more),
/// with what a highlight marks in the fields with a custom analyzer and what a score counts.
#[allow(clippy::too_many_arguments)] // one parameter for each thing a query is read with
pub(crate) fn parse_query_marked(
    def: &IndexDef,
    text: &[u8],
    dialect: u8,
    params: &[(String, Vec<u8>)],
    empty_param_fails: bool,
    verbatim: bool,
    proximity: Proximity,
    infields: Option<&[String]>,
    conditions: &Conditions,
) -> Result<ReadQuery, Error> {
    let text = &lexer_text(def, text)[..];
    let word_fields = def
        .attributes
        .iter()
        .filter(|a| a.kind == Kind::Text && a.words && !a.noindex)
        .filter_map(|a| {
            let options = def.field_options(a)?;
            Some(WordField {
                id: a.identifier.clone(),
                stems: options.stem,
                analyzer: options.analyzer,
            })
        })
        .collect();
    let mut p = Parser {
        empty_param_fails,
        verbatim,
        infields,
        ..Parser::new(def, text, dialect, params, word_fields)
    };
    p.skip_space();
    if p.done() && conditions.is_empty() {
        // Redis finds nothing for an empty query.
        return Ok(ReadQuery::new(nothing(), Vec::new()));
    }
    if proximity.is_set() {
        if !conditions.is_empty() {
            p.refuse_proximity(conditions)?;
        } else if let Some(filter) = p.near_words(proximity)? {
            return Ok(ReadQuery::new(filter, p.marks));
        }
    }
    let given = !p.done();
    let mut term = if !given {
        None
    } else {
        match p.expr() {
            // What Rations does not support does not hide an error Redis gives for the query
            // read so far.
            Err(error) if is_not_supported(&error) => {
                return Err(p.param_error.or(p.value_error).unwrap_or(error));
            }
            other => other?,
        }
    };
    p.skip_space();
    if !p.done() {
        return Err(syntax(text, p.at));
    }
    if !conditions.is_empty() {
        term = p.and_conditions(given, term, conditions)?;
    }
    let scored = p.scored_fields(conditions)?;
    if let Some(error) = p.param_error.or(p.value_error).or(p.unsupported) {
        return Err(error);
    }
    Ok(ReadQuery {
        scored,
        ..ReadQuery::new(term.unwrap_or_else(nothing), p.marks)
    })
}

impl<'a> Parser<'a> {
    /// A parser at the start of `text`, what [`lexer_text`] made of a query, with no options.
    fn new(
        def: &'a IndexDef,
        text: &'a [u8],
        dialect: u8,
        params: &'a [(String, Vec<u8>)],
        word_fields: Vec<WordField>,
    ) -> Parser<'a> {
        Parser {
            text,
            at: 0,
            def,
            or_first: dialect < 2,
            dialect,
            params,
            empty_param_fails: false,
            depth: 0,
            param_error: None,
            value_error: None,
            star_read: false,
            verbatim: false,
            unsupported: None,
            scope: None,
            dropped: false,
            word_read: false,
            infields: None,
            word_fields,
            marks: Vec::new(),
            looked_in: BTreeSet::new(),
            texts_look_in: BTreeSet::new(),
            languages: BTreeSet::new(),
            has_languages: def.attributes.iter().any(|a| a.language.is_some()),
            asked: None,
        }
    }
}

impl Parser<'_> {
    /// Keeps a parameter's error for the end of the query (the first one wins).
    fn defer_param(&mut self, error: Error) {
        self.param_error.get_or_insert(error);
    }

    /// Keeps a value's error for the end of the query (the first one wins); its term finds
    /// nothing meanwhile.
    fn defer_value(&mut self, error: Error) -> Filter {
        self.value_error.get_or_insert(error);
        nothing()
    }

    fn done(&self) -> bool {
        self.at >= self.text.len()
    }

    fn peek(&self) -> Option<u8> {
        self.text.get(self.at).copied()
    }

    fn skip_space(&mut self) {
        while self.peek().is_some_and(|b| b.is_ascii_whitespace()) {
            self.at += 1;
        }
    }

    fn error(&self) -> Error {
        syntax(self.text, self.at)
    }

    fn expr(&mut self) -> Result<Term, Error> {
        if self.or_first {
            self.dialect_one_and(false)
        } else {
            self.or_of_ands()
        }
    }

    /// Later dialects: `and (| and)*` joined by OR.
    fn or_of_ands(&mut self) -> Result<Term, Error> {
        let mut items = vec![self.sequence_of_unary()?];
        loop {
            self.skip_space();
            match self.peek() {
                Some(b'|') => {
                    self.after_star()?;
                    self.at += 1;
                }
                _ => break,
            }
            items.push(self.sequence_of_unary()?);
        }
        Ok(or_of(items))
    }

    /// Dialect 1: the items of an AND, each a union `operand (| operand)*`.
    ///
    /// Redis's default dialect lets a `-` reach over everything that follows it, up to the next
    /// `-`, a `)` or the end, and a `|` binds tighter than a space: `-a b c` is
    /// `NOT (a AND b AND c)`, `x -a b` is `x AND NOT (a AND b)`, and `-a | b c` is
    /// `NOT ((a OR b) AND c)` (T138). Parentheses end the reach: `(-a) b` is `NOT a AND b`.
    /// `reach`: the items are the body of a `-`, which the next `-` ends.
    fn dialect_one_and(&mut self, reach: bool) -> Result<Term, Error> {
        let mut items = Vec::new();
        loop {
            self.skip_space();
            self.after_star()?;
            if matches!(self.peek(), None | Some(b')')) {
                if items.is_empty() {
                    return Err(self.error());
                }
                break;
            }
            if reach && !items.is_empty() && self.peek() == Some(b'-') {
                break;
            }
            items.push(self.union()?);
        }
        Ok(and_of(items))
    }

    /// Dialect 1: `operand (| operand)*`.
    fn union(&mut self) -> Result<Term, Error> {
        let mut items = vec![self.operand()?];
        loop {
            self.skip_space();
            if self.peek() != Some(b'|') {
                break;
            }
            self.after_star()?;
            self.at += 1;
            items.push(self.operand()?);
        }
        Ok(or_of(items))
    }

    /// Dialect 1: a term, or a `-` and the body it reaches over.
    fn operand(&mut self) -> Result<Term, Error> {
        self.skip_space();
        if self.peek() != Some(b'-') {
            return self.primary();
        }
        self.at += 1;
        self.skip_space();
        if self.peek() == Some(b'*') {
            return Err(self.star_error());
        }
        let body = self.negated(|parser| parser.dialect_one_and(true))?;
        Ok(body.map(Filter::negated))
    }

    /// Later dialects: `unary unary…`, the operands of the OR.
    fn sequence_of_unary(&mut self) -> Result<Term, Error> {
        let mut items = vec![self.unary()?];
        loop {
            self.skip_space();
            if matches!(self.peek(), None | Some(b')') | Some(b'|')) {
                break;
            }
            self.after_star()?;
            items.push(self.unary()?);
        }
        Ok(and_of(items))
    }

    fn unary(&mut self) -> Result<Term, Error> {
        self.skip_space();
        if self.peek() == Some(b'-') {
            self.at += 1;
            self.skip_space();
            if self.peek() == Some(b'*') {
                return Err(self.star_error());
            }
            let body = self.negated(Self::primary)?;
            return Ok(body.map(Filter::negated));
        }
        self.primary()
    }

    /// The body of a `-`, read by `read`: a highlight and a score take nothing from it.
    fn negated(
        &mut self,
        read: impl FnOnce(&mut Self) -> Result<Term, Error>,
    ) -> Result<Term, Error> {
        let marks = self.marks.len();
        let looked_in = std::mem::take(&mut self.looked_in);
        let languages = std::mem::take(&mut self.languages);
        let word_read = self.word_read;
        let body = read(self)?;
        self.marks.truncate(marks);
        self.looked_in = looked_in;
        self.languages = languages;
        self.word_read = word_read;
        Ok(body)
    }

    /// `~` before a term, a field or a group, in every dialect (the parser is on the `~`): a should
    /// part, which stands for every document and raises those it matches. A `~` more adds nothing.
    /// One without a word would do nothing, so it is refused once the query has been read. When it
    /// is read for the fields it names, the index that is picked refuses it.
    fn should_part(&mut self) -> Result<Term, Error> {
        while self.peek() == Some(b'~') {
            self.at += 1;
            self.skip_space();
        }
        if self.peek() == Some(b'*') && !self.suffix_starts() {
            return Err(self.star_error());
        }
        if self.depth >= MAX_DEPTH {
            return Err(self.error());
        }
        self.depth += 1;
        let outer = std::mem::take(&mut self.word_read);
        // A `-` here is read as it reaches in the dialect, for the errors in what follows.
        let term = if self.or_first {
            self.operand()
        } else {
            self.unary()
        };
        self.depth -= 1;
        let has_word = std::mem::replace(&mut self.word_read, outer);
        self.word_read |= has_word;
        let term = term?.unwrap_or_else(nothing);
        if !has_word && !self.looks_for_a_word(&term) && self.asked.is_none() {
            self.unsupported.get_or_insert_with(|| {
                unsupported("`~` before a part without a word (a tag, a range or a negation)")
            });
        } else if self.word_fields.is_empty() {
            // Also for a stopword, which without the `~` is no node.
            self.unsupported
                .get_or_insert_with(|| unsupported("full-text search"));
        }
        Ok(Some(term.optional()))
    }

    /// Whether `filter` looks for a word of a text field, as `@title:{red}` does.
    fn looks_for_a_word(&self, filter: &Filter) -> bool {
        let is_word_field = |id: &String| self.word_fields.iter().any(|field| field.id == *id);
        match filter {
            Filter::Eq(field, value) => !value.is_empty() && is_word_field(field),
            Filter::In(field, values) => {
                values.iter().any(|value| !value.is_empty()) && is_word_field(field)
            }
            Filter::Pattern(field, _) | Filter::Phrase { field, .. } => is_word_field(field),
            Filter::And(children) | Filter::Or(children) => {
                children.iter().any(|child| self.looks_for_a_word(child))
            }
            Filter::Optional(child) => self.looks_for_a_word(child),
            _ => false,
        }
    }

    fn primary(&mut self) -> Result<Term, Error> {
        self.skip_space();
        match self.peek() {
            Some(b'(') => {
                if self.depth >= MAX_DEPTH {
                    return Err(self.error());
                }
                self.at += 1;
                self.depth += 1;
                let inner = self.expr();
                self.depth -= 1;
                let inner = inner?;
                self.skip_space();
                if self.peek() != Some(b')') {
                    return Err(self.error());
                }
                self.at += 1;
                Ok(inner)
            }
            // `*ing` and `*ell*` on word fields (T166).
            Some(b'*') if self.suffix_starts() => {
                let term = self.suffix_or_infix()?;
                Ok(self.looked_for(term))
            }
            Some(b'*') => {
                let star = self.at;
                self.at += 1;
                match self.peek() {
                    Some(b) if !(b.is_ascii_whitespace() || matches!(b, b')' | b'|' | b'*')) => {
                        Err(unsupported("prefix search"))
                    }
                    // Redis takes a `*` only as the whole query: first, or from `DIALECT 2` on
                    // inside parentheses that start the query (T137).
                    _ if !self.star_may_start(star) => Err(self.star_error_at(star)),
                    _ => {
                        self.star_read = true;
                        Ok(Some(Filter::All))
                    }
                }
            }
            // An `@` that starts no name is a separator for Redis's lexer, so one that ends the
            // query leaves nothing to read (T130).
            Some(b'@') if self.only_separators_from(self.at) => {
                self.at = self.text.len();
                Ok(None)
            }
            Some(b'@') => {
                // The field the index lacks, as Redis's DIALECT 1 reads its term: no node.
                let lacks = self.lacks_field();
                self.dropped = false;
                let filter = self.field()?;
                let dropped = std::mem::take(&mut self.dropped);
                // Nothing tells what it would look for, so a should part may have it.
                self.word_read |= lacks;
                Ok((!lacks && !dropped).then_some(filter))
            }
            Some(_) if self.at_ismissing() => self.ismissing().map(Some),
            None | Some(b'|' | b')' | b'{' | b'}' | b'[' | b']' | b':') => Err(self.error()),
            // A `;` is no token: the error names the word before it, as at a `*` (T140).
            Some(b';') => Err(self.star_error()),
            // A bare `$name` searches the parameter's text: full-text search.
            Some(b'$') => Err(unsupported("full-text search")),
            Some(b'%') => {
                let term = self.fuzzy()?;
                Ok(self.looked_for(term))
            }
            Some(b'~') => self.should_part(),
            Some(b'"') => {
                let term = self.phrase()?;
                Ok(self.looked_for(term))
            }
            // A stopword read as a bare word is dropped: no node (T135).
            Some(_) if self.bare_stopword() => {
                self.word_read = true;
                Ok(None)
            }
            Some(_) => {
                let term = self.bare_word()?;
                Ok(self.looked_for(term))
            }
        }
    }

    /// A query that is only words, with a `slop` or an `in_order` (T165): the words, less the
    /// stopwords, must stand near each other in one field, each looked for as `bare_word` does.
    /// `None` when the query has fewer than two words, so that it is read as usual; any other
    /// query with two terms or more is not supported.
    fn near_words(&mut self, proximity: Proximity) -> Result<Option<Filter>, Error> {
        let words: Vec<&[u8]> = self
            .text
            .split(|b| b.is_ascii_whitespace())
            .filter(|w| !w.is_empty())
            .collect();
        if words.len() < 2 {
            return Ok(None);
        }
        if !words.iter().all(|w| w.iter().all(|&b| word_byte(b))) {
            return Err(unsupported("slop or in_order with this query"));
        }
        if self.word_fields_in_scope().is_empty() {
            return Ok(None);
        }
        let fields = self.word_fields();
        // A word that a field drops as a stopword is left out; `in_fields` may leave no field.
        let kept: Vec<&[u8]> = words
            .into_iter()
            .filter(|w| match fields.as_slice() {
                [] => !is_stopword(&TagOptions::default().fold(w)),
                fields => !fields.iter().any(|field| field.drops(w, self.verbatim)),
            })
            .collect();
        if kept.len() < 2 {
            return Ok(None);
        }
        if self.def.options & NOOFFSETS != 0 {
            return Err(unsupported(
                "slop or in_order on an index with the option `no_offsets`",
            ));
        }
        // A group asks for any of its words, which a phrase of one word per place cannot say.
        for word in &kept {
            if !self.synonyms_of(&fields, None, word).is_empty() {
                return Err(unsupported(&format!(
                    "slop or in_order with the word `{}`, which has synonyms,",
                    String::from_utf8_lossy(word)
                )));
            }
        }
        let mut filters = Vec::with_capacity(fields.len());
        for field in &fields {
            if let Some(analyzer) = &field.analyzer {
                self.check_word_order("slop or in_order", field, analyzer)?;
            }
            let Some(terms) = self.near_terms(field.reader(), &kept) else {
                continue;
            };
            if field.analyzer.is_some() {
                self.mark_each(&field.id, &terms);
            }
            filters.push(Some(Filter::Phrase {
                field: field.id.clone(),
                terms,
                slop: proximity.slop,
                in_order: proximity.in_order,
                verbatim: self.verbatim,
            }));
        }
        Ok(self.or_in_analyzed(filters))
    }

    /// The terms of `words` for a phrase in a field with `analyzer`, one after the other, each
    /// with its stem; `None` when the analyzer makes nothing of one of them.
    fn near_terms(
        &self,
        analyzer: &CompiledAnalyzer,
        words: &[&[u8]],
    ) -> Option<Vec<Vec<Vec<u8>>>> {
        let mut terms = Vec::with_capacity(words.len());
        for word in words {
            match analyzer.query_word(word, self.verbatim) {
                QueryWord::Terms(found) if !found.is_empty() => {
                    terms.extend(found.into_iter().map(|term| term.any));
                }
                _ => return None,
            }
        }
        Some(terms)
    }

    /// Fails unless the terms of `field` stand in the order of its words: `what` needs that.
    fn check_word_order(
        &self,
        what: &str,
        field: &WordField,
        analyzer: &CompiledAnalyzer,
    ) -> Result<(), Error> {
        if analyzer.keeps_word_order() {
            return Ok(());
        }
        let attribute = self
            .def
            .attributes
            .iter()
            .find(|a| a.identifier == field.id);
        let name = |of: Option<&str>| of.unwrap_or_default().to_owned();
        Err(unsupported(&format!(
            "{what} on the field `{}` with the analyzer `{}`, whose terms are not words in order (name the other fields to leave it out),",
            name(attribute.map(|a| a.alias.as_str())),
            name(attribute.and_then(Attribute::analyzer_name)),
        )))
    }

    /// Records that a highlight marks a word of `field` that has every one of `wanted`.
    fn mark(&mut self, field: &str, wanted: Wanted) {
        self.marks.push(Mark {
            field: field.to_owned(),
            wanted,
        });
    }

    /// Records that a highlight marks a word of `field` that has any one of `terms`, in any of its
    /// forms.
    fn mark_each(&mut self, field: &str, terms: &[Vec<Vec<u8>>]) {
        for term in terms {
            self.mark(field, Wanted::All(vec![term.clone()]));
        }
    }

    /// The documents with `terms`, what its analyzer made of one query word, in the field `id`; a
    /// highlight marks the words that have all the terms of one position.
    fn analyzed_word(&mut self, id: &str, terms: &[QueryTerm]) -> Term {
        for part in terms.chunk_by(|a, b| a.position == b.position) {
            let wanted = part.iter().map(|term| term.any.clone()).collect();
            self.mark(id, Wanted::All(wanted));
        }
        all_terms(id, terms)
    }

    /// The documents a prefix, suffix, infix or fuzzy term finds in each of `fields`: `pattern`
    /// makes it of `text` as the terms of the field are written, without the marks at its ends.
    fn pattern_in(
        &mut self,
        fields: &[WordField],
        text: &[u8],
        pattern: impl Fn(Vec<u8>) -> Pattern,
    ) -> Term {
        let mut filters = Vec::with_capacity(fields.len());
        for field in fields {
            let Some(text) = field.pattern_text(text) else {
                continue;
            };
            let pattern = pattern(field.fold(text));
            if field.analyzer.is_some() {
                self.mark(&field.id, Wanted::Pattern(pattern.clone()));
            }
            filters.push(Some(Filter::Pattern(field.id.clone(), pattern)));
        }
        self.or_in_analyzed(filters)
    }

    /// [`Parser::or_in_fields`], and nothing when none of the fields can hold the word (it is
    /// shorter than their smallest gram, or a pattern has a mark that ends a word).
    fn or_in_analyzed(&self, filters: Vec<Term>) -> Term {
        self.or_in_fields(filters).or_else(|| Some(nothing()))
    }

    /// Whether `text`, of a prefix, suffix or infix, is under two characters for one of `fields`,
    /// which leaves out the marks at its ends. A field that no word can match for has no limit.
    fn too_short(fields: &[WordField], text: &[u8]) -> bool {
        let short = |text: &[u8]| String::from_utf8_lossy(text).chars().count() < 2;
        match fields {
            [] => short(text),
            fields => fields.iter().any(|field| {
                field
                    .pattern_text(text)
                    .is_some_and(|text| short(&field.fold(text)))
            }),
        }
    }

    /// Whether a suffix or an infix, `*ing` or `*ell*`, starts at the parser on a word field.
    fn suffix_starts(&self) -> bool {
        self.text
            .get(self.at + 1)
            .is_some_and(|&b| word_byte(b) || b == b'\\')
            && !self.word_fields_in_scope().is_empty()
    }

    /// Whether a term ends at `at`: the end, white space, `)` or `|`.
    fn term_ends(&self, at: usize) -> bool {
        self.text
            .get(at)
            .is_none_or(|&b| b.is_ascii_whitespace() || matches!(b, b')' | b'|'))
    }

    /// `*suffix` (the words that end with it) or `*infix*` (the words that contain it), at least
    /// two characters long, in the fields in scope (T166); the parser is on the first `*`.
    /// Anything else that starts with `*` (`*a*b`, `*a?`) is refused as before.
    fn suffix_or_infix(&mut self) -> Result<Term, Error> {
        let start = self.at;
        self.at += 1;
        let (_, text) = self.token();
        let infix = self.peek() == Some(b'*');
        if infix {
            self.at += 1;
        }
        if text.is_empty() || !self.term_ends(self.at) {
            self.at = start;
            return Err(unsupported("prefix search"));
        }
        let fields = self.word_fields();
        if Self::too_short(&fields, &text) {
            return Err(unsupported(
                "a suffix or infix of fewer than two characters",
            ));
        }
        Ok(self.pattern_in(&fields, &text, |text| {
            if infix {
                Pattern::Contains(text)
            } else {
                Pattern::Suffix(text)
            }
        }))
    }

    /// `%word%`, `%%word%%` or `%%%word%%%`: the words at most one, two or three edits from
    /// `word` (T166); the parser is on the first `%`. A different number of `%` on each side, more
    /// than three, or anything but a word between them is refused, as is a stopword.
    fn fuzzy(&mut self) -> Result<Term, Error> {
        let start = self.at;
        let mut edits = 0u8;
        while self.peek() == Some(b'%') {
            edits = edits.saturating_add(1);
            self.at += 1;
        }
        let (_, text) = self.token();
        let mut closing = 0u8;
        while self.peek() == Some(b'%') {
            closing = closing.saturating_add(1);
            self.at += 1;
        }
        if text.is_empty() || closing != edits || edits > 3 || !self.term_ends(self.at) {
            self.at = start;
            return Err(unsupported("fuzzy search"));
        }
        if self.word_fields_in_scope().is_empty() {
            self.at = start;
            return Err(unsupported("fuzzy search"));
        }
        let fields = self.word_fields();
        let stopword = match fields.as_slice() {
            [] => is_stopword(&TagOptions::default().fold(&text)),
            fields => fields.iter().any(|field| {
                field
                    .pattern_text(&text)
                    .is_some_and(|word| field.is_stopword(word))
            }),
        };
        if stopword {
            return Err(unsupported("fuzzy search of a stopword"));
        }
        Ok(self.pattern_in(&fields, &text, |word| Pattern::Fuzzy { word, edits }))
    }

    /// A phrase `"a b"` (the parser is on the opening quote): its words, less the stopwords,
    /// next to each other and in order, as written (not stemmed), in one of the fields in scope
    /// (T165). A phrase of one word is that word; one of stopwords only is no node. Each field
    /// reads the text with its own analyzer; one whose terms are not words in order (`keyword`,
    /// grams) refuses a phrase, of one word too.
    fn phrase(&mut self) -> Result<Term, Error> {
        let open = self.at;
        let mut close = open + 1;
        while close < self.text.len() && self.text[close] != b'"' {
            close += if self.text[close] == b'\\' { 2 } else { 1 };
        }
        if close >= self.text.len() {
            return Err(self.error());
        }
        let inner = self.text[open + 1..close].to_vec();
        if inner.iter().all(u8::is_ascii_whitespace) {
            return Err(unsupported("an empty phrase"));
        }
        self.at = close + 1;
        let fields = self.word_fields();
        if self.word_fields_in_scope().is_empty() {
            self.unsupported
                .get_or_insert_with(|| unsupported("full-text search"));
            return Ok(None);
        }
        // Each word with the forms it may have.
        let words: Vec<Vec<Vec<u8>>> = crate::schema::word_positions(&inner, false)
            .into_iter()
            .map(|(_, mut word)| {
                // As `english` and `standard` do, after the stopwords are dropped.
                crate::analyzer::fold_accents(&mut word);
                vec![word]
            })
            .collect();
        for field in &fields {
            if let Some(analyzer) = &field.analyzer {
                self.check_word_order("a phrase", field, analyzer)?;
            }
        }
        let no_offsets = self.def.options & NOOFFSETS != 0;
        // The words of the built-in analyzers, also when `in_fields` leaves no field; a field with
        // its own analyzer says below how many words it reads.
        if words.len() > 1 && no_offsets && fields.iter().all(|field| field.analyzer.is_none()) {
            return Err(unsupported(
                "phrase search on an index with the option `no_offsets`",
            ));
        }
        let mut filters = Vec::with_capacity(fields.len());
        let mut marks = Vec::new();
        for field in &fields {
            let own;
            let words = match &field.analyzer {
                None => &words,
                Some(analyzer) => {
                    let read = if analyzer.reads_escapes() {
                        analyzer.phrase_words(&inner)
                    } else {
                        analyzer.phrase_words(&unquote(&inner))
                    };
                    let Some(read) = read else {
                        // Stopwords only: no node, whatever the other fields hold.
                        return Ok(None);
                    };
                    own = read;
                    marks.push((field.id.clone(), own.clone()));
                    &own
                }
            };
            if words.len() > 1 && no_offsets {
                return Err(unsupported(
                    "phrase search on an index with the option `no_offsets`",
                ));
            }
            match words.as_slice() {
                [] if field.analyzer.is_none() => return Ok(None),
                [] => {}
                [word] => filters.push(Some(any_form(&field.id, word))),
                _ => filters.push(Some(Filter::Phrase {
                    field: field.id.clone(),
                    terms: words.clone(),
                    slop: Some(0),
                    in_order: true,
                    verbatim: true,
                })),
            }
        }
        for (field, words) in marks {
            self.mark_each(&field, &words);
        }
        Ok(self.or_in_analyzed(filters))
    }

    /// `term`, which looks for words in the fields in scope if it is a node.
    fn looked_for(&mut self, term: Term) -> Term {
        self.word_read = true;
        self.note_word();
        if term.is_some() {
            self.look_in_scope();
        }
        term
    }

    /// Notes that the search looks in the [fields in scope](Parser::word_fields), and the language
    /// of the scope if one of them is a version in it.
    fn look_in_scope(&mut self) {
        if !self.has_languages {
            return;
        }
        let language = self.scope.as_ref().and_then(|s| s.language.as_ref());
        for WordField { id, .. } in &self.word_fields {
            let in_scope = self.scope.as_ref().is_none_or(|s| s.contains(id))
                && self.infields.is_none_or(|f| f.contains(id));
            if !in_scope {
                continue;
            }
            if !self.looked_in.contains(id) {
                self.looked_in.insert(id.clone());
            }
            if let Some(language) = language.filter(|l| !self.languages.contains(*l)) {
                let mut versions = self.def.attributes.iter();
                if versions.any(|a| a.identifier == *id && a.language.as_ref() == Some(language)) {
                    self.languages.insert(language.clone());
                }
            }
        }
    }

    /// The one language that `names` pick by the full names of versions. None if they pick
    /// several, or name a field for all its versions.
    fn one_language<'n>(&self, names: impl IntoIterator<Item = &'n String>) -> Option<String> {
        if !self.has_languages {
            return None;
        }
        let mut found: Option<&str> = None;
        for name in names {
            let named = self.def.fields_named(name);
            let Some((version, code)) = named
                .first()
                .and_then(|a| Some((a, a.language.as_deref()?)))
            else {
                continue;
            };
            if version.alias != *name || found.is_some_and(|other| other != code) {
                return None;
            }
            found = named.first().and_then(|a| a.language.as_deref());
        }
        found.map(str::to_owned)
    }

    /// The only fields a score counts, if the search has a language: that of its text or its should
    /// words, or else the one language of the versions that the query names. They are the fields it
    /// looks in, without the versions in another language. If the text and the should words name two
    /// languages, every field counts; if one names none, what it looks in counts too.
    fn scored_fields(
        &mut self,
        conditions: &Conditions,
    ) -> Result<Option<BTreeSet<String>>, Error> {
        let mut language: Option<String> = None;
        for text in conditions.text.iter().chain(&conditions.should) {
            let Some(named) = &text.language else {
                continue;
            };
            if language.as_ref().is_some_and(|other| other != named) {
                return Ok(None);
            }
            language = Some(named.clone());
            // Also when its words are all stopwords.
            self.in_text_scope(text, Self::look_in_scope)?;
        }
        let texts_look_in = match language {
            Some(_) => std::mem::take(&mut self.texts_look_in),
            None => BTreeSet::new(),
        };
        if language.is_none() && self.languages.len() == 1 {
            language = self.languages.pop_first();
        }
        let Some(language) = language else {
            return Ok(None);
        };
        let mut fields = std::mem::take(&mut self.looked_in);
        for version in &self.def.attributes {
            if version.language.as_ref().is_some_and(|l| *l != language) {
                fields.remove(&version.identifier);
            }
        }
        fields.extend(texts_look_in);
        Ok(Some(fields))
    }

    /// The fields a word is looked for in: those of the field's scope, else every text field
    /// matched by words (T161).
    fn word_fields(&self) -> Vec<WordField> {
        let mut fields = self.word_fields_in_scope();
        if let Some(infields) = self.infields {
            fields.retain(|field| infields.contains(&field.id));
        }
        fields
    }

    /// [`Parser::word_fields`] before `in_fields`: what tells a query with no word field to
    /// look in (full-text search Rations cannot do) from one that `in_fields` leaves none (T168).
    fn word_fields_in_scope(&self) -> Vec<WordField> {
        self.word_fields
            .iter()
            .filter(|field| self.scope.as_ref().is_none_or(|s| s.contains(&field.id)))
            .cloned()
            .collect()
    }

    /// The union of `filters`, or a node that matches nothing when `in_fields` left no field to
    /// look in (T168): Redis ANDs every word's field mask with the `in_fields` mask, and a
    /// word whose mask is empty finds nothing.
    fn or_in_fields(&self, filters: Vec<Term>) -> Term {
        match or_of(filters) {
            None if self.infields.is_some()
                && self.word_fields().is_empty()
                && !self.word_fields_in_scope().is_empty() =>
            {
                Some(nothing())
            }
            other => other,
        }
    }

    /// A bare word that is no stopword (T161): the documents with that word, lower-cased, in
    /// the fields in scope; a word followed by one `*` that ends the term is a prefix of at
    /// least two characters. Without a text field matched by words it is full-text search,
    /// which is not supported: a plain word is read past and the error kept for the end of the
    /// query, so that a syntax error after it comes first as in Redis; anything else (a
    /// pattern, a word with a `-` or `%`) fails at once.
    fn bare_word(&mut self) -> Result<Term, Error> {
        let word = raw_word_at(self.text, self.at);
        let end = self.at + word.len();
        let next = self.text.get(end).copied();
        let plain = !word.is_empty() && !matches!(next, Some(b'*' | b'%' | b'-'));
        let prefix = !word.is_empty()
            && next == Some(b'*')
            && self
                .text
                .get(end + 1)
                .is_none_or(|&b| b.is_ascii_whitespace() || matches!(b, b')' | b'|'));
        let fields = self.word_fields();
        if self.word_fields_in_scope().is_empty() || !(plain || prefix) {
            if !plain {
                return Err(unsupported("full-text search"));
            }
            self.at = end;
            self.unsupported
                .get_or_insert_with(|| unsupported("full-text search"));
            return Ok(None);
        }
        let (_, text) = self.token();
        if prefix {
            self.at += 1;
            if Self::too_short(&fields, &text) {
                return Err(unsupported("a prefix of fewer than two characters"));
            }
        }
        if prefix {
            return Ok(self.pattern_in(&fields, &text, Pattern::Prefix));
        }
        Ok(self.word_term(&fields, &text))
    }

    /// The documents with the word `text` (its escapes undone) or one of its synonyms in one of
    /// `fields`, as `(text|synonym)` finds them; no node when one of them drops `text` as a
    /// stopword.
    fn word_term(&mut self, fields: &[WordField], text: &[u8]) -> Term {
        let typed = self.typed_term(fields, text)?;
        let mut items = vec![Some(typed)];
        self.add_synonyms(&mut items, fields, None, text);
        or_of(items)
    }

    /// The members of synonym groups that `word` gets, each with the fields of `fields` it is
    /// looked for in: those where `word` meets its group, as that field, or `own`, reads words.
    /// A `verbatim` query has none.
    fn synonyms_of(
        &self,
        fields: &[WordField],
        own: Option<&Arc<CompiledAnalyzer>>,
        word: &[u8],
    ) -> Vec<(&'_ str, Vec<WordField>)> {
        let mut found: Vec<(&str, Vec<WordField>)> = Vec::new();
        if self.verbatim || self.def.synonyms.is_empty() {
            return found;
        }
        let def = self.def;
        // Each member also with whether it adds nothing: read as the word is wherever it is met.
        let mut at: HashMap<&str, (usize, bool)> = HashMap::new();
        for field in fields {
            let analyzer: &CompiledAnalyzer = match own {
                Some(own) => own,
                None => field.reader(),
            };
            let read = |word: &[u8]| match analyzer.query_word(word, false) {
                QueryWord::Terms(terms) if own.is_some() => field.holds(&terms).unwrap_or_default(),
                QueryWord::Terms(terms) => terms,
                QueryWord::Dropped => Vec::new(),
            };
            let read_member = |member: &[u8]| {
                let words = member_words(field, own, member);
                words.iter().flat_map(|word| read(word)).collect()
            };
            // The word meets as a member does, so that `wi-fi,` of a text meets `wi-fi`.
            let asked: Vec<QueryTerm> = read_member(word);
            let typed = read(word);
            let added = def
                .synonyms
                .added(analyzer, word, &asked, &typed, read_member);
            for (member, alike) in added {
                let (i, all_alike) = at.entry(member).or_insert_with(|| {
                    found.push((member, Vec::new()));
                    (found.len() - 1, true)
                });
                *all_alike &= alike;
                found[*i].1.push(field.clone());
            }
        }
        // A member of stopwords only adds nothing either.
        found.retain(|(member, met)| {
            !at[member].1
                && met.iter().any(|field| {
                    let words = member_words(field, own, member.as_bytes());
                    words.iter().any(|word| !self.drops(fields, own, word))
                })
        });
        found
    }

    /// Adds to `items`, the alternatives of a query word, what finds each of its synonyms.
    fn add_synonyms(
        &mut self,
        items: &mut Vec<Term>,
        fields: &[WordField],
        own: Option<&Arc<CompiledAnalyzer>>,
        word: &[u8],
    ) {
        let found: Vec<(String, Vec<WordField>)> = self
            .synonyms_of(fields, own, word)
            .into_iter()
            .map(|(member, fields)| (member.to_owned(), fields))
            .collect();
        // Members with the same words, as `auto` and `AUTO` for `english`, are looked for once.
        let mut seen: HashSet<String> = items.iter().map(|item| format!("{item:?}")).collect();
        for (member, met) in found {
            // The fields that look for the same words of the member: `wi-fi` is two words for
            // most and one for `keyword`.
            let mut by_words: Vec<(Vec<Vec<u8>>, Vec<WordField>)> = Vec::new();
            for field in met {
                let mut words = member_words(&field, own, member.as_bytes());
                // As a typed word, one that any of the fields drops as a stopword is left out.
                words.retain(|word| !self.drops(fields, own, word));
                match by_words.iter_mut().find(|(same, _)| *same == words) {
                    Some((_, fields)) => fields.push(field),
                    None => by_words.push((words, vec![field])),
                }
            }
            for (words, fields) in by_words {
                let terms = words.iter().map(|word| match own {
                    Some(own) => self.own_term(&fields, own, word),
                    None => self.typed_term(&fields, word),
                });
                let term = and_of(terms.collect());
                if seen.insert(format!("{term:?}")) {
                    items.push(term);
                }
            }
        }
    }

    /// The documents with the word `text` in one of `fields`, each looking for what its analyzer
    /// makes of it; no node when one of them drops it as a stopword.
    fn typed_term(&mut self, fields: &[WordField], text: &[u8]) -> Term {
        let mut filters = Vec::with_capacity(fields.len());
        let mut analyzed = Vec::new();
        for field in fields {
            let id = &field.id;
            // A stopword of one of the fields is no node (see [`WordField::drops`]).
            let QueryWord::Terms(terms) = field.reader().query_word(text, self.verbatim) else {
                return None;
            };
            match &field.analyzer {
                Some(_) => analyzed.push((id, terms)),
                None => filters.push(all_terms(id, &terms)),
            }
        }
        for (id, terms) in analyzed {
            filters.push(self.analyzed_word(id, &terms));
        }
        self.or_in_analyzed(filters)
    }

    /// The term after `@f:` or `@a|b:` (the parser is on it): a word, a prefix, or
    /// parentheses, with the words looked for in the fields of `scope` only. A stopword leaves no
    /// node.
    fn scoped_term(&mut self, scope: FieldScope) -> Result<Filter, Error> {
        let outer = self.scope.replace(scope);
        let term = self.primary();
        self.scope = outer;
        Ok(term?.unwrap_or_else(|| {
            self.dropped = true;
            nothing()
        }))
    }

    /// Whether a word, a prefix or a parenthesis starts at the parser.
    fn term_starts(&self) -> bool {
        (self
            .peek()
            .is_some_and(|b| b == b'(' || b == b'"' || b == b'%' || word_byte(b) || b == b'\\')
            || (self.peek() == Some(b'*') && self.suffix_starts()))
            && !self.at_ismissing()
    }

    /// `|b|c:` after the field `name`, which is `first` (the parser is on the first `|`): the list
    /// of text fields matched by words that a word term is looked for in, and the
    /// [language](Parser::one_language) they pick. On success the parser is on the term after the
    /// `:`; else it has not moved, and the list is Redis's error to give
    /// ([`Parser::modifier_list`]).
    fn word_field_list(
        &mut self,
        name: &str,
        first: &[&Attribute],
    ) -> Result<Option<FieldScope>, Error> {
        if self.asked.is_some() {
            return Ok(self.asked_field_list(name));
        }
        let words = |named: &[&Attribute]| -> Vec<String> {
            named
                .iter()
                .filter(|a| a.kind == Kind::Text && a.words && !a.noindex)
                .map(|a| a.identifier.clone())
                .collect()
        };
        let def = self.def;
        let start = self.at;
        let mut ids = words(first);
        if ids.is_empty() {
            return Ok(None);
        }
        // A name given again adds nothing; one name may stand for many versions.
        let mut seen = HashSet::from([name.to_owned()]);
        while self.peek() == Some(b'|') {
            self.at += 1;
            let named = self.peek().is_some_and(|b| word_byte(b) || b == b'\\');
            let (_, name) = self.token();
            let name = String::from_utf8_lossy(&name).into_owned();
            if named && seen.contains(&name) {
                continue;
            }
            if let Some(error) = def.undeclared_language(&name) {
                return Err(error);
            }
            let found = words(&def.fields_named(&name));
            if !named || found.is_empty() {
                self.at = start;
                return Ok(None);
            }
            add_new(&mut ids, found);
            seen.insert(name);
        }
        if self.peek() == Some(b':') {
            self.at += 1;
            self.skip_space();
            if self.term_starts() {
                let language = self.one_language(&seen);
                return Ok(Some(FieldScope { ids, language }));
            }
        }
        self.at = start;
        Ok(None)
    }

    /// Whether a `*` at `at` may be the whole query: nothing but spaces before it, or from
    /// dialect 2 on spaces and `(`.
    fn star_may_start(&self, at: usize) -> bool {
        self.text[..at]
            .iter()
            .all(|&b| b.is_ascii_whitespace() || (self.dialect >= 2 && b == b'('))
    }

    /// Redis's syntax error for a `*` that is not the whole query: at the `*` (the parser is on
    /// it), naming the last word before it.
    fn star_error(&self) -> Error {
        self.star_error_at(self.at)
    }

    fn star_error_at(&self, star: usize) -> Error {
        syntax_near(star, last_word_before(self.text, star))
    }

    /// After a `*` that is the whole query, any token but a closing parenthesis is a syntax
    /// error, at that token (the parser is on it).
    fn after_star(&self) -> Result<(), Error> {
        let at = self.at;
        if !self.star_read || self.peek().is_none_or(|b| b == b')') {
            return Ok(());
        }
        Err(match self.peek() {
            Some(b'*') => self.star_error(),
            Some(b'@' | b'$') if self.word_at(at + 1) => {
                syntax_near(at, raw_word_at(self.text, at + 1))
            }
            _ => syntax(self.text, at),
        })
    }

    /// Whether a default stopword is the bare word at the parser, which then moves past it.
    /// A word that goes on as a prefix (`a*`) or as another token is not one.
    ///
    /// With a field of a custom analyzer to look in, that analyzer says whether the word is one
    /// ([`Parser::bare_word`]), unless a field of a built-in analyzer drops it anyway.
    fn bare_stopword(&mut self) -> bool {
        let word = raw_word_at(self.text, self.at);
        let end = self.at + word.len();
        let plain = !word.contains(&b'\\')
            && STOPWORDS
                .iter()
                .any(|s| s.as_bytes().eq_ignore_ascii_case(word));
        let goes_on = matches!(self.text.get(end), Some(b'*' | b'\\' | b'-' | b'%'));
        let dropped = plain && !goes_on && {
            let fields = self.word_fields();
            fields.is_empty() || fields.iter().any(|field| field.analyzer.is_none())
        };
        if dropped {
            self.at = end;
        }
        dropped
    }

    /// Whether nothing but spaces and separators that start no name follows from `at`.
    fn only_separators_from(&self, at: usize) -> bool {
        (at..self.text.len()).all(|i| {
            let b = self.text[i];
            (b.is_ascii_whitespace() || separator(b))
                && !(matches!(b, b'@' | b'$') && self.word_at(i + 1))
        })
    }

    /// Redis's error for a field name that no `:` follows: the lexer skips spaces and
    /// separators, and its parser stops at the next token, or at the name at the end of the
    /// query (T130). `at` is the offset of the `@`.
    fn after_name_error(&self, at: usize) -> Error {
        let name = raw_word_at(self.text, at + 1);
        let mut i = at + 1 + name.len();
        loop {
            match self.text.get(i) {
                None => return syntax_near(at, name),
                // A name after `@` or `$` is a token with its prefix.
                Some(&b) if matches!(b, b'@' | b'$') && self.word_at(i + 1) => {
                    return syntax_near(i, raw_word_at(self.text, i + 1));
                }
                // A sign that starts a number is part of it.
                Some(b'+' | b'-')
                    if self.text.get(i + 1).is_some_and(|&c| c.is_ascii_digit())
                        || self.text[i + 1..]
                            .get(..3)
                            .is_some_and(|w| w.eq_ignore_ascii_case(b"inf")) =>
                {
                    let end = range_number_end(self.text, i);
                    return syntax_near(i, &self.text[i..end]);
                }
                Some(&b) if b.is_ascii_whitespace() || separator(b) => i += 1,
                Some(&b) if word_byte(b) || b == b'\\' => {
                    return syntax_near(i, raw_word_at(self.text, i));
                }
                Some(_) => return syntax_near(i, name),
            }
        }
    }

    /// Whether the field term at the parser names a field the index lacks (T129), which
    /// Redis's dialect 1 reads as no node at all (see [`Term`]).
    fn lacks_field(&mut self) -> bool {
        let at = self.at;
        let (_, name) = self.token();
        self.at = at;
        let name = String::from_utf8_lossy(&name);
        !name.is_empty() && self.def.fields_named(&name).is_empty()
    }

    /// Whether the parser is on the word `ismissing`, in any case.
    fn at_ismissing(&self) -> bool {
        let end = self.at + ISMISSING.len();
        self.text
            .get(self.at..end)
            .is_some_and(|word| word.eq_ignore_ascii_case(ISMISSING))
            && !self
                .text
                .get(end)
                .copied()
                .is_some_and(|b| word_byte(b) || b == b'\\')
    }

    /// Whether a word, or a field or parameter name, starts at `at` (after its `@` or `$`).
    fn word_at(&self, at: usize) -> bool {
        self.text
            .get(at)
            .is_some_and(|&b| word_byte(b) || (b == b'\\' && at + 1 < self.text.len()))
    }

    /// Skips what Redis's lexer skips between the tokens of an `ismissing` call: spaces, and
    /// the [`separator`]s that start no `@name` or `$name`.
    fn skip_separators(&mut self) {
        while let Some(b) = self.peek() {
            let starts_name = matches!(b, b'@' | b'$') && self.word_at(self.at + 1);
            if !separator(b) || starts_name {
                break;
            }
            self.at += 1;
        }
    }

    /// The word, or the field name after `@` or the parameter name after `$`, at the parser,
    /// with its escapes undone, and where its token starts; the parser moves past it. Empty
    /// when none starts here.
    fn token(&mut self) -> (usize, Vec<u8>) {
        let start = self.at;
        if matches!(self.peek(), Some(b'@' | b'$')) && self.word_at(self.at + 1) {
            self.at += 1;
        }
        let mut name = Vec::new();
        while let Some(b) = self.peek() {
            if b == b'\\' {
                match self.text.get(self.at + 1) {
                    Some(&escaped) => name.push(escaped),
                    None => break,
                }
                self.at += 2;
            } else if word_byte(b) {
                name.push(b);
                self.at += 1;
            } else if let Some(end) = language_end(self.def, &name, self.text, self.at) {
                name.extend_from_slice(&self.text[self.at..end]);
                self.at = end;
                break;
            } else {
                break;
            }
        }
        (start, name)
    }

    /// Redis's syntax error at the token at the parser, naming it, or `ismissing` if it is
    /// not a word or a name.
    fn token_error(&mut self) -> Error {
        let (at, near) = self.token();
        syntax_near(at, if near.is_empty() { ISMISSING } else { &near })
    }

    /// `ismissing(@f)` (the parser is on `ismissing`): the hashes that lack field `f`, which
    /// needs `index_missing` (T112). Redis reads it from dialect 2 on; in dialect 1 it is a
    /// word, and a well-formed call fails at its `)`. The errors follow Redis's lexer and
    /// parser (measured): the offset of the token it stopped at and the last word or name it
    /// read; from dialect 2 an unknown field fails as soon as its name is read, and a field
    /// without `index_missing` once the call is whole.
    fn ismissing(&mut self) -> Result<Filter, Error> {
        let word = self.at;
        self.at += ISMISSING.len();
        let later = self.dialect >= 2;
        // What Redis's DIALECT 1 reads as words: full-text search here.
        let words = || unsupported("full-text search");
        self.skip_separators();
        let open = self.at;
        match self.peek() {
            Some(b'(') => self.at += 1,
            _ if !later => return Err(words()),
            None => return Err(syntax_near(word, ISMISSING)),
            Some(_) => return Err(self.token_error()),
        }
        self.skip_separators();
        let field = self.at;
        match self.peek() {
            None => return Err(syntax_near(open, ISMISSING)),
            Some(b'@') if self.word_at(field + 1) => {}
            Some(b'$' | b')') => return Err(self.token_error()),
            _ if !later => return Err(words()),
            Some(_) => return Err(self.token_error()),
        }
        let (_, name) = self.token();
        let name = String::from_utf8_lossy(&name).into_owned();
        let named = self.def.fields_named(&name);
        let attribute = named.first();
        let asking = self.asked.is_some();
        self.note(&name, Use::Missing);
        if later && attribute.is_none() && !asking {
            if let Some(error) = self.def.undeclared_language(&name) {
                return Err(error);
            }
            return Err(syntax_err(format!(
                "Unknown field at offset {field} near {name}"
            )));
        }
        self.skip_separators();
        match self.peek() {
            Some(b')') if later => {}
            Some(b')') => return Err(syntax_near(self.at, name.as_bytes())),
            None => return Err(syntax_near(field, name.as_bytes())),
            Some(b':') if !later => return Err(words()),
            Some(b) if b == b'@' || b == b'$' || word_byte(b) || b == b'\\' => {
                return Err(self.token_error())
            }
            Some(_) => return Err(syntax_near(self.at, name.as_bytes())),
        }
        if !asking && !attribute.is_some_and(|a| a.indexmissing) {
            return Err(syntax_err(format!(
                "'ismissing' requires defining the field with 'index_missing' at offset {field} near {name}"
            )));
        }
        self.at += 1;
        // A field with languages is missing where every version of it is.
        let missing = named.iter().map(|a| Some(Filter::missing(&a.identifier)));
        Ok(and_of(missing.collect()).unwrap_or_else(nothing))
    }

    /// `@field:{tags}` or `@field:[range]`. From dialect 2 on, a field the index lacks or
    /// a term of another type fails with Redis's error, at the `@` (T121).
    fn field(&mut self) -> Result<Filter, Error> {
        let at = self.at;
        // The name as Redis's lexer reads it: word bytes, `\` escaping the next byte.
        let (_, name) = self.token();
        if name.is_empty() {
            self.at = at + 1;
            return Err(self.error());
        }
        let name = String::from_utf8_lossy(&name).into_owned();
        // In DIALECT 1 Redis finds nothing, and does not fail, for a field the index lacks or
        // one of the other type; the rest of the term is still read. From DIALECT 2 on it
        // refuses a field the index lacks as soon as it has read its name.
        // The versions of a field with languages have the options of the field in common.
        let asking = self.asked.is_some();
        let named = if asking {
            Vec::new()
        } else {
            self.def.fields_named(&name)
        };
        let declared = named.first().copied();
        if let Some(error) = self.def.undeclared_language(&name).filter(|_| !asking) {
            return Err(error);
        }
        if declared.is_none() && self.dialect >= 2 && !asking {
            return Err(syntax_err(format!(
                "Unknown field at offset {at} near {name}"
            )));
        }
        self.skip_space();
        if self.peek() == Some(b'|') {
            if let Some(scope) = self.word_field_list(&name, &named)? {
                return self.scoped_term(scope);
            }
            let kind = declared.map(|a| a.kind).or(asking.then_some(Kind::Text));
            return Err(self.modifier_list(at, &name, kind));
        }
        if self.peek() != Some(b':') {
            return Err(self.after_name_error(at));
        }
        self.at += 1;
        self.skip_space();
        let attribute = declared.filter(|a| !a.noindex);
        // An empty value can be looked for in a tag with `INDEXEMPTY` (T113).
        let indexempty = declared.is_some_and(|a| a.kind == Kind::Tag && a.indexempty);
        // On another type a tag query fails as such (below), before its empty value would.
        let other_type = declared.is_some_and(|a| a.kind != Kind::Tag);
        match self.peek() {
            // `@f:""` or `@f:''`: the empty value of a `TEXT` field (T113).
            // Redis's DIALECT 1 stops at the closing quote of `""`.
            Some(b'"') if self.dialect < 2 && self.text.get(self.at + 1) == Some(&b'"') => {
                Err(syntax_near(self.at + 1, name.as_bytes()))
            }
            Some(quote @ (b'"' | b'\''))
                if self.dialect >= 2 && self.text.get(self.at + 1) == Some(&quote) =>
            {
                self.at += 2;
                // Redis's syntax error at a `*` right after the quotes.
                if self.peek() == Some(b'*') {
                    return Err(syntax_near(self.at, b""));
                }
                self.empty_text(&name, at)
            }
            Some(b'$') if self.dialect >= 2 && self.empty_or_missing_param_at(self.at) => {
                self.param(true)?;
                if self.peek() == Some(b'*') {
                    return Err(unsupported("prefix search"));
                }
                self.empty_text(&name, at)
            }
            Some(b'{') => {
                let read = self.tags(&name, indexempty || other_type || asking);
                // From DIALECT 2 on, a tag query on a NUMERIC field fails as such once its
                // syntax is read, before its parameters would.
                if self.dialect >= 2 && declared.is_some_and(|a| a.kind == Kind::Numeric) {
                    return Err(wrong_type(read.err(), "tag", at, &name));
                }
                let terms = read?;
                self.note_tags(&name, &terms);
                let has_pattern = terms.iter().any(|t| !matches!(t, TagTerm::Exact(_)));
                // A pattern is a TAG query: on a TEXT field (otherwise matched whole)
                // Redis finds nothing in dialect 1 and refuses it from dialect 2 on.
                if has_pattern && declared.is_some_and(|a| a.kind != Kind::Tag) {
                    if self.dialect >= 2 {
                        return Err(syntax_err(format!(
                            "Expected a tag field at offset {at} near {name}"
                        )));
                    }
                    return Ok(nothing());
                }
                Ok(self.tag_filter_in(&named, indexempty, &terms))
            }
            Some(b'[') => {
                let read = match self.range_shape(at) {
                    Err(error) => Err(error),
                    Ok(RangeShape::Bounds) => self.range(&name, declared.is_some()),
                    Ok(RangeShape::Geo { unit_is_term, end }) => {
                        self.at = end;
                        self.note(&name, Use::Range);
                        return self.geo(unit_is_term, at, &name);
                    }
                    Ok(RangeShape::Vector { start, end }) => {
                        // Redis wants `VECTOR_RANGE` first, and then a vector field.
                        return Err(
                            if self.text[start..end].eq_ignore_ascii_case(b"VECTOR_RANGE") {
                                syntax_err(format!(
                                    "Expected a vector field at offset {at} near {name}"
                                ))
                            } else {
                                syntax_err(format!(
                                "Syntax error: expecting vector similarity range command at offset {start} near {}",
                                String::from_utf8_lossy(&self.text[start..end])
                            ))
                            },
                        );
                    }
                };
                // From DIALECT 2 on, a range on another type fails as such once its syntax
                // is read, before its parameters or its order would.
                if self.dialect >= 2 && declared.is_some_and(|a| a.kind != Kind::Numeric) {
                    return Err(wrong_type(read.err(), "numeric", at, &name));
                }
                let range = read?;
                self.note(&name, Use::Range);
                Ok(match attribute {
                    Some(a) if a.kind == Kind::Numeric => range.filter(&a.identifier),
                    _ => nothing(),
                })
            }
            None => Err(self.error()),
            Some(_) if asking && self.term_starts() => {
                self.note(&name, Use::Words);
                self.scoped_term(Parser::any_scope())
            }
            // A word, a prefix or parentheses on a `TEXT` field matched by words (T161).
            Some(_)
                if self.term_starts()
                    && declared.is_some_and(|a| a.kind == Kind::Text && a.words && !a.noindex) =>
            {
                let ids = named.iter().map(|a| a.identifier.clone()).collect();
                let language = self.one_language([&name]);
                self.scoped_term(FieldScope { ids, language })
            }
            Some(_) => Err(unsupported("full-text search")),
        }
    }

    /// The documents that [`tag_filter`](Parser::tag_filter) finds in any of `named`: one field, or
    /// the versions of one with languages.
    fn tag_filter_in(
        &mut self,
        named: &[&Attribute],
        keeps_empty: bool,
        terms: &[TagTerm],
    ) -> Filter {
        let indexed: Vec<&Attribute> = named.iter().copied().filter(|a| !a.noindex).collect();
        if indexed.is_empty() {
            return self.tag_filter(None, keeps_empty, terms.to_vec());
        }
        if self.has_languages {
            let words = indexed.iter().filter(|a| a.kind == Kind::Text && a.words);
            self.looked_in.extend(words.map(|a| a.identifier.clone()));
        }
        let filters = indexed
            .into_iter()
            .map(|a| self.tag_filter(Some(a), keeps_empty, terms.to_vec()));
        any_of(filters.collect())
    }

    /// The documents whose field `attribute`, a tag or a text field, has one of `terms`, each looked
    /// for as written; none for a field that is not indexed. `keeps_empty`: the field keeps an empty
    /// value.
    fn tag_filter(
        &mut self,
        attribute: Option<&Attribute>,
        keeps_empty: bool,
        terms: Vec<TagTerm>,
    ) -> Filter {
        let Some(a) = attribute.filter(|a| a.kind != Kind::Numeric) else {
            // `""` in a field the index does not index: as an empty parameter there.
            let empty = terms.iter().any(|t| matches!(t, TagTerm::Empty));
            if empty && self.empty_param_fails && !keeps_empty {
                return self.defer_value(empty_error());
            }
            return nothing();
        };
        let tokenized = a.kind == Kind::Tag && a.tokenized;
        let identifier = a.identifier.clone();
        let field = self.word_fields.iter().find(|f| f.id == identifier);
        let analyzer = field.and_then(|field| field.analyzer.clone());
        // A field without an analyzer of its own takes a value as it is, unless a mark cuts it.
        let cut = field
            .filter(|field| field.analyzer.is_none())
            .map(|field| builtin(field.stems));
        let mut values = Vec::new();
        let mut filters = Vec::new();
        for term in terms {
            match term {
                // Stored tags are trimmed, so one that still starts or ends with a
                // space (only an escaped one stays) matches nothing, as in Redis.
                TagTerm::Exact(v)
                    if tokenized
                        && (v.first().is_some_and(u8::is_ascii_whitespace)
                            || v.last().is_some_and(u8::is_ascii_whitespace)) => {}
                // One word of the field, as written (not stemmed).
                TagTerm::Exact(v) if analyzer.is_some() => {
                    if let Some(analyzer) = &analyzer {
                        if let QueryWord::Terms(terms) = analyzer.query_word(&v, true) {
                            filters.extend(self.analyzed_word(&identifier, &terms));
                        }
                    }
                }
                TagTerm::Exact(v) => match cut.filter(|reader| reader.language().has_mark(&v)) {
                    Some(reader) => {
                        if let QueryWord::Terms(terms) = reader.query_word(&v, true) {
                            filters.extend(all_terms(&identifier, &terms));
                        }
                    }
                    None => values.push(match cut {
                        Some(reader) => reader.fold(&v),
                        None => v,
                    }),
                },
                TagTerm::Pattern(p) => {
                    filters.push(Filter::Pattern(identifier.clone(), p));
                }
                TagTerm::Empty if keeps_empty => values.push(Vec::new()),
                // The empty value of a field without `INDEXEMPTY`: Redis's error where
                // an empty parameter fails, else nothing.
                TagTerm::Empty if self.empty_param_fails => {
                    return self.defer_value(empty_error());
                }
                TagTerm::Nothing | TagTerm::Empty => {}
            }
        }
        match values.len() {
            0 => {}
            1 => filters.push(Filter::eq(&identifier, &values[0])),
            _ => filters.push(Filter::one_of(&identifier, values)),
        }
        match filters.len() {
            0 => nothing(),
            1 => filters.remove(0),
            _ => Filter::or(filters),
        }
    }

    /// `{a | b\ c | re* | *ed | *e* | w'r?d' | "x y"}`: the terms of a tag query, read as
    /// Redis 8.2.3 does (T120). A term is one or more words, joined by one space: words end
    /// at spaces and at the punctuation in [`TAG_SEPARATORS`], `\` escapes the next byte, and
    /// from dialect 2 on a quoted piece (`"…"`, or `'…'` when it is closed) is a word of
    /// its own whose bytes are all literal. A `*` before or after a word makes a pattern,
    /// which must be the term's only word. From dialect 2 on, `""` or `''` alone, or one
    /// parameter alone whose value is empty, is the empty tag (T113); an empty parameter
    /// value fails as [`Parser::param`] says unless `empty_ok`. `name` is the field's, for
    /// errors.
    fn tags(&mut self, name: &str, empty_ok: bool) -> Result<Vec<TagTerm>, Error> {
        let brace = self.at;
        self.at += 1;
        let mut terms = Vec::new();
        let mut term = TagWords::default();
        // The last word of the terms read before this one, which Redis's errors name: the
        // field's at first.
        let mut last_word = name.as_bytes().to_vec();
        // Where the last token started, for an error at the end of the query.
        let mut last_token = brace;
        // Where the last `$name` ended: a parameter right after it is a new word of the tag.
        let mut param_end = None;
        // A term Redis's DIALECT 1 refuses only at the closing brace (a quoted word after
        // another, or a pattern with other words): the error names the last word before it.
        let mut refused = false;
        // `refused` before the current term.
        let mut refused_before = false;
        loop {
            // A stopword first or second in a term ends the tag after its first word in
            // Redis's DIALECT 1, which reads the rest as the rest of the query (T127).
            if self.stopword_ends(&term) {
                // Redis fails first at a lone `*` in the term, or at a token its lexer
                // refuses before the next brace.
                if let Some(error) = term.lone_star(&last_word) {
                    return Err(error);
                }
                if let Some(error) = error_before_brace(self.text, term.words[1].start) {
                    return Err(error);
                }
                self.at = term.words[1].start;
                term.words.truncate(1);
                return self.end_open_tags(terms, &term, refused_before, &last_word, empty_ok);
            }
            // The end of the query, or a `\\` that ends it, ends an open tag in DIALECT 1, as
            // a token that cannot go on with it does (T124). From DIALECT 2 on, an open tag
            // fails at its last token.
            let at_end = match self.peek() {
                None => true,
                Some(b'\\') => self.at + 1 == self.text.len(),
                Some(_) => false,
            };
            // A `)` ends it inside parentheses only, and a `(` when more of the query
            // follows: else they are Redis's error below.
            let rest = self.text.get(self.at + 1..).unwrap_or_default();
            let ender = self.dialect < 2
                && self.peek().is_some_and(|b| match b {
                    b')' => self.depth > 0,
                    b'(' => rest.iter().any(|b| !b.is_ascii_whitespace()),
                    _ => TAG_ENDERS.contains(&b),
                });
            if at_end && (self.dialect >= 2 || term.words.iter().all(TagWord::only_stars)) {
                // Redis's error at the last token, naming the last word as it is written.
                let near = last_word_before(self.text, self.text.len());
                return Err(syntax_near(last_token, near));
            }
            if at_end || ender {
                return self.end_open_tags(terms, &term, refused, &last_word, empty_ok);
            }
            let Some(b) = self.peek() else {
                return Err(syntax_near(last_token, &term.near(&last_word)));
            };
            match b {
                b'\\' => {
                    let Some(&next) = self.text.get(self.at + 1) else {
                        return Err(syntax(self.text, self.at));
                    };
                    term.byte(next, true, self.at + 1, self.at);
                    last_token = term.start();
                    self.at += 2;
                }
                b'w' if self.dialect >= 2
                    && self.text.get(self.at + 1) == Some(&b'\'')
                    && term.open != Open::Yes =>
                {
                    if !term.words.is_empty() {
                        // A wildcard after another word: Redis's error at its text.
                        let text = &self.text[self.at + 2..];
                        let len = text.iter().position(|&b| b == b'\'').unwrap_or(text.len());
                        return Err(syntax_near(self.at + 2, &text[..len]));
                    }
                    let term_start = self.at;
                    let wildcard = self.wildcard(empty_ok)?;
                    terms.push(wildcard);
                    let wildcard_end = self.at;
                    self.skip_space();
                    match self.peek() {
                        Some(b'|') => {
                            last_token = self.at;
                            self.at += 1;
                        }
                        Some(b'}') => {
                            self.at += 1;
                            return Ok(terms);
                        }
                        Some(_) => return Err(syntax(self.text, self.at)),
                        // The tag is still open: Redis's error is at the wildcard's text.
                        None => {
                            let end = wildcard_end.saturating_sub(1).max(term_start + 2);
                            return Err(syntax_near(
                                term_start + 2,
                                &self.text[term_start + 2..end],
                            ));
                        }
                    }
                }
                b'|' | b'}' => {
                    if let Some(error) = term.lone_star(&last_word) {
                        return Err(error);
                    }
                    if self.dialect < 2 && refused {
                        if b == b'}' {
                            return Err(syntax_near(self.at, &term.near(&last_word)));
                        }
                    } else if term.words.is_empty() {
                        return Err(syntax_near(self.at, &last_word));
                    } else {
                        let (finished, pattern_error) = self.finish_tag(&term, empty_ok)?;
                        match pattern_error {
                            Some(_) if self.dialect < 2 => {
                                refused = true;
                                if b == b'}' {
                                    return Err(syntax_near(self.at, &term.near(&last_word)));
                                }
                            }
                            Some(error) => return Err(error),
                            None => terms.push(finished),
                        }
                    }
                    last_word = term.near(&last_word);
                    term = TagWords::default();
                    refused_before = refused;
                    last_token = self.at;
                    self.at += 1;
                    if b == b'}' {
                        if self.dialect >= 2 {
                            return Ok(terms);
                        }
                        // Redis's DIALECT 1 grammar takes more `}` after a tag, and a `|`
                        // after them adds to its terms (`@t:{a} | b` is `@t:{a|b}`). Before
                        // anything else the `|` is the union Rations accepts there
                        // and Redis refuses.
                        let mut next = self.at;
                        loop {
                            while self.text.get(next).is_some_and(u8::is_ascii_whitespace) {
                                next += 1;
                            }
                            match self.text.get(next) {
                                Some(b'}') => {
                                    next += 1;
                                    self.at = next;
                                }
                                Some(b'|') if self.tag_word_after(next + 1) => {
                                    last_token = next;
                                    self.at = next + 1;
                                    break;
                                }
                                _ => return Ok(terms),
                            }
                        }
                    }
                }
                // DIALECT 1 has no parameters: Redis's error names the word after the `$`.
                b'$' if self.dialect < 2 => {
                    let name = &self.text[self.at + 1..];
                    let len = name
                        .iter()
                        .take_while(|b| b.is_ascii_alphanumeric() || **b == b'_')
                        .count();
                    return Err(syntax_near(self.at, &name[..len]));
                }
                b'$' => {
                    let at = self.at;
                    let value = self.param(empty_ok)?;
                    if param_end == Some(at) {
                        term.close();
                    }
                    term.piece(&value, at);
                    last_token = at;
                    param_end = Some(self.at);
                }
                // At the start of a term it is a syntax error naming the last word (T130); after a
                // word, from DIALECT 2 on, too (T128), and before that it is fuzzy search.
                b'%' if term.words.is_empty() => {
                    return Err(syntax_near(self.at, &last_word));
                }
                b'%' if self.dialect < 2 => return Err(self.fuzzy_in_tag(&term.near(&last_word))),
                // Redis's DIALECT 1 refuses a quote that starts a term, naming the last word,
                // and `""` at its second quote.
                b'"' if self.dialect < 2 && term.words.iter().all(TagWord::only_stars) => {
                    // At the start of the token: a `*` before the quote is part of it.
                    let at = term.words.first().map_or(self.at, |w| w.start);
                    return Err(syntax_near(at, &last_word));
                }
                b'"' if self.dialect < 2 && self.text.get(self.at + 1) == Some(&b'"') => {
                    return Err(syntax_near(self.at + 1, &term.near(&last_word)));
                }
                quote @ (b'"' | b'\'') if self.dialect >= 2 || quote == b'"' => {
                    let open = self.at;
                    let Some(close) = closing_quote(self.text, open) else {
                        // An escaped quote in the rest of the query: Redis finds nothing.
                        if quote == b'"'
                            && self.dialect >= 2
                            && self.text[open + 1..].windows(2).any(|w| w == b"\\\"")
                        {
                            self.at = self.text.len();
                            return Ok(terms);
                        }
                        if quote == b'"' && self.dialect >= 2 {
                            return Err(syntax_near(open, &term.near(&last_word)));
                        }
                        // DIALECT 1 reads on, and refuses the term at the closing brace.
                        refused |= quote == b'"';
                        // An unclosed `'` only ends a word.
                        term.close();
                        self.at += 1;
                        continue;
                    };
                    let value = unquote(&self.text[open + 1..close]);
                    self.at = close + 1;
                    // Redis's syntax error at a `*` right after an empty quoted word.
                    if value.is_empty() && self.peek() == Some(b'*') {
                        return Err(syntax_near(self.at, b""));
                    }
                    // DIALECT 1 does not join a `*` to a quoted word.
                    term.quoted(&value, open, self.dialect >= 2);
                    last_token = open;
                    // DIALECT 1 reads the quoted word, then refuses the term (it never starts
                    // one: above).
                    refused |= self.dialect < 2;
                }
                // `=>` starts the attributes of a query in Redis: not supported here, and not
                // part of a tag either (T134).
                b'=' if self.text.get(self.at + 1) == Some(&b'>') => {
                    return Err(self.arrow_in_tag(self.at, term.words.is_empty()));
                }
                b if b.is_ascii_whitespace() || TAG_SEPARATORS.contains(&b) || b == b'\'' => {
                    term.close();
                    self.at += 1;
                }
                b if b >= 0x80 || b.is_ascii_alphanumeric() || b == b'_' || b == b'*' => {
                    term.byte(b, false, self.at, self.at);
                    last_token = term.start();
                    self.at += 1;
                }
                // A field from DIALECT 2 on: Redis's error names it (T124).
                b'@' if self.dialect >= 2 && self.word_at(self.at + 1) => {
                    return Err(syntax_near(self.at, raw_word_at(self.text, self.at + 1)));
                }
                // Other punctuation: Redis's error names the last word.
                _ => return Err(syntax_near(self.at, &term.near(&last_word))),
            }
        }
    }

    /// Whether a word of a tag starts at `at`, after spaces: what Redis's dialect 1 adds to a
    /// tag's terms after its `}` and a `|`. An `ismissing(…)` call is not one.
    fn tag_word_after(&self, at: usize) -> bool {
        let rest = self.text.get(at..).unwrap_or_default();
        let start = rest
            .iter()
            .position(|b| !b.is_ascii_whitespace())
            .unwrap_or(rest.len());
        let rest = &rest[start..];
        let Some(&first) = rest.first() else {
            return false;
        };
        if rest.len() > ISMISSING.len() && rest[..ISMISSING.len()].eq_ignore_ascii_case(ISMISSING) {
            let after = &rest[ISMISSING.len()..];
            if after.iter().find(|b| !b.is_ascii_whitespace()) == Some(&b'(') {
                return false;
            }
        }
        // A `*` alone is not one: it is the `*` that is not the whole query (T137).
        let lone_star = first == b'*'
            && rest
                .get(1)
                .is_none_or(|&b| b.is_ascii_whitespace() || matches!(b, b')' | b'|' | b'*'));
        !lone_star && (word_byte(first) || matches!(first, b'\\' | b'*' | b'\''))
    }

    /// Whether a stopword is the first or the second word of `term`, its second word read
    /// whole (the parser is past it), which ends a tag after its first word in Redis's
    /// dialect 1 (T127).
    fn stopword_ends(&self, term: &TagWords) -> bool {
        let [first, second, rest @ ..] = &term.words[..] else {
            return false;
        };
        // The second word goes on while the term is open and a byte of a word follows (a `\`
        // that ends the query does not escape one).
        let goes_on = match self.peek() {
            Some(b'\\') => self.at + 1 < self.text.len(),
            Some(b) => word_byte(b) || b == b'*',
            None => false,
        };
        let read = !rest.is_empty() || term.open != Open::Yes || !goes_on;
        self.dialect < 2 && read && (first.is_stopword() || second.is_stopword())
    }

    /// `@a|b|c:` (the parser is on the first `|`): Redis's list of fields for a text term, which
    /// Rations has no use for. Its errors (T139): from dialect 2 on, as soon as a word follows
    /// the `|`, that the first field is not text; in dialect 1 the first token the list
    /// does not take (a word after the words, a `{` or `[` after the `:`, or the end of the
    /// query at the last word), naming the last word. `at`: where the `@` is.
    fn modifier_list(&mut self, at: usize, name: &str, kind: Option<Kind>) -> Error {
        let text = self.text;
        let bar = self.at;
        let after = |mut i: usize| {
            while text.get(i).is_some_and(|b| b.is_ascii_whitespace()) {
                i += 1;
            }
            i
        };
        // The token at `i` as an error names it: a name or a word, else `near`.
        let at_token = |i: usize, near: &[u8]| match text.get(i) {
            Some(b'@' | b'$') if self.word_at(i + 1) => syntax_near(i, raw_word_at(text, i + 1)),
            Some(&b) if word_byte(b) || b == b'\\' => syntax_near(i, raw_word_at(text, i)),
            _ => syntax_near(i, near),
        };
        let mut near = name.as_bytes().to_vec();
        let mut last = bar;
        let mut at_bar = bar;
        loop {
            // After a `|`: a word, or an error at the token.
            let token = after(at_bar + 1);
            let word = raw_word_at(text, token);
            if text.get(token).is_none() {
                return syntax_near(last, &near);
            }
            if matches!(text[token], b'@' | b'$') && !self.word_at(token + 1) {
                return syntax_near(at_bar, &near);
            }
            if word.is_empty() || matches!(text[token], b'@' | b'$') {
                return at_token(token, &near);
            }
            if self.dialect >= 2 {
                if kind == Some(Kind::Text) {
                    return unsupported("full-text search");
                }
                return syntax_err(format!("Expected a text field at offset {at} near {name}"));
            }
            near = word.to_vec();
            last = token;
            let next = after(token + word.len());
            match text.get(next) {
                Some(b'|') => at_bar = next,
                None => return syntax_near(last, &near),
                Some(b':') => {
                    let term = after(next + 1);
                    return match text.get(term) {
                        Some(b'{' | b'[') => syntax_near(term, &near),
                        None => syntax_near(next, &near),
                        _ => unsupported("full-text search"),
                    };
                }
                Some(_) => return at_token(next, &near),
            }
        }
    }

    /// Redis's dialect 1 error for a `%` after a word of a tag (the parser is on it): the
    /// `%` and the word after it (`%word%`) are one fuzzy token, and the error is at the token
    /// after that, naming its word, or else the fuzzy word, or else `near` (T139). At the end
    /// of the query it is at the last token.
    fn fuzzy_in_tag(&self, near: &[u8]) -> Error {
        let text = self.text;
        let skip = |mut i: usize, percent: bool| {
            while text
                .get(i)
                .is_some_and(|&b| b.is_ascii_whitespace() || (percent && b == b'%'))
            {
                i += 1;
            }
            i
        };
        let start = skip(self.at + 1, true);
        let word = raw_word_at(text, start);
        let end = skip(start + word.len(), true);
        let token = skip(end, false);
        let fuzzy_word = if word.is_empty() { near } else { word };
        match text.get(token) {
            None if word.is_empty() => syntax_near(self.at, near),
            None => syntax_near(start, word),
            Some(b'$' | b'@') if self.word_at(token + 1) => {
                syntax_near(token, raw_word_at(text, token + 1))
            }
            Some(&b) if word_byte(b) => syntax_near(token, raw_word_at(text, token)),
            Some(_) => syntax_near(token, fuzzy_word),
        }
    }

    /// The terms of a dialect 1 tag that the end of the query or another token ends (the
    /// parser is on it, and leaves it to the rest of the query), as Redis 8.2.3's grammar
    /// reads it (T124). A term after a `|` must have a word: else Redis's syntax error at the
    /// token, naming a field's name after `@` or else `last_word`. A term the closing brace
    /// would refuse (a quoted word or a pattern among words) ends the tag before it in Redis,
    /// which reads the rest as full-text terms.
    fn end_open_tags(
        &mut self,
        mut terms: Vec<TagTerm>,
        term: &TagWords,
        refused: bool,
        last_word: &[u8],
        empty_ok: bool,
    ) -> Result<Vec<TagTerm>, Error> {
        if term.words.is_empty() {
            let near = match self.peek() {
                Some(b'@') => raw_word_at(self.text, self.at + 1),
                _ => last_word,
            };
            return Err(syntax_near(self.at, near));
        }
        // Another term ended the tag: its closing brace, if one comes before any other
        // brace, is then a stray `}`, Redis's syntax error (`@t:{a-b}`).
        let last_backslash = self.peek() == Some(b'\\') && self.at + 1 == self.text.len();
        if !last_backslash {
            if let Some(k) = first_brace(self.text, self.at) {
                if self.text[k] == b'}' {
                    return Err(syntax(self.text, k));
                }
            }
        }
        if let Some(error) = term.lone_star(last_word) {
            return Err(error);
        }
        if refused {
            return Err(unsupported("full-text search"));
        }
        // A term that is no tag (a `*` inside a word, a pattern among words) is where Redis
        // ends the tag and reads full-text terms.
        match self.finish_tag(term, empty_ok) {
            Ok((finished, None)) => terms.push(finished),
            Ok((_, Some(_))) | Err(_) => return Err(unsupported("full-text search")),
        }
        // A `\\` that ends the query is dropped.
        if last_backslash {
            self.at += 1;
        }
        Ok(terms)
    }

    /// The term the words of one tag hold, or, for a pattern among other words, Redis's
    /// syntax error for it: at the pattern, or at the second word when the pattern is the
    /// first, naming that word.
    fn finish_tag(
        &mut self,
        term: &TagWords,
        empty_ok: bool,
    ) -> Result<(TagTerm, Option<Error>), Error> {
        if term.empties > 0 {
            if term.words.len() == 1 && term.words[0].items.is_empty() && term.empties == 1 {
                return Ok((TagTerm::Empty, None));
            }
            // An empty piece among others: Redis's error where an empty value fails, else
            // a term that matches nothing.
            if term.quoted_empty && !empty_ok && self.empty_param_fails {
                self.defer_value(empty_error());
            }
            return Ok((TagTerm::Nothing, None));
        }
        if let [word] = &term.words[..] {
            return Ok((tag_term(self.text, &word.items)?, None));
        }
        let pattern = term.words.iter().position(TagWord::has_star);
        if let Some(i) = pattern {
            let at = i.max(1);
            let near = term.words[..=at]
                .iter()
                .rev()
                .map(TagWord::text)
                .find(|t| !t.is_empty())
                .unwrap_or_default();
            return Ok((
                TagTerm::Nothing,
                Some(syntax_near(term.words[at].start, &near)),
            ));
        }
        let mut value = Vec::new();
        // Redis's DIALECT 1 drops a stopword after the first two words (T127).
        let words = term
            .words
            .iter()
            .enumerate()
            .filter(|(i, word)| self.dialect >= 2 || *i < 2 || !word.is_stopword());
        for (i, (_, word)) in words.enumerate() {
            if i > 0 {
                value.push(b' ');
            }
            value.extend(word.items.iter().map(|&(b, _, _)| b));
        }
        Ok((TagTerm::Exact(value), None))
    }

    /// `w'…'` (the parser is on the `w`): `*` any run of bytes, `?` one byte, `\` escapes.
    /// A quote that is not closed before the end of the term leaves a term that matches
    /// nothing, as in Redis. `empty_ok`: an empty parameter value does not fail here.
    fn wildcard(&mut self, empty_ok: bool) -> Result<TagTerm, Error> {
        let open = self.at + 1;
        self.at += 2;
        let mut globs = Vec::new();
        loop {
            match self.peek() {
                // Redis's error at the start of the wildcard's text, naming its first word.
                None => return Err(syntax_near(open + 1, raw_word_at(self.text, open + 1))),
                Some(b'\'') => {
                    self.at += 1;
                    // An empty wildcard matches nothing in Redis, not even the empty tag.
                    if globs.is_empty() {
                        return Ok(TagTerm::Nothing);
                    }
                    return Ok(TagTerm::Pattern(Pattern::Wildcard(globs)));
                }
                Some(b'|' | b'}') => return Ok(TagTerm::Nothing),
                Some(b'\\') => {
                    let Some(&next) = self.text.get(self.at + 1) else {
                        return Err(syntax(self.text, self.at));
                    };
                    // Redis reads `\*` and `\?` as the wildcards, and drops a `\\` (T141).
                    match next {
                        b'*' => globs.push(Glob::Any),
                        b'?' => globs.push(Glob::One),
                        b'\\' => {}
                        _ => globs.push(Glob::Byte(next)),
                    }
                    self.at += 2;
                }
                Some(b'*') => {
                    globs.push(Glob::Any);
                    self.at += 1;
                }
                Some(b'?') => {
                    globs.push(Glob::One);
                    self.at += 1;
                }
                Some(b'$') => {
                    let value = self.param(empty_ok)?;
                    globs.extend(value.iter().map(|&b| Glob::Byte(b)));
                }
                Some(b) => {
                    globs.push(Glob::Byte(b));
                    self.at += 1;
                }
            }
        }
    }

    /// Redis's error for the `=>` at `eq` in an open tag (T134). From dialect 2 on it is at
    /// the `=`, naming the two bytes from the `>`; so is dialect 1 at the start of a term.
    /// Else it reads the token after it: a
    /// word names itself, `{`, `}`, `(`, `)`, `|`, `-` and `*` are at their own offset and name
    /// the two bytes from the `>` (a `{…}` is an attribute there, which Rations does not
    /// support), and the end of the query or other punctuation is at the `=`.
    fn arrow_in_tag(&self, eq: usize, term_start: bool) -> Error {
        let gt = eq + 1;
        let two = &self.text[gt..(gt + 2).min(self.text.len())];
        // `DIALECT 1` reads the token after it, unless nothing of the term came first.
        if self.dialect >= 2 || term_start {
            return syntax_near(eq, two);
        }
        let mut i = gt + 1;
        while self.text.get(i).is_some_and(u8::is_ascii_whitespace) {
            i += 1;
        }
        match self.text.get(i) {
            Some(b'{') if self.text[i..].contains(&b'}') => unsupported("query attributes"),
            Some(b'{' | b'}' | b'(' | b')' | b'|' | b'-' | b'*') => syntax_near(i, two),
            Some(b'=') if self.text.get(i + 1) == Some(&b'>') => syntax_near(i, b">"),
            Some(&b) if word_byte(b) => syntax_near(i, raw_word_at(self.text, i)),
            _ => syntax_near(eq, two),
        }
    }

    /// Whether a `$name` at `at` names a parameter whose value is empty, or none: a missing
    /// one fails as such at the end of the query, as in Redis.
    fn empty_or_missing_param_at(&self, at: usize) -> bool {
        let start = at + 1;
        let end = start
            + self.text[start.min(self.text.len())..]
                .iter()
                .take_while(|b| b.is_ascii_alphanumeric() || **b == b'_')
                .count();
        let name = String::from_utf8_lossy(&self.text[start.min(end)..end]);
        end > start
            && self
                .params
                .iter()
                .find(|(n, _)| *n == name)
                .is_none_or(|(_, v)| v.is_empty())
    }

    /// `@f:""`, `@f:''` or `@f:$p` with an empty value (the parser is past it): the hashes
    /// whose text field `f` is empty, which needs `index_empty` (T113). The errors are
    /// Redis's, at `at` (the term's `@`).
    fn empty_text(&mut self, name: &str, at: usize) -> Result<Filter, Error> {
        if self.asked.is_some() {
            self.note(name, Use::EmptyText);
            return Ok(nothing());
        }
        // `Parser::field` has refused a field the index lacks (this runs from DIALECT 2 on).
        let named = self.def.fields_named(name);
        let Some(a) = named.first() else {
            return Ok(nothing());
        };
        if a.kind != Kind::Text {
            return Err(syntax_err(format!(
                "Expected a text field at offset {at} near {name}"
            )));
        }
        if !a.indexempty {
            return Ok(self.defer_value(empty_error()));
        }
        if a.noindex {
            return Ok(nothing());
        }
        let empty = named.iter().map(|a| Filter::eq(&a.identifier, ""));
        Ok(any_of(empty.collect()))
    }

    /// `$name` (the parser is on the `$`): the parameter's value. Parameters need dialect 2
    /// or later (a syntax error now). A missing one reads as an empty value and fails with
    /// Redis's text at the end of the query; so does an empty value where
    /// [`Parser::empty_param_fails`], unless `empty_ok` (a field with `index_empty`, T113).
    fn param(&mut self, empty_ok: bool) -> Result<Vec<u8>, Error> {
        if self.dialect < 2 {
            return Err(syntax(self.text, self.at));
        }
        let start = self.at + 1;
        let end = start
            + self.text[start..]
                .iter()
                .take_while(|b| b.is_ascii_alphanumeric() || **b == b'_')
                .count();
        if end == start {
            return Err(syntax(self.text, start));
        }
        self.at = end;
        let name = String::from_utf8_lossy(&self.text[start..end]);
        let Some(value) = self
            .params
            .iter()
            .find(|(n, _)| *n == name)
            .map(|(_, v)| v.clone())
        else {
            // Read on as an empty value; the query fails at its end.
            let error = syntax_err(format!("No such parameter `{name}`"));
            self.defer_param(error);
            return Ok(Vec::new());
        };
        if value.is_empty() && self.empty_param_fails && !empty_ok {
            self.value_error.get_or_insert(empty_error());
        }
        Ok(value)
    }

    /// Reads the tokens of the range at the parser (on its `[`) as Redis's lexer does and
    /// checks them against its grammar, which has several ranges (T130): `[lo hi]` of a
    /// numeric field, with `(` before a bound for an exclusive one; the geo filter `[lon lat
    /// radius unit]`; and from dialect 2 on a single bound `[n]`, and a vector range `[word
    /// number $param]`. A syntax error is at the first token that fits none of them, or at the
    /// last token when the query ends first, and names the last word read.
    /// `field_at` is the offset of the field's `@`.
    fn range_shape(&self, field_at: usize) -> Result<RangeShape, Error> {
        use RangeSlot::{Bound, Close, Number, NumberOrTerm, Param, Term};
        let open = self.at;
        let later = self.dialect >= 2;
        let tokens = range_tokens(self.text, open, self.dialect);
        let numeric: &[RangeSlot] = &[Bound(true), Bound(true), Close];
        let single: &[RangeSlot] = &[Bound(false), Close];
        let geo: &[RangeSlot] = if later {
            &[
                Bound(false),
                Bound(false),
                Bound(false),
                NumberOrTerm,
                Close,
            ]
        } else {
            &[Bound(true), Bound(true), Bound(true), Term, Close]
        };
        let vector: &[RangeSlot] = &[Term, Number, Param, Close];
        let alternatives: &[(&[RangeSlot], RangeShape)] = if later {
            &[
                (numeric, RangeShape::Bounds),
                (single, RangeShape::Bounds),
                (
                    geo,
                    RangeShape::Geo {
                        unit_is_term: false,
                        end: 0,
                    },
                ),
                (vector, RangeShape::Vector { start: 0, end: 0 }),
            ]
        } else {
            &[
                (numeric, RangeShape::Bounds),
                (
                    geo,
                    RangeShape::Geo {
                        unit_is_term: true,
                        end: 0,
                    },
                ),
            ]
        };
        let mut failed_at = 0;
        for (slots, shape) in alternatives {
            let (used, whole) = range_prefix(slots, &tokens, self.dialect);
            if whole {
                return Ok(match shape {
                    RangeShape::Geo { .. } => {
                        let end = tokens[used - 1].end;
                        let unit_is_term = tokens[used - 2].kind == RangeKind::Term;
                        RangeShape::Geo { unit_is_term, end }
                    }
                    RangeShape::Vector { .. } => RangeShape::Vector {
                        start: tokens[0].start,
                        end: tokens[0].end,
                    },
                    other => *other,
                });
            }
            failed_at = failed_at.max(used);
        }
        let name = raw_word_at(self.text, field_at + 1);
        // The token the parser stopped at, or the last one when the query ended first.
        // A lone `-` fails at the token after it, or at itself when the query ends there.
        let mut failing = tokens.get(failed_at);
        if failing.is_some_and(|t| t.kind == RangeKind::Minus) {
            failing = tokens.get(failed_at + 1).or(failing);
        }
        let stopped = failing.or(tokens.last());
        let at = stopped.map_or(open, |t| t.start);
        // A word, number or name names itself; the other tokens, the last of those before.
        let near = match failing {
            Some(t) if t.text() => t.near(self.text),
            _ => tokens[..failed_at.min(tokens.len())]
                .iter()
                .rev()
                .find(|t| t.text())
                .map_or(name, |t| t.near(self.text)),
        };
        Err(syntax_near(at, near))
    }

    /// The geo filter `[lon lat radius unit]` of a field that is not a geo field (T130):
    /// dialect 1 finds nothing for a unit it knows and fails for any other; from dialect 2
    /// on a unit given as a word fails as a field of the wrong type, and as a number as a
    /// unit that is not one. `at` is the offset of the field's `@`.
    fn geo(&mut self, unit_is_term: bool, at: usize, name: &str) -> Result<Filter, Error> {
        let invalid = || syntax_err("Invalid GeoFilter unit");
        if self.dialect >= 2 {
            return Err(if unit_is_term {
                syntax_err(format!("Expected a geo field at offset {at} near {name}"))
            } else {
                invalid()
            });
        }
        let known = |w: &[u8]| {
            [&b"m"[..], b"km", b"mi", b"ft"]
                .iter()
                .any(|u| u.eq_ignore_ascii_case(w))
        };
        // The unit is the last word before the closing bracket.
        let word = last_word_before(self.text, self.at - 1);
        if known(word) {
            Ok(nothing())
        } else {
            Err(invalid())
        }
    }

    /// `[lo hi]`, each bound a number, `(number` (exclusive), `inf`, `+inf` or `-inf`, or a
    /// `$name` parameter holding one (`($name` for an exclusive bound).
    fn range(&mut self, field: &str, declared: bool) -> Result<Range, Error> {
        let open = self.at;
        // The bounds, each a number or a parameter with a `(` before it for an exclusive one.
        let tokens = range_tokens(self.text, open, self.dialect);
        let Some(close) = tokens.last().filter(|t| t.kind == RangeKind::Close) else {
            return Err(syntax(self.text, open + 1));
        };
        self.at = close.end;
        let mut words: Vec<Vec<u8>> = Vec::new();
        let mut exclusive = false;
        for token in &tokens {
            match token.kind {
                RangeKind::Open => exclusive = true,
                RangeKind::Number | RangeKind::Param => {
                    let mut word = if exclusive { vec![b'('] } else { Vec::new() };
                    let number = &self.text[token.start..token.end];
                    if token.negated {
                        match number.split_first() {
                            Some((b'-', rest)) => word.extend_from_slice(rest),
                            Some((b'+', rest)) => {
                                word.push(b'-');
                                word.extend_from_slice(rest);
                            }
                            _ => {
                                word.push(b'-');
                                word.extend_from_slice(number);
                            }
                        }
                    } else {
                        word.extend_from_slice(number);
                    }
                    words.push(word);
                    exclusive = false;
                }
                _ => {}
            }
        }
        // From DIALECT 2 on one bound is a range of just that number.
        let (lo, hi) = match &words[..] {
            [lo, hi] => (lo.as_slice(), hi.as_slice()),
            [one] if self.dialect >= 2 => (one.as_slice(), one.as_slice()),
            _ => return Err(syntax(self.text, open + 1)),
        };
        let (dialect, params, text) = (self.dialect, self.params, self.text);
        let bound = |word: &[u8], which: &str| -> Result<Edge, Error> {
            let (exclusive, number) = match word.split_first() {
                Some((b'(', rest)) => (true, rest),
                _ => (false, word),
            };
            if let Some(name) = number.strip_prefix(b"$") {
                // The range's tokens already refused a parameter in DIALECT 1.
                if dialect < 2 {
                    return Err(syntax(text, open));
                }
                let name = String::from_utf8_lossy(name);
                let value = params
                    .iter()
                    .find(|(n, _)| *n == name)
                    .map(|(_, v)| v.as_slice())
                    .ok_or_else(|| syntax_err(format!("No such parameter `{name}`")))?;
                // Redis trims the value and ignores a `(` in it; a bad one is its own error.
                let value = value.trim_ascii();
                let value = value.strip_prefix(b"(").unwrap_or(value);
                let parsed = match value {
                    [b'+', rest @ ..] => rest,
                    other => other,
                };
                let number = if parsed.eq_ignore_ascii_case(b"inf") {
                    Some(f64::INFINITY)
                } else if parsed.eq_ignore_ascii_case(b"-inf") {
                    Some(f64::NEG_INFINITY)
                } else {
                    Number::parse(parsed).ok().map(Number::get)
                };
                let value_text = String::from_utf8_lossy(value).into_owned();
                return number
                    .map(|value| Edge { value, exclusive })
                    .ok_or_else(|| syntax_err(format!("Bad {which} range: {value_text}")));
            }
            let number = match number {
                [b'+', rest @ ..] => rest,
                other => other,
            };
            let value = if number.eq_ignore_ascii_case(b"inf") {
                f64::INFINITY
            } else if number.eq_ignore_ascii_case(b"-inf") {
                f64::NEG_INFINITY
            } else {
                Number::parse(number)
                    .map_err(|_| syntax(self.text, open + 1))?
                    .get()
            };
            Ok(Edge { value, exclusive })
        };
        let (lo, hi) = (bound(lo, "lower"), bound(hi, "upper"));
        // A syntax error fails now; a parameter's error at the end of the query, the range
        // finding nothing meanwhile.
        let nothing = Range {
            lo: Edge {
                value: f64::INFINITY,
                exclusive: false,
            },
            hi: Edge {
                value: f64::INFINITY,
                exclusive: false,
            },
        };
        let (lo, hi) = match (lo, hi) {
            (Ok(lo), Ok(hi)) => (lo, hi),
            (lo, hi) => {
                for error in [lo.err(), hi.err()].into_iter().flatten() {
                    if is_syntax(&error) {
                        return Err(error);
                    }
                    self.defer_param(error);
                }
                return Ok(nothing);
            }
        };
        // Redis does not look at the order of a range on a field the index lacks (T129).
        if lo.value > hi.value && declared {
            self.value_error.get_or_insert(syntax_err(format!(
                "Invalid numeric range (min > max): @{field}:[{:.6} {:.6}]",
                lo.value, hi.value
            )));
            return Ok(nothing);
        }
        Ok(Range { lo, hi })
    }
}

/// What a range in brackets is, once its tokens fit Redis's grammar (T130).
#[derive(Clone, Copy)]
enum RangeShape {
    /// `[lo hi]`, or from dialect 2 on `[n]`: the bounds of a numeric field.
    Bounds,
    /// `[lon lat radius unit]`: a geo filter, which ends at `end`; `unit_is_term` tells a unit
    /// written as a word from one written as a number.
    Geo { unit_is_term: bool, end: usize },
    /// `[word number $param]`, from dialect 2 on: a vector range, led by the word at
    /// `start..end`.
    Vector { start: usize, end: usize },
}

/// The kinds of token Redis's lexer gives inside a range.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RangeKind {
    /// A number, `inf`, `+inf` or `-inf`.
    Number,
    /// Any other word.
    Term,
    /// `$name`.
    Param,
    /// `@name`.
    Field,
    /// `(`.
    Open,
    /// `]`.
    Close,
    /// A `-` that no number follows: no range accepts it, and Redis's error is at the token
    /// after it (T142).
    Minus,
    /// Any other punctuation, which no range accepts.
    Other,
}

/// One token of a range, as the bytes `start..end` of the query.
struct RangeToken {
    start: usize,
    end: usize,
    kind: RangeKind,
    /// A number that an odd count of lone `-` signs before it negates (`- 1`, `- - -1`).
    negated: bool,
}

impl RangeToken {
    /// Whether the token has text that Redis's errors name.
    fn text(&self) -> bool {
        matches!(
            self.kind,
            RangeKind::Number | RangeKind::Term | RangeKind::Param | RangeKind::Field
        )
    }

    /// The text Redis's errors name: a word, or a name without its `$` or `@`.
    fn near<'a>(&self, text: &'a [u8]) -> &'a [u8] {
        match self.kind {
            RangeKind::Param | RangeKind::Field => &text[self.start + 1..self.end],
            _ => &text[self.start..self.end],
        }
    }
}

/// What a range of Redis's grammar takes at one place.
#[derive(Clone, Copy)]
enum RangeSlot {
    /// A number or parameter, and with `true` a `(` before it.
    Bound(bool),
    /// A word.
    Term,
    /// A number or a word.
    NumberOrTerm,
    /// A number or a parameter.
    Number,
    /// A parameter.
    Param,
    /// `]`.
    Close,
}

/// The tokens of the range whose `[` is at `open`, up to its `]` (or eight tokens, more than
/// any range has), read like Redis's lexer: it skips spaces and the [`separator`]s, and a sign
/// or `.` that starts a number is part of it.
fn range_tokens(text: &[u8], open: usize, dialect: u8) -> Vec<RangeToken> {
    let number_at = |i: usize| -> bool {
        let rest = &text[i.min(text.len())..];
        rest.first().is_some_and(u8::is_ascii_digit)
            || (rest.first() == Some(&b'.') && rest.get(1).is_some_and(u8::is_ascii_digit))
            || rest
                .get(..3)
                .is_some_and(|w| w.eq_ignore_ascii_case(b"inf"))
    };
    let mut tokens = Vec::new();
    // The first lone `-` waiting for its number, and how many there are.
    let mut minus: Option<(usize, usize)> = None;
    let mut i = open + 1;
    while tokens.len() < 8 {
        // What starts a token is not skipped as a separator.
        while let Some(&b) = text.get(i) {
            let starts_number = match b {
                b'+' | b'-' => number_at(i + 1),
                b'.' => number_at(i),
                _ => false,
            };
            let starts_name =
                matches!(b, b'$' | b'@') && text.get(i + 1).is_some_and(|&c| word_byte(c));
            let skipped = b.is_ascii_whitespace() || separator(b);
            if skipped && !starts_number && !starts_name {
                i += 1;
            } else {
                break;
            }
        }
        let Some(&b) = text.get(i) else { break };
        let start = i;
        let kind = match b {
            b']' => {
                i += 1;
                RangeKind::Close
            }
            b'(' => {
                i += 1;
                RangeKind::Open
            }
            b'$' | b'@' if text.get(i + 1).is_some_and(|&c| word_byte(c)) => {
                i += 1;
                while text.get(i).is_some_and(|&c| word_byte(c)) {
                    i += 1;
                }
                if b == b'$' {
                    RangeKind::Param
                } else {
                    RangeKind::Field
                }
            }
            b'+' | b'-' | b'.' | b'\\' => {
                if b == b'\\' || !number_at(if b == b'.' { i } else { i + 1 }) {
                    if b == b'\\' {
                        i = start + raw_word_at(text, start).len();
                        RangeKind::Term
                    } else {
                        i += 1;
                        if b == b'-' {
                            RangeKind::Minus
                        } else {
                            RangeKind::Other
                        }
                    }
                } else {
                    i = range_number_end(text, i);
                    range_word_kind(&text[start..i])
                }
            }
            _ if word_byte(b) => {
                i = range_number_end(text, i);
                range_word_kind(&text[start..i])
            }
            _ => {
                i += 1;
                RangeKind::Other
            }
        };
        // A lone `-` negates the number after it (`- 1`, and `- (1` before `DIALECT 2`); before
        // anything else it is a token no range accepts.
        if kind == RangeKind::Minus {
            minus.get_or_insert((start, 0)).1 += 1;
            continue;
        }
        let mut negated = false;
        if let Some((first, count)) = minus {
            let carried = kind == RangeKind::Open && dialect < 2;
            if kind == RangeKind::Number {
                negated = count % 2 == 1;
                minus = None;
            } else if !carried {
                tokens.push(RangeToken {
                    start: first,
                    end: first + 1,
                    kind: RangeKind::Minus,
                    negated: false,
                });
                minus = None;
            }
        }
        tokens.push(RangeToken {
            start,
            end: i,
            kind,
            negated,
        });
        if kind == RangeKind::Close {
            break;
        }
    }
    if let Some((first, _)) = minus {
        tokens.push(RangeToken {
            start: first,
            end: first + 1,
            kind: RangeKind::Minus,
            negated: false,
        });
    }
    tokens
}

/// The end of the word or number that starts at `at`: word bytes and `.`, and a sign right
/// after an `e` that follows a digit (`1e-5`).
fn range_number_end(text: &[u8], at: usize) -> usize {
    let mut i = at;
    if matches!(text.get(i), Some(b'+' | b'-')) {
        // `+inf` and `-inf` end where they do, whatever follows.
        if text
            .get(i + 1..i + 4)
            .is_some_and(|w| w.eq_ignore_ascii_case(b"inf"))
        {
            return i + 4;
        }
        i += 1;
    }
    while let Some(&b) = text.get(i) {
        let exponent_sign = matches!(b, b'+' | b'-')
            && i > at
            && matches!(text[i - 1], b'e' | b'E')
            && text[at..i - 1].iter().any(u8::is_ascii_digit);
        if word_byte(b) || b == b'.' || exponent_sign {
            i += 1;
        } else {
            break;
        }
    }
    i
}

/// Whether the word is a number as a range bound reads it, or just a word.
fn range_word_kind(word: &[u8]) -> RangeKind {
    let unsigned = word.strip_prefix(b"+").unwrap_or(word);
    if unsigned.eq_ignore_ascii_case(b"inf")
        || unsigned.eq_ignore_ascii_case(b"-inf")
        || Number::parse(unsigned).is_ok()
    {
        RangeKind::Number
    } else {
        RangeKind::Term
    }
}

/// How many of the tokens the slots take, and whether they take all the slots.
fn range_prefix(slots: &[RangeSlot], tokens: &[RangeToken], dialect: u8) -> (usize, bool) {
    let kind = |i: usize| tokens.get(i).map(|t| t.kind);
    let number = |i: usize| match kind(i) {
        Some(RangeKind::Number) => true,
        Some(RangeKind::Param) => dialect >= 2,
        _ => false,
    };
    let mut used = 0;
    for slot in slots {
        let fits = match slot {
            RangeSlot::Bound(open) => {
                if *open && kind(used) == Some(RangeKind::Open) {
                    used += 1;
                }
                number(used)
            }
            RangeSlot::Number => number(used),
            RangeSlot::Term => kind(used) == Some(RangeKind::Term),
            RangeSlot::NumberOrTerm => {
                matches!(kind(used), Some(RangeKind::Number | RangeKind::Term))
            }
            RangeSlot::Param => kind(used) == Some(RangeKind::Param),
            RangeSlot::Close => kind(used) == Some(RangeKind::Close),
        };
        if !fits {
            return (used, false);
        }
        used += 1;
    }
    (used, true)
}

/// One term of a tag query.
#[derive(Clone)]
enum TagTerm {
    /// A whole tag.
    Exact(Vec<u8>),
    /// A prefix, suffix, contains or wildcard pattern.
    Pattern(Pattern),
    /// A term that can match nothing (a pattern shorter than Redis allows, an unclosed
    /// `w'`).
    Nothing,
    /// The empty tag: `""`, `''` or an empty parameter value alone (T113).
    Empty,
}

/// Redis's error for a term on a field of another type (`expected` is the type the term
/// needs) at `at`, unless reading the term failed with a syntax error, which comes first, or
/// on what Rations does not support.
fn wrong_type(read: Option<Error>, expected: &str, at: usize, name: &str) -> Error {
    match read {
        Some(error) if is_syntax(&error) || is_not_supported(&error) => error,
        _ => syntax_err(format!(
            "Expected a {expected} field at offset {at} near {name}"
        )),
    }
}

/// Whether `error` refuses what Rations does not support ([`not_supported`]).
fn is_not_supported(error: &Error) -> bool {
    matches!(error, Error::Unsupported(_))
}

fn reversed_range(field: &str, lo: f64, hi: f64) -> Error {
    syntax_err(format!(
        "Invalid numeric range (min > max): @{field}:[{lo:.6} {hi:.6}]"
    ))
}

/// Whether `error` is a search `filter` range with its minimum above its maximum.
pub fn is_reversed_range(error: &Error) -> bool {
    matches!(error, Error::Syntax(text) if text.starts_with("Invalid numeric range (min > max)"))
}

/// Whether `error` is a value's error, which Redis reports after the `filter` ranges: an
/// empty value without `index_empty` or a reversed range.
pub fn is_value_error(error: &Error) -> bool {
    is_reversed_range(error) || matches!(error, Error::Syntax(text) if text == empty_error_text())
}

/// Whether `error` is a syntax error of the query.
fn is_syntax(error: &Error) -> bool {
    matches!(error, Error::Syntax(text) if text.starts_with("Syntax error"))
}

/// Redis's error for an empty value in a field without `index_empty`.
fn empty_error() -> Error {
    syntax_err(empty_error_text())
}

/// The text of [`empty_error`].
fn empty_error_text() -> &'static str {
    "Use `index_empty` in field creation in order to index and query for empty strings"
}

/// Redis reads at least this many bytes before or after a `*` (shorter: nothing matches).
const MIN_PATTERN_BYTES: usize = 2;

/// The term of the trimmed `items` of one tag: exact, or a prefix (`re*`), suffix (`*ed`)
/// or contains (`*e*`) pattern. A `*` anywhere else is a syntax error at the offset Redis
/// gives: at a leading star followed by another star or a space, at a star after a space,
/// else at the byte after a star in the middle.
fn tag_term(text: &[u8], items: &[(u8, bool, usize)]) -> Result<TagTerm, Error> {
    let star = |i: usize| items.get(i).is_some_and(|&(b, esc, _)| b == b'*' && !esc);
    let space = |i: usize| items.get(i).is_some_and(|&(b, esc, _)| b == b' ' && !esc);
    let last = items.len() - 1;
    let leading = star(0);
    if leading && (items.len() == 1 || star(1) || space(1)) {
        return Err(syntax(text, items[0].2));
    }
    for i in 1..items.len() {
        if !star(i) {
            continue;
        }
        if space(i - 1) {
            return Err(syntax(text, items[i].2));
        }
        if i != last {
            return Err(syntax(text, items[i + 1].2));
        }
    }
    let trailing = items.len() > 1 && star(last);
    let core: Vec<u8> = items[usize::from(leading)..items.len() - usize::from(trailing)]
        .iter()
        .map(|&(b, _, _)| b)
        .collect();
    if !leading && !trailing {
        return Ok(TagTerm::Exact(core));
    }
    if core.len() < MIN_PATTERN_BYTES {
        return Ok(TagTerm::Nothing);
    }
    Ok(TagTerm::Pattern(match (leading, trailing) {
        (true, true) => Pattern::Contains(core),
        (true, false) => Pattern::Suffix(core),
        _ => Pattern::Prefix(core),
    }))
}

/// Redis 8.2.3's default stopwords (an index cannot have its own): the
/// library's list, which its word index drops too (T160).
use crate::schema::STOPWORDS;

/// The tokens that end an open tag in Redis's dialect 1, which reads them as the rest of the
/// query (T124); `(` and `)` do too, where [`Parser::tags`] says.
const TAG_ENDERS: &[u8] = b"@-~";

/// The punctuation that ends a word of a tag, as Redis's lexer reads it (T120). Other
/// punctuation is a syntax error there, or query syntax (`|`, `}`, `$`, `\`, `*`, quotes).
const TAG_SEPARATORS: &[u8] = b"!#&+,./<=>?^`";

/// Redis's syntax error at the first token its dialect 1 lexer refuses in `text` from `from`
/// up to its first brace, reading words there (inside quotes too), if one does: a lone `*` (a
/// word of only `*`) or `""` (at its second quote), naming the last word before it, or a
/// `$name`, naming `name`. A `\\` escapes the next byte.
fn error_before_brace(text: &[u8], from: usize) -> Option<Error> {
    let mut i = from;
    // Where the current word starts, and whether it is only `*` so far.
    let mut word: Option<(usize, bool)> = None;
    let mut last: &[u8] = b"";
    loop {
        let b = text.get(i).copied();
        match b {
            Some(b'*') => {
                word = word.or(Some((i, true)));
                i += 1;
                continue;
            }
            Some(b'\\') => {
                word = Some((word.map_or(i, |(start, _)| start), false));
                i += 2;
                continue;
            }
            Some(b) if word_byte(b) => {
                word = Some((word.map_or(i, |(start, _)| start), false));
                i += 1;
                continue;
            }
            _ => {}
        }
        match word.take() {
            Some((start, true)) => return Some(syntax_near(start, last)),
            Some((start, false)) => last = &text[start..i.min(text.len())],
            None => {}
        }
        match b {
            None | Some(b'{' | b'}') => return None,
            Some(b'"') if text.get(i + 1) == Some(&b'"') => return Some(syntax_near(i + 1, last)),
            Some(b'$') if text.get(i + 1).is_some_and(|&b| word_byte(b)) => {
                let name = &text[i + 1..];
                let len = name
                    .iter()
                    .position(|&b| !word_byte(b))
                    .unwrap_or(name.len());
                return Some(syntax_near(i, &name[..len]));
            }
            Some(_) => i += 1,
        }
    }
}

/// Where the first brace not escaped by a `\\` is in `text` from `from`, if any.
fn first_brace(text: &[u8], from: usize) -> Option<usize> {
    let mut i = from;
    while let Some(&b) = text.get(i) {
        match b {
            b'\\' => i += 2,
            b'{' | b'}' => return Some(i),
            _ => i += 1,
        }
    }
    None
}

/// Where the quote at `open` closes, past any `\`-escaped byte: `None` if it does not.
fn closing_quote(text: &[u8], open: usize) -> Option<usize> {
    let quote = text[open];
    let mut i = open + 1;
    while let Some(&b) = text.get(i) {
        if b == b'\\' {
            i += 2;
        } else if b == quote {
            return Some(i);
        } else {
            i += 1;
        }
    }
    None
}

/// The bytes of a quoted word: `\` drops before punctuation and spaces, which it escapes,
/// and stays before a letter, a digit or a non-ASCII byte, as in Redis.
fn unquote(inner: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(inner.len());
    let mut bytes = inner.iter().copied();
    while let Some(b) = bytes.next() {
        match (b, bytes.clone().next()) {
            (b'\\', Some(next)) => {
                if next.is_ascii_alphanumeric() || next >= 0x80 {
                    out.push(b);
                }
                out.push(next);
                bytes.next();
            }
            _ => out.push(b),
        }
    }
    out
}

/// Whether the last word of a tag term takes the next byte.
#[derive(Clone, Copy, PartialEq, Eq, Default)]
enum Open {
    /// No: the next byte starts a new word.
    #[default]
    No,
    /// Yes.
    Yes,
    /// Only a `*`, after a quoted word (`"re"*`).
    Stars,
}

/// One word of a tag term: each byte, whether it is literal (escaped, quoted or from a
/// parameter), and its offset; and where the word starts.
struct TagWord {
    items: Vec<(u8, bool, usize)>,
    start: usize,
}

impl TagWord {
    /// Whether the word is one of Redis's default stopwords, which dialect 1 reads apart in
    /// a tag of more than one word (T127).
    fn is_stopword(&self) -> bool {
        STOPWORDS.iter().any(|s| {
            s.len() == self.items.len()
                && s.bytes()
                    .zip(&self.items)
                    .all(|(s, &(b, _, _))| b.eq_ignore_ascii_case(&s))
        })
    }

    /// Whether the word holds a `*` that makes a pattern.
    fn has_star(&self) -> bool {
        self.items
            .iter()
            .any(|&(b, literal, _)| b == b'*' && !literal)
    }

    /// Whether the word is only pattern stars.
    fn only_stars(&self) -> bool {
        !self.items.is_empty()
            && self
                .items
                .iter()
                .all(|&(b, literal, _)| b == b'*' && !literal)
    }

    /// The word without its pattern stars, as Redis's errors name it.
    fn text(&self) -> Vec<u8> {
        self.items
            .iter()
            .filter(|&&(b, literal, _)| literal || b != b'*')
            .map(|&(b, _, _)| b)
            .collect()
    }
}

/// The words of the tag term being read.
#[derive(Default)]
struct TagWords {
    words: Vec<TagWord>,
    open: Open,
    /// How many empty pieces (`""`, `''`, an empty parameter value) the term holds.
    empties: usize,
    /// One of them is quoted.
    quoted_empty: bool,
}

impl TagWords {
    /// Ends the current word.
    fn close(&mut self) {
        self.open = Open::No;
    }

    /// Where the current word starts.
    fn start(&self) -> usize {
        self.words.last().map_or(0, |w| w.start)
    }

    /// The word the next piece goes in: the current one when `joins`, else a new one
    /// starting at `start`.
    fn word(&mut self, joins: bool, start: usize) -> &mut TagWord {
        if !joins || self.words.is_empty() {
            self.words.push(TagWord {
                items: Vec::new(),
                start,
            });
        }
        let last = self.words.len() - 1;
        &mut self.words[last]
    }

    /// One byte of the query at `offset`, `literal` if escaped; `start` is where a word it
    /// starts would start (at the `\` of an escaped byte).
    fn byte(&mut self, b: u8, literal: bool, offset: usize, start: usize) {
        let joins = match self.open {
            Open::Yes => true,
            Open::Stars => b == b'*' && !literal,
            Open::No => false,
        };
        self.word(joins, start).items.push((b, literal, offset));
        self.open = Open::Yes;
    }

    /// A parameter's value, read at `at`: literal bytes of the current word.
    fn piece(&mut self, value: &[u8], at: usize) {
        let joins = self.open == Open::Yes;
        let word = self.word(joins, at);
        word.items.extend(value.iter().map(|&b| (b, true, at)));
        if value.is_empty() {
            self.empties += 1;
        }
        self.open = Open::Yes;
    }

    /// A quoted word at `at`, which only a run of `*` before it joins, and only a `*` after
    /// it when `stars_after`.
    fn quoted(&mut self, value: &[u8], at: usize, stars_after: bool) {
        let joins = self.open == Open::Yes && self.words.last().is_some_and(TagWord::only_stars);
        let word = self.word(joins, at);
        word.items.extend(value.iter().map(|&b| (b, true, at)));
        if value.is_empty() {
            self.empties += 1;
            self.quoted_empty = true;
        }
        self.open = if stars_after { Open::Stars } else { Open::No };
    }

    /// Redis's error for a `*` alone beside another word (`{re.*}`, `{* re}`): at the `*`,
    /// naming the word before it (`before` when there is none).
    fn lone_star(&self, before: &[u8]) -> Option<Error> {
        if self.words.len() < 2 {
            return None;
        }
        let i = (0..self.words.len()).find(|&i| self.words[i].only_stars())?;
        Some(syntax_near(
            self.words[i].start,
            &near_word(&self.words[..i], before),
        ))
    }

    /// The word Redis's errors name: the term's last one with any text, else `before`.
    fn near(&self, before: &[u8]) -> Vec<u8> {
        near_word(&self.words, before)
    }
}

/// The last of `words` with any text, else `before`: the word Redis's errors name.
fn near_word(words: &[TagWord], before: &[u8]) -> Vec<u8> {
    words
        .iter()
        .rev()
        .map(TagWord::text)
        .find(|t| !t.is_empty())
        .unwrap_or_else(|| before.to_vec())
}

struct Edge {
    value: f64,
    exclusive: bool,
}

struct Range {
    lo: Edge,
    hi: Edge,
}

impl Range {
    fn filter(&self, field: &str) -> Filter {
        let lower = match (self.lo.value, self.lo.exclusive) {
            (v, _) if v == f64::NEG_INFINITY => Bound::Unbounded,
            (v, _) if v == f64::INFINITY => return nothing(),
            (v, exclusive) => match Number::new(v) {
                Ok(n) if exclusive => Bound::Excluded(n),
                Ok(n) => Bound::Included(n),
                Err(_) => return nothing(),
            },
        };
        let upper = match (self.hi.value, self.hi.exclusive) {
            (v, _) if v == f64::INFINITY => Bound::Unbounded,
            (v, _) if v == f64::NEG_INFINITY => return nothing(),
            (v, exclusive) => match Number::new(v) {
                Ok(n) if exclusive => Bound::Excluded(n),
                Ok(n) => Bound::Included(n),
                Err(_) => return nothing(),
            },
        };
        Filter::range(field, lower, upper)
    }
}

// ------------------------------------------------------------------ FILTER

/// A `filter` of a search (T116): the documents whose numeric `field` is in the
/// range, ANDed with the query.
pub struct NumericFilter {
    /// The name given: an attribute's alias.
    field: String,
    range: Range,
}

impl NumericFilter {
    /// Reads the three arguments of a `filter`: the field and the two bounds.
    pub fn parse(field: &[u8], lo: &[u8], hi: &[u8]) -> Result<NumericFilter, Error> {
        Ok(NumericFilter {
            field: String::from_utf8_lossy(field).into_owned(),
            range: Range {
                lo: filter_bound(lo, true)?,
                hi: filter_bound(hi, false)?,
            },
        })
    }

    /// The indexed numeric attribute named, if any: on any other name Redis finds nothing.
    fn attribute<'a>(&self, def: &'a IndexDef) -> Option<&'a Attribute> {
        attribute(def, &self.field).filter(|a| a.kind == Kind::Numeric)
    }

    /// Redis's error for a range whose minimum is above its maximum on a numeric field,
    /// a `no_index` one included.
    pub fn reversed(&self, def: &IndexDef) -> Option<Error> {
        let (lo, hi) = (self.range.lo.value, self.range.hi.value);
        let numeric = def
            .attributes
            .iter()
            .any(|a| a.alias == self.field && a.kind == Kind::Numeric);
        (numeric && lo > hi).then(|| reversed_range(&self.field, lo, hi))
    }

    /// The filter that finds the documents whose field is in the range.
    pub fn filter(&self, def: &IndexDef) -> Filter {
        match self.attribute(def) {
            Some(a) => self.range.filter(&a.identifier),
            None => nothing(),
        }
    }
}

/// One bound of `filter`, read as Redis 8.2.3 reads it: a leading `(` makes it exclusive, then
/// `-inf` (a minimum only) or `inf`/`+inf` (a maximum only) in any case, else a decimal number
/// after optional leading white space (none at all is 0); `nan` is accepted and matches
/// nothing; an infinite or out-of-range number is `Bad lower range: x` / `Bad upper range: x`.
fn filter_bound(arg: &[u8], lower: bool) -> Result<Edge, Error> {
    let (exclusive, text) = match arg.split_first() {
        Some((b'(', rest)) => (true, rest),
        _ => (false, arg),
    };
    let bad = || {
        let which = if lower { "lower" } else { "upper" };
        syntax_err(format!(
            "Bad {which} range: {}",
            String::from_utf8_lossy(text)
        ))
    };
    let infinite = if lower {
        text.eq_ignore_ascii_case(b"-inf")
            .then_some(f64::NEG_INFINITY)
    } else {
        (text.eq_ignore_ascii_case(b"inf") || text.eq_ignore_ascii_case(b"+inf"))
            .then_some(f64::INFINITY)
    };
    if let Some(value) = infinite {
        return Ok(Edge { value, exclusive });
    }
    let number = text
        .iter()
        .position(|b| !b" \t\n\x0b\x0c\r".contains(b))
        .map_or(&[][..], |at| &text[at..]);
    let unsigned = match number {
        [b'+' | b'-', rest @ ..] => rest,
        other => other,
    };
    let is_nan = unsigned.len() >= 3
        && unsigned[..3].eq_ignore_ascii_case(b"nan")
        && (unsigned.len() == 3
            || (unsigned[3] == b'('
                && unsigned.ends_with(b")")
                && unsigned[4..unsigned.len() - 1]
                    .iter()
                    .all(|b| b.is_ascii_alphanumeric() || *b == b'_')));
    let value = if number.is_empty() {
        0.0
    } else if is_nan {
        f64::NAN
    } else {
        // Rust's grammar is C's decimal one, but for the names of infinity and NaN, handled
        // here, and hexadecimal numbers, which Redis refuses too.
        let value: f64 = std::str::from_utf8(number)
            .ok()
            .filter(|t| {
                t.bytes()
                    .all(|b| b.is_ascii_digit() || b"+-.eE".contains(&b))
            })
            .and_then(|t| t.parse().ok())
            .ok_or_else(bad)?;
        if value.is_infinite() {
            return Err(bad());
        }
        value
    };
    Ok(Edge { value, exclusive })
}

#[cfg(test)]
mod tests {
    use std::ops::Bound;

    use super::*;
    use crate::index::parse_create;
    use crate::query::filter::{Glob, Pattern};

    fn args(line: &str) -> Vec<Vec<u8>> {
        line.split(' ').map(|s| s.as_bytes().to_vec()).collect()
    }

    /// The text a client would read for an error.
    fn text_of(error: &Error) -> String {
        match error {
            Error::Syntax(text) => text.clone(),
            other => format!("ERR {other}"),
        }
    }

    /// An index whose text field is matched by its whole value, as before T161: most tests
    /// here are about the syntax Redis reads and a word Rations refuses there. [`word_def`] has
    /// word fields.
    fn def() -> IndexDef {
        let mut def = word_def();
        def.attributes.iter_mut().for_each(|a| a.words = false);
        def
    }

    fn word_def() -> IndexDef {
        parse_create(&args(
            "FT.CREATE ix ON HASH PREFIX 1 d: SCHEMA cat TAG price NUMERIC SORTABLE rank AS r NUMERIC title TEXT note TAG NOINDEX",
        ))
        .unwrap_or_else(|e| panic!("{e:?}"))
    }

    fn filter(query: &str, dialect: u8) -> Filter {
        parse_query(&def(), query.as_bytes(), dialect).unwrap_or_else(|e| panic!("{query}: {e:?}"))
    }

    fn error(query: &str) -> String {
        match parse_query(&def(), query.as_bytes(), 2) {
            Err(text) => text_of(&text),
            other => panic!("{query}: expected an error, got {other:?}"),
        }
    }

    fn num(text: &str) -> Number {
        Number::parse(text.as_bytes()).unwrap()
    }

    #[test]
    fn quoted_tags_follow_the_spec() {
        let eq = |value: &str| Filter::eq("cat", value);
        // Quoted pieces are literal words; words join with one space (T120).
        for (query, value) in [
            ("@cat:{\"a  b\"}", "a  b"),
            ("@cat:{'a  b'}", "a  b"),
            ("@cat:{\"*a|b}$x\"}", "*a|b}$x"),
            ("@cat:{\"a\\\"b\"}", "a\"b"),
            ("@cat:{\"a\\b\"}", "a\\b"),
            ("@cat:{\"a\\$b\"}", "a$b"),
            ("@cat:{\"a\\_b\"}", "a_b"),
            ("@cat:{\"a\\éb\"}", "a\\éb"),
            ("@cat:{\"a\"b}", "a b"),
            ("@cat:{a\"b\"}", "a b"),
            ("@cat:{\"a\"  'b'}", "a b"),
            ("@cat:{\"a b\"c}", "a b c"),
            ("@cat:{a  b}", "a b"),
            ("@cat:{a,b}", "a b"),
            ("@cat:{.a}", "a"),
            ("@cat:{'a}", "a"),
            ("@cat:{a'}", "a"),
            ("@cat:{'a b}", "a b"),
        ] {
            assert_eq!(filter(query, 2), eq(value), "{query}");
        }
        assert_eq!(
            filter("@cat:{\"a b\"*}", 2),
            Filter::Pattern("cat".into(), Pattern::Prefix(b"a b".to_vec()))
        );
        assert_eq!(
            filter("@cat:{*\"el\"*}", 2),
            Filter::Pattern("cat".into(), Pattern::Contains(b"el".to_vec()))
        );
        assert_eq!(
            filter("@cat:{\"a\" | \"x y\"}", 2),
            Filter::one_of("cat", [b"a".to_vec(), b"x y".to_vec()])
        );
        // A tag that starts or ends with a quoted space matches no trimmed tag.
        assert_eq!(filter("@cat:{\" a\"}", 2), nothing());
        // Redis's syntax errors, naming the last word.
        for (query, text) in [
            ("@cat:{\"a b}", "Syntax error at offset 6 near cat"),
            ("@cat:{\"a b\"", "Syntax error at offset 6 near a b"),
            ("@cat:{\"a b\" |}", "Syntax error at offset 13 near a b"),
            ("@cat:{\"b\"* a}", "Syntax error at offset 11 near a"),
            ("@cat:{ab cd*}", "Syntax error at offset 9 near cd"),
            ("@cat:{*ab cd}", "Syntax error at offset 10 near cd"),
            ("@cat:{* re}", "Syntax error at offset 6 near cat"),
            ("@cat:{re.*}", "Syntax error at offset 9 near re"),
            ("@cat:{\"a\" w'b*'}", "Syntax error at offset 12 near b*"),
            ("@cat:{a)b}", "Syntax error at offset 7 near a"),
            ("@cat:{re", "Syntax error at offset 6 near re"),
        ] {
            assert_eq!(error(query), text, "{query}");
        }
        // DIALECT 1: `'` only ends a word, and quotes are refused as Redis does.
        assert_eq!(filter("@cat:{'x  b'}", 1), eq("x b"));
        for (query, text) in [
            // `a` is a stopword (T127).
            ("@cat:{'a  b'}", "Syntax error at offset 12 near b"),
            ("@cat:{\"a\"}", "Syntax error at offset 6 near cat"),
            ("@cat:{x|*\"a\"}", "Syntax error at offset 8 near x"),
            ("@cat:{re \"\"}", "Syntax error at offset 10 near re"),
            ("@cat:{re \"lo\" |x}", "Syntax error at offset 16 near x"),
            ("@cat:{re lo*}", "Syntax error at offset 12 near lo"),
            ("@cat:{re \"lo\"*}", "Syntax error at offset 13 near lo"),
        ] {
            match parse_query(&def(), query.as_bytes(), 1) {
                Err(e) => assert_eq!(text_of(&e), text, "{query}"),
                other => panic!("{query}: expected an error, got {other:?}"),
            }
        }
    }

    #[test]
    fn filter_bounds_read_as_specified() {
        let edge = |arg: &str, lower: bool| {
            filter_bound(arg.as_bytes(), lower)
                .map(|e| (e.value, e.exclusive))
                .map_err(|e| text_of(&e))
        };
        let bad = |arg: &str, lower: bool| match filter_bound(arg.as_bytes(), lower) {
            Err(text) => text_of(&text),
            other => panic!("{arg}: {:?}", other.map(|e| e.value)),
        };
        assert_eq!(edge("1", true), Ok((1.0, false)));
        assert_eq!(edge("(1.5", true), Ok((1.5, true)));
        assert_eq!(edge("-INF", true), Ok((f64::NEG_INFINITY, false)));
        assert_eq!(edge("(-inf", true), Ok((f64::NEG_INFINITY, true)));
        assert_eq!(edge("inF", false), Ok((f64::INFINITY, false)));
        assert_eq!(edge("(+inf", false), Ok((f64::INFINITY, true)));
        for (arg, value) in [
            ("", 0.0),
            ("  ", 0.0),
            ("(", 0.0),
            (" 1", 1.0),
            ("+2", 2.0),
            (".5", 0.5),
            ("1.", 1.0),
            ("1E0", 1.0),
            ("1e-400", 0.0),
        ] {
            assert_eq!(edge(arg, false).map(|e| e.0), Ok(value), "{arg:?}");
        }
        for arg in ["nan", "-nan", "NaN", "nan(1)", "nan()", "nan(a_1)", "(nan"] {
            assert!(edge(arg, true).is_ok_and(|e| e.0.is_nan()), "{arg}");
        }
        assert_eq!(bad("inf", true), "Bad lower range: inf");
        assert_eq!(bad("(inf", true), "Bad lower range: inf");
        assert_eq!(bad("+inf", true), "Bad lower range: +inf");
        assert_eq!(bad("-inf", false), "Bad upper range: -inf");
        assert_eq!(bad("((1", true), "Bad lower range: (1");
        for arg in [
            "x", "1 ", "0x1", "1_0", "1e400", "-1e400", "infinity", "Infinity", "-", ".", "2e",
            "nanx", "nan(-)", "nan(a b)",
        ] {
            assert_eq!(bad(arg, false), format!("Bad upper range: {arg}"));
        }
    }

    #[test]
    fn every_construct_parses_to_its_filter() {
        assert_eq!(filter("*", 2), Filter::All);
        assert_eq!(filter("@cat:{red}", 2), Filter::eq("cat", "red"));
        assert_eq!(
            filter("@cat:{red | blue\\ sky|a\\-b}", 2),
            Filter::one_of("cat", ["red", "blue sky", "a-b"])
        );
        assert_eq!(
            filter("@title:{big car}", 2),
            Filter::eq("title", "big car")
        );
        assert_eq!(
            filter("@price:[1 (5]", 2),
            Filter::range(
                "price",
                Bound::Included(num("1")),
                Bound::Excluded(num("5"))
            )
        );
        assert_eq!(
            filter("@price:[-inf +inf]", 2),
            Filter::range("price", Bound::Unbounded, Bound::Unbounded)
        );
        assert_eq!(filter("@price:[(-inf 7,]", 2), filter("@price:[-inf 7]", 2));
        // An alias is the name queries use, and it reads the field.
        assert_eq!(
            filter("@r:[2 2]", 2),
            Filter::range("rank", Bound::Included(num("2")), Bound::Included(num("2")))
        );
        assert_eq!(filter("-@cat:{a}", 2), Filter::eq("cat", "a").negated());
        assert_eq!(filter("(@cat:{a})", 2), Filter::eq("cat", "a"));
    }

    #[test]
    fn dialect_one_negation_reaches_over_what_follows_as_specified() {
        let (x, y, z, w) = (
            Filter::eq("cat", "x"),
            Filter::eq("cat", "y"),
            Filter::eq("cat", "z"),
            Filter::eq("cat", "w"),
        );
        let q = |text: &str| filter(text, 1);
        // `-x y` is NOT (x AND y); a term before the `-` stays outside it.
        assert_eq!(
            q("-@cat:{x} @cat:{y}"),
            Filter::and([x.clone(), y.clone()]).negated()
        );
        assert_eq!(
            q("@cat:{z} -@cat:{x} @cat:{y}"),
            Filter::and([z.clone(), Filter::and([x.clone(), y.clone()]).negated()])
        );
        // Parenthesized groups are swallowed too; the reach ends at the next `-`.
        assert_eq!(
            q("-@cat:{x} (@cat:{y} @cat:{z}) -@cat:{w}"),
            Filter::and([
                Filter::and([x.clone(), Filter::and([y.clone(), z.clone()])]).negated(),
                w.clone().negated()
            ])
        );
        // Parentheses end the reach on the left: `(-x) y` is NOT x AND y.
        assert_eq!(
            q("(-@cat:{x}) @cat:{y}"),
            Filter::and([x.clone().negated(), y.clone()])
        );
        assert_eq!(
            q("-@cat:{x} -@cat:{y}"),
            Filter::and([x.clone().negated(), y.clone().negated()])
        );
        // Later dialects read it the usual way.
        assert_eq!(
            filter("-@cat:{x} @cat:{y}", 2),
            Filter::and([x.negated(), y])
        );
    }

    #[test]
    fn dialect_one_negation_before_a_union_or_a_star() {
        let (x, y, z) = (
            Filter::eq("cat", "x"),
            Filter::eq("cat", "y"),
            Filter::eq("cat", "z"),
        );
        // `-x | y` reaches over the whole union (T138): `NOT (x OR y)`, and a `|` binds tighter
        // than a space, so the reach goes on over what follows.
        assert_eq!(
            filter("-@cat:{x} | @cat:{y}", 1),
            Filter::or([x.clone(), y.clone()]).negated()
        );
        assert_eq!(
            filter("-@cat:{x} @cat:{y} | @cat:{z}", 1),
            Filter::and([x.clone(), Filter::or([y.clone(), z.clone()])]).negated()
        );
        assert_eq!(
            filter("-@cat:{x} | @cat:{y} @cat:{z}", 1),
            Filter::and([Filter::or([x.clone(), y.clone()]), z.clone()]).negated()
        );
        // A `-` after the `|` negates its own reach, up to the next `-`.
        assert_eq!(
            filter("-@cat:{x} | -@cat:{y} @cat:{z}", 1),
            Filter::or([x.clone(), Filter::and([y.clone(), z.clone()]).negated()]).negated()
        );
        assert_eq!(
            filter("@cat:{z} -@cat:{x} @cat:{y} -@cat:{z}", 1),
            Filter::and([
                z.clone(),
                Filter::and([x.clone(), y.clone()]).negated(),
                z.clone().negated()
            ])
        );
        // Parentheses end the reach.
        assert_eq!(
            filter("(-@cat:{x}) | @cat:{y}", 1),
            Filter::or([x.negated(), y])
        );
        // `-*` is a syntax error, as in the later dialects.
        assert!(parse_query(&def(), b"-*", 1).is_err());
    }

    #[test]
    fn dialects_bind_the_or_differently() {
        let (a, b, c) = (
            Filter::eq("cat", "a"),
            Filter::eq("cat", "b"),
            Filter::eq("title", "c"),
        );
        // Dialect 1, Redis's default: `x y | z` is `x AND (y OR z)`.
        assert_eq!(
            filter("@cat:{a} @cat:{b} | @title:{c}", 1),
            Filter::and([a.clone(), Filter::or([b.clone(), c.clone()])])
        );
        // Later dialects: `(x y) OR z`.
        for dialect in 2..=4 {
            assert_eq!(
                filter("@cat:{a} @cat:{b} | @title:{c}", dialect),
                Filter::or([Filter::and([a.clone(), b.clone()]), c.clone()])
            );
        }
        assert_eq!(
            filter("@cat:{a} (@cat:{b} | @title:{c})", 1),
            Filter::and([a, Filter::or([b, c])])
        );
    }

    #[test]
    fn a_field_the_index_lacks_or_of_the_other_type_matches_nothing_in_dialect_1() {
        for query in [
            "@zz:{a}",
            "@cat:[1 2]",
            "@price:{a}",
            "@note:{a}",
            "@zz:[1 2]",
        ] {
            assert_eq!(filter(query, 1), nothing(), "{query}");
        }
        // A TAG that is not indexed finds nothing in every dialect, as in Redis.
        assert_eq!(filter("@note:{a}", 2), nothing());
        assert_eq!(filter("", 2), nothing());
        assert_eq!(filter("  ", 1), nothing());
    }

    #[test]
    fn a_term_on_a_field_the_index_lacks_is_no_node_in_dialect_1() {
        let (a, p) = (Filter::eq("cat", "a"), Filter::eq("cat", "b"));
        let q = |text: &str| filter(text, 1);
        // Redis drops it from an AND, whatever its place or its type, and from a union.
        for term in [
            "@zz:{a}",
            "@zz:{a*}",
            "@zz:[1 2]",
            "@zz:[2 1]",
            "@zz:[inf 5]",
        ] {
            assert_eq!(q(&format!("@cat:{{a}} {term}")), a, "{term}");
            assert_eq!(q(&format!("{term} @cat:{{a}}")), a, "{term}");
            assert_eq!(q(&format!("@cat:{{a}} ({term})")), a, "{term}");
            assert_eq!(q(&format!("(@cat:{{a}}) | ({term})")), a, "{term}");
            assert_eq!(q(&format!("({term}) | (@cat:{{a}})")), a, "{term}");
            assert_eq!(q(&format!("@cat:{{a}} -{term}")), a, "{term}");
            // Alone it finds nothing, and so does its negation: there is no node to negate.
            for query in [
                term.to_owned(),
                format!("-{term}"),
                format!("-({term})"),
                format!("-(-{term})"),
                format!("{term} {term}"),
                format!("-{term} -{term}"),
                format!("({term}) | ({term})"),
            ] {
                assert_eq!(q(&query), nothing(), "{query}");
            }
        }
        // A `-` reaches over the AND that follows it, and the missing node drops out of it.
        assert_eq!(q("-@zz:{a} @cat:{a}"), a.clone().negated());
        assert_eq!(q("-@cat:{a} -@zz:{a}"), a.clone().negated());
        assert_eq!(
            q("(@cat:{a}) | (-@zz:{a} @cat:{b})"),
            Filter::or([a.clone(), p.clone().negated()])
        );
        // A field of the other type is a node that finds nothing: its negation finds all.
        assert_eq!(q("-@price:{a}"), nothing().negated());
        assert_eq!(
            q("@cat:{a} -@price:{a}"),
            Filter::and([a, nothing().negated()])
        );
        assert_eq!(q("@cat:{b} @price:{a}"), Filter::and([p, nothing()]));
        // From DIALECT 2 on the field fails before any of this.
        assert!(parse_query(&def(), b"@cat:{a} @zz:{a}", 2).is_err());
    }

    #[test]
    fn a_field_the_index_lacks_or_of_the_other_type_fails_from_dialect_2() {
        // At the term's `@`, in the order Redis checks them (T121): a field the index lacks
        // before the term is read, then the term's syntax, then its field's type, then its
        // parameters and its range.
        for (query, text) in [
            ("@zz:{a}", "Unknown field at offset 0 near zz"),
            ("-@zz:[1 2]", "Unknown field at offset 1 near zz"),
            ("@cat:{a} @zz:{a", "Unknown field at offset 9 near zz"),
            ("@zz:{$missing}", "Unknown field at offset 0 near zz"),
            ("@zz:hello", "Unknown field at offset 0 near zz"),
            ("@cat:{a} @zz:\"\"", "Unknown field at offset 9 near zz"),
            ("@price:{a}", "Expected a tag field at offset 0 near price"),
            (
                "@price:{a} @zz:{a}",
                "Expected a tag field at offset 0 near price",
            ),
            (
                "(@price:{$missing})",
                "Expected a tag field at offset 1 near price",
            ),
            ("@price:{a", "Syntax error at offset 8 near a"),
            (
                "@cat:[1 2]",
                "Expected a numeric field at offset 0 near cat",
            ),
            (
                "@note:[1 2]",
                "Expected a numeric field at offset 0 near note",
            ),
            (
                "@title:[2 1]",
                "Expected a numeric field at offset 0 near title",
            ),
            (
                "@cat:{a} -@cat:[$missing 2]",
                "Expected a numeric field at offset 10 near cat",
            ),
            (
                "@cat:{a} @price:\"\"",
                "Expected a text field at offset 9 near price",
            ),
            ("@zz foo", "Unknown field at offset 0 near zz"),
            ("@cat foo", "Syntax error at offset 5 near foo"),
        ] {
            assert_eq!(error(query), text, "{query}");
        }
    }

    #[test]
    fn parameter_and_value_errors_come_after_the_whole_query() {
        let def = parse_create(&args(
            "FT.CREATE ix ON HASH PREFIX 1 d: SCHEMA cat TAG price NUMERIC title TEXT a-b TAG",
        ))
        .unwrap();
        let params = [
            ("e".to_owned(), Vec::new()),
            ("a".to_owned(), b"a".to_vec()),
        ];
        let error = |query: &str| match parse_query_with(&def, query.as_bytes(), 2, &params, true) {
            Err(text) => text_of(&text),
            other => panic!("{query}: expected an error, got {other:?}"),
        };
        let empty =
            "Use `index_empty` in field creation in order to index and query for empty strings";
        // As in Redis (T121): a syntax error first, then each term's field in query order,
        // then a missing or bad parameter, then an empty value or a reversed range.
        for (query, text) in [
            (
                "@cat:{$missing} @zz:{a}",
                "Unknown field at offset 16 near zz",
            ),
            (
                "@cat:{$e} @price:{a}",
                "Expected a tag field at offset 10 near price",
            ),
            ("@cat:{\"\"} @zz:{a}", "Unknown field at offset 10 near zz"),
            ("@title:\"\" @zz:{a}", "Unknown field at offset 10 near zz"),
            (
                "@price:[$a 2] @zz:{a}",
                "Unknown field at offset 14 near zz",
            ),
            ("@price:[2 1] @zz:{a}", "Unknown field at offset 13 near zz"),
            (
                "@cat:{$missing} @cat:{a",
                "Syntax error at offset 22 near a",
            ),
            ("@cat:{$e} @cat:{$missing}", "No such parameter `missing`"),
            (
                "@price:[2 1] @cat:{$missing}",
                "No such parameter `missing`",
            ),
            ("@price:[$a 2]", "Bad lower range: a"),
            // ... and before what Rations does not support.
            ("@cat:{$missing} foo*", "No such parameter `missing`"),
            ("@cat:{$e} hello", empty),
            ("@cat:{$e} @price:[2 1]", empty),
            (
                "@price:[2 1] @cat:{$e}",
                "Invalid numeric range (min > max): @price:[2.000000 1.000000]",
            ),
        ] {
            assert_eq!(error(query), text, "{query}");
        }
        // A field name reads escapes, as Redis's lexer does.
        assert_eq!(
            format!(
                "{:?}",
                parse_query_with(&def, b"@a\\-b:{x}", 2, &params, true)
            ),
            format!("{:?}", Ok::<_, Error>(Filter::eq("a-b", "x")))
        );
        assert_eq!(error("@a-b:{x}"), "Unknown field at offset 0 near a");
    }

    #[test]
    fn range_bounds_that_cannot_hold_a_number_match_nothing() {
        assert_eq!(filter("@price:[inf inf]", 2), nothing());
        assert_eq!(filter("@price:[-inf -inf]", 2), nothing());
    }

    #[test]
    fn nesting_is_bounded_and_deep_queries_do_not_overflow_the_stack() {
        let nested = |n: usize| format!("{}@cat:{{a}}{}", "(".repeat(n), ")".repeat(n));
        assert!(parse_query(&def(), nested(MAX_DEPTH).as_bytes(), 2).is_ok());
        let too_deep = nested(MAX_DEPTH + 1);
        assert!(error(&too_deep).starts_with("Syntax error at offset "));
        let huge = "(".repeat(2_000_000);
        assert!(error(&huge).starts_with("Syntax error at offset "));
        assert!(parse_query(&def(), huge.as_bytes(), 1).is_err());
    }

    #[test]
    fn escaped_whitespace_at_the_edge_of_a_tag_is_kept() {
        // A TEXT field (and a TAG of an index from before T082) matches the whole value,
        // so escaped edge spaces are part of it.
        assert_eq!(filter("@title:{a\\ }", 2), Filter::eq("title", "a "));
        assert_eq!(filter("@title:{\\ a}", 2), Filter::eq("title", " a"));
        assert_eq!(filter("@title:{ a }", 2), Filter::eq("title", "a"));
        assert_eq!(filter("@title:{ \\  }", 2), Filter::eq("title", " "));
        let mut legacy = def();
        legacy.attributes[0].tokenized = false;
        assert_eq!(
            parse_query(&legacy, b"@cat:{a\\ }", 2).ok(),
            Some(Filter::eq("cat", "a "))
        );
        // A TAG's stored tags are trimmed, so such a tag matches nothing, as in Redis.
        assert_eq!(filter("@cat:{a\\ }", 2), nothing());
        assert_eq!(filter("@cat:{a\\ |b}", 2), Filter::eq("cat", "b"));
        assert_eq!(filter("@cat:{ a }", 2), Filter::eq("cat", "a"));
    }

    #[test]
    fn a_reversed_range_is_spec_error() {
        assert_eq!(
            error("@price:[20 7]"),
            "Invalid numeric range (min > max): @price:[20.000000 7.000000]"
        );
    }

    #[test]
    fn unsupported_syntax_says_so_and_never_matches_differently() {
        for (query, what) in [
            ("hello", "full-text search"),
            ("@title:big", "full-text search"),
            ("\"a b\"", "full-text search"),
            ("hel*", "full-text search"),
            ("*x", "prefix search"),
            ("%fuzzy%", "fuzzy search"),
            ("~maybe", "full-text search"),
            ("$p", "full-text search"),
        ] {
            assert_eq!(
                error(query),
                format!("ERR {what} is not supported by Rations"),
                "{query}"
            );
        }
    }

    /// An index with two word fields (`title`, `body`), a tag and a number.
    fn words_def() -> IndexDef {
        parse_create(&args(
            "FT.CREATE ix ON HASH SCHEMA title TEXT body TEXT cat TAG price NUMERIC old TEXT NOINDEX",
        ))
        .unwrap_or_else(|e| panic!("{e:?}"))
    }

    /// The query as `verbatim` reads it: words as written, not also under their stems.
    fn words_filter(query: &str, dialect: u8) -> Filter {
        parse_query_verbatim(&words_def(), query.as_bytes(), dialect, &[], true, true)
            .unwrap_or_else(|e| panic!("{query}: {e:?}"))
    }

    fn words_error(query: &str, dialect: u8) -> String {
        match parse_query(&words_def(), query.as_bytes(), dialect) {
            Err(text) => text_of(&text),
            other => panic!("{query}: expected an error, got {other:?}"),
        }
    }

    #[test]
    fn suffix_infix_and_fuzzy_terms_read_the_words_of_the_fields_in_scope() {
        let on = |field: &str, pattern: Pattern| Filter::Pattern(field.into(), pattern);
        let either =
            |pattern: Pattern| Filter::or(vec![on("title", pattern.clone()), on("body", pattern)]);
        let fuzzy = |word: &str, edits: u8| Pattern::Fuzzy {
            word: word.as_bytes().to_vec(),
            edits,
        };
        for dialect in [1, 2] {
            assert_eq!(
                words_filter("*ING", dialect),
                either(Pattern::Suffix(b"ing".to_vec()))
            );
            assert_eq!(
                words_filter("*ell*", dialect),
                either(Pattern::Contains(b"ell".to_vec()))
            );
            assert_eq!(
                words_filter("@body:*ing", dialect),
                on("body", Pattern::Suffix(b"ing".to_vec()))
            );
            assert_eq!(
                words_filter("@title|body:(*ell* -(*ing))", dialect),
                Filter::and(vec![
                    either(Pattern::Contains(b"ell".to_vec())),
                    either(Pattern::Suffix(b"ing".to_vec())).negated()
                ])
            );
            // One, two or three edits, in any case.
            assert_eq!(words_filter("%Hello%", dialect), either(fuzzy("hello", 1)));
            assert_eq!(
                words_filter("%%hello%%", dialect),
                either(fuzzy("hello", 2))
            );
            assert_eq!(
                words_filter("@title:%%%hello%%%", dialect),
                on("title", fuzzy("hello", 3))
            );
            // They combine with other terms, and a stem or a prefix is not involved.
            assert_eq!(
                words_filter("%hello% wor*", dialect),
                Filter::and(vec![
                    either(fuzzy("hello", 1)),
                    either(Pattern::Prefix(b"wor".to_vec()))
                ])
            );
        }
    }

    /// `words_filter` with `in_fields`: the words may be found in the fields named only.
    fn in_fields(query: &str, fields: &[&str]) -> Filter {
        let fields: Vec<String> = fields.iter().map(|f| (*f).to_owned()).collect();
        parse_query_in_fields(
            &words_def(),
            query.as_bytes(),
            2,
            &[],
            true,
            true,
            Proximity::default(),
            Some(&fields),
        )
        .unwrap_or_else(|e| panic!("{query}: {e:?}"))
    }

    #[test]
    fn infields_keeps_the_words_to_the_fields_named_and_finds_nothing_elsewhere() {
        let eq = |field: &str, word: &str| Filter::eq(field, word);
        let pattern = |field: &str, pattern: Pattern| Filter::Pattern(field.into(), pattern);
        // Bare words, prefixes, suffixes, fuzzy terms and phrases keep to the fields named.
        assert_eq!(in_fields("hello", &["title"]), eq("title", "hello"));
        assert_eq!(
            in_fields("hel*", &["body"]),
            pattern("body", Pattern::Prefix(b"hel".to_vec()))
        );
        assert_eq!(
            in_fields("*ell", &["body"]),
            pattern("body", Pattern::Suffix(b"ell".to_vec()))
        );
        assert_eq!(
            in_fields("%hello%", &["title"]),
            pattern(
                "title",
                Pattern::Fuzzy {
                    word: b"hello".to_vec(),
                    edits: 1
                }
            )
        );
        assert_eq!(
            in_fields("\"quick brown\"", &["title"]),
            Filter::phrase("title", ["quick", "brown"], Some(0), true)
        );
        // A scope outside the fields named finds nothing, and so does a field list empty of text
        // fields; the other terms are unaffected.
        assert_eq!(in_fields("@body:hello", &["title"]), nothing());
        assert_eq!(in_fields("hello", &[]), nothing());
        assert_eq!(in_fields("@body:hel*", &["title"]), nothing());
        assert_eq!(in_fields("@body:\"a b\"", &["title"]), nothing());
        assert_eq!(
            in_fields("@body:hello | @title:world", &["title"]),
            Filter::or(vec![nothing(), eq("title", "world")])
        );
        assert_eq!(
            in_fields("@cat:{a} hello", &["body"]),
            Filter::and(vec![Filter::eq("cat", "a"), eq("body", "hello")])
        );
        // A stopword is no node either way.
        assert_eq!(in_fields("the hello", &["title"]), eq("title", "hello"));
        // An index with no word field still has none to look in: full-text is not supported.
        let tags = parse_create(&args("FT.CREATE ix ON HASH SCHEMA cat TAG"))
            .unwrap_or_else(|e| panic!("{e:?}"));
        let named = ["cat".to_owned()];
        assert!(matches!(
            parse_query_in_fields(&tags, b"hello", 2, &[], true, true, Proximity::default(), Some(&named)),
            Err(text) if text_of(&text).starts_with("ERR full-text search is not supported")
        ));
    }

    #[test]
    fn words_are_looked_for_in_the_fields_in_scope_in_lower_case() {
        let eq = |field: &str, word: &str| Filter::eq(field, word);
        let prefix =
            |field: &str, word: &str| Filter::Pattern(field.into(), Pattern::Prefix(word.into()));
        let either = |word: &str| Filter::or(vec![eq("title", word), eq("body", word)]);
        for dialect in [1, 2] {
            // Bare: every word field. A field names one, or a list.
            assert_eq!(words_filter("Hello", dialect), either("hello"));
            assert_eq!(words_filter("@title:Hello", dialect), eq("title", "hello"));
            assert_eq!(words_filter("@body:(a b)", dialect), eq("body", "b"));
            assert_eq!(words_filter("@title|body:hello", dialect), either("hello"));
            // Prefixes, with the case folded.
            assert_eq!(words_filter("@body:HEL*", dialect), prefix("body", "hel"));
            assert_eq!(
                words_filter("hel*", dialect),
                Filter::or(vec![prefix("title", "hel"), prefix("body", "hel")])
            );
            // A stopword is no node, bare or in a scope.
            assert_eq!(words_filter("the hello", dialect), either("hello"));
            assert_eq!(
                words_filter("@title:(the hello)", dialect),
                eq("title", "hello")
            );
        }
        assert_eq!(
            words_filter("@title:(a b) c", 2),
            Filter::and(vec![eq("title", "b"), either("c")])
        );
        assert_eq!(
            words_filter("@title:(x | y) -z", 2),
            Filter::and(vec![
                Filter::or(vec![eq("title", "x"), eq("title", "y")]),
                either("z").negated(),
            ])
        );
        // The scope ends with the term: the word after it is in every field again.
        assert_eq!(
            words_filter("@title:x y", 2),
            Filter::and(vec![eq("title", "x"), either("y")])
        );
        // A nested field narrows the scope, and the outer one comes back.
        assert_eq!(
            words_filter("@title:(x @body:y z)", 2),
            Filter::and(vec![eq("title", "x"), eq("body", "y"), eq("title", "z")])
        );
        // Escaped bytes are part of the word.
        assert_eq!(words_filter("@title:a\\-b", 2), eq("title", "a-b"));
    }

    #[test]
    fn what_words_do_not_cover_is_refused_by_name() {
        for (query, what) in [
            // Later phases: fuzzy, suffix and infix, parameters.
            ("\"\"", "an empty phrase"),
            ("@title:\"  \"", "an empty phrase"),
            ("%%%%fuzzy%%%%", "fuzzy search"),
            ("%fuzzy%%", "fuzzy search"),
            ("%%fuzzy%", "fuzzy search"),
            ("%fuzzy", "fuzzy search"),
            ("%the%", "fuzzy search of a stopword"),
            ("*a*b", "prefix search"),
            ("*in-g", "prefix search"),
            ("*i", "a suffix or infix of fewer than two characters"),
            (
                "@title:*i*",
                "a suffix or infix of fewer than two characters",
            ),
            (
                "~@cat:{a}",
                "`~` before a part without a word (a tag, a range or a negation)",
            ),
            ("~hel*lo", "full-text search"),
            ("$p", "full-text search"),
            ("hel*lo", "full-text search"),
            ("hel**", "full-text search"),
            ("a-b", "full-text search"),
            // A prefix needs two characters, as Redis's MINPREFIX.
            ("h*", "a prefix of fewer than two characters"),
            // A field that holds no words: a tag, a number, one not indexed.
            ("@cat:word", "full-text search"),
            ("@price:word", "full-text search"),
            ("@old:word", "full-text search"),
        ] {
            assert_eq!(
                words_error(query, 2),
                format!("ERR {what} is not supported by Rations"),
                "{query}"
            );
        }
        // An index without a word field refuses a word, as before.
        assert_eq!(
            error("hello"),
            "ERR full-text search is not supported by Rations"
        );
        assert_eq!(
            error("@title:big"),
            "ERR full-text search is not supported by Rations"
        );
        // A list that names a field that holds no words is Redis's error to give.
        assert!(words_error("@title|cat:hello", 2).contains("is not supported"));
    }

    #[test]
    fn tag_patterns_follow_the_spec() {
        let p = |field: &str, pattern: Pattern| Filter::Pattern(field.into(), pattern);
        let glob = |text: &str| {
            Pattern::Wildcard(
                text.bytes()
                    .map(|b| match b {
                        b'*' => Glob::Any,
                        b'?' => Glob::One,
                        b => Glob::Byte(b),
                    })
                    .collect(),
            )
        };
        assert_eq!(
            filter("@cat:{re*}", 1),
            p("cat", Pattern::Prefix(b"re".to_vec()))
        );
        assert_eq!(
            filter("@cat:{ *ed }", 2),
            p("cat", Pattern::Suffix(b"ed".to_vec()))
        );
        assert_eq!(
            filter("@cat:{*dd*}", 2),
            p("cat", Pattern::Contains(b"dd".to_vec()))
        );
        assert_eq!(
            filter("@cat:{a\\**}", 2),
            p("cat", Pattern::Prefix(b"a*".to_vec()))
        );
        assert_eq!(filter("@cat:{a\\*b}", 2), Filter::eq("cat", "a*b"));
        assert_eq!(filter("@cat:{w'r?d'}", 2), p("cat", glob("r?d")));
        assert_eq!(
            // Redis reads a `\?` in a wildcard as the wildcard (T141).
            filter("@cat:{ w'x\\?y' }", 2),
            p(
                "cat",
                Pattern::Wildcard(vec![Glob::Byte(b'x'), Glob::One, Glob::Byte(b'y')])
            )
        );
        assert_eq!(
            filter("@cat:{red|ros*|w'*ish'}", 2),
            Filter::or([
                p("cat", Pattern::Prefix(b"ros".to_vec())),
                p("cat", glob("*ish")),
                Filter::eq("cat", "red"),
            ])
        );
        // Fewer than two bytes around a star: nothing (a wildcard has no minimum).
        for short in [
            "@cat:{r*}",
            "@cat:{*d}",
            "@cat:{*e*}",
            "@cat:{w'r}",
            "@cat:{r*|*d}",
        ] {
            assert_eq!(filter(short, 2), nothing(), "{short}");
        }
        assert_eq!(filter("@cat:{w'r'}", 2), p("cat", glob("r")));
        // Redis's syntax errors, at Redis's offsets.
        for (query, offset) in [
            ("@cat:{*}", 6),
            ("@cat:{**re}", 6),
            ("@cat:{* re}", 6),
            ("@cat:{re *}", 9),
            ("@cat:{r*e}", 8),
            ("@cat:{re*d*}", 9),
            ("@cat:{*re*d}", 10),
            ("@cat:{*re**}", 10),
            ("@cat:{w'r*'x}", 11),
        ] {
            assert!(
                error(query).starts_with(&format!("Syntax error at offset {offset} ")),
                "{query}: {}",
                error(query)
            );
        }
        // `w'…'` is a wildcard from dialect 2 on; in dialect 1 its quotes and `?` separate
        // words, as in Redis.
        assert_eq!(filter("@cat:{w'r?d'}", 1), Filter::eq("cat", "w r d"));
        // A pattern on another type: nothing in dialect 1, Redis's error from dialect 2.
        assert_eq!(filter("@title:{re*}", 1), nothing());
        assert_eq!(
            error("@title:{re*}"),
            "Expected a tag field at offset 0 near title"
        );
        assert_eq!(
            error("@price:{1*}"),
            "Expected a tag field at offset 0 near price"
        );
    }

    #[test]
    fn parameters_follow_the_spec() {
        let params: Vec<(String, Vec<u8>)> = [
            ("c", "red"),
            ("d", "blue"),
            ("odd", "x|y*"),
            ("pad", " red "),
            ("re", "re"),
            ("lo", " 2"),
            ("hi", "+inf"),
            ("bad", "abc"),
            ("empty", ""),
        ]
        .into_iter()
        .map(|(n, v)| (n.to_owned(), v.as_bytes().to_vec()))
        .collect();
        let q = |text: &str| parse_query_with(&def(), text.as_bytes(), 2, &params, true);
        let p = |field: &str, pattern: Pattern| Filter::Pattern(field.into(), pattern);
        assert_eq!(q("@cat:{$c}").ok(), Some(Filter::eq("cat", "red")));
        assert_eq!(
            q("@cat:{ $c | $d }").ok(),
            Some(Filter::one_of("cat", ["red", "blue"]))
        );
        // A value is literal: `|` and `*` in it are not query syntax.
        assert_eq!(q("@cat:{$odd}").ok(), Some(Filter::eq("cat", "x|y*")));
        // Nor are its spaces trimmed (a tag never has them, so it matches nothing).
        assert_eq!(q("@cat:{$pad}").ok(), Some(nothing()));
        assert_eq!(
            q("@cat:{$re*}").ok(),
            Some(p("cat", Pattern::Prefix(b"re".to_vec())))
        );
        assert_eq!(
            q("@cat:{*$re}").ok(),
            Some(p("cat", Pattern::Suffix(b"re".to_vec())))
        );
        assert_eq!(
            q("@cat:{$c*}").ok(),
            Some(p("cat", Pattern::Prefix(b"red".to_vec())))
        );
        assert_eq!(
            q("@cat:{w'$c'}").ok(),
            Some(p(
                "cat",
                Pattern::Wildcard(b"red".iter().map(|&b| Glob::Byte(b)).collect())
            ))
        );
        // Two parameters in a row are two words of one tag, as in Redis.
        assert_eq!(q("@cat:{$re$c}").ok(), Some(Filter::eq("cat", "re red")));
        assert!(q("@price:[$lo $hi]").is_ok());
        assert!(q("@price:[($lo 5]").is_ok());
        let error = |text: &str| match q(text) {
            Err(e) => text_of(&e),
            other => panic!("{text}: {other:?}"),
        };
        assert_eq!(error("@cat:{$missing}"), "No such parameter `missing`");
        assert_eq!(error("@cat:{$C}"), "No such parameter `C`");
        assert_eq!(
            error("@cat:{$empty}"),
            "Use `index_empty` in field creation in order to index and query for empty strings"
        );
        assert_eq!(error("@price:[$bad 5]"), "Bad lower range: abc");
        assert_eq!(error("@price:[1 $bad]"), "Bad upper range: abc");
        assert!(error("@cat:{$}").starts_with("Syntax error at offset 7 "));
        // Parameters need dialect 2 or later.
        // Without the INDEXEMPTY error (FT.SEARCH with SORTBY, FT.AGGREGATE) it finds nothing.
        assert_eq!(
            parse_query_with(&def(), b"@cat:{$empty}", 2, &params, false).ok(),
            Some(nothing())
        );
        let d1 = parse_query_with(&def(), b"@cat:{$c}", 1, &params, true);
        assert!(matches!(d1, Err(e) if text_of(&e).starts_with("Syntax error at offset 6 ")));
    }

    #[test]
    fn malformed_queries_are_syntax_errors() {
        for query in [
            "(@cat:{a}",
            "@cat:{a})",
            "()",
            "@cat:{}",
            "@cat:{a||b}",
            "@cat:{a",
            "@cat:{a-b}",
            "@price:[1 2 3]",
            "@price:[a b]",
            "@price:[1 2",
            "@ price:[1 2]",
            "@price",
            "@cat:",
            "@cat:{a} |",
            "| @cat:{a}",
            "-*",
            "-",
            "@cat:{a\\",
        ] {
            assert!(
                error(query).starts_with("Syntax error at offset "),
                "{query}: {}",
                error(query)
            );
        }
    }

    #[test]
    fn unclosed_and_extra_braces_read_as_specified() {
        let d1 = |query: &str| filter(query, 1);
        let fails = |query: &str, dialect: u8| match parse_query(&def(), query.as_bytes(), dialect)
        {
            Err(text) => text_of(&text),
            other => panic!("{query}: {other:?}"),
        };
        // DIALECT 1: the end of the query, or another term, ends an open tag.
        assert_eq!(d1("@cat:{red"), Filter::eq("cat", "red"));
        assert_eq!(d1("@cat:{hel lo"), Filter::eq("cat", "hel lo"));
        assert_eq!(d1("@cat:{red|blue"), Filter::one_of("cat", ["red", "blue"]));
        assert_eq!(d1("@cat:{red\\"), Filter::eq("cat", "red"));
        assert_eq!(d1("@cat:{red @price:[1 3]"), d1("@cat:{red} @price:[1 3]"));
        // More `}` after a tag, and a `|` with a word after them, add to its terms.
        assert_eq!(d1("@cat:{red}} }"), Filter::eq("cat", "red"));
        assert_eq!(
            d1("@cat:{red} | blue}} | green"),
            Filter::one_of("cat", ["red", "blue", "green"])
        );
        // A `|` before another field stays the union Rations accepts.
        assert_eq!(
            d1("@cat:{red} | @cat:{blue}"),
            Filter::or(vec![Filter::eq("cat", "red"), Filter::eq("cat", "blue")])
        );
        // A term that is no tag ends the tag in Redis, which reads it as full text.
        assert_eq!(
            fails("@cat:{green|ab cd*", 1),
            "ERR full-text search is not supported by Rations"
        );
        assert_eq!(fails("@cat:{red|", 1), "Syntax error at offset 9 near red");
        // From DIALECT 2 on, an open tag fails at its last token, and a stray `}` names the
        // last word before it.
        assert_eq!(
            fails("@cat:{hel\\ lo", 2),
            "Syntax error at offset 6 near hel\\ lo"
        );
        assert_eq!(
            fails("@cat:{red @price:[1 3]", 2),
            "Syntax error at offset 10 near price"
        );
        assert_eq!(
            fails("@cat:{red}}", 2),
            "Syntax error at offset 10 near red"
        );
        assert_eq!(
            fails("@cat:{\"a b\"}}", 2),
            "Syntax error at offset 12 near a b"
        );
        assert_eq!(
            fails("@price:[1 5]}", 2),
            "Syntax error at offset 12 near 5"
        );
        assert_eq!(fails("}", 2), "Syntax error at offset 0 near ");
        // A term that ends a DIALECT 1 tag leaves its closing brace a stray one.
        assert_eq!(
            fails("@cat:{foo-bar}", 1),
            "Syntax error at offset 13 near bar"
        );
        // Escapes stay as written in the word an error names.
        assert_eq!(
            fails("@cat:{a\\\\}}", 2),
            "Syntax error at offset 10 near a\\\\"
        );
        assert_eq!(
            fails("@cat:{\"a\\\"b\"}}", 2),
            "Syntax error at offset 13 near a\\\"b"
        );
        assert_eq!(
            fails("@cat:{red|@my\\-f:{b}", 1),
            "Syntax error at offset 10 near my\\-f"
        );
    }

    #[test]
    fn stopwords_in_a_tag_read_as_specified_dialect_1() {
        let fails = |query: &str| match parse_query(&def(), query.as_bytes(), 1) {
            Err(text) => text_of(&text),
            other => panic!("{query}: {other:?}"),
        };
        // A stopword after the first two words of a term is dropped, in any case.
        assert_eq!(filter("@cat:{b c a}", 1), Filter::eq("cat", "b c"));
        assert_eq!(filter("@cat:{b c THE a d}", 1), Filter::eq("cat", "b c d"));
        assert_eq!(
            filter("@cat:{x|b c a", 1),
            Filter::one_of("cat", ["x", "b c"])
        );
        // A stopword first or second ends the tag after the first word: its closing brace is
        // then a stray one, and the rest of the query is full text.
        assert_eq!(fails("@cat:{a b}"), "Syntax error at offset 9 near b");
        assert_eq!(fails("@cat:{x a | y}"), "Syntax error at offset 13 near y");
        assert_eq!(fails("@cat:{x,a}"), "Syntax error at offset 9 near a");
        assert_eq!(
            fails("@cat:{b a c"),
            "ERR full-text search is not supported by Rations"
        );
        // Before that, Redis fails at a lone `*` up to the next brace, naming the word before.
        assert_eq!(fails("@cat:{a b|*}"), "Syntax error at offset 10 near b");
        assert_eq!(
            fails("@cat:{x a \"*\"}"),
            "Syntax error at offset 11 near a"
        );
        // ... or at `""` and at `$name`; an escaped brace is no brace.
        assert_eq!(fails("@cat:{x a \"\"}"), "Syntax error at offset 11 near a");
        assert_eq!(fails("@cat:{x a $b}"), "Syntax error at offset 10 near b");
        assert_eq!(
            fails("@cat:{a b\\{}"),
            "Syntax error at offset 11 near b\\{"
        );
        assert_eq!(
            fails("@cat:{a b\\}"),
            "ERR full-text search is not supported by Rations"
        );
        // A stopword alone, an escaped space and DIALECT 2 keep the words.
        assert_eq!(
            filter("@cat:{a|the}", 1),
            Filter::one_of("cat", ["a", "the"])
        );
        assert_eq!(filter("@cat:{x\\ a}", 1), Filter::eq("cat", "x a"));
        assert_eq!(filter("@cat:{a.b}", 2), Filter::eq("cat", "a b"));
        assert!(parse_query(&def(), b"@price:[1.5 2.5]", 2).is_ok());
    }

    #[test]
    fn bare_stopwords_are_dropped_as_specified() {
        let fails = |query: &str, dialect: u8| match parse_query(&def(), query.as_bytes(), dialect)
        {
            Err(text) => text_of(&text),
            other => panic!("{query}: {other:?}"),
        };
        for dialect in 1..=4 {
            // A stopword is no node: an AND or a union drops it, in any case.
            for query in [
                "@cat:{x} a",
                "a @cat:{x}",
                "@cat:{x} The IS",
                "(a) @cat:{x} (the)",
            ] {
                assert_eq!(filter(query, dialect), Filter::eq("cat", "x"), "{query}");
            }
            assert_eq!(filter("@cat:{x} a | the", dialect), Filter::eq("cat", "x"));
            // A query of stopwords alone finds nothing, as its negation does.
            for query in ["a", "a the", "(a | the)", "-a", "-(a the)"] {
                assert_eq!(
                    parse_query(&def(), query.as_bytes(), dialect).ok(),
                    Some(nothing()),
                    "{query}"
                );
            }
            // A word that is more than a stopword is full-text search.
            for query in [
                "@cat:{x} a*",
                "@cat:{x} a b",
                "@cat:{x} an\\d",
                "@cat:{x} ~a",
            ] {
                assert!(fails(query, dialect).contains("not supported"), "{query}");
            }
        }
        // A stopword that ends a tag in DIALECT 1 leaves the tag before it (T127).
        assert_eq!(filter("@cat:{x a", 1), Filter::eq("cat", "x"));
        assert_eq!(filter("@cat:{x a", 1), filter("@cat:{x}", 1));
        assert_eq!(filter("-@cat:{x a", 1), Filter::eq("cat", "x").negated());
        assert_eq!(fails("@cat:{x a", 2), "Syntax error at offset 8 near a");
    }

    #[test]
    fn punctuation_between_terms_is_skipped_as_specified() {
        let fails = |query: &str, dialect: u8| match parse_query(&def(), query.as_bytes(), dialect)
        {
            Err(text) => text_of(&text),
            other => panic!("{query}: {other:?}"),
        };
        let one = filter("@cat:{x}", 2);
        for query in [
            "@cat:{x} .",
            ". @cat:{x}",
            "@cat:{x},",
            "@cat:{x} a.",
            "@cat:{x} ! # $ & + / < ? ^",
            "@cat:{x} _",
            "@cat:{x} '",
            "@cat:{x} 'a",
            "@cat:{x} \\",
            "(@cat:{x} .)",
        ] {
            for dialect in [1, 2, 3] {
                assert_eq!(filter(query, dialect), one, "{query}");
            }
        }
        // A lone `_` is skipped, a word with one is not; `;` is a syntax error.
        assert!(parse_query(&def(), b"@cat:{x} a_", 2).is_err());
        assert_eq!(fails("@cat:{x} ;", 2), "Syntax error at offset 9 near x");
        assert_eq!(fails("; @cat:{x}", 1), "Syntax error at offset 0 near ");
        // A tag keeps splitting words at it, and a range keeps its decimal point.
        assert_eq!(filter("@cat:{a.b}", 2), Filter::eq("cat", "a b"));
        assert!(parse_query(&def(), b"@price:[1.5 2.5]", 2).is_ok());
    }

    #[test]
    fn a_lone_minus_in_a_range_negates_the_next_number_as_specified() {
        let fails = |query: &str, dialect: u8| match parse_query(&def(), query.as_bytes(), dialect)
        {
            Err(text) => text_of(&text),
            other => panic!("{query}: {other:?}"),
        };
        // `- 1` is `-1`, and two signs cancel.
        assert_eq!(filter("@price:[- 1 2]", 1), filter("@price:[-1 2]", 1));
        assert_eq!(filter("@price:[- - 1 2]", 1), filter("@price:[1 2]", 1));
        assert_eq!(filter("@price:[1 - - 2]", 2), filter("@price:[1 2]", 2));
        assert_eq!(filter("@price:[- (1 2]", 1), filter("@price:[(-1 2]", 1));
        assert_eq!(filter("@price:[- - 1]", 2), filter("@price:[1 1]", 2));
        // A `-` before anything else fails at the token after it.
        assert_eq!(fails("@price:[-b]", 2), "Syntax error at offset 9 near b");
        assert_eq!(fails("@price:[1 -]", 1), "Syntax error at offset 11 near 1");
        assert_eq!(
            fails("@price:[1 2 -", 1),
            "Syntax error at offset 12 near 2"
        );
        assert_eq!(fails("@price:[-", 2), "Syntax error at offset 8 near price");
        assert_eq!(
            fails("@price:[- (1 2]", 2),
            "Syntax error at offset 10 near price"
        );
    }

    #[test]
    fn control_bytes_separate_and_wildcards_read_escaped_stars_as_specified() {
        // A control byte, alone or after a `\`, splits words as a space does.
        assert_eq!(filter("@cat:{x\u{1}b}", 2), Filter::eq("cat", "x b"));
        assert_eq!(filter("@cat:{x\\\u{1}b}", 2), Filter::eq("cat", "x b"));
        assert_eq!(filter("@cat:{x\u{7f}b}", 3), Filter::eq("cat", "x b"));
        assert_eq!(filter("@cat:{x} \u{1f}", 1), filter("@cat:{x}", 1));
        assert_eq!(filter("@price:[1\u{2}2]", 2), filter("@price:[1 2]", 2));
        // In a wildcard `\*` and `\?` are the wildcards and `\\` is dropped.
        assert_eq!(filter("@cat:{w'a\\*b'}", 2), filter("@cat:{w'a*b'}", 2));
        assert_eq!(filter("@cat:{w'a\\?b'}", 2), filter("@cat:{w'a?b'}", 2));
        assert_eq!(filter("@cat:{w'a\\\\b'}", 2), filter("@cat:{w'ab'}", 2));
        assert_eq!(filter("@cat:{w'a\\-b'}", 2), filter("@cat:{w'a-b'}", 2));
    }

    #[test]
    fn lexer_corners_fail_as_specified() {
        let fails = |query: &str, dialect: u8| match parse_query(&def(), query.as_bytes(), dialect)
        {
            Err(text) => text_of(&text),
            other => panic!("{query}: {other:?}"),
        };
        // A lone `@` is a space.
        assert_eq!(
            fails("@ price:[1 2]", 1),
            "Syntax error at offset 7 near price"
        );
        assert_eq!(
            fails("@ price:[1 2]", 2),
            "Syntax error at offset 7 near price"
        );
        // `%` after a tag word, in DIALECT 1.
        assert_eq!(fails("@cat:{a%}", 1), "Syntax error at offset 8 near a");
        // A `|` after a field name starts a list of text fields.
        assert_eq!(fails("@price|1", 1), "Syntax error at offset 7 near 1");
        assert_eq!(
            fails("@price|1", 2),
            "Expected a text field at offset 0 near price"
        );
        assert_eq!(
            fails("@cat:{a} @price|1", 3),
            "Expected a text field at offset 9 near price"
        );
        assert_eq!(fails("@price|]", 1), "Syntax error at offset 7 near price");
        assert_eq!(fails("@price|x:{a}", 1), "Syntax error at offset 9 near x");
    }

    #[test]
    fn a_backslash_before_a_letter_is_a_separator_as_specified() {
        let fails = |query: &str, dialect: u8| match parse_query(&def(), query.as_bytes(), dialect)
        {
            Err(text) => text_of(&text),
            other => panic!("{query}: {other:?}"),
        };
        // Before a letter, a digit or a non-ASCII byte `\` splits words, as a space does.
        assert_eq!(filter("@cat:{x\\b}", 2), Filter::eq("cat", "x b"));
        assert_eq!(
            filter("@cat:{x\\1|y\\é}", 2),
            Filter::one_of("cat", ["x 1", "y é"])
        );
        assert_eq!(filter("@cat:{x\\b}", 1), filter("@cat:{x b}", 1));
        // Before punctuation or a space it escapes, and `\\` is a backslash.
        assert_eq!(filter("@cat:{x\\-b}", 2), Filter::eq("cat", "x-b"));
        assert_eq!(filter("@cat:{x\\ b}", 2), Filter::eq("cat", "x b"));
        assert_eq!(filter("@cat:{x\\\\b}", 2), Filter::eq("cat", "x\\b"));
        // Quoted words and wildcards keep the backslash as an escape.
        assert_eq!(filter("@cat:{\"x\\b\"}", 2), Filter::eq("cat", "x\\b"));
        // The words errors name leave the backslash out, at the same offsets.
        assert_eq!(fails("@cat:{a\\b}", 1), "Syntax error at offset 9 near b");
        assert_eq!(fails("@cat:{x-\\a}", 1), "Syntax error at offset 10 near a");
        assert_eq!(fails("@cat:{x a\\b", 2), "Syntax error at offset 10 near b");
    }

    #[test]
    fn a_star_is_the_whole_query_or_a_syntax_error_as_specified() {
        let fails = |query: &str, dialect: u8| match parse_query(&def(), query.as_bytes(), dialect)
        {
            Err(text) => text_of(&text),
            other => panic!("{query}: {other:?}"),
        };
        for dialect in 1..=4 {
            assert_eq!(filter(" * ", dialect), Filter::All);
            // After another term: at the `*`, naming the last word before it.
            for (query, error) in [
                ("@cat:{x} *", "Syntax error at offset 9 near x"),
                ("@cat:{x}  *", "Syntax error at offset 10 near x"),
                ("@cat:{x} -*", "Syntax error at offset 10 near x"),
                ("@price:[1 5] *", "Syntax error at offset 13 near 5"),
                ("@cat:{x} ~*", "Syntax error at offset 10 near x"),
                ("-*", "Syntax error at offset 1 near "),
            ] {
                assert_eq!(fails(query, dialect), error, "{query}");
            }
            // Before another token: at that token.
            for (query, error) in [
                ("* *", "Syntax error at offset 2 near "),
                ("* @cat:{x}", "Syntax error at offset 2 near cat"),
                ("* | @cat:{x}", "Syntax error at offset 2 near "),
                ("* a", "Syntax error at offset 2 near a"),
                ("** @cat:{x}", "Syntax error at offset 1 near "),
            ] {
                assert_eq!(fails(query, dialect), error, "{query}");
            }
        }
        // From DIALECT 2 on a `*` is the whole query inside the parentheses that start it.
        assert_eq!(filter("((*))", 2), Filter::All);
        assert_eq!(fails("(*)", 1), "Syntax error at offset 1 near ");
        assert_eq!(
            fails("(*) @cat:{x}", 2),
            "Syntax error at offset 4 near cat"
        );
        assert_eq!(fails("(@cat:{x} *)", 2), "Syntax error at offset 10 near x");
        assert_eq!(fails("-(*)", 2), "Syntax error at offset 2 near ");
        // A word that Rations does not support does not hide a syntax error after it.
        assert_eq!(fails("@cat:{x} b *", 1), "Syntax error at offset 11 near b");
        assert_eq!(
            fails("@cat:{x} b", 1),
            "ERR full-text search is not supported by Rations"
        );
    }

    #[test]
    fn remaining_tag_syntax_errors_follow_the_spec() {
        let run = |query: &str, dialect: u8| parse_query(&def(), query.as_bytes(), dialect);
        let fails = |query: &str, dialect: u8| match run(query, dialect) {
            Err(text) => text_of(&text),
            other => panic!("{query}: {other:?}"),
        };
        // `%` in a tag is a syntax error, at another token in DIALECT 1 (T139).
        assert_eq!(fails("@cat:{a%b}", 2), "Syntax error at offset 7 near a");
        assert_eq!(fails("@cat:{a%b}", 4), "Syntax error at offset 7 near a");
        assert_eq!(fails("@cat:{a%b}", 1), "Syntax error at offset 9 near b");
        // `@` inside a tag names the word after it.
        assert_eq!(fails("@cat:{a@b}", 2), "Syntax error at offset 7 near b");
        // An unclosed quoted word with an escaped quote finds nothing.
        assert_eq!(run("@cat:{\"a\\\"}", 2).ok(), Some(nothing()));
        // DIALECT 1 has no parameters: the error names the word after the `$`.
        assert_eq!(fails("@cat:{$v}", 1), "Syntax error at offset 6 near v");
    }

    /// The dots of a long list of names are found without a scan of all of them, and its fields
    /// are kept once.
    #[test]
    fn a_long_list_of_versions_reads_as_the_names_it_repeats() {
        let def = parse_create(&args(
            "FT.CREATE ix ON HASH PREFIX 1 d: SCHEMA title TEXT d TEXT LANGUAGEVERSIONS 2 en english es standard",
        ))
        .unwrap();
        let long = |name: &str| format!("@{}{name}:shoes", format!("{name}|").repeat(160_000));
        let parsed = |query: &str| parse_query(&def, query.as_bytes(), 2).unwrap();
        for (name, once) in [("d.en", "@d.en:shoes"), ("d", "@d:shoes")] {
            let query = long(name);
            assert!(lexer_text(&def, query.as_bytes()) == query.as_bytes());
            assert_eq!(parsed(&query), parsed(once), "{name}");
        }
        let mut ids = vec!["a".to_owned()];
        add_new(&mut ids, ["b", "a", "c", "b"].map(str::to_owned));
        assert_eq!(ids, ["a", "b", "c"]);
        // In the order of the first time each is named.
        assert_eq!(
            parsed("@d.es|title|d|d.es|title:shoes"),
            parsed("@d.es|title|d.en:shoes")
        );
        // A malformed name is refused, also when the list has it already.
        for query in ["@title|d|@d:(x)", "@title|d|$d:(x)", "@title|@d:(x)"] {
            assert!(parse_query(&def, query.as_bytes(), 2).is_err(), "{query}");
        }
    }
}

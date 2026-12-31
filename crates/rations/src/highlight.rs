//! `summarize` and `highlight` of a search (T168): the fields of a result cut into the
//! fragments that hold the query's words, and the words wrapped in tags.
//!
//! The algorithm is RediSearch's (the owner allowed reading its public source for how it cuts
//! fragments and picks words; `docs/DECISIONS.md`): nothing is copied from it.
//! A word of the query is found at a position of the field; words of a fragment are at most
//! `MAX_DISTANCE` positions apart; a fragment scores the idf of each distinct term it holds;
//! the best `Summary::frags` fragments are kept in the order they stand, each with context
//! words either side, and joined by the separator.

use std::collections::{HashMap, HashSet};
use std::str::FromStr;

use crate::analyzer::CompiledAnalyzer;
use crate::query::filter::{Filter, Pattern};
use crate::schema::{english_word_spans, separates_words, stem_token};
use crate::score::ScoreStats;

use crate::{Error, Result};

fn syntax(message: impl Into<String>) -> Error {
    Error::Syntax(message.into())
}

/// The mode bit of a field that is highlighted.
const HIGHLIGHT: u8 = 1;
/// The mode bit of a field that is summarized.
const SYNOPSIS: u8 = 2;

/// Words of one fragment stand at most this many positions apart (Redis's `maxDistance`).
const MAX_DISTANCE: u32 = 8;
/// The bytes Redis takes a word to be long when it cuts context (`estAvgWordSize`).
const WORD_SIZE: usize = 6;

/// What `summarize` asks of a field.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Summary {
    /// `frags`: how many fragments.
    frags: usize,
    /// `len`: how many words a fragment holds, its context included.
    len: usize,
    /// `separator`: what follows each fragment.
    separator: Vec<u8>,
}

impl Default for Summary {
    fn default() -> Self {
        Summary {
            frags: 3,
            len: 20,
            separator: b"... ".to_vec(),
        }
    }
}

/// What `highlight` asks of a field: the tags around a word.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Tags {
    open: Vec<u8>,
    close: Vec<u8>,
}

impl Default for Tags {
    fn default() -> Self {
        Tags {
            open: b"<b>".to_vec(),
            close: b"</b>".to_vec(),
        }
    }
}

/// How a field is treated: the modes asked of it and the settings of each.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Settings {
    mode: u8,
    summary: Summary,
    tags: Tags,
}

/// One `summarize` or `highlight` clause, as read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Clause {
    highlight: bool,
    /// The `fields` it names; none: it sets the default for every field.
    fields: Vec<String>,
    summary: Summary,
    tags: Tags,
}

/// A word the query looks for in a text field.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Term {
    /// A token: a word, or a `+stem`.
    Token(Vec<u8>),
    /// The words that match a pattern: a prefix, a suffix, a fuzzy term.
    Pattern(Pattern),
}

/// What the query looks for in a field with a custom analyzer (or `keyword`), as it was read: a filter does not say which terms came from one word.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Mark {
    /// The field the word is looked for in.
    pub(crate) field: String,
    /// What marks a word of such a field.
    pub(crate) wanted: Wanted,
}

/// What a word must have to be marked.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Wanted {
    /// All of these terms at its position, each as any of its forms (the term or its stem).
    All(Vec<Vec<Vec<u8>>>),
    /// A term that matches the pattern.
    Pattern(Pattern),
}

/// How the text of a field is cut into words to be marked.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Cut<'a> {
    /// It is not: the field is no text field matched by words.
    No,
    /// As the analyzers `english` and `standard` cut it. The name is the one that the query knows
    /// the field by (a result may show it under another one): only its own words are marked.
    Words(&'a str),
    /// As this analyzer cuts it, with the name of the field.
    Analyzer(&'a str, &'a CompiledAnalyzer),
}

/// The `summarize` and `highlight` clauses of a search, and the words they look for.
#[derive(Clone, Debug, Default)]
pub struct Highlight {
    /// A clause was given.
    asked: bool,
    /// What every field gets, from the clauses without `fields`.
    default: Settings,
    /// What the fields named by `fields` get, in the order they were first named.
    named: Vec<(String, Settings)>,
    /// What is looked for in each field that is cut into words the built-in way.
    terms: HashMap<String, Vec<Term>>,
    /// What is looked for in the fields with a custom analyzer.
    marks: Vec<Mark>,
    /// The index keeps no byte offsets (`NoOffsets`, `NoHl`): nothing can be cut or marked.
    no_offsets: bool,
}

fn bad(option: &str) -> Error {
    syntax(format!("Bad arguments for {option}"))
}

/// The unsigned number at `args[i]`, which Redis's argument reader takes.
fn unsigned(args: &[Vec<u8>], i: usize) -> Option<usize> {
    let text = std::str::from_utf8(args.get(i)?).ok()?;
    u32::from_str(text).ok().map(|n| n as usize)
}

/// Reads the clause whose keyword is at `args[i]` (`summarize` or, with `highlight`,
/// `highlight`) and gives it with the index of the argument after it.
///
/// The fields may come first; then `len`, `frags` and `separator` (the two tags for
/// `highlight`) in any order, until an argument that is none of them.
pub(crate) fn parse_clause(args: &[Vec<u8>], i: usize, highlight: bool) -> Result<(Clause, usize)> {
    let option = if highlight { "HIGHLIGHT" } else { "SUMMARIZE" };
    let fail = || bad(option);
    let is = |at: usize, word: &str| {
        args.get(at)
            .is_some_and(|a| a.eq_ignore_ascii_case(word.as_bytes()))
    };
    let mut clause = Clause {
        highlight,
        fields: Vec::new(),
        summary: Summary::default(),
        tags: Tags::default(),
    };
    let mut at = i + 1;
    if is(at, "FIELDS") {
        let count = unsigned(args, at + 1).ok_or_else(fail)?;
        let names = at
            .checked_add(2)
            .and_then(|from| Some(from..from.checked_add(count)?))
            .and_then(|range| args.get(range))
            .ok_or_else(fail)?;
        clause.fields = names
            .iter()
            .map(|n| String::from_utf8_lossy(n).into_owned())
            .collect();
        at += 2 + count;
    }
    loop {
        if highlight && is(at, "TAGS") {
            let (Some(open), Some(close)) = (args.get(at + 1), args.get(at + 2)) else {
                return Err(fail());
            };
            clause.tags = Tags {
                open: open.clone(),
                close: close.clone(),
            };
            at += 3;
        } else if !highlight && is(at, "LEN") {
            clause.summary.len = unsigned(args, at + 1).ok_or_else(fail)?;
            at += 2;
        } else if !highlight && is(at, "FRAGS") {
            clause.summary.frags = unsigned(args, at + 1).ok_or_else(fail)?;
            at += 2;
        } else if !highlight && is(at, "SEPARATOR") {
            clause.summary.separator = args.get(at + 1).ok_or_else(fail)?.clone();
            at += 2;
        } else {
            break;
        }
    }
    Ok((clause, at))
}

impl Clause {
    /// Puts what `versions` gives for a name in its place: the versions that a result shows of a
    /// field with languages. A name it gives nothing for stays, and one given again adds nothing.
    pub(crate) fn name_versions(&mut self, versions: &dyn Fn(&str) -> Vec<String>) {
        let mut seen = HashSet::new();
        let named = std::mem::take(&mut self.fields);
        for name in named {
            if !seen.insert(name.clone()) {
                continue;
            }
            match versions(&name) {
                shown if shown.is_empty() => self.fields.push(name),
                shown => self.fields.extend(shown),
            }
        }
    }
}

impl Highlight {
    /// Whether a `summarize` or `highlight` was given.
    pub fn asked(&self) -> bool {
        self.asked
    }

    /// Adds a clause: to the fields it names, or to every field.
    pub fn add(&mut self, clause: Clause) {
        self.asked = true;
        let set = |settings: &mut Settings| {
            if clause.highlight {
                settings.tags = clause.tags.clone();
                settings.mode |= HIGHLIGHT;
            } else {
                settings.summary = clause.summary.clone();
                settings.mode |= SYNOPSIS;
            }
        };
        if clause.fields.is_empty() {
            set(&mut self.default);
            return;
        }
        for name in &clause.fields {
            let at = match self.named.iter().position(|(known, _)| known == name) {
                Some(at) => at,
                None => {
                    self.named.push((name.clone(), Settings::default()));
                    self.named.len() - 1
                }
            };
            set(&mut self.named[at].1);
        }
    }

    /// Gives the search what it looks for in the fields with a custom analyzer.
    pub(crate) fn set_marks(&mut self, marks: Vec<Mark>) {
        if self.asked {
            self.marks = marks;
        }
    }

    /// Gives the search the words it looks for and whether the index keeps byte offsets. Without
    /// a clause nothing is marked, and the words are not kept.
    pub fn finish(
        &mut self,
        filter: &Filter,
        is_word_field: &dyn Fn(&str) -> bool,
        no_offsets: bool,
    ) {
        self.terms.clear();
        if self.asked {
            let mut terms = Terms::default();
            terms.collect(filter, is_word_field);
            let kept = terms.fields.into_iter();
            self.terms = kept.map(|(field, terms)| (field, terms.kept)).collect();
        }
        self.no_offsets = no_offsets;
    }

    /// Rewrites the `fields` of a document (name and value) as the clauses ask. `explicit` is
    /// whether `return_fields` chose the fields, `fragmentable` whether a field's name is a text
    /// field with words, and `stats` the statistics the idf of a word is read from.
    pub fn apply(
        &self,
        explicit: bool,
        fields: &mut [(Vec<u8>, Vec<u8>)],
        fragmentable: &dyn Fn(&[u8]) -> bool,
        stats: Option<&ScoreStats>,
    ) {
        let cut = |name: &[u8]| {
            // A field without a word of the query has nothing to mark, whatever its name.
            let known = self.terms.keys().find(|field| field.as_bytes() == name);
            match known.filter(|_| fragmentable(name)) {
                Some(field) => Cut::Words(field),
                None => Cut::No,
            }
        };
        self.apply_cut(explicit, fields, &cut, stats);
    }

    /// [`apply`](Highlight::apply), with `cut` telling how the text of a field is cut into words.
    pub(crate) fn apply_cut<'a>(
        &self,
        explicit: bool,
        fields: &mut [(Vec<u8>, Vec<u8>)],
        cut: &dyn Fn(&[u8]) -> Cut<'a>,
        stats: Option<&ScoreStats>,
    ) {
        if !self.asked {
            return;
        }
        let work = |name: &[u8], value: &mut Vec<u8>, own: Option<&Settings>| {
            let settings = self.combine(own);
            self.process(&settings, value, cut(name), stats);
        };
        if explicit {
            // Every returned field, summarized or highlighted if it or the default asks.
            for (name, value) in fields.iter_mut() {
                let own = self
                    .named
                    .iter()
                    .find(|(known, _)| known.as_bytes() == name.as_slice())
                    .map(|(_, own)| own);
                if own.is_none() && self.default.mode == 0 {
                    continue;
                }
                work(name, value, own);
            }
        } else if !self.named.is_empty() {
            // Only the fields `FIELDS` named.
            for (name, own) in &self.named {
                if let Some((_, value)) = fields
                    .iter_mut()
                    .find(|(field, _)| field.as_slice() == name.as_bytes())
                {
                    work(name.as_bytes(), value, Some(own));
                }
            }
        } else if self.default.mode != 0 {
            for (name, value) in fields.iter_mut() {
                work(name, value, None);
            }
        }
    }

    /// The settings of a field: its own, and what the default adds where the field has none
    /// of that mode (Redis's `normalizeSettings`).
    fn combine(&self, own: Option<&Settings>) -> Settings {
        let zero = Settings::default();
        let own = own.unwrap_or(&zero);
        let default = &self.default;
        Settings {
            mode: own.mode | default.mode,
            summary: if default.mode & SYNOPSIS != 0 && own.mode & SYNOPSIS == 0 {
                default.summary.clone()
            } else {
                own.summary.clone()
            },
            tags: if default.mode & HIGHLIGHT != 0 && own.mode & HIGHLIGHT == 0 {
                default.tags.clone()
            } else {
                own.tags.clone()
            },
        }
    }

    /// One field's value, as its settings ask.
    fn process(
        &self,
        settings: &Settings,
        value: &mut Vec<u8>,
        cut: Cut<'_>,
        stats: Option<&ScoreStats>,
    ) {
        let fragments = match cut {
            Cut::Words(field) if !self.no_offsets => match self.terms.get(field) {
                Some(terms) => fragments(value, terms, stats),
                None => Fragments::default(),
            },
            Cut::Analyzer(field, analyzer) if !self.no_offsets => {
                self.analyzed_fragments(value, field, analyzer, stats)
            }
            _ => Fragments::default(),
        };
        if fragments.list.is_empty() {
            // Nothing to cut: a summary alone is the head of the field; anything else is left.
            if settings.mode == SYNOPSIS {
                *value = match cut {
                    Cut::Analyzer(_, analyzer) if analyzer.uses_dictionary() => {
                        head_of_words(value, &word_ranges(analyzer, value), &settings.summary)
                    }
                    _ => trim(value, &settings.summary),
                };
            }
            return;
        }
        if settings.mode == HIGHLIGHT {
            *value = mark(value, 0, value.len(), &fragments.matches, &settings.tags);
            return;
        }
        let tags = (settings.mode & HIGHLIGHT != 0).then_some(&settings.tags);
        *value = summarize(value, &fragments, &settings.summary, tags);
    }

    /// What of the query (`marks`) a word is, from its `terms`: its identity and its idf, as
    /// [`term_of`] gives them. A word that must have several terms weighs as
    /// the rarest of them. `stems`: a term that starts with `+` is a stem, no word for a pattern.
    fn mark_of(
        marks: &[&Wanted],
        terms: &[Vec<u8>],
        stems: bool,
        stats: Option<&ScoreStats>,
    ) -> Option<(Vec<u8>, f64)> {
        // A long word of grams has as many terms as the query asks for.
        let held: HashSet<&Vec<u8>> = terms.iter().collect();
        let found: Vec<&Vec<u8>> = marks.iter().find_map(|wanted| match wanted {
            Wanted::All(wanted) => wanted
                .iter()
                .map(|forms| forms.iter().find(|form| held.contains(form)))
                .collect(),
            Wanted::Pattern(pattern) => terms
                .iter()
                .find(|t| !(stems && t.first() == Some(&b'+')) && pattern.matches(t))
                .map(|t| vec![t]),
        })?;
        let idf = found
            .iter()
            .map(|term| idf(stats, term))
            .fold(0.0, f64::max);
        let id = found.into_iter().cloned().collect::<Vec<_>>().join(&0);
        Some((id, idf))
    }

    /// [`fragments`] of the `field` with `analyzer`: a word is what its terms
    /// at one position and range cover. Words that a dictionary finds inside a longer one are marked by
    /// themselves, or as one where they overlap.
    fn analyzed_fragments(
        &self,
        text: &[u8],
        field: &str,
        analyzer: &CompiledAnalyzer,
        stats: Option<&ScoreStats>,
    ) -> Fragments {
        let mut found = Fragments::default();
        let marks: Vec<&Wanted> = self
            .marks
            .iter()
            .filter(|mark| mark.field == field)
            .map(|mark| &mark.wanted)
            .collect();
        if marks.is_empty() {
            return found;
        }
        let stems = analyzer.stems();
        let terms = analyzer.analyze(text);
        for place in terms.chunk_by(|a, b| a.position == b.position) {
            let mut matched: Vec<((usize, usize), Vec<u8>, f64)> = place
                .chunk_by(|a, b| (a.start, a.end) == (b.start, b.end))
                .filter_map(|word| {
                    let texts: Vec<Vec<u8>> = word.iter().map(|term| term.text.clone()).collect();
                    let (id, idf) = Self::mark_of(&marks, &texts, stems, stats)?;
                    Some(((word[0].start, word[0].end), id, idf))
                })
                .collect();
            matched.sort_by_key(|(range, ..)| *range);
            matched.dedup_by(|next, kept| {
                let overlap = next.0 .0 < kept.0 .1;
                if overlap {
                    kept.0 .1 = kept.0 .1.max(next.0 .1);
                }
                overlap
            });
            for (range, id, idf) in matched {
                found.add(place[0].position, range, id, idf);
            }
        }
        if analyzer.uses_dictionary() && !found.list.is_empty() {
            found.words = Some(word_ranges(analyzer, text));
        }
        found
    }
}

/// The word `word` is, among the `terms` looked for in its field: its identity (the term, or the word
/// when the term is a pattern) and its idf.
fn term_of(
    terms: &[Term],
    word: &[u8],
    stem: Option<&[u8]>,
    stats: Option<&ScoreStats>,
) -> Option<(Vec<u8>, f64)> {
    let id = terms.iter().find_map(|term| match term {
        Term::Token(token) => (token == word
            || (token.first() == Some(&b'+') && stem == Some(token.as_slice())))
        .then(|| token.clone()),
        Term::Pattern(pattern) => {
            (!word.is_empty() && pattern.matches(word)).then(|| word.to_vec())
        }
    })?;
    let idf = idf(stats, &id);
    Some((id, idf))
}

/// The fragments of a field's text that hold one of `terms`, and where every such word
/// stands.
fn fragments(text: &[u8], terms: &[Term], stats: Option<&ScoreStats>) -> Fragments {
    let stems = terms
        .iter()
        .any(|t| matches!(t, Term::Token(token) if token.first() == Some(&b'+')));
    let mut found = Fragments::default();
    for span in english_word_spans(text, false) {
        let stem = if stems { stem_token(&span.word) } else { None };
        let Some((id, idf)) = term_of(terms, &span.word, stem.as_deref(), stats) else {
            continue;
        };
        found.add(span.position, (span.start, span.end), id, idf);
    }
    found
}

/// The fragments of one field, and every matched word in it.
#[derive(Debug, Default)]
struct Fragments {
    list: Vec<Fragment>,
    matches: Vec<(usize, usize)>,
    /// The bytes of every word, for a text whose words have no spaces between them.
    words: Option<Vec<(usize, usize)>>,
}

impl Fragments {
    /// Adds the word at `position` that covers the bytes `(start, end)` and is the term `id` of
    /// the query: to the last fragment if it is near, else as a new one. Words that overlap are one match:
    /// the parts of a Korean word may all have the bytes of the whole word.
    fn add(&mut self, position: u32, (start, end): (usize, usize), id: Vec<u8>, idf: f64) {
        let extends = self
            .list
            .last()
            .is_some_and(|f| position - f.last <= MAX_DISTANCE || start < f.end);
        if !extends {
            self.list.push(Fragment {
                start,
                end: start,
                score: 0.0,
                seen: Vec::new(),
                matches: 0,
                first: position,
                last: position,
                spans: Vec::new(),
            });
        }
        if let Some(fragment) = self.list.last_mut() {
            fragment.end = fragment.end.max(end);
            fragment.last = position;
            fragment.matches += 1;
            add_range(&mut fragment.spans, (start, end));
            if !fragment.seen.contains(&id) {
                fragment.seen.push(id);
                fragment.score += idf;
            }
        }
        add_range(&mut self.matches, (start, end));
    }
}

/// Adds a range that starts no earlier than the last one, to that one if they overlap.
fn add_range(ranges: &mut Vec<(usize, usize)>, (start, end): (usize, usize)) {
    match ranges.last_mut() {
        Some(last) if start < last.1 => last.1 = last.1.max(end),
        _ => ranges.push((start, end)),
    }
}

/// A run of matched words, at most `MAX_DISTANCE` positions apart.
#[derive(Debug)]
struct Fragment {
    /// From the first byte of the first word to the end of the last.
    start: usize,
    end: usize,
    /// The idf of each distinct term in it.
    score: f64,
    seen: Vec<Vec<u8>>,
    matches: usize,
    /// The positions of its first and last word.
    first: u32,
    last: u32,
    /// The bytes of each matched word.
    spans: Vec<(usize, usize)>,
}

/// Redis's idf of a term: the binary exponent of `1 + (documents + 1) / documents with the term`.
fn idf(stats: Option<&ScoreStats>, token: &[u8]) -> f64 {
    let docs = stats.map_or(0, ScoreStats::docs);
    let with = stats.map_or(0, |s| s.term_docs(token)).max(1);
    let value = 1.0 + (docs as f64 + 1.0) / with as f64;
    // The exponent of the float, like C's `logb`: exact where `log2().floor()` can be off.
    f64::from(((value.to_bits() >> 52) & 0x7ff) as i32 - 1023)
}

/// Whether a byte separates words where Redis cuts context: a space, a tab, or punctuation
/// other than `\` and `_`.
fn token_separator(byte: u8) -> bool {
    byte == b' ' || byte == b'\t' || (byte.is_ascii_punctuation() && byte != b'\\' && byte != b'_')
}

/// Whether a byte ends a word as the built-in analyzers cut them: always one of its own, never a
/// part of a longer character.
fn ends_word(byte: u8) -> bool {
    separates_words(byte) || byte == b'\\'
}

/// C's `isspace`.
fn space(byte: u8) -> bool {
    byte == b' ' || (b'\t'..=b'\r').contains(&byte)
}

/// `text` with every run of white space one space.
fn collapse(text: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(text.len());
    let mut last_space = false;
    for &byte in text {
        if space(byte) {
            if !last_space {
                out.push(b' ');
            }
            last_space = true;
        } else {
            out.push(byte);
            last_space = false;
        }
    }
    out
}

/// The head of a field that has no fragment: what a summary of it holds, cut at a word.
fn trim(text: &[u8], summary: &Summary) -> Vec<u8> {
    let head = head_len(summary).min(text.len());
    let mut out = collapse(&text[..head]);
    // The last word is dropped, whole or not: a head that ends in a separator keeps it. Of a head
    // that is one word the first character stays, or the first byte if it starts with none. A
    // separator is a character of its own, so what is left ends with a whole one.
    let starts = |len: &usize| {
        let start = out.get(..*len);
        start.is_some_and(|start| std::str::from_utf8(start).is_ok())
    };
    let first = (1..=4).find(starts).unwrap_or(1);
    while out.len() > first && out.last().is_some_and(|&b| !token_separator(b)) {
        out.pop();
    }
    while out.last().is_some_and(|&b| space(b)) {
        out.pop();
    }
    out
}

/// The bytes of each word of `text` that is not inside a longer one, in order.
fn word_ranges(analyzer: &CompiledAnalyzer, text: &[u8]) -> Vec<(usize, usize)> {
    analyzer
        .analyze(text)
        .chunk_by(|a, b| a.position == b.position)
        .map(|word| {
            let start = word.iter().map(|term| term.start).min();
            let end = word.iter().map(|term| term.end).max();
            (start.unwrap_or(0), end.unwrap_or(0))
        })
        .collect()
}

/// How many bytes a summary without a match may hold, less the word that is cut there.
fn head_len(summary: &Summary) -> usize {
    summary
        .len
        .saturating_mul(summary.frags)
        .saturating_mul(WORD_SIZE)
        .saturating_add(WORD_SIZE)
}

/// [`trim`] for a text whose `words` have no spaces between them: the words that fit, at least one.
fn head_of_words(text: &[u8], words: &[(usize, usize)], summary: &Summary) -> Vec<u8> {
    let limit = head_len(summary);
    if text.len() <= limit {
        return collapse(text);
    }
    let fits = words.iter().rev().find(|(_, end)| *end <= limit);
    let end = fits.or(words.first()).map_or(0, |(_, end)| *end);
    collapse(&text[..end])
}

/// `text[from..to]`, each of `matches` inside it wrapped in `tags`.
fn mark(text: &[u8], from: usize, to: usize, matches: &[(usize, usize)], tags: &Tags) -> Vec<u8> {
    let mut out = Vec::with_capacity(to - from);
    let mut at = from;
    for &(start, end) in matches.iter().filter(|&&(s, e)| s >= from && e <= to) {
        out.extend_from_slice(&text[at..start]);
        out.extend_from_slice(&tags.open);
        out.extend_from_slice(&text[start..end]);
        out.extend_from_slice(&tags.close);
        at = end;
    }
    out.extend_from_slice(&text[at..to]);
    out
}

/// The best fragments of `text`, in the order they stand, each with its context and followed by
/// the separator; the matched words wrapped in `tags` if given.
fn summarize(text: &[u8], found: &Fragments, summary: &Summary, tags: Option<&Tags>) -> Vec<u8> {
    let list = &found.list;
    let mut order: Vec<usize> = (0..list.len()).collect();
    order.sort_by(|&a, &b| list[b].score.total_cmp(&list[a].score).then(a.cmp(&b)));
    order.truncate(summary.frags);
    order.sort_unstable();
    let mut out = Vec::new();
    for (n, &at) in order.iter().enumerate() {
        let fragment = &list[at];
        let before_limit = n.checked_sub(1).map_or(0, |p| list[order[p]].end);
        let next = order.get(n + 1).map(|&next| list[next].start);
        let (before, after) = match &found.words {
            Some(words) => {
                let limits = (before_limit, next.unwrap_or(text.len()));
                context_of_words(words, fragment, summary.len, limits)
            }
            None => {
                let after_limit = next.unwrap_or(text.len().saturating_sub(1));
                context(text, fragment, summary.len, before_limit, after_limit)
            }
        };
        let mut piece = text[before..fragment.start].to_vec();
        match tags {
            Some(tags) => piece.extend(mark(
                text,
                fragment.start,
                fragment.end,
                &fragment.spans,
                tags,
            )),
            None => piece.extend_from_slice(&text[fragment.start..fragment.end]),
        }
        piece.extend_from_slice(&text[fragment.end..after]);
        out.extend(collapse(&piece));
        out.extend_from_slice(&summary.separator);
    }
    out
}

/// How many bytes the context of `fragment` may take on each side, for `len` words in all; `None` if
/// it has as many already.
fn reach(fragment: &Fragment, len: usize) -> Option<usize> {
    let tokens = (fragment.last - fragment.first) as usize + 1;
    let others = tokens - fragment.matches.min(tokens);
    (len > others).then(|| (len - others) / 2 * WORD_SIZE)
}

/// [`context`] for a text whose `words` have no spaces between them: it starts and ends with one.
fn context_of_words(
    words: &[(usize, usize)],
    fragment: &Fragment,
    len: usize,
    (before_limit, after_limit): (usize, usize),
) -> (usize, usize) {
    let (start, end) = (fragment.start, fragment.end);
    let Some(reach) = reach(fragment, len) else {
        return (start, end);
    };
    let lowest = start.saturating_sub(reach).max(before_limit);
    let highest = end.saturating_add(reach).min(after_limit);
    let before = words.iter().map(|word| word.0).find(|from| *from >= lowest);
    let mut ends = words.iter().rev().map(|word| word.1);
    let after = ends.find(|to| *to <= highest);
    (
        before.unwrap_or(start).min(start),
        after.unwrap_or(end).max(end),
    )
}

/// Where the context of `fragment` starts and ends: whole words around it, `len` words in all,
/// but not into the neighbouring fragments (`before_limit`, `after_limit`).
fn context(
    text: &[u8],
    fragment: &Fragment,
    len: usize,
    before_limit: usize,
    after_limit: usize,
) -> (usize, usize) {
    let (start, end) = (fragment.start, fragment.end);
    let Some(reach) = reach(fragment, len) else {
        return (start, end);
    };
    let mut before = start.saturating_sub(reach).max(before_limit);
    while before < start && !token_separator(text[before]) {
        before += 1;
    }
    while before < start && token_separator(text[before]) {
        before += 1;
    }
    let mut after = end.saturating_add(reach).min(after_limit);
    while after > end && !token_separator(text[after]) {
        after -= 1;
    }
    while after > end && token_separator(text[after]) {
        after -= 1;
    }
    let after = if after > end {
        // The context ends with the byte at `after`, the last one of a word.
        after + 1
    } else if text.get(end).is_some_and(|&b| ends_word(b)) {
        // No other word fits: only what ends this one.
        end + 1
    } else {
        // A pattern may cut a word anywhere, so the next byte is not its end.
        end
    };
    (before, after)
}

/// The words a filter looks for in each field.
#[derive(Default)]
struct Terms {
    fields: HashMap<String, FieldTerms>,
}

/// The words looked for in one field, each once, in the order the filter names them.
#[derive(Default)]
struct FieldTerms {
    kept: Vec<Term>,
    /// What is in `kept`: a word cut into grams may have many thousands of terms.
    seen: HashSet<Term>,
}

impl Terms {
    fn add(&mut self, field: &str, term: Term) {
        let terms = self.fields.entry(field.to_owned()).or_default();
        if terms.seen.insert(term.clone()) {
            terms.kept.push(term);
        }
    }

    /// Adds the words `filter` looks for (a negation names none).
    fn collect(&mut self, filter: &Filter, is_word_field: &dyn Fn(&str) -> bool) {
        match filter {
            Filter::Eq(field, value) if is_word_field(field) => {
                self.add(field, Term::Token(value.clone()));
            }
            Filter::In(field, values) if is_word_field(field) => {
                for value in values {
                    self.add(field, Term::Token(value.clone()));
                }
            }
            Filter::Pattern(field, pattern) if is_word_field(field) => {
                self.add(field, Term::Pattern(pattern.clone()));
            }
            Filter::Phrase { field, terms, .. } if is_word_field(field) => {
                for token in terms.iter().flatten() {
                    self.add(field, Term::Token(token.clone()));
                }
            }
            Filter::And(children) | Filter::Or(children) => {
                for child in children {
                    self.collect(child, is_word_field);
                }
            }
            Filter::Optional(child) => self.collect(child, is_word_field),
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(line: &str) -> Vec<Vec<u8>> {
        line.split(' ').map(|s| s.as_bytes().to_vec()).collect()
    }

    /// The clauses of `line` (`summarize` and `highlight` words), looking for `filter`.
    fn built(line: &str, filter: &Filter) -> Result<Highlight> {
        let args = args(line);
        let mut highlight = Highlight::default();
        let mut i = 0;
        while i < args.len() {
            let is_highlight = args[i].eq_ignore_ascii_case(b"HIGHLIGHT");
            let (clause, next) = parse_clause(&args, i, is_highlight)?;
            highlight.add(clause);
            i = next;
        }
        highlight.finish(filter, &|_| true, false);
        Ok(highlight)
    }

    fn word(token: &str) -> Filter {
        Filter::eq("t", token)
    }

    /// `text` as field `t` comes back from a search that gives `line`, with no `return_fields`.
    fn field(line: &str, filter: &Filter, text: &str) -> String {
        let highlight = built(line, filter).unwrap_or_else(|e| panic!("{line}: {e:?}"));
        let mut fields = vec![(b"t".to_vec(), text.as_bytes().to_vec())];
        highlight.apply(false, &mut fields, &|_| true, None);
        String::from_utf8(fields.remove(0).1).unwrap()
    }

    fn error(line: &str) -> String {
        match built(line, &word("x")) {
            Err(Error::Syntax(text)) => text,
            other => panic!("{line}: expected an error, got {other:?}"),
        }
    }

    #[test]
    fn clauses_read_as_specified() {
        let clause = |line: &str| {
            let args = args(line);
            parse_clause(&args, 0, line.starts_with("HIGHLIGHT")).unwrap()
        };
        let (plain, next) = clause("SUMMARIZE");
        assert_eq!(
            (plain.summary, plain.fields.len(), next),
            (Summary::default(), 0, 1)
        );
        let (full, next) = clause("summarize fields 2 a b len 5 frags 0 separator | x");
        assert_eq!(full.fields, ["a", "b"]);
        assert_eq!(
            full.summary,
            Summary {
                frags: 0,
                len: 5,
                separator: b"|".to_vec()
            }
        );
        // Reading stops at the first argument that is no option of the clause.
        assert_eq!(next, 11);
        let (tags, next) = clause("HIGHLIGHT TAGS [ ] FRAGS 2");
        assert_eq!(
            (tags.tags.open, tags.tags.close, next),
            (b"[".to_vec(), b"]".to_vec(), 4)
        );
        // An option of the other clause is not one of this.
        assert_eq!(clause("HIGHLIGHT LEN 3").1, 1);
        assert_eq!(clause("SUMMARIZE TAGS a b").1, 1);
        for line in [
            "SUMMARIZE FIELDS",
            "SUMMARIZE FIELDS x a",
            "SUMMARIZE FIELDS 2 a",
            "SUMMARIZE LEN",
            "SUMMARIZE LEN -1",
            "SUMMARIZE LEN x",
            "SUMMARIZE FRAGS 1.5",
            "SUMMARIZE SEPARATOR",
        ] {
            assert_eq!(error(line), "Bad arguments for SUMMARIZE", "{line}");
        }
        for line in ["HIGHLIGHT FIELDS 1", "HIGHLIGHT TAGS", "HIGHLIGHT TAGS a"] {
            assert_eq!(error(line), "Bad arguments for HIGHLIGHT", "{line}");
        }
    }

    /// The context of the word at `start..end` of `text`, for summaries of `len` words.
    fn cut(text: &str, start: usize, end: usize, len: usize) -> &str {
        let mut found = Fragments::default();
        found.add(0, (start, end), b"x".to_vec(), 1.0);
        let limit = text.len().saturating_sub(1);
        let (from, to) = context(text.as_bytes(), &found.list[0], len, 0, limit);
        &text[from..to]
    }

    #[test]
    fn a_context_ends_after_a_whole_word_or_at_the_end_of_the_match() {
        // What ends a word as the built-in analyzers cut them follows it: always one byte.
        assert_eq!(cut("ab cd ef", 0, 2, 1), "ab ");
        assert_eq!(cut("ab\\cd ef", 0, 2, 1), "ab\\");
        assert_eq!(cut("ab\u{e9} cd ef", 0, 4, 4), "ab\u{e9} cd");
        assert_eq!(cut("ab", 0, 2, 9), "ab");
        // A match that a pattern cut out of a word ends where it ends.
        for len in 1..4 {
            assert_eq!(cut("abc", 0, 2, len), "ab", "{len}");
            assert_eq!(cut("t\u{e9}", 0, 1, len), "t", "{len}");
        }
        assert_eq!(cut("t\u{e9} x", 0, 1, 1), "t");
        // With room for another word its own is whole.
        assert_eq!(cut("t\u{e9} x", 0, 1, 2), "t\u{e9}");
    }

    #[test]
    fn idf_is_the_binary_exponent_of_one_plus_the_ratio() {
        let mut stats = ScoreStats::new();
        for _ in 0..7 {
            stats.add_document(3);
        }
        stats.add_term(b"rare", 1);
        stats.add_term(b"common", 7);
        // 1 + 8/1 = 9: exponent 3. 1 + 8/7: exponent 1. No document: counted as one.
        assert_eq!(idf(Some(&stats), b"rare"), 3.0);
        assert_eq!(idf(Some(&stats), b"common"), 1.0);
        assert_eq!(idf(Some(&stats), b"unknown"), 3.0);
        assert_eq!(idf(None, b"any"), 1.0);
    }

    #[test]
    fn highlight_wraps_each_matched_word_in_the_whole_text() {
        let text = "Foxes and a fox,\n  the FOX.";
        assert_eq!(
            field("HIGHLIGHT", &word("fox"), text),
            "Foxes and a <b>fox</b>,\n  the <b>FOX</b>."
        );
        assert_eq!(
            field(
                "HIGHLIGHT TAGS [ ]",
                &Filter::or([word("fox"), word("+fox")]),
                text
            ),
            "[Foxes] and a [fox],\n  the [FOX]."
        );
        // Without a match the field is left as it is.
        assert_eq!(field("HIGHLIGHT", &word("cat"), text), text);
    }

    #[test]
    fn a_stem_marks_the_words_that_stem_to_it_and_a_pattern_the_words_it_matches() {
        let text = "She was running and he runs; quick.";
        let stems = Filter::or([word("run"), word("+run")]);
        assert_eq!(
            field("HIGHLIGHT", &stems, text),
            "She was <b>running</b> and he <b>runs</b>; quick."
        );
        let prefix = Filter::Pattern("t".into(), Pattern::Prefix(b"qui".to_vec()));
        assert_eq!(
            field("HIGHLIGHT", &prefix, text),
            "She was running and he runs; <b>quick</b>."
        );
        // A phrase marks its words, wherever they stand; a negation none.
        let phrase = Filter::phrase("t", ["he", "runs"], Some(0), true);
        assert_eq!(
            field("HIGHLIGHT", &phrase, text),
            "She was running and <b>he</b> <b>runs</b>; quick."
        );
        assert_eq!(
            field("HIGHLIGHT", &Filter::Not(Box::new(word("she"))), text),
            text
        );
    }

    #[test]
    fn a_summary_keeps_whole_words_around_the_match() {
        let text = "one two three four five six seven eight nine ten eleven twelve";
        // LEN 4 asks for (4 - 0) / 2 * 6 = 12 bytes of context each side, then whole words:
        // the word the window starts in is dropped, and so is the one it ends in.
        assert_eq!(
            field("SUMMARIZE LEN 4 HIGHLIGHT", &word("five"), text),
            "three four <b>five</b> six seven... "
        );
        assert_eq!(
            field("SUMMARIZE LEN 4 SEPARATOR |", &word("five"), text),
            "three four five six seven|"
        );
        // A fragment that already holds LEN words has no context.
        assert_eq!(
            field(
                "SUMMARIZE LEN 1",
                &Filter::or([word("two"), word("four")]),
                text
            ),
            "two three four... "
        );
    }

    #[test]
    fn matches_more_than_eight_words_apart_are_fragments_of_their_own() {
        let text = "fox w1 w2 w3 w4 w5 w6 w7 w8 w9 w10 w11 fox w12";
        // The first fragment's context ends at the word before the cut; the second is in the
        // text's last word, which is dropped.
        assert_eq!(
            field("SUMMARIZE LEN 2 FRAGS 2", &word("fox"), text),
            "fox w1 w2... w11 fox ... "
        );
        // One fragment: the first, as both score alike.
        assert_eq!(
            field("SUMMARIZE LEN 2 FRAGS 1", &word("fox"), text),
            "fox w1 w2... "
        );
        // No fragment at all.
        assert_eq!(field("SUMMARIZE FRAGS 0", &word("fox"), text), "");
    }

    #[test]
    fn a_fragment_with_more_distinct_words_wins() {
        let text = "alpha x1 x2 x3 x4 x5 x6 x7 x8 x9 alpha beta";
        let both = Filter::or([word("alpha"), word("beta")]);
        // The second fragment holds two terms, the first one.
        assert_eq!(
            field("SUMMARIZE LEN 1 FRAGS 1", &both, text),
            "alpha beta... "
        );
    }

    #[test]
    fn a_field_with_no_fragment_is_cut_to_its_head_only_by_a_summary_alone() {
        let text = "alpha  beta\ngamma delta epsilon";
        // 6 * LEN * FRAGS + 6 bytes, white space collapsed, the last word dropped, no separator.
        assert_eq!(
            field("SUMMARIZE LEN 1 FRAGS 1", &word("zz"), text),
            "alpha beta"
        );
        assert_eq!(
            field("SUMMARIZE LEN 2 FRAGS 1", &word("zz"), text),
            "alpha beta gamma"
        );
        assert_eq!(
            field("SUMMARIZE LEN 1 FRAGS 1", &word("zz"), "abcdefghijklmnop"),
            "a"
        );
        // With a highlight too, or a highlight alone, it is left as it is.
        assert_eq!(field("SUMMARIZE HIGHLIGHT", &word("zz"), text), text);
        assert_eq!(field("HIGHLIGHT", &word("zz"), text), text);
        // So is a field that is no text field, or an index without byte offsets.
        let line = "SUMMARIZE LEN 1 FRAGS 1";
        let highlight = built(line, &word("zz")).unwrap();
        let mut fields = vec![(b"t".to_vec(), text.as_bytes().to_vec())];
        highlight.apply(false, &mut fields, &|_| false, None);
        assert_eq!(fields[0].1, b"alpha beta");
        let mut off = built(line, &word("alpha")).unwrap();
        off.finish(&word("alpha"), &|_| true, true);
        let mut fields = vec![(b"t".to_vec(), text.as_bytes().to_vec())];
        off.apply(false, &mut fields, &|_| true, None);
        assert_eq!(fields[0].1, b"alpha beta");
    }

    #[test]
    fn a_head_keeps_whole_characters() {
        let head = |text: &str| field("SUMMARIZE LEN 1", &word("zz"), text);
        assert_eq!(head("\u{e9}t\u{e9}_"), "\u{e9}");
        assert_eq!(head("\u{1f600}"), "\u{1f600}");
        // Cut at byte 24, inside a character.
        assert_eq!(head(&format!("a{}", "\u{e9}".repeat(20))), "a");
        assert_eq!(head(&format!("ab {}", "\u{20ac}".repeat(9))), "ab");
        assert_eq!(head(" \u{e9}t\u{e9}"), "");
        // A value that is not valid UTF-8 keeps its first byte.
        assert_eq!(trim(b"\xa9\xc3\xa9", &Summary::default()), b"\xa9");
        assert_eq!(trim(b"", &Summary::default()), b"");
    }

    #[test]
    fn the_clauses_choose_the_fields_as_specified() {
        let fox = Filter::or(["a", "b", "c"].map(|field| Filter::eq(field, "fox")));
        let fields = || {
            vec![
                (b"a".to_vec(), b"the fox".to_vec()),
                (b"b".to_vec(), b"a fox".to_vec()),
                (b"c".to_vec(), b"fox".to_vec()),
            ]
        };
        let show = |line: &str, explicit: bool| {
            let highlight = built(line, &fox).unwrap();
            let mut fields = fields();
            highlight.apply(explicit, &mut fields, &|_| true, None);
            fields
                .into_iter()
                .map(|(_, v)| String::from_utf8(v).unwrap())
                .collect::<Vec<_>>()
        };
        // No FIELDS: every field.
        assert_eq!(
            show("HIGHLIGHT", false),
            ["the <b>fox</b>", "a <b>fox</b>", "<b>fox</b>"]
        );
        // FIELDS: only those, with their own tags.
        assert_eq!(
            show("HIGHLIGHT FIELDS 1 b TAGS [ ]", false),
            ["the fox", "a [fox]", "fox"]
        );
        // A field the default and its own clause both reach takes its own tags; the others the
        // default's.
        assert_eq!(
            show("HIGHLIGHT TAGS * * HIGHLIGHT FIELDS 1 b TAGS [ ]", true),
            ["the *fox*", "a [fox]", "*fox*"]
        );
        // A clause without FIELDS is the default of the fields RETURN chose, whatever FIELDS
        // named.
        assert_eq!(
            show("SUMMARIZE FIELDS 1 a LEN 1 HIGHLIGHT", true),
            ["<b>fox</b>... ", "a <b>fox</b>", "<b>fox</b>"]
        );
        // Without RETURN the named fields alone are processed, even if a default is given.
        assert_eq!(
            show("SUMMARIZE FIELDS 1 a LEN 1 HIGHLIGHT", false),
            ["<b>fox</b>... ", "a fox", "fox"]
        );
    }

    /// The words of a search are read for a highlight only: a search without one keeps none, and
    /// one with many keeps each once, in the order of the query.
    #[test]
    fn words_are_kept_once_and_only_for_a_highlight() {
        let word = |i: usize| Filter::eq("t", format!("w{}", i % 5000));
        let filter = Filter::and((0..10_000).map(word));
        let highlight = built("HIGHLIGHT", &filter).unwrap();
        let expected: Vec<Term> = (0..5000)
            .map(|i| Term::Token(format!("w{i}").into_bytes()))
            .collect();
        assert_eq!(highlight.terms, HashMap::from([("t".to_owned(), expected)]));
        let mut none = Highlight::default();
        none.finish(&filter, &|_| true, false);
        assert!(none.terms.is_empty());
    }
}

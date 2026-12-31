//! The fields a query string names, read without an index: what the choice of an index
//! ([`crate::choose`]) needs to know. It is the parser of [`super`] with every field taken as there
//! and of the type its term needs, so a query is cut into terms the same way for both.

use std::sync::Arc;

use super::{lexer_text, syntax, FieldScope, Parser, TagTerm, WordField};
use crate::analyzer::{AnalyzerDef, CompiledAnalyzer, Features, Filter, Tokenizer};
use crate::index::IndexDef;
use crate::Error;

/// What a call does with a field it names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Use {
    /// Looks for tags, one of them a `pattern` or `empty`, or only `spaces`, which is an empty tag
    /// but not an empty text. `any_empty`: a pattern also matches the empty value, which only an
    /// index with `index_empty` finds.
    Tag {
        pattern: bool,
        empty: bool,
        spaces: bool,
        any_empty: bool,
    },
    /// Looks for a range of numbers.
    Range,
    /// Looks for words.
    Words,
    /// Looks for the empty text.
    EmptyText,
    /// Looks for the documents without it.
    Missing,
    /// Sorts the documents of a search by it.
    Sort,
    /// Reads it in a step of an aggregation.
    Read,
    /// Shows or loads it: any index can, as each keeps the whole hash, unless the name is not that
    /// of a hash field.
    Shown,
    /// Reads in a step what a `load` put in the row: a number only if the index says so.
    Loaded,
}

/// What a query string asks of an index.
#[derive(Debug, Default)]
pub(crate) struct Asked {
    /// The fields it names, in its order, and what for.
    pub(crate) fields: Vec<(String, Use)>,
    /// Whether it has a word without a field, which is looked for in every text field.
    pub(crate) every_text: bool,
}

/// What the query `text` asks for. `names` is any definition with the fields that have languages:
/// only for them a `.` belongs to a name.
pub(crate) fn asked(
    names: &IndexDef,
    text: &[u8],
    dialect: u8,
    params: &[(String, Vec<u8>)],
) -> Result<Asked, Error> {
    let text = &lexer_text(names, text)[..];
    // It drops no stopword: whether a word is one is for the fields of the index to say.
    let any_field = WordField {
        id: String::new(),
        stems: false,
        analyzer: Some(Arc::new(CompiledAnalyzer::unchecked(
            AnalyzerDef {
                tokenizer: Tokenizer::Standard,
                filters: vec![Filter::Lowercase],
            },
            &Features::default(),
        ))),
    };
    let mut p = Parser {
        asked: Some(Asked::default()),
        has_languages: false,
        ..Parser::new(names, text, dialect, params, vec![any_field])
    };
    p.skip_space();
    if !p.done() {
        p.expr()?;
        p.skip_space();
        if !p.done() {
            return Err(syntax(text, p.at));
        }
    }
    match p.param_error.or(p.value_error).or(p.unsupported) {
        Some(error) => Err(error),
        None => Ok(p.asked.unwrap_or_default()),
    }
}

impl Parser<'_> {
    /// Notes that the query uses the field `name`, if that is what is read for.
    pub(super) fn note(&mut self, name: &str, what: Use) {
        if let Some(asked) = &mut self.asked {
            asked.fields.push((name.to_owned(), what));
        }
    }

    /// Notes the use of the tag query `terms`.
    pub(super) fn note_tags(&mut self, name: &str, terms: &[TagTerm]) {
        let pattern = terms.iter().any(|t| !matches!(t, TagTerm::Exact(_)));
        let empty = terms.iter().any(|t| matches!(t, TagTerm::Empty));
        let any_empty = terms
            .iter()
            .any(|t| matches!(t, TagTerm::Pattern(p) if p.matches(b"")));
        self.note(
            name,
            Use::Tag {
                pattern,
                empty,
                spaces: false,
                any_empty,
            },
        );
    }

    /// Notes a word that is looked for in the fields in scope.
    pub(super) fn note_word(&mut self) {
        if let (Some(asked), None) = (&mut self.asked, &self.scope) {
            asked.every_text = true;
        }
    }

    /// The scope of the words after `@name:`: a field that every query can look in.
    pub(super) fn any_scope() -> FieldScope {
        FieldScope {
            ids: vec![String::new()],
            language: None,
        }
    }

    /// `|b|c:` after the field `name` (the parser is on the first `|`), as
    /// [`word_field_list`](Parser::word_field_list) reads it.
    pub(super) fn asked_field_list(&mut self, name: &str) -> Option<FieldScope> {
        let start = self.at;
        let mut names = vec![name.to_owned()];
        while self.peek() == Some(b'|') {
            self.at += 1;
            let named = self
                .peek()
                .is_some_and(|b| super::word_byte(b) || b == b'\\');
            let (_, name) = self.token();
            if !named {
                self.at = start;
                return None;
            }
            names.push(String::from_utf8_lossy(&name).into_owned());
        }
        if self.peek() == Some(b':') {
            self.at += 1;
            self.skip_space();
            if self.term_starts() {
                names.iter().for_each(|name| self.note(name, Use::Words));
                return Some(Parser::any_scope());
            }
        }
        self.at = start;
        None
    }
}

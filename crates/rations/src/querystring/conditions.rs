//! What a search asks for next to its query string: typed filters on fields, a text looked for
//! in chosen fields and words that only raise the score.
//! They become the same [`Filter`] tree as the equal query string, by the same
//! functions, but nothing in them is query syntax: a value is one value and a text only words.

use std::collections::HashSet;
use std::sync::Arc;

use super::{
    add_new, all_terms, and_of, nothing, or_of, unsupported, FieldScope, NumericFilter, Parser,
    TagTerm, Term, WordField,
};
use crate::analyzer::{CompiledAnalyzer, QueryTerm, QueryWord};
use crate::index::{no_language_in, no_such_language, Attribute, IndexDef, Kind};
use crate::query::filter::Filter;
use crate::schema::{is_stopword, raw_word_spans};
use crate::Error;

fn invalid(message: String) -> Error {
    Error::InvalidArgument(message)
}

/// The typed filters, the text and the should words of a search, ANDed with its query string.
#[derive(Default)]
pub(crate) struct Conditions {
    /// Every one of them must hold.
    pub(crate) filters: Vec<FieldCondition>,
    /// The words to look for.
    pub(crate) text: Option<TextCondition>,
    /// The words that only raise the score.
    pub(crate) should: Option<TextCondition>,
}

/// What the words of a [`TextCondition`] do.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum TextRole {
    /// Each must be found.
    Must,
    /// Each raises the score of the documents that have it, and never decides what is found.
    Should,
}

impl TextRole {
    /// What an error calls it.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Must => "the text",
            Self::Should => "`should`",
        }
    }

    /// `error`, of a kind that does not say that it is about a text, naming the should words.
    pub(crate) fn name_in(self, error: Error) -> Error {
        match self {
            Self::Must => error,
            Self::Should => error.of_option(self.name()),
        }
    }
}

/// A condition on one field, named as the index names it.
pub(crate) enum FieldCondition {
    /// The field has one of the values, as `@field:{a | b}` with every byte of them escaped.
    Tag { field: String, values: Vec<Vec<u8>> },
    /// The number is in the range, as `@field:[min max]`.
    Range(NumericFilter),
}

/// Words looked for, each in any of the fields, as `@a|b:(w1 w2)`, or `@a|b:(~w1 ~w2)` for those that
/// only raise the score.
pub(crate) struct TextCondition {
    /// What the words do.
    pub(crate) role: TextRole,
    /// The words, split at white space.
    pub(crate) words: Vec<u8>,
    /// The fields to look in; none: every text field.
    pub(crate) fields: Vec<String>,
    /// What reads the words in place of the analyzer of each field.
    pub(crate) analyzer: Option<Arc<CompiledAnalyzer>>,
    /// The language whose versions of the fields to look in; `None` for all of them.
    pub(crate) language: Option<String>,
}

/// The words of a text, or the terms of a query string: what white space separates.
fn split(text: &[u8]) -> impl Iterator<Item = &[u8]> {
    text.split(u8::is_ascii_whitespace)
        .filter(|word| !word.is_empty())
}

impl Conditions {
    /// Whether the search asks for nothing next to its query string.
    pub(super) fn is_empty(&self) -> bool {
        self.filters.is_empty() && self.text.is_none() && self.should.is_none()
    }
}

/// The words the standard split makes of `word`, one word of a text: `red` and `hat` of `red-hat`.
fn parts(word: &[u8]) -> Vec<Vec<u8>> {
    raw_word_spans(word).into_iter().map(|s| s.word).collect()
}

/// The [`parts`] of `word` without the endings (`da` of `Ankara'da`) that `own`, or else the analyzer
/// of one of `fields`, cuts off. An ending says nothing, so it is no node, like a word that a field
/// [drops](WordField::drops).
pub(super) fn parts_in(
    fields: &[WordField],
    own: Option<&Arc<CompiledAnalyzer>>,
    word: &[u8],
) -> Vec<Vec<u8>> {
    let analyzers: Vec<&Arc<CompiledAnalyzer>> = match own {
        Some(own) => vec![own],
        None => fields.iter().filter_map(|f| f.analyzer.as_ref()).collect(),
    };
    raw_word_spans(word)
        .into_iter()
        .filter_map(|span| {
            let cuts = analyzers.iter().find(|a| a.is_ending(word, span.start));
            match cuts {
                Some(analyzer) => analyzer.after_ending(&span.word).map(<[u8]>::to_vec),
                None => Some(span.word),
            }
        })
        .collect()
}

/// One word of a text when `in_fields` leaves none of the fields `named` for it. As in a query
/// string, a default stopword is then no node, whatever the analyzers keep, and any other word finds
/// nothing. A field that reads the [`parts`] sees the stopword `the` in `the,`.
fn word_in_no_field(named: &[WordField], own: Option<&Arc<CompiledAnalyzer>>, word: &[u8]) -> Term {
    let parts = parts(word);
    let dropped = named.iter().all(|field| {
        if field.reads_parts(own) {
            !parts.is_empty() && parts.iter().all(|part| is_stopword(part))
        } else {
            is_stopword(word)
        }
    });
    (!dropped).then(nothing)
}

impl WordField {
    /// Whether the field reads the [`parts`] of a word of a text, and not the word as written, as
    /// `keyword` and the regex tokenizers do. `own` reads it in place of the field's analyzer.
    pub(super) fn reads_parts(&self, own: Option<&Arc<CompiledAnalyzer>>) -> bool {
        own.or(self.analyzer.as_ref())
            .is_none_or(|analyzer| analyzer.reads_escapes())
    }

    /// `terms`, which another analyzer than the field's made, as far as the field can hold them:
    /// its terms are in its own case, and only a stemmed field has stems. `None` when it cannot
    /// hold one of them in any form.
    pub(super) fn holds(&self, terms: &[QueryTerm]) -> Option<Vec<QueryTerm>> {
        let stems = self.reader().stems();
        terms
            .iter()
            .map(|term| {
                let any: Vec<Vec<u8>> = term
                    .any
                    .iter()
                    .enumerate()
                    .filter(|(i, form)| (stems || !term.is_stem(*i)) && self.fold(form) == **form)
                    .map(|(_, form)| form.clone())
                    .collect();
                (!any.is_empty()).then_some(QueryTerm { any, ..*term })
            })
            .collect()
    }
}

impl<'a> Parser<'a> {
    /// `query`, what the query string asks for if it is `given`, AND the conditions. As in a query
    /// string, a text of stopwords only is no node: it leaves the rest as it is, and alone finds
    /// nothing, also next to should words. A `*` is the whole index, so it adds nothing to a
    /// condition, nor to its score.
    pub(super) fn and_conditions(
        &mut self,
        given: bool,
        query: Term,
        conditions: &Conditions,
    ) -> Result<Term, Error> {
        let mut items = Vec::with_capacity(conditions.filters.len() + 2);
        for filter in &conditions.filters {
            items.push(Some(self.field_condition(filter)?));
        }
        if let Some(text) = &conditions.text {
            let mut found = self.text_condition(text)?;
            // No word is left to look for: a document without a version in the language that was
            // asked for is left out all the same, if there is anything else to find. An empty one
            // stays: without `index_empty` no filter tells it from a text of stopwords.
            // A should part finds nothing of its own.
            let finds = |query: &Filter| !query.only_optional();
            let asks_more = query.as_ref().is_some_and(finds) || !items.is_empty();
            if found.is_none() && text.language.is_some() && asks_more {
                let fields = self.text_scope(text)?.unwrap_or_default();
                found = or_of(
                    fields
                        .into_iter()
                        .map(|id| Some(Filter::Exists(id)))
                        .collect(),
                );
            }
            items.push(found);
        }
        let should = match &conditions.should {
            Some(should) => self.should_condition(should)?,
            None => Vec::new(),
        };
        if query == Some(Filter::All) {
            // Next to a dropped text it still stands for every document, as should words do.
            items.retain(Option::is_some);
            if items.is_empty() && should.is_empty() {
                items.push(query);
            }
        } else if given {
            items.insert(0, query);
        }
        items.extend(should);
        Ok(and_of(items))
    }

    /// `slop` and `in_order` order the words of a query that is only words. As with the equal
    /// query string they change nothing for a single term, and are refused for more.
    pub(super) fn refuse_proximity(&mut self, conditions: &Conditions) -> Result<(), Error> {
        let mut terms = conditions.filters.len() + split(self.text).count();
        for text in conditions.text.iter().chain(&conditions.should) {
            let own = text.analyzer.as_ref();
            let fields = self.in_text_scope(text, |parser| parser.word_fields())?;
            let in_parts = fields.iter().any(|field| field.reads_parts(own));
            terms += split(&text.words)
                .map(|word| {
                    if in_parts {
                        parts_in(&fields, own, word).len()
                    } else {
                        1
                    }
                })
                .sum::<usize>();
        }
        if terms > 1 {
            return Err(unsupported(
                "slop or in_order together with filters, a text or `should`",
            ));
        }
        Ok(())
    }

    /// The attributes called `name`, at least one (the versions of a field with languages have its
    /// options in common), or an error that names it.
    fn declared(&self, name: &str, place: &str) -> Result<Vec<&'a Attribute>, Error> {
        let def: &'a IndexDef = self.def;
        let named = def.fields_named(name);
        if named.is_empty() {
            return Err(def.undeclared_language(name).unwrap_or_else(|| {
                invalid(format!(
                    "unknown field `{name}` in {place}: the index does not have it"
                ))
            }));
        }
        Ok(named)
    }

    fn field_condition(&mut self, condition: &FieldCondition) -> Result<Filter, Error> {
        match condition {
            FieldCondition::Range(range) => {
                let named = self.declared(&range.field, "a range filter")?;
                if named.iter().any(|a| a.kind != Kind::Numeric) {
                    return Err(invalid(format!(
                        "the field `{}` of a range filter is not a numeric field",
                        range.field
                    )));
                }
                match range.reversed(self.def) {
                    Some(error) => Ok(self.defer_value(error)),
                    None => Ok(range.filter(self.def)),
                }
            }
            FieldCondition::Tag { field, values } => {
                let named = self.declared(field, "a tag filter")?;
                if named.iter().any(|a| a.kind == Kind::Numeric) {
                    return Err(invalid(format!(
                        "the field `{field}` of a tag filter is neither a tag field nor a text field"
                    )));
                }
                if values.is_empty() {
                    return Err(invalid(format!(
                        "the tag filter on the field `{field}` has no values"
                    )));
                }
                // Spaces around a tag are not part of it, in a stored value and so in this one.
                let trims = named.iter().any(|a| a.kind == Kind::Tag && a.tokenized);
                let terms: Vec<TagTerm> = values
                    .iter()
                    .map(|value| if trims { value.trim_ascii() } else { value })
                    .map(|value| match value {
                        [] => TagTerm::Empty,
                        value => TagTerm::Exact(value.to_vec()),
                    })
                    .collect();
                let keeps_empty = named.iter().any(|a| a.indexempty);
                Ok(self.tag_filter_in(&named, keeps_empty, &terms))
            }
        }
    }

    fn text_condition(&mut self, text: &TextCondition) -> Result<Term, Error> {
        Ok(and_of(self.words_of(text)?))
    }

    /// The words of `should`, each an optional part of its own as `~word`: a stopword matches nothing
    /// and so adds nothing. At least one, so that words of which none is left find every document too.
    fn should_condition(&mut self, should: &TextCondition) -> Result<Vec<Term>, Error> {
        let mut words = self.words_of(should)?;
        if words.is_empty() {
            words.push(None);
        }
        let optional = |word: Term| Some(word.unwrap_or_else(nothing).optional());
        Ok(words.into_iter().map(optional).collect())
    }

    /// What finds each word of `text`; none for one that a field drops as a stopword.
    fn words_of(&mut self, text: &TextCondition) -> Result<Vec<Term>, Error> {
        let before = std::mem::take(&mut self.looked_in);
        let words = self.in_text_scope(text, |parser| {
            let own = text.analyzer.as_ref();
            let named = parser.word_fields_in_scope();
            let fields = parser.word_fields();
            split(&text.words)
                .map(|word| {
                    let found = match fields.as_slice() {
                        [] => word_in_no_field(&named, own, word),
                        fields => parser.text_word(fields, own, word),
                    };
                    parser.looked_for(found)
                })
                .collect()
        });
        let looked_in = std::mem::replace(&mut self.looked_in, before);
        self.looked_in.extend(looked_in.iter().cloned());
        self.texts_look_in.extend(looked_in);
        words
    }

    /// What `read` gives with the fields of `text` in scope.
    pub(super) fn in_text_scope<T>(
        &mut self,
        text: &TextCondition,
        read: impl FnOnce(&mut Self) -> T,
    ) -> Result<T, Error> {
        let scope = self.text_scope(text)?.map(|ids| FieldScope {
            ids,
            language: self.one_language(&text.fields),
        });
        let outer = std::mem::replace(&mut self.scope, scope);
        let found = read(self);
        self.scope = outer;
        Ok(found)
    }

    /// The hash fields that `text` looks in, each a text field matched by words, and with a language
    /// only the versions in it; `None`, every such field, if it names neither.
    fn text_scope(&self, text: &TextCondition) -> Result<Option<Vec<String>>, Error> {
        let in_language = |a: &&Attribute| text.language.is_none() || a.language == text.language;
        if text.fields.is_empty() {
            if self.word_fields.is_empty() {
                return Err(invalid(format!(
                    "{} needs a text field to look in, and the index has none",
                    text.role.name()
                )));
            }
            let Some(language) = &text.language else {
                return Ok(None);
            };
            let ids: Vec<String> = self
                .def
                .attributes
                .iter()
                .filter(|a| a.words && !a.noindex)
                .filter(in_language)
                .map(|a| a.identifier.clone())
                .collect();
            if ids.is_empty() {
                return Err(text.role.name_in(no_language_in(self.def, language)));
            }
            return Ok(Some(ids));
        }
        let place = format!("the fields of {}", text.role.name());
        let mut ids = Vec::with_capacity(text.fields.len());
        // A name given again adds nothing; one name may stand for many versions.
        let mut seen = HashSet::new();
        for name in text.fields.iter().filter(|name| seen.insert(*name)) {
            if let Some(error) = self.def.undeclared_language(name) {
                return Err(text.role.name_in(error));
            }
            let named = self.declared(name, &place)?;
            let refused = |why: &str| {
                Err(invalid(format!(
                    "{} cannot look in the field `{name}`: it is {why}",
                    text.role.name()
                )))
            };
            if named.iter().any(|a| a.kind != Kind::Text) {
                return refused("not a text field");
            }
            if named.iter().any(|a| a.noindex) {
                return refused("not indexed");
            }
            if named.iter().any(|a| !a.words) {
                return refused("matched as a whole value, not by words");
            }
            let asked: Vec<&Attribute> = named.iter().copied().filter(in_language).collect();
            if let (Some(language), true) = (&text.language, asked.is_empty()) {
                let error = no_such_language(name, language, &named);
                return Err(text.role.name_in(error));
            }
            add_new(&mut ids, asked.iter().map(|a| a.identifier.clone()));
        }
        Ok(Some(ids))
    }

    /// One word of a text (what stands between white space) in any of `fields`, each of which
    /// reads it as it reads a stored value: an analyzer that works on words splits `red-hat` in
    /// two, and each may be in any such field; `keyword` and the regex tokenizers see it as
    /// written. `own` reads it for all of them. `fields` are those that `in_fields` leaves, at least
    /// one: as in a query string, they alone say whether the word is dropped.
    fn text_word(
        &mut self,
        fields: &[WordField],
        own: Option<&Arc<CompiledAnalyzer>>,
        word: &[u8],
    ) -> Term {
        let parts = parts_in(fields, own, word);
        let (split, whole): (Vec<WordField>, Vec<WordField>) = if parts == [word] {
            (Vec::new(), fields.to_vec())
        } else {
            fields
                .iter()
                .cloned()
                .partition(|field| field.reads_parts(own))
        };
        let mut read = vec![(split, parts), (whole, vec![word.to_vec()])];
        read.retain(|(fields, _)| !fields.is_empty());
        for (fields, words) in &mut read {
            words.retain(|word| !self.drops(fields, own, word));
            // A word that says nothing in one of the fields is left out for all of them.
            if words.is_empty() {
                return None;
            }
        }
        let mut found = Vec::with_capacity(read.len());
        for (fields, words) in read {
            let split = words.first().is_some_and(|part| part != word);
            let parts = words.len();
            let words = words.iter().map(|word| self.word_in(&fields, own, word));
            let mut items = vec![and_of(words.collect())];
            // A member that the field splits, such as `wi-fi`, is met by the word as a whole.
            if split && parts > 1 {
                self.add_synonyms(&mut items, &fields, own, word);
            }
            found.append(&mut items);
        }
        or_of(found)
    }

    /// Whether `word`, read by `own` or else by each field's analyzer, is a stopword in one of
    /// `fields`.
    pub(super) fn drops(
        &self,
        fields: &[WordField],
        own: Option<&Arc<CompiledAnalyzer>>,
        word: &[u8],
    ) -> bool {
        match own {
            Some(own) => own.drops(word, self.verbatim),
            None => fields.iter().any(|field| field.drops(word, self.verbatim)),
        }
    }

    /// `word`, which none of them [drops](Parser::drops), in any of `fields`, read by `own` or else
    /// by each field's analyzer.
    fn word_in(
        &mut self,
        fields: &[WordField],
        own: Option<&Arc<CompiledAnalyzer>>,
        word: &[u8],
    ) -> Term {
        let Some(own) = own else {
            return self.word_term(fields, word);
        };
        let typed = self.own_term(fields, own, word)?;
        let mut items = vec![Some(typed)];
        self.add_synonyms(&mut items, fields, Some(own), word);
        or_of(items)
    }

    /// The documents with what `own` makes of `word` in one of `fields`.
    pub(super) fn own_term(
        &mut self,
        fields: &[WordField],
        own: &Arc<CompiledAnalyzer>,
        word: &[u8],
    ) -> Term {
        let QueryWord::Terms(terms) = own.query_word(word, self.verbatim) else {
            return None;
        };
        let mut filters = Vec::with_capacity(fields.len());
        for field in fields {
            filters.push(match (field.holds(&terms), &field.analyzer) {
                (None, _) => None,
                (Some(terms), Some(_)) => self.analyzed_word(&field.id, &terms),
                (Some(terms), None) => all_terms(&field.id, &terms),
            });
        }
        self.or_in_analyzed(filters)
    }
}

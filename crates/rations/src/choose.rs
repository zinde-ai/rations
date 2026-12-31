//! The choice of the index that answers a call which names a key prefix.
//!
//! Pure: the definitions and the words of the call in, a definition or an error out. The aim is
//! that the choice never leaves documents out, so an index is only picked if it reads every field
//! the call names, and reads there all that any other index over the prefix does:
//!
//! 1. The candidates have the prefix asked for as their one key prefix, and no `filter`.
//! 2. Each has the fields that the call names, as the call uses them ([`Use`]). A name stands for
//!    all the hash fields the candidates read by it: the versions of a field with languages, or the
//!    fields behind an alias. A name that is only shown needs an index that has it, no more.
//! 3. A word without a field needs all the text fields of the candidates, and one with a language
//!    all their versions in it.
//! 4. The first that does not refuse the call is chosen, by the highest priority, then the fewest
//!    indexed fields, then the name.

use std::cmp::Reverse;
use std::collections::BTreeSet;

use crate::expr::{Expr, ParseError};
use crate::highlight;
use crate::index::{Attribute, IndexDef, Kind};
use crate::querystring::{asked, Use};
use crate::search::{
    counted, parse_params, parse_text, read_returned, upper, PageToken, RETURN_FIELDS_WORD,
};
use crate::wire::{SHOULD_WORD, TEXT_WORD};
use crate::{aggregate, registry, search, Error, Result};

/// The index of `defs` over the key prefix `prefix` that answers the search with the words `args`
/// (the index they name is not read), or why there is none.
pub(crate) fn for_search<'a>(
    defs: impl IntoIterator<Item = &'a IndexDef>,
    prefix: &str,
    args: &[Vec<u8>],
) -> Result<&'a IndexDef> {
    let mut candidates = candidates(defs, prefix)?;
    let (needs, after) = Needs::of_search(&candidates, args)?;
    if let Some(token) = after {
        // The pages of a search are read from one index: that of the first one.
        candidates.retain(|def| def.name == token.index());
        if candidates.is_empty() {
            return Err(invalid(format!(
                "the page token belongs to the index `{}`, which no longer answers searches over the key prefix `{prefix}`: start again from the first page",
                token.index()
            )));
        }
    }
    needs.choose(candidates, prefix, &|def| {
        search::parse(def, args).map(|_| ())
    })
}

/// [`for_search`] for the aggregation with the words `args`.
pub(crate) fn for_aggregation<'a>(
    defs: impl IntoIterator<Item = &'a IndexDef>,
    prefix: &str,
    args: &[Vec<u8>],
) -> Result<&'a IndexDef> {
    let candidates = candidates(defs, prefix)?;
    let needs = Needs::of_aggregation(&candidates, args)?;
    needs.choose(candidates, prefix, &|def| {
        aggregate::parse(def, args).map(|_| ())
    })
}

fn invalid(message: String) -> Error {
    Error::InvalidArgument(message)
}

/// The indexes that hold every hash under `prefix` and no other, at least one.
fn candidates<'a>(
    defs: impl IntoIterator<Item = &'a IndexDef>,
    prefix: &str,
) -> Result<Vec<&'a IndexDef>> {
    let over = |def: &&IndexDef| {
        !def.prefixes.is_empty() && def.prefixes.iter().all(|given| given == prefix)
    };
    let found: Vec<&IndexDef> = defs.into_iter().filter(over).collect();
    if found.is_empty() {
        return Err(registry::no_index_over(prefix));
    }
    let whole: Vec<&IndexDef> = found
        .into_iter()
        .filter(|def| def.filter.is_none())
        .collect();
    if whole.is_empty() {
        return Err(invalid(format!(
            "every index over the key prefix `{prefix}` has a `filter`, so none holds all the hashes: name an index"
        )));
    }
    Ok(whole)
}

/// One field that a call names.
#[derive(Debug, PartialEq)]
struct Need {
    name: String,
    what: Use,
    /// The language of the text that is looked for in it, if it has one.
    language: Option<String>,
}

/// What a call needs of the index that answers it.
#[derive(Debug, Default)]
struct Needs {
    fields: Vec<Need>,
    /// The texts that are looked for in every text field, each with its language.
    every_text: Vec<Option<String>>,
}

/// The hash fields an index reads for a [`Need`].
struct Reads<'a> {
    /// Whether the index has the field.
    has: bool,
    /// Those that the call can use.
    ids: BTreeSet<&'a str>,
}

impl Need {
    /// The fields of `def` that the name stands for.
    fn named<'a>(&self, def: &'a IndexDef) -> Vec<&'a Attribute> {
        // A field that is not indexed would answer with no match.
        let any = matches!(
            self.what,
            Use::Missing | Use::Read | Use::Shown | Use::Loaded
        );
        let mut named = def.fields_named(&self.name);
        named.retain(|a| any || !a.noindex);
        named.retain(|a| self.language.is_none() || a.language == self.language);
        named
    }

    /// Whether the call can use `a`. In dialect 1 a term on a field of another type is no error,
    /// only no match.
    fn fits(&self, a: &Attribute) -> bool {
        match self.what {
            Use::Tag {
                pattern,
                empty,
                spaces,
                ..
            } => {
                // Only a tag has no spaces around it.
                let empty = empty || (spaces && a.kind == Kind::Tag && a.tokenized);
                a.kind != Kind::Numeric
                    && (!pattern || a.kind == Kind::Tag)
                    && (!empty || a.indexempty)
            }
            Use::Range => a.kind == Kind::Numeric,
            Use::Words => a.kind == Kind::Text && a.words,
            Use::EmptyText => a.kind == Kind::Text,
            Use::Missing | Use::Sort | Use::Read | Use::Shown | Use::Loaded => true,
        }
    }

    fn reads<'a>(&self, def: &'a IndexDef) -> Reads<'a> {
        let named = self.named(def);
        Reads {
            has: !named.is_empty(),
            ids: named
                .into_iter()
                .filter(|a| self.fits(a))
                .map(|a| a.identifier.as_str())
                .collect(),
        }
    }

    /// Whether the call looks for a pattern that matches the empty value, and `def` finds it there.
    fn finds_empty(&self, def: &IndexDef) -> bool {
        matches!(
            self.what,
            Use::Tag {
                any_empty: true,
                ..
            }
        ) && self
            .named(def)
            .into_iter()
            .any(|a| self.fits(a) && a.indexempty)
    }

    /// Whether the field restricts the choice among `candidates`: a loaded or shown one may not.
    fn counts(&self, candidates: &[&IndexDef]) -> bool {
        let any = |is: &dyn Fn(&Attribute) -> bool| {
            candidates
                .iter()
                .any(|def| self.named(def).into_iter().any(is))
        };
        let renamed = |a: &Attribute| a.identifier != self.name;
        match self.what {
            Use::Shown => any(&renamed),
            Use::Loaded => any(&|a| renamed(a) || a.kind == Kind::Numeric),
            _ => true,
        }
    }

    /// The name, with the hash fields it stands for if they are others and the index needs them all,
    /// and with `index_empty` if the index needs it (`empty`).
    fn label(&self, wanted: &BTreeSet<&str>, empty: bool) -> String {
        let mut label = format!("`{}`", self.name);
        if let Some(language) = &self.language {
            label.push_str(&format!(" in the language `{language}`"));
        } else if self.what != Use::Shown && wanted.iter().any(|id| *id != self.name) {
            let ids: Vec<&str> = wanted.iter().copied().collect();
            label.push_str(&format!(" (the hash fields {})", ids.join(", ")));
        }
        if empty {
            label.push_str(" with `index_empty`");
        }
        label
    }
}

/// The text fields of `def` that a word without a field is looked for in, or only the versions in
/// `language`.
fn texts<'a>(def: &'a IndexDef, language: Option<&String>) -> BTreeSet<&'a str> {
    def.attributes
        .iter()
        .filter(|a| a.kind == Kind::Text && a.words && !a.noindex)
        .filter(|a| language.is_none() || a.language.as_ref() == language)
        .map(|a| a.identifier.as_str())
        .collect()
}

/// A definition with the fields of `candidates` that have languages, to read names with.
fn versions_of(candidates: &[&IndexDef]) -> Option<IndexDef> {
    let mut names = (*candidates.first()?).clone();
    names.attributes = candidates
        .iter()
        .flat_map(|def| &def.attributes)
        .filter(|a| a.language.is_some())
        .cloned()
        .collect();
    // What one index refuses another may answer.
    names.options = 0;
    Some(names)
}

/// The argument at `i` as text.
fn word(args: &[Vec<u8>], i: usize) -> Result<String> {
    args.get(i)
        .map(|arg| String::from_utf8_lossy(arg).into_owned())
        .ok_or_else(|| Error::Syntax("Expected an argument, but none provided".to_owned()))
}

/// The argument at `i` in upper case, empty if there is none.
fn option(args: &[Vec<u8>], i: usize) -> String {
    args.get(i).map(|arg| upper(arg)).unwrap_or_default()
}

/// The dialect at `i`; one that is not a dialect is the index's to refuse.
fn dialect(args: &[Vec<u8>], i: usize) -> Result<u8> {
    Ok(word(args, i)?.parse().unwrap_or(1))
}

fn unknown(option: &str) -> Error {
    Error::Syntax(format!("Unknown argument `{option}`"))
}

impl Needs {
    fn add(&mut self, name: impl Into<String>, what: Use) {
        self.add_in(name.into(), what, None);
    }

    fn add_in(&mut self, name: String, what: Use, language: Option<String>) {
        let need = Need {
            name,
            what,
            language,
        };
        if !self.fields.contains(&need) {
            self.fields.push(need);
        }
    }

    /// Adds what the query string asks for. `in_fields`: the only fields its words are looked for in.
    fn add_query(
        &mut self,
        candidates: &[&IndexDef],
        query: &[u8],
        dialect: u8,
        params: &[(String, Vec<u8>)],
        in_fields: &[String],
    ) -> Result<()> {
        let Some(names) = versions_of(candidates) else {
            return Ok(());
        };
        let asked = asked(&names, query, dialect, params)?;
        for (name, what) in asked.fields {
            self.add(name, what);
        }
        for name in in_fields {
            self.add(name, Use::Words);
        }
        if asked.every_text && in_fields.is_empty() {
            self.every_text.push(None);
        }
        Ok(())
    }

    /// What a search needs, and the token it continues after.
    fn of_search(candidates: &[&IndexDef], args: &[Vec<u8>]) -> Result<(Needs, Option<PageToken>)> {
        let mut needs = Needs::default();
        let mut after = None;
        let (mut query_dialect, mut params) = (1, Vec::new());
        let mut in_fields = Vec::new();
        let (mut text, mut should) = (None, None);
        let strings = |words: &[Vec<u8>]| -> Vec<String> {
            words
                .iter()
                .map(|word| String::from_utf8_lossy(word).into_owned())
                .collect()
        };
        let mut i = 3;
        while i < args.len() {
            let name = option(args, i);
            i = match name.as_str() {
                "WITHSCORES" | "EXPLAINSCORE" | "WITHSORTKEYS" | "WITHCOUNT" | "VERBATIM"
                | "INORDER" | "NOCONTENT" | "PAGETOKEN" => i + 1,
                "SCORER" | "SLOP" | "LANGUAGE" | "TIMEOUT" => i + 2,
                "LIMIT" => i + 3,
                "DIALECT" => {
                    query_dialect = dialect(args, i + 1)?;
                    i + 2
                }
                "PARAMS" => {
                    let (given, next) = parse_params(args, i, !params.is_empty())?;
                    params = given;
                    next
                }
                "INKEYS" => counted(args, i, "INKEYS")?.1,
                "INFIELDS" => {
                    // A later one replaces it.
                    let (names, next) = counted(args, i, "INFIELDS")?;
                    in_fields = strings(names);
                    next
                }
                // They never limit the choice: a name that the index lacks is left as it is.
                "SUMMARIZE" | "HIGHLIGHT" => {
                    highlight::parse_clause(args, i, name == "HIGHLIGHT")?.1
                }
                "FILTER" | "RANGEFILTER" => {
                    needs.add(word(args, i + 1)?, Use::Range);
                    i + 4
                }
                "TAGFILTER" => {
                    let field = word(args, i + 1)?;
                    let (values, next) = counted(args, i + 1, "TAGFILTER")?;
                    let empty = values.iter().any(Vec::is_empty);
                    let spaces = values.iter().any(|value| value.trim_ascii().is_empty());
                    needs.add(
                        field,
                        Use::Tag {
                            pattern: false,
                            empty,
                            spaces,
                            any_empty: false,
                        },
                    );
                    next
                }
                TEXT_WORD | SHOULD_WORD => {
                    let (given, next) = parse_text(args, i, &name)?;
                    let kept = if name == TEXT_WORD {
                        &mut text
                    } else {
                        &mut should
                    };
                    *kept = Some(given);
                    next
                }
                "SORTBY" => {
                    needs.add(word(args, i + 1)?, Use::Sort);
                    let ordered = matches!(option(args, i + 2).as_str(), "ASC" | "DESC");
                    i + 2 + usize::from(ordered)
                }
                "RETURN" | RETURN_FIELDS_WORD => {
                    let (fields, next) = read_returned(args, i, &name)?;
                    for (field, _) in fields {
                        needs.add(field, Use::Shown);
                    }
                    next
                }
                "AFTERTOKEN" => {
                    after = args
                        .get(i + 1)
                        .map(|token| PageToken::from_bytes(token))
                        .transpose()?;
                    i + 2
                }
                other => return Err(unknown(other)),
            };
        }
        let query = args.get(2).map(Vec::as_slice).unwrap_or_default();
        needs.add_query(candidates, query, query_dialect, &params, &in_fields)?;
        for text in text.into_iter().chain(should) {
            // A text of stopwords only finds the documents with any version in its language,
            // whatever `in_fields` says.
            if text.fields.is_empty() && (in_fields.is_empty() || text.language.is_some()) {
                needs.every_text.push(text.language.clone());
            }
            for name in text.fields {
                needs.add_in(name, Use::Words, text.language.clone());
            }
        }
        Ok((needs, after))
    }

    /// What an aggregation needs: the fields of its query, and those that its steps read from the
    /// documents, up to the first `group_by`.
    fn of_aggregation(candidates: &[&IndexDef], args: &[Vec<u8>]) -> Result<Needs> {
        // The score is in the rows from the start, wherever `add_scores` is written. Only a reading
        // of the steps tells the option from a name or a value that is written like it.
        match Needs::of_steps(candidates, args, false)? {
            (_, true) => Ok(Needs::of_steps(candidates, args, true)?.0),
            (needs, false) => Ok(needs),
        }
    }

    /// What the aggregation needs if its rows start with their score or not (`scored`), and whether
    /// it has `add_scores`.
    fn of_steps(candidates: &[&IndexDef], args: &[Vec<u8>], scored: bool) -> Result<(Needs, bool)> {
        let mut needs = Needs::default();
        let mut add_scores = false;
        let (mut query_dialect, mut params) = (1, Vec::new());
        let mut in_fields = Vec::new();
        let mut row = RowNames::default();
        if scored {
            row.set(aggregate::SCORE.to_owned(), None);
        }
        // The names at the first `sort_by` or `limit` of the stage, where it sorts its rows
        // wherever its `sort_by` is written (`aggregate::arrange_at`).
        let mut arranged: Option<RowNames> = None;
        let has_languages = |name: &str| candidates.iter().any(|def| def.has_versions(name));
        let mut i = 3;
        while i < args.len() {
            i = match option(args, i).as_str() {
                "VERBATIM" => i + 1,
                "ADDSCORES" => {
                    add_scores = true;
                    i + 1
                }
                "SCORER" | "TIMEOUT" => i + 2,
                "LIMIT" => {
                    arranged.get_or_insert_with(|| row.clone());
                    i + 3
                }
                "DIALECT" => {
                    query_dialect = dialect(args, i + 1)?;
                    i + 2
                }
                "PARAMS" => {
                    let (given, next) = parse_params(args, i, !params.is_empty())?;
                    params = given;
                    next
                }
                "INFIELDS" => {
                    let (names, next) = counted(args, i, "INFIELDS")?;
                    in_fields = names
                        .iter()
                        .map(|name| String::from_utf8_lossy(name).into_owned())
                        .collect();
                    next
                }
                "GROUPBY" => {
                    let (names, mut next) = counted(args, i, "GROUPBY")?;
                    for name in names {
                        row.read(&mut needs, aggregate::reducer_property(name));
                    }
                    while option(args, next) == "REDUCE" {
                        let clause = aggregate::reduce_clause(args, next)?;
                        next = clause.next;
                        let by = match clause.extra {
                            aggregate::Extra::By(by, _) => Some(by),
                            _ => None,
                        };
                        for name in clause.field.into_iter().chain(by) {
                            row.read(&mut needs, name);
                        }
                    }
                    // The steps after it read the groups.
                    row.grouped = true;
                    arranged = None;
                    next
                }
                step @ ("APPLY" | "FILTER") => {
                    let source = args.get(i + 1).ok_or_else(|| unknown(step))?;
                    let expr =
                        Expr::parse_with_languages(source, &has_languages).map_err(
                            |e| match e {
                                ParseError::Syntax(why) => Error::Syntax(why),
                                ParseError::Limit(why) => invalid(why),
                            },
                        )?;
                    for name in expr.properties() {
                        row.read(&mut needs, name);
                    }
                    if step == "APPLY" && option(args, i + 2) == "AS" {
                        row.set(word(args, i + 3)?, None);
                        i + 4
                    } else {
                        i + 2
                    }
                }
                "LOAD" if option(args, i + 1) == "*" => {
                    row.all = true;
                    i + 2
                }
                "LOAD" => {
                    let (names, next) = counted(args, i, "LOAD")?;
                    let mut at = 0;
                    while let Some(name) = names.get(at) {
                        let source = aggregate::reducer_property(name);
                        needs.add(source.clone(), Use::Shown);
                        at += 1;
                        let mut shown = source.clone();
                        if option(names, at) == "AS" {
                            shown = word(names, at + 1)?;
                            at += 2;
                        }
                        row.set(shown, Some(source));
                    }
                    next
                }
                "SORTBY" => {
                    let (keys, next) = counted(args, i, "SORTBY")?;
                    let row = arranged.get_or_insert_with(|| row.clone());
                    // An order after a name has no `@`.
                    for key in keys.iter().filter(|key| key.starts_with(b"@")) {
                        row.read(&mut needs, aggregate::reducer_property(key));
                    }
                    if option(args, next) == "MAX" {
                        next + 2
                    } else {
                        next
                    }
                }
                other => return Err(unknown(other)),
            };
        }
        let query = args.get(2).map(Vec::as_slice).unwrap_or_default();
        needs.add_query(candidates, query, query_dialect, &params, &in_fields)?;
        Ok((needs, add_scores))
    }

    /// The first of `candidates`, in the order of choice, that has what the call needs and does not
    /// refuse it. `refuses` gives the error of the call on an index.
    fn choose<'a>(
        &self,
        mut candidates: Vec<&'a IndexDef>,
        prefix: &str,
        refuses: &dyn Fn(&IndexDef) -> Result<()>,
    ) -> Result<&'a IndexDef> {
        candidates.sort_by_cached_key(|def| {
            let indexed = def.attributes.iter().filter(|a| !a.noindex).count();
            (Reverse(def.priority), indexed, def.name.clone())
        });
        // Each need that counts, with all the hash fields that its name stands for, and whether one
        // of the indexes finds the empty value there.
        let needs: Vec<(&Need, BTreeSet<&str>, bool)> = self
            .fields
            .iter()
            .filter(|need| need.counts(&candidates))
            .map(|need| {
                let ids = candidates.iter().flat_map(|def| need.reads(def).ids);
                let empty = candidates.iter().any(|def| need.finds_empty(def));
                (need, ids.collect(), empty)
            })
            .collect();
        let every: Vec<(Option<&String>, BTreeSet<&str>)> = self
            .every_text
            .iter()
            .map(|language| {
                let ids = candidates
                    .iter()
                    .flat_map(|def| texts(def, language.as_ref()));
                (language.as_ref(), ids.collect())
            })
            .collect();
        // An index that has the field but cannot use it that way refuses the call, below.
        let lacks = |def: &IndexDef, (need, wanted, empty): &(&Need, BTreeSet<&str>, bool)| {
            let reads = need.reads(def);
            if !reads.has || need.what == Use::Shown {
                return !reads.has;
            }
            !reads.ids.is_empty()
                && (!reads.ids.is_superset(wanted) || (*empty && !need.finds_empty(def)))
        };
        let has_fields = |def: &IndexDef| !needs.iter().any(|need| lacks(def, need));
        let has_texts = |def: &IndexDef| {
            every
                .iter()
                .all(|(language, wanted)| texts(def, *language).is_superset(wanted))
        };
        let mut refused = None;
        let mut covering = candidates
            .iter()
            .filter(|def| has_fields(def) && has_texts(def))
            .peekable();
        if covering.peek().is_none() {
            let missing = needs
                .iter()
                .filter(|need| candidates.iter().any(|def| lacks(def, need)));
            // A field that no index has at all is the reason, whatever else is missing.
            let (nowhere, apart): (Vec<_>, Vec<_>) =
                missing.partition(|(need, ..)| !candidates.iter().any(|def| need.reads(def).has));
            let labels = |needs: &[&(&Need, BTreeSet<&str>, bool)]| -> String {
                let mut labels: Vec<String> = needs
                    .iter()
                    .map(|(n, ids, empty)| n.label(ids, *empty))
                    .collect();
                labels.sort();
                // One name can be used in several ways.
                labels.dedup();
                labels.join(", ")
            };
            if !nowhere.is_empty() {
                return Err(invalid(format!(
                    "no index over the key prefix `{prefix}` has {}",
                    labels(&nowhere)
                )));
            }
            let mut why = Vec::new();
            if !candidates.iter().any(|def| has_fields(def)) {
                why.push(format!(
                    "no single index over the key prefix `{prefix}` has {}",
                    labels(&apart)
                ));
            }
            if let Some((_, wanted)) = every.iter().find(|(language, wanted)| {
                !candidates
                    .iter()
                    .any(|def| texts(def, *language).is_superset(wanted) && has_fields(def))
            }) {
                let fields: Vec<&str> = wanted.iter().copied().collect();
                why.push(format!(
                    "a word without a field looks in every text field, and no index over the key prefix `{prefix}` that has the other fields has all of these: {}; name the field to look in",
                    fields.join(", ")
                ));
            }
            return Err(invalid(why.join("; ")));
        }
        for def in covering {
            let unfit = needs
                .iter()
                .find(|(need, ..)| need.reads(def).ids.is_empty());
            let error = match unfit {
                Some((need, ..)) => need.cannot(def),
                None => match refuses(def) {
                    Ok(()) => return Ok(def),
                    Err(error) => error,
                },
            };
            refused.get_or_insert(error);
        }
        // There was one, as `covering` was not empty.
        Err(refused.unwrap_or_else(|| registry::no_index_over(prefix)))
    }
}

impl Need {
    /// The error for the field of `def`, which has it but not as the call uses it.
    fn cannot(&self, def: &IndexDef) -> Error {
        let kind = self.named(def).first().map_or("field", |a| a.kind.name());
        let what = match self.what {
            Use::Tag { empty: true, .. } | Use::Tag { spaces: true, .. } => "for an empty value",
            Use::Tag { pattern: true, .. } => "for a pattern of a tag",
            Use::Tag { .. } => "for a tag",
            Use::Range => "for a range of numbers",
            Use::EmptyText => "for an empty text",
            _ => "for words",
        };
        let kind = kind.to_ascii_lowercase();
        invalid(format!(
            "the {kind} field `{}` of the index `{}` cannot be searched {what}",
            self.name, def.name
        ))
    }
}

/// The names a row of an aggregation has, as far as its steps have run.
#[derive(Clone, Default)]
struct RowNames {
    /// The names that steps set, each with the field a `load` took it from.
    set: Vec<(String, Option<String>)>,
    /// Whether every hash field was loaded.
    all: bool,
    /// Whether the rows are groups.
    grouped: bool,
}

impl RowNames {
    fn set(&mut self, name: String, loaded: Option<String>) {
        self.set.push((name, loaded));
    }

    /// A step reads `name`, from the document if no step before it set it.
    fn read(&self, needs: &mut Needs, name: String) {
        if self.grouped {
            return;
        }
        match self.set.iter().rev().find(|(set, _)| *set == name) {
            Some((_, Some(source))) => needs.add(source, Use::Loaded),
            Some((_, None)) => {}
            None if self.all => needs.add(name, Use::Loaded),
            None => needs.add(name, Use::Read),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::parse_create;
    use proptest::prelude::*;

    fn words(line: &str) -> Vec<Vec<u8>> {
        line.split_whitespace()
            .map(|word| word.as_bytes().to_vec())
            .collect()
    }

    /// The index `name` over `p:`; `rest` is the other options, then the fields.
    fn def(name: &str, rest: &str) -> IndexDef {
        parse_create(&words(&format!("FT.CREATE {name} PREFIX 1 p: {rest}"))).expect(rest)
    }

    fn args(command: &str, query: &str, options: &str) -> Vec<Vec<u8>> {
        let mut args = words(&format!("{command} -"));
        args.push(query.as_bytes().to_vec());
        args.extend(words(options));
        args
    }

    fn pick(defs: &[IndexDef], query: &str, options: &str) -> std::result::Result<String, String> {
        for_search(defs, "p:", &args("FT.SEARCH", query, options))
            .map(|def| def.name.clone())
            .map_err(|e| e.to_string())
    }

    /// The index for the aggregation of `*` with the words `steps`.
    fn pick_rows(defs: &[IndexDef], steps: &[&str]) -> std::result::Result<String, String> {
        let mut args = args("FT.AGGREGATE", "*", "");
        args.extend(steps.iter().map(|word| word.as_bytes().to_vec()));
        for_aggregation(defs, "p:", &args)
            .map(|def| def.name.clone())
            .map_err(|e| e.to_string())
    }

    fn named(name: &str) -> std::result::Result<String, String> {
        Ok(name.to_owned())
    }

    /// Checks that the choice fails with an error that has all of `parts`.
    fn fails(found: std::result::Result<String, String>, parts: &[&str]) {
        let error = found.expect_err("no index is chosen");
        for part in parts {
            assert!(error.contains(part), "{part:?} in {error:?}");
        }
    }

    #[test]
    fn a_covering_index_is_chosen() {
        let defs = [
            def("a", "SCHEMA cat TAG"),
            def("b", "SCHEMA cat TAG price NUMERIC title TEXT"),
            def("c", "SCHEMA cat TAG title TEXT size NUMERIC SORTABLE"),
        ];
        assert_eq!(pick(&defs, "@cat:{x}", ""), named("a"));
        for query in [
            "@cat:{x} @price:[1 2]",
            "@cat:{x} | (-@price:[1 2])",
            "@cat:{\"a @size\"} @price:[1 2]",
        ] {
            assert_eq!(pick(&defs, query, "DIALECT 2"), named("b"), "{query}");
        }
        assert_eq!(pick(&defs, "@cat:{x}", "FILTER price 1 2"), named("b"));
        assert_eq!(pick(&defs, "", "RANGEFILTER price 1 2"), named("b"));
        assert_eq!(pick(&defs, "", "TAGFILTER cat 2 x y"), named("a"));
        assert_eq!(pick(&defs, "", "TEXTQUERY red 1 title 0"), named("b"));
        assert_eq!(pick(&defs, "@cat:{x}", "SORTBY size DESC"), named("c"));
        assert_eq!(pick(&defs, "red", "INFIELDS 1 title"), named("b"));
        let rows = |steps: &[&str]| pick_rows(&defs, steps);
        assert_eq!(rows(&["GROUPBY", "1", "@price"]), named("b"));
        let sum = [
            "GROUPBY", "1", "@cat", "REDUCE", "SUM", "1", "@size", "AS", "n", "SORTBY", "1", "@n",
        ];
        assert_eq!(rows(&sum), named("c"));
        assert_eq!(rows(&["APPLY", "@size + 1", "AS", "n"]), named("c"));
        assert_eq!(rows(&["SORTBY", "2", "@size", "ASC"]), named("c"));
        // What a step set is not read from the index.
        let own = ["APPLY", "1", "AS", "size", "SORTBY", "1", "@size"];
        assert_eq!(rows(&own), named("a"));
    }

    #[test]
    fn a_loaded_number_is_read_as_a_number() {
        let defs = [
            def("a", "SCHEMA cat TAG"),
            def("b", "SCHEMA cat TAG price NUMERIC"),
        ];
        let rows = |steps: &[&str]| pick_rows(&defs, steps);
        assert_eq!(rows(&["LOAD", "1", "@price"]), named("a"));
        for load in [&["LOAD", "1", "@price"][..], &["LOAD", "*"]] {
            let sorted = [load, &["SORTBY", "1", "@price"]].concat();
            assert_eq!(rows(&sorted), named("b"));
        }
        assert_eq!(
            rows(&["LOAD", "1", "@other", "SORTBY", "1", "@other"]),
            named("a"),
            "no index declares it"
        );
    }

    #[test]
    fn a_sort_reads_the_names_of_the_first_sort_or_limit() {
        let defs = [
            def("a", "PRIORITY 1 SCHEMA cat TAG"),
            def("b", "SCHEMA cat TAG price NUMERIC"),
        ];
        let rows = |steps: &str| {
            let steps: Vec<&str> = steps.split(' ').collect();
            pick_rows(&defs, &steps)
        };
        let set = "APPLY 1 AS price";
        let sort = "SORTBY 1 @price";
        // The rows are sorted at the `limit`, before the step that sets the name.
        assert_eq!(rows(&format!("LOAD * LIMIT 0 2 {set} {sort}")), named("b"));
        assert_eq!(rows(&format!("LIMIT 0 2 {set} {sort}")), named("b"));
        assert_eq!(rows(&format!("LOAD * {set} LIMIT 0 2 {sort}")), named("a"));
        // The score is there from the start, wherever `add_scores` is written.
        for steps in [
            "LIMIT 0 3 ADDSCORES SORTBY 2 @__score DESC",
            "SORTBY 2 @__score DESC ADDSCORES",
        ] {
            assert_eq!(rows(steps), named("a"), "{steps}");
            assert_eq!(
                pick_rows(&defs[1..], &steps.split(' ').collect::<Vec<_>>()),
                named("b")
            );
        }
        fails(rows("LOAD 1 @addscores SORTBY 1 @__score"), &["`__score`"]);
        // The groups are a stage of their own.
        let group = "GROUPBY 1 @cat REDUCE COUNT 0 AS price";
        assert_eq!(rows(&format!("LIMIT 0 2 {group} {sort}")), named("a"));
    }

    #[test]
    fn priority_then_fewer_fields_then_name_decide() {
        let mut defs = vec![
            def("d", "SCHEMA cat TAG a TAG"),
            def("c", "SCHEMA cat TAG x TAG NOINDEX"),
            def("b", "SCHEMA cat TAG"),
        ];
        assert_eq!(pick(&defs, "@cat:{x}", ""), named("b"), "the name");
        defs.pop();
        assert_eq!(pick(&defs, "@cat:{x}", ""), named("c"), "fewer fields");
        defs.push(def("z", "PRIORITY 2 SCHEMA cat TAG a TAG b TAG"));
        defs.push(def("y", "PRIORITY -1 SCHEMA cat TAG"));
        assert_eq!(pick(&defs, "@cat:{x}", ""), named("z"), "the priority");
        defs.retain(|def| def.name == "y" || def.name == "d");
        assert_eq!(pick(&defs, "@cat:{x}", ""), named("d"), "0 is above -1");
    }

    #[test]
    fn an_index_with_a_filter_is_never_chosen() {
        let part = def("part", "PRIORITY 9 FILTER @cat=='x' SCHEMA cat TAG");
        let whole = def("whole", "SCHEMA cat TAG b TAG");
        assert_eq!(pick(&[part.clone(), whole], "@cat:{x}", ""), named("whole"));
        fails(pick(&[part], "@cat:{x}", ""), &["`p:`", "`filter`"]);
    }

    #[test]
    fn an_index_over_other_prefixes_is_never_chosen() {
        let over = |prefixes: &str| {
            parse_create(&words(&format!("FT.CREATE i {prefixes} SCHEMA cat TAG"))).unwrap()
        };
        for prefixes in ["", "PREFIX 1 p", "PREFIX 1 p:a", "PREFIX 2 p: q:"] {
            fails(pick(&[over(prefixes)], "*", ""), &["no such index", "`p:`"]);
        }
        let every_key = [over("")];
        let args = args("FT.SEARCH", "*", "");
        assert!(
            for_search(&every_key, "", &args).is_ok(),
            "the empty prefix"
        );
    }

    #[test]
    fn a_word_without_a_field_needs_every_text_field() {
        let mut defs = vec![
            def("a", "PRIORITY 1 SCHEMA title TEXT"),
            def("b", "SCHEMA title TEXT body TEXT old TEXT NOINDEX"),
        ];
        for query in [
            "red",
            "the",
            "re*",
            "*ed",
            "%red%",
            "\"red hat\"",
            "(red | @title:x)",
        ] {
            assert_eq!(pick(&defs, query, ""), named("b"), "{query}");
        }
        assert_eq!(pick(&defs, "red hat", "SLOP 1"), named("b"));
        assert_eq!(pick(&defs, "", "TEXTQUERY red 0 0"), named("b"));
        for query in ["@title:red", "@title:(red | \"red hat\")", "*"] {
            assert_eq!(pick(&defs, query, "DIALECT 2"), named("a"), "{query}");
        }
        assert_eq!(pick(&defs, "red", "INFIELDS 1 title"), named("a"));
        defs.push(def("c", "SCHEMA title TEXT note TEXT"));
        fails(
            pick(&defs, "red", ""),
            &["body, note, title", "name the field"],
        );
    }

    #[test]
    fn a_language_counts_only_where_the_index_has_it() {
        let en = "SCHEMA text TEXT LANGUAGEVERSIONS 1 en english";
        let both = "SCHEMA text TEXT LANGUAGEVERSIONS 2 en english es standard";
        let defs = [def("en", &format!("PRIORITY 1 {en}")), def("both", both)];
        assert_eq!(pick(&defs, "@text.en:shoes", ""), named("en"));
        assert_eq!(pick(&defs, "@text.es:shoes", ""), named("both"));
        // The name of the field is all its versions, and a word looks in all the fields.
        for query in ["@text:shoes", "shoes", "@text.en|text:shoes"] {
            assert_eq!(pick(&defs, query, ""), named("both"), "{query}");
        }
        fails(pick(&defs, "@text.fr:shoes", ""), &["`text.fr`"]);
        assert_eq!(pick(&defs, "", "TEXTQUERY red 1 text 0"), named("both"));
        let text = |language: &str, fields: &str| {
            let options = format!("TEXTQUERY red {fields} 2 LANGUAGE {language}");
            pick(&defs, "", &options)
        };
        assert_eq!(text("en", "1 text"), named("en"));
        assert_eq!(text("es", "1 text"), named("both"));
        fails(text("fr", "1 text"), &["`text` in the language `fr`"]);
        fails(text("fr", "0"), &["`fr`"]);
        assert_eq!(text("en", "0"), named("en"));
        assert_eq!(pick_rows(&defs, &["LOAD", "1", "@text.es"]), named("en"));
        let versions = |name: &str, rest: &str| def(name, &format!("SCHEMA {rest}"));
        let two = [
            versions("a", "title TEXT LANGUAGEVERSIONS 1 en english"),
            versions(
                "b",
                "title TEXT LANGUAGEVERSIONS 1 en english body TEXT LANGUAGEVERSIONS 1 en english",
            ),
        ];
        assert_eq!(pick(&two, "", "TEXTQUERY red 0 2 LANGUAGE en"), named("b"));
        // One index reads the versions, the other the plain field: neither finds all.
        let apart = [def("en", en), def("plain", "SCHEMA text TEXT")];
        fails(pick(&apart, "@text:shoes", ""), &["`text`", "text.en"]);
        assert_eq!(pick(&apart, "@text.en:shoes", ""), named("en"));
    }

    #[test]
    fn the_fields_of_should_are_needed() {
        let en = "title TEXT LANGUAGEVERSIONS 1 en english";
        let defs = [
            def("a", "PRIORITY 1 SCHEMA title TEXT"),
            def("b", "SCHEMA title TEXT body TEXT"),
        ];
        let title = "TEXTQUERY red 1 title 0";
        assert_eq!(pick(&defs, "", title), named("a"));
        for (fields, found) in [("1 title", "a"), ("1 body", "b"), ("0", "b")] {
            let should = format!("SHOULDQUERY hat {fields} 0");
            assert_eq!(pick(&defs, "", &should), named(found), "{should}");
            // Next to a text, in any order, both are read.
            for options in [format!("{title} {should}"), format!("{should} {title}")] {
                assert_eq!(pick(&defs, "", &options), named(found), "{options}");
            }
        }
        let options = format!("INFIELDS 1 title {title} SHOULDQUERY hat 0 0");
        assert_eq!(pick(&defs, "", &options), named("a"));
        fails(pick(&defs, "", "SHOULDQUERY hat 1 nope 0"), &["`nope`"]);
        let versions = [
            def("en", &format!("PRIORITY 1 SCHEMA {en}")),
            def(
                "es",
                &format!("SCHEMA {en} es standard").replace("1 en", "2 en"),
            ),
        ];
        let should = |language: &str| {
            let options = format!("SHOULDQUERY hat 1 title 2 LANGUAGE {language}");
            pick(&versions, "", &options)
        };
        assert_eq!(should("en"), named("en"));
        assert_eq!(should("es"), named("es"));
        fails(should("fr"), &["`title` in the language `fr`"]);
    }

    #[test]
    fn an_expression_reads_a_version() {
        let defs = [
            def("a", "SCHEMA cat TAG text TEXT SORTABLE"),
            def(
                "b",
                "SCHEMA cat TAG text TEXT LANGUAGEVERSIONS 1 pt-br standard SORTABLE",
            ),
        ];
        let upper = ["APPLY", "upper(@text.pt-br)", "AS", "u"];
        assert_eq!(pick_rows(&defs, &upper), named("b"));
        let loaded = [&["LOAD", "1", "@text.pt-br"][..], &upper].concat();
        assert_eq!(pick_rows(&defs, &loaded), named("b"));
    }

    #[test]
    fn an_index_that_refuses_the_call_is_passed_over() {
        let phrases = [
            def("a", "PRIORITY 1 NOOFFSETS SCHEMA title TEXT"),
            def("b", "SCHEMA title TEXT n TAG"),
        ];
        assert_eq!(pick(&phrases, "@title:red", ""), named("a"));
        assert_eq!(pick(&phrases, "@title:\"red hat\"", ""), named("b"));
        fails(
            pick(&phrases[..1], "@title:\"red hat\"", ""),
            &["no_offsets"],
        );
        // Another type, also in dialect 1, where an index finds nothing and tells no error.
        let types = [
            def("a", "PRIORITY 1 SCHEMA f NUMERIC"),
            def("b", "SCHEMA f TAG"),
            def("c", "PRIORITY -1 SCHEMA f TEXT"),
        ];
        for dialect in 1..=4 {
            let options = format!("DIALECT {dialect}");
            assert_eq!(pick(&types, "@f:{x}", &options), named("b"));
            assert_eq!(pick(&types, "@f:{x*}", &options), named("b"));
            assert_eq!(pick(&types, "@f:[1 2]", &options), named("a"));
            assert_eq!(pick(&types, "@f:x", &options), named("c"));
            // The error is that of the first in the order.
            fails(
                pick(&types[..1], "@f:{x}", &options),
                &["`f`", "`a`", "numeric", "for a tag"],
            );
        }
        fails(pick(&types[1..], "*", "FILTER f 1 2"), &["`b`", "range"]);
        let empty = [
            def("a", "SCHEMA f TAG"),
            def("b", "PRIORITY -1 SCHEMA f TAG INDEXEMPTY INDEXMISSING"),
        ];
        // With a sort an index without `index_empty` finds nothing and tells no error.
        let sorted = "SORTBY f DIALECT 2";
        assert_eq!(pick(&empty, "@f:{\"\"}", sorted), named("b"));
        assert_eq!(pick(&empty, "ismissing(@f)", sorted), named("b"));
        fails(pick(&empty, "(@f:{x}", ""), &["Syntax error"]);
        // Spaces are an empty tag, and a text as any other.
        let mut filter = args("FT.SEARCH", "", "TAGFILTER f 2");
        filter.extend([b"red".to_vec(), b" ".to_vec()]);
        let text = [def("t", "SCHEMA f TEXT")];
        let picked = |defs: &[IndexDef]| {
            for_search(defs, "p:", &filter)
                .map(|def| def.name.clone())
                .map_err(|e| e.to_string())
        };
        assert_eq!(picked(&text), named("t"));
        assert_eq!(picked(&empty), named("b"));
        fails(picked(&empty[..1]), &["`f`", "for an empty value"]);
        // A pattern that matches the empty value, which `a` alone does not find.
        for query in ["@f:{w'*'}", "-@f:{w'*'}"] {
            assert_eq!(pick(&empty, query, "DIALECT 2"), named("b"), "{query}");
        }
        assert_eq!(pick(&empty[..1], "@f:{w'*'}", "DIALECT 2"), named("a"));
        assert_eq!(pick(&empty, "@f:{w'x*'}", "DIALECT 2"), named("a"));
        let apart = [
            def("a", "SCHEMA f TAG g TAG"),
            def("b", "SCHEMA f TAG INDEXEMPTY"),
        ];
        fails(
            pick(&apart, "@f:{w'*'} @g:{x}", "DIALECT 2"),
            &["`f` with `index_empty`, `g`"],
        );
    }

    #[test]
    fn a_returned_alias_needs_its_index() {
        let defs = [
            def("a", "SCHEMA cat TAG"),
            def("b", "SCHEMA cat TAG long_name AS short TEXT"),
        ];
        assert_eq!(pick(&defs, "*", "RETURN 2 cat long_name"), named("a"));
        assert_eq!(pick(&defs, "*", "RETURN 1 short"), named("b"));
        assert_eq!(pick(&defs, "*", "RETURN 3 cat AS short"), named("a"));
        let named_as =
            |field: &str| pick(&defs, "*", &format!("RETURNFIELDS 6 {field} 1 as as 1 x"));
        assert_eq!(named_as("long_name"), named("a"));
        assert_eq!(named_as("short"), named("b"));
        assert_eq!(pick_rows(&defs, &["LOAD", "1", "@short"]), named("b"));
        assert_eq!(pick_rows(&defs, &["LOAD", "1", "@other"]), named("a"));
        // One name for two hash fields: neither index reads what the other does.
        let two = [def("a", "SCHEMA x AS f TAG"), def("b", "SCHEMA y AS f TAG")];
        fails(pick(&two, "@f:{v}", ""), &["`f`", "x, y"]);
        // Either can show its own.
        let two = [
            def("a", "SCHEMA cat TAG x AS f TAG"),
            def("b", "SCHEMA cat TAG y AS f TAG"),
        ];
        assert_eq!(pick(&two, "*", "RETURN 1 f"), named("a"));
        assert_eq!(pick_rows(&two, &["LOAD", "1", "@f"]), named("a"));
        fails(pick(&two, "*", "RETURN 1 f SORTBY f"), &["`f`", "x, y"]);
        // The error names no hash fields for a name that is only shown.
        let error = |options: &str| {
            let one = def("c", "SCHEMA cat TAG only TAG");
            let defs = [two[0].clone(), two[1].clone(), one];
            pick(&defs, "@only:{v}", options).unwrap_err()
        };
        let expected = "no single index over the key prefix `p:` has `f`, `only`";
        assert_eq!(error("RETURN 1 f"), expected);
    }

    #[test]
    fn a_highlight_or_summary_never_limits_the_choice() {
        let defs = [
            def("a", "SCHEMA x TAG"),
            def("b", "SCHEMA x TAG long_name AS short TEXT"),
            def("c", "SCHEMA x TAG text TEXT LANGUAGEVERSIONS 1 en english"),
        ];
        for option in ["HIGHLIGHT", "SUMMARIZE"] {
            for field in ["short", "long_name", "text", "text.en", "nope"] {
                let options = format!("{option} FIELDS 1 {field}");
                assert_eq!(pick(&defs, "@x:{v}", &options), named("a"), "{options}");
            }
        }
        let returned = "RETURN 1 short HIGHLIGHT FIELDS 1 short";
        assert_eq!(pick(&defs, "@x:{v}", returned), named("b"));
    }

    #[test]
    fn an_unknown_field_is_an_error_in_every_dialect() {
        let defs = [
            def("a", "SCHEMA cat TAG title TEXT hidden TAG NOINDEX"),
            def("b", "PRIORITY 1 SCHEMA cat TAG title TEXT n NUMERIC"),
        ];
        for dialect in 1..=4 {
            for (query, options) in [
                ("@nope:{x}", ""),
                ("@nope:[1 2]", ""),
                ("@nope:x", ""),
                ("@cat:{x} (@title:y | -@nope:{x})", ""),
                ("@title|nope:x", ""),
                ("*", "FILTER nope 1 2"),
                ("red", "INFIELDS 2 title nope"),
                ("*", "SORTBY nope"),
                ("", "TAGFILTER nope 1 x"),
                ("", "TEXTQUERY x 1 nope 0"),
            ] {
                let found = pick(&defs, query, &format!("{options} DIALECT {dialect}"));
                fails(found, &["no index", "`nope`"]);
            }
            // A field that is not indexed would match nothing.
            let hidden = pick(&defs, "@hidden:{x}", &format!("DIALECT {dialect}"));
            fails(hidden, &["`hidden`"]);
        }
        fails(pick_rows(&defs, &["GROUPBY", "1", "@nope"]), &["`nope`"]);
    }

    #[test]
    fn the_error_names_the_missing_fields() {
        let defs = [
            def("a", "SCHEMA cat TAG x TAG"),
            def("b", "SCHEMA cat TAG y TAG z NUMERIC"),
        ];
        let query = "@cat:{v} @x:{v} @y:{v}";
        let error = pick(&defs, query, "SORTBY z DIALECT 2").unwrap_err();
        assert_eq!(
            error,
            "no single index over the key prefix `p:` has `x`, `y`, `z`"
        );
        assert_eq!(
            pick(&defs, "@x:{v} @z:[1 2]", "SORTBY z").unwrap_err(),
            "no single index over the key prefix `p:` has `x`, `z`"
        );
        // A field that is nowhere is the reason.
        assert_eq!(
            pick(&defs, "@x:{v} @y:{v} @gone:{v}", "").unwrap_err(),
            "no index over the key prefix `p:` has `gone`"
        );
    }

    proptest! {
        #[test]
        fn the_order_of_the_definitions_does_not_matter(
            shapes in prop::collection::vec((-1i32..2, 1usize..16, any::<bool>()), 1..6),
            query in prop::sample::select(vec![
                "*", "@a:{x}", "@b:{x} @c:[1 2]", "red", "@d:red", "@a:{x} @d:\"a b\"", "@gone:{x}",
            ]),
            turn in 0usize..6,
        ) {
            let fields = ["a TAG", "b TAG", "c NUMERIC", "d TEXT"];
            let defs: Vec<IndexDef> = shapes
                .iter()
                .enumerate()
                .map(|(i, (priority, held, offsets))| {
                    let held: Vec<&str> = (0..4)
                        .filter(|field| held & (1 << field) != 0)
                        .map(|field| fields[field])
                        .collect();
                    let offsets = if *offsets { "" } else { "NOOFFSETS" };
                    let rest = format!("PRIORITY {priority} {offsets} SCHEMA {}", held.join(" "));
                    def(&format!("i{i}"), &rest)
                })
                .collect();
            let first = pick(&defs, query, "");
            let mut other = defs.clone();
            other.rotate_left(turn % defs.len());
            prop_assert_eq!(&pick(&other, query, ""), &first);
            other.reverse();
            prop_assert_eq!(&pick(&other, query, ""), &first);
        }
    }
}

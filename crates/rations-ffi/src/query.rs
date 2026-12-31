//! The requests of search, aggregation and cursor operations of `rations_call`, read into the
//! library's typed options.
//!
//! The layouts are listed in `rations.h` and in [`call`](crate::call). Every read is checked
//! (see [`request`](crate::request)); a count is never used to allocate before its items were
//! read.

use std::time::Duration;

use rations::engine::{
    AggregateOptions, FieldFilter, Highlight, Reduce, SearchOptions, Summarize, TextQuery,
};
use rations::query::Order;
use rations::search::PageToken;

use crate::analyzer;
use crate::call::{many, optional};
use crate::request::Reader;

/// Flag bits of a search request.
mod search_flag {
    pub const NO_CONTENT: u16 = 1 << 0;
    pub const WITH_SCORES: u16 = 1 << 1;
    pub const EXPLAIN_SCORE: u16 = 1 << 2;
    pub const WITH_SORT_KEYS: u16 = 1 << 3;
    pub const VERBATIM: u16 = 1 << 4;
    pub const IN_ORDER: u16 = 1 << 5;
    pub const WITH_PAGE_TOKEN: u16 = 1 << 6;
    pub const ALL: u16 = (1 << 7) - 1;
}

/// Flag bits of an aggregate request.
mod aggregate_flag {
    pub const VERBATIM: u8 = 1 << 0;
    pub const ADD_SCORES: u8 = 1 << 1;
    pub const ALL: u8 = (1 << 2) - 1;
}

/// The kinds of step of an aggregate request.
mod step {
    pub const LOAD: u8 = 0;
    pub const GROUP_BY: u8 = 1;
    pub const APPLY: u8 = 2;
    pub const FILTER: u8 = 3;
    pub const SORT_BY: u8 = 4;
    pub const LIMIT: u8 = 5;
}

/// What a search or an aggregation runs on.
pub(crate) enum Target<'a> {
    /// This index, by its name or an alias.
    Index(&'a str),
    /// The index that the engine picks for the keys under this prefix.
    Prefix(&'a str),
}

/// Reads a target: `u8` 0 and an index, or 1 and a key prefix.
fn target<'a>(reader: &mut Reader<'a>) -> Result<Target<'a>, String> {
    match reader.u8()? {
        0 => Ok(Target::Index(reader.str()?)),
        1 => Ok(Target::Prefix(reader.str()?)),
        other => Err(format!("unknown kind of target {other}")),
    }
}

/// A search request: the target, the query and the options.
pub(crate) struct Search<'a> {
    pub target: Target<'a>,
    pub query: &'a str,
    pub options: SearchOptions,
}

/// An aggregate request: the target, the query and the steps with their options.
pub(crate) struct Aggregate<'a> {
    pub target: Target<'a>,
    pub query: &'a str,
    pub options: AggregateOptions,
}

fn order(reader: &mut Reader<'_>) -> Result<Order, String> {
    match reader.u8()? {
        0 => Ok(Order::Asc),
        1 => Ok(Order::Desc),
        other => Err(format!("unknown sort order {other}")),
    }
}

fn size(n: u64, what: &str) -> Result<usize, String> {
    usize::try_from(n).map_err(|_| format!("{what} is too big"))
}

/// A bound of a numeric filter: `u8` 0 for none, 1 and an `f64` for inclusive, 2 and an `f64`
/// for exclusive; written the way the library reads a bound.
fn bound(reader: &mut Reader<'_>, unbounded: &str) -> Result<String, String> {
    let kind = reader.u8()?;
    if kind == 0 {
        return Ok(unbounded.to_owned());
    }
    if kind > 2 {
        return Err(format!("unknown bound kind {kind}"));
    }
    let x = reader.f64()?;
    if x.is_nan() {
        return Err("a bound is not a number".to_owned());
    }
    Ok(if kind == 1 {
        x.to_string()
    } else {
        format!("({x}")
    })
}

fn dialect(reader: &mut Reader<'_>) -> Result<Option<u8>, String> {
    optional(reader, |r| {
        let n = r.u32()?;
        u8::try_from(n).map_err(|_| format!("dialect {n} is not supported"))
    })
}

fn params<'a>(reader: &mut Reader<'a>) -> Result<Vec<(&'a str, &'a str)>, String> {
    many(reader, |r| Ok((r.str()?, r.str()?)))
}

/// A typed filter: `u8` 0 and a field and n x value, or `u8` 1 and a field, a min and a max bound.
fn field_filter(reader: &mut Reader<'_>) -> Result<FieldFilter, String> {
    Ok(match reader.u8()? {
        0 => FieldFilter::Tag {
            field: reader.str()?.to_owned(),
            values: many(reader, |r| r.str().map(str::to_owned))?,
        },
        1 => FieldFilter::Range {
            field: reader.str()?.to_owned(),
            min: bound(reader, "-inf")?,
            max: bound(reader, "+inf")?,
        },
        other => return Err(format!("unknown filter kind {other}")),
    })
}

/// A text: words; n x field; opt which analyzer; opt language.
fn text_query(reader: &mut Reader<'_>) -> Result<TextQuery, String> {
    Ok(TextQuery {
        words: reader.str()?.to_owned(),
        fields: many(reader, |r| r.str().map(str::to_owned))?,
        analyzer: optional(reader, analyzer::reference)?,
        language: optional(reader, |r| r.str().map(str::to_owned))?,
    })
}

/// Reads a search request: a target; query; `u16` flags; opt limit (`u64` offset, `u64` count);
/// opt sort (field, `u8` order); n x return field (name, alias); scorer; n x in field; n x in
/// key; n x filter (field, min bound, max bound); n x param (name, value); opt `u32` dialect;
/// opt `u32` slop; language; opt `u64` timeout in ms; opt summarize; opt highlight; opt page
/// token to continue after (bytes); n x typed filter; opt text; opt text of should words.
pub(crate) fn search<'a>(reader: &mut Reader<'a>) -> Result<Search<'a>, String> {
    let (target, query) = (target(reader)?, reader.str()?);
    let flags = reader.u16()?;
    if flags & !search_flag::ALL != 0 {
        return Err(format!("unknown search flags {flags:#06x}"));
    }
    let mut options = SearchOptions::new();
    if flags & search_flag::NO_CONTENT != 0 {
        options = options.no_content();
    }
    // An explanation comes with the scores.
    if flags & search_flag::EXPLAIN_SCORE != 0 {
        options = options.explain_score();
    } else if flags & search_flag::WITH_SCORES != 0 {
        options = options.with_scores();
    }
    if flags & search_flag::WITH_SORT_KEYS != 0 {
        options = options.with_sort_keys();
    }
    if flags & search_flag::VERBATIM != 0 {
        options = options.verbatim();
    }
    if flags & search_flag::IN_ORDER != 0 {
        options = options.in_order();
    }
    if flags & search_flag::WITH_PAGE_TOKEN != 0 {
        options = options.with_page_token();
    }
    if let Some((offset, count)) = optional(reader, |r| Ok((r.u64()?, r.u64()?)))? {
        options = options.limit(size(offset, "an offset")?, size(count, "a count")?);
    }
    if let Some((field, direction)) = optional(reader, |r| Ok((r.str()?, order(r)?)))? {
        options = options.sort_by(field, direction);
    }
    let returned = many(reader, |r| Ok((r.str()?, r.str()?)))?;
    // The library has two forms of return fields: some fields, or one field under another name.
    match returned.as_slice() {
        [] => {}
        [(field, alias)] if !alias.is_empty() => options = options.return_as(field, alias),
        all if all.iter().all(|(_, alias)| alias.is_empty()) => {
            let names: Vec<&str> = all.iter().map(|(name, _)| *name).collect();
            options = options.return_fields(&names);
        }
        _ => return Err("a return list names an alias for one field only".to_owned()),
    }
    let scorer = reader.str()?;
    if !scorer.is_empty() {
        options = options.scorer(scorer);
    }
    let in_fields = many(reader, |r| r.str())?;
    if !in_fields.is_empty() {
        options = options.in_fields(&in_fields);
    }
    let in_keys = many(reader, |r| r.str())?;
    if !in_keys.is_empty() {
        options = options.in_keys(&in_keys);
    }
    for (field, min, max) in many(reader, |r| {
        Ok((r.str()?, bound(r, "-inf")?, bound(r, "+inf")?))
    })? {
        options = options.filter(field, &min, &max);
    }
    let named = params(reader)?;
    if !named.is_empty() {
        options = options.params(&named);
    }
    if let Some(dialect) = dialect(reader)? {
        options = options.dialect(dialect);
    }
    if let Some(slop) = optional(reader, |r| r.u32())? {
        options = options.slop(slop);
    }
    let language = reader.str()?;
    if !language.is_empty() {
        options = options.language(language);
    }
    if let Some(ms) = optional(reader, |r| r.u64())? {
        options = options.timeout_ms(ms);
    }
    if let Some(summarize) = optional(reader, |r| {
        Ok(Summarize {
            fields: many(r, |r| r.str().map(str::to_owned))?,
            frags: optional(r, |r| r.u32())?,
            len: optional(r, |r| r.u32())?,
            separator: optional(r, |r| r.str().map(str::to_owned))?,
        })
    })? {
        options = options.summarize_with(summarize);
    }
    if let Some(highlight) = optional(reader, |r| {
        Ok(Highlight {
            fields: many(r, |r| r.str().map(str::to_owned))?,
            open: r.str()?.to_owned(),
            close: r.str()?.to_owned(),
        })
    })? {
        options = options.highlight_with(highlight);
    }
    if let Some(token) = optional(reader, |r| r.bytes())? {
        let token = PageToken::from_bytes(token).map_err(|error| error.to_string())?;
        options = options.after(&token);
    }
    let filters = many(reader, field_filter)?;
    if !filters.is_empty() {
        options = options.filters(filters);
    }
    if let Some(text) = optional(reader, text_query)? {
        options = options.text(text);
    }
    if let Some(should) = optional(reader, text_query)? {
        options = options.should(should);
    }
    Ok(Search {
        target,
        query,
        options,
    })
}

fn reducer(reader: &mut Reader<'_>) -> Result<Reduce, String> {
    let function = reader.str()?;
    let args = many(reader, |r| r.str())?;
    let alias = reader.str()?;
    let reduce = Reduce::new(function, &args);
    Ok(if alias.is_empty() {
        reduce
    } else {
        reduce.alias(alias)
    })
}

/// Reads one step and adds it to `options`.
fn apply_step(
    reader: &mut Reader<'_>,
    options: AggregateOptions,
) -> Result<AggregateOptions, String> {
    Ok(match reader.u8()? {
        step::LOAD => {
            // A mode: 0 the listed fields (name, alias), 1 every field.
            match reader.u8()? {
                0 => {
                    let fields = many(reader, |r| Ok((r.str()?, r.str()?)))?;
                    // A run of fields with no alias is one load; a field with an alias is its
                    // own, in the order given.
                    let mut options = options;
                    let mut run: Vec<&str> = Vec::new();
                    for (name, alias) in fields {
                        if alias.is_empty() {
                            run.push(name);
                            continue;
                        }
                        if !run.is_empty() {
                            options = options.load(&run);
                            run.clear();
                        }
                        options = options.load_as(name, alias);
                    }
                    if !run.is_empty() {
                        options = options.load(&run);
                    }
                    options
                }
                1 => options.load_all(),
                other => return Err(format!("unknown load mode {other}")),
            }
        }
        step::GROUP_BY => {
            let fields = many(reader, |r| r.str())?;
            let reducers = many(reader, reducer)?;
            options.group_by(&fields, &reducers)
        }
        step::APPLY => {
            let (expression, name) = (reader.str()?, reader.str()?);
            options.apply(expression, name)
        }
        step::FILTER => options.filter(reader.str()?),
        step::SORT_BY => {
            let keys = many(reader, |r| Ok((r.str()?, order(r)?)))?;
            let max = optional(reader, |r| r.u64())?
                .map(|max| size(max, "a maximum"))
                .transpose()?;
            options.sort_by(&keys, max)
        }
        step::LIMIT => {
            let (offset, count) = (reader.u64()?, reader.u64()?);
            options.limit(size(offset, "an offset")?, size(count, "a count")?)
        }
        other => return Err(format!("unknown aggregation step {other}")),
    })
}

/// Reads an aggregate request: a target; query; `u8` flags; opt `u32` dialect; n x param (name,
/// value); opt `u64` timeout in ms; n x in-field name; n x step (a `u8` kind, then its fields).
pub(crate) fn aggregate<'a>(reader: &mut Reader<'a>) -> Result<Aggregate<'a>, String> {
    let (target, query) = (target(reader)?, reader.str()?);
    let flags = reader.u8()?;
    if flags & !aggregate_flag::ALL != 0 {
        return Err(format!("unknown aggregation flags {flags:#04x}"));
    }
    let mut options = AggregateOptions::new();
    if flags & aggregate_flag::VERBATIM != 0 {
        options = options.verbatim();
    }
    if flags & aggregate_flag::ADD_SCORES != 0 {
        options = options.add_scores();
    }
    if let Some(dialect) = dialect(reader)? {
        options = options.dialect(dialect);
    }
    let named = params(reader)?;
    if !named.is_empty() {
        options = options.params(&named);
    }
    if let Some(ms) = optional(reader, |r| r.u64())? {
        options = options.timeout_ms(ms);
    }
    let in_fields = many(reader, |r| r.str())?;
    if !in_fields.is_empty() {
        options = options.in_fields(&in_fields);
    }
    let steps = reader.count()?;
    for _ in 0..steps {
        options = apply_step(reader, options)?;
    }
    Ok(Aggregate {
        target,
        query,
        options,
    })
}

/// What a cursor is opened with, after the aggregate request: opt `u32` rows in a batch, opt
/// `u32` idle time in ms.
pub(crate) fn cursor_options(
    reader: &mut Reader<'_>,
) -> Result<(Option<usize>, Option<Duration>), String> {
    let count = optional(reader, |r| r.u32())?.map(|n| n as usize);
    let max_idle = optional(reader, |r| r.u32())?.map(|ms| Duration::from_millis(u64::from(ms)));
    Ok((count, max_idle))
}

//! The typed calls of the C API in safe Rust: an operation number and a binary request in, a
//! binary reply out.
//!
//! A request is built from the primitives of [`request`](crate::request) (`u8`, `u32`, `u64`,
//! `i64`, `f64`, and "bytes": a `u32` length and the data; a "string" is bytes that are UTF-8).
//! Each operation reads its own layout, listed in `rations.h` and below. The reply is the one
//! [`reply`] documents (tag byte, then payload). An operation number that is
//! not in the table, a request that is too short and a request with bytes left over are errors.
//!
//! | op | operation | request | reply |
//! |---|---|---|---|
//! | 100 | `hash_set` | key; `u32` n; n x (field, value bytes) | integer: fields added |
//! | 101 | `hash_get` | key; field | bytes, or nil |
//! | 102 | `hash_get_many` | key; `u32` n; n fields | nullable list |
//! | 103 | `hash_get_all` | key | pairs |
//! | 104 | `hash_remove` | key; `u32` n; n fields | integer: fields removed |
//! | 105 | `hash_set_if_absent` | key; field; value bytes | integer: 1 set, 0 not |
//! | 106 | `hash_has` | key; field | integer: 1 or 0 |
//! | 107 | `hash_len` | key | integer |
//! | 108 | `hash_field_names` | key | list |
//! | 109 | `hash_field_values` | key | list |
//! | 110 | `hash_field_len` | key; field | integer |
//! | 111 | `hash_increment` | key; field; `i64` by | integer: the new value |
//! | 112 | `hash_increment_float` | key; field; `f64` by | bytes: the new value as text |
//! | 113 | `hash_random_fields` | key; `u8` 1 and an `i64` count, or `u8` 0 | pairs |
//! | 114 | `hash_fields_matching` | key; `u8` 1 and a pattern (bytes), or `u8` 0 | pairs |
//! | 115 | `hash_set_many` | `u32` n; n x (key; `u32` m; m x (field, value bytes)) | report (tag 10) |
//! | 200 | `delete` | key | integer: 1 deleted, 0 not there |
//! | 201 | `exists` | key | integer: 1 or 0 |
//! | 202 | `list_keys` | pattern | list |
//! | 203 | `expire` | key; `u64` seconds; `u32` nanoseconds | integer: 1 set, 0 no such key |
//! | 204 | `expire_at` | key; `u64` seconds and `u32` nanoseconds since the Unix epoch | integer |
//! | 205 | `ttl` | key | integer: nanoseconds left, or nil when there is none |
//! | 206 | `persist` | key | integer: 1 or 0 |
//! | 300 | `create_index` | a definition (below) | ok |
//! | 301 | `alter_index` | index name; `u32` n; n fields (below) | ok |
//! | 302 | `drop_index` | index name; `u8` 1 to delete its hashes | ok |
//! | 303 | `list_indexes` | nothing | list |
//! | 304 | `index_info` | index name | pairs |
//! | 305 | `add_alias` | alias; index name | ok |
//! | 306 | `update_alias` | alias; index name | ok |
//! | 307 | `delete_alias` | alias | ok |
//! | 308 | `tag_values` | index name; field | list |
//! | 309 | `analyze` | which analyzer (below); text (bytes) | terms (tag 11) |
//! | 310 | `set_synonym_group` | index name; group; `u32` n; n words (strings) | ok |
//! | 311 | `delete_synonym_group` | index name; group | ok |
//! | 312 | `synonym_groups` | index name | pairs: (group, word) for each word, in order |
//! | 400 | `suggest_add` | dictionary; string; `f64` score; `u8` flags; `u8` 1 and a payload (bytes), or `u8` 0 | integer: the size |
//! | 401 | `suggest_get` | dictionary; prefix; `u8` flags; `u8` 1 and a `u32` max, or `u8` 0 | nullable list |
//! | 402 | `suggest_delete` | dictionary; string | integer: 1 or 0 |
//! | 403 | `suggest_len` | dictionary | integer |
//! | 500 | `search` | a search request (below) | search result (tag 5) |
//! | 501 | `aggregate` | an aggregate request (below) | aggregate result (tag 6) |
//! | 502 | `aggregate_cursor` | an aggregate request; opt `u32` rows in a batch; opt `u32` idle ms | cursor batch (tag 9) |
//! | 503 | `cursor_read` | index; `i64` id; opt `u32` rows | cursor batch (tag 9) |
//! | 504 | `cursor_delete` | index; `i64` id | ok |
//! | 505 | `cursor_sweep` | nothing | integer: cursors freed |
//! | 600 | `free_unused_memory` | nothing | integer: 1 if it freed some, or 0 |
//!
//! `suggest_add` flags: bit 0 adds the score to the string's score. `suggest_get` flags: bit 0
//! fuzzy, bit 1 with scores, bit 2 trim, bit 3 with payloads; the reply lists each string, then
//! its score (as text) when asked, then its payload (nil when it has none) when asked.
//!
//! A **definition**: name (string); `u32` n and n prefixes (strings); filter (string, empty for
//! none); `u8` 1 and an `f64` default score, or `u8` 0; language (string, empty for
//! `english`), the analyzer of text fields that name none; `u32` n and n storage options (`u8`, the variants of
//! [`StorageOption`]: 0 `MaxTextFields`, 1 `NoOffsets`, 2 `NoHl`, 3 `NoFields`, 4 `NoFreqs`);
//! `u32` n and n fields; `u32` n and n custom analyzers (name, analyzer definition); `i64` priority
//! (0 for none; one that does not fit in 32 bits is an error).
//!
//! A **field**: name (string); alias (string, empty for none); `u8` type (0 text, 1 tag,
//! 2 numeric); `u16` flags: bit 0 sortable, 1 unf, 2 no index, 3 case sensitive, 4 index empty,
//! 5 index missing, 6 no stem, 7 with suffix trie, 8 a separator follows, 9 a weight follows,
//! 10 an analyzer follows, 11 languages follow; then, in that order, the separator as a `u32`
//! character if bit 8 is set, an `f64` weight if bit 9 is set, the name of an analyzer if bit 10 is
//! set, and `u32` n and n languages (code, name of an analyzer) if bit 11 is set. A bit that is not
//! listed is an error.
//!
//! An **analyzer definition**: `u8` tokenizer (0 standard; 1 keyword; 2 n-gram and 3 edge n-gram,
//! each with `u32` min and `u32` max; 4 regex split with a pattern; 5 regex capture with a pattern
//! and a `u32` group); `u32` n and n filters (`u8`: 0 lowercase, 1 English stopwords, 2 English
//! stem). All the matches of a pattern in a text take at worst time quadratic in the length of the
//! text, and nothing limits it.
//!
//! **Which analyzer** a call uses: `u8` 0 and the name of a built-in one, 1 and an index and a name
//! that its fields use, or 2 and an analyzer definition.
//!
//! A **target**: `u8` 0 and the name of an index or an alias, or 1 and a key prefix (string): the
//! engine picks the index, and the reply names it.
//!
//! A **search request**: a target; query; `u16` flags (bit 0 no content, 1 with scores, 2 explain
//! score, which implies the scores, 3 with sort keys, 4 verbatim, 5 in order, 6 with page token);
//! opt limit (`u64` offset, `u64` count); opt sort (field, `u8` order: 0 ascending,
//! 1 descending); `u32` n and n return fields (name, alias; the library allows no alias, or an
//! alias on a list of one);
//! scorer (string, empty for the default); `u32` n and n in-fields; `u32` n and n in-keys;
//! `u32` n and n numeric filters (field, min, max, each a bound: `u8` 0 none, or 1 inclusive or
//! 2 exclusive and an `f64`); `u32` n and n params (name, value; strings); opt `u32` dialect;
//! opt `u32` slop; language (string, empty for the default); opt `u64` timeout in ms; opt
//! summarize (`u32` n and n fields; opt `u32` frags; opt `u32` len; opt separator string); opt
//! highlight (`u32` n and n fields; open and close tags, strings); opt page token to continue
//! after (bytes, as a search result gave them); `u32` n and n typed filters (`u8` 0 and a field and
//! `u32` n and n values, or 1 and a field, min and max, bounds as above); opt text (words; `u32` n
//! and n fields; opt which analyzer; opt language string).
//!
//! An **aggregate request**: a target; query; `u8` flags (bit 0 verbatim, 1 add scores); opt `u32`
//! dialect; `u32` n and n params (name, value); opt `u64` timeout in ms; `u32` n and n
//! in-field names; `u32` n and n steps,
//! run in the order given. A step is a `u8` kind and: 0 load: a `u8` mode, 0 and `u32` n and n
//! fields (name, alias), or 1 for every field; 1 group by: `u32` n and n field names, `u32` n and
//! n reducers (function; `u32` n and n arguments; alias, empty for none); 2 apply: expression,
//! alias; 3 filter: expression; 4 sort by: `u32` n and n keys (field, `u8` order), opt `u64` max;
//! 5 limit: `u64` offset, `u64` count.
//!
//! Operation numbers from 600 on are not in use.

use std::time::{Duration, UNIX_EPOCH};

use rations::engine::{IndexDefinition, IndexField, Rations, StorageOption};
use rations::suggest::GetOptions;

use crate::query::Target;
use crate::reply::{self, bulk, index_info, int, list, pairs, put_bytes, put_u32, report, tag};
use crate::request::Reader;
use crate::{analyzer, query};

/// The operation numbers, as the table above lists them.
pub mod op {
    /// `hash_set`.
    pub const HASH_SET: u32 = 100;
    /// `hash_get`.
    pub const HASH_GET: u32 = 101;
    /// `hash_get_many`.
    pub const HASH_GET_MANY: u32 = 102;
    /// `hash_get_all`.
    pub const HASH_GET_ALL: u32 = 103;
    /// `hash_remove`.
    pub const HASH_REMOVE: u32 = 104;
    /// `hash_set_if_absent`.
    pub const HASH_SET_IF_ABSENT: u32 = 105;
    /// `hash_has`.
    pub const HASH_HAS: u32 = 106;
    /// `hash_len`.
    pub const HASH_LEN: u32 = 107;
    /// `hash_field_names`.
    pub const HASH_FIELD_NAMES: u32 = 108;
    /// `hash_field_values`.
    pub const HASH_FIELD_VALUES: u32 = 109;
    /// `hash_field_len`.
    pub const HASH_FIELD_LEN: u32 = 110;
    /// `hash_increment`.
    pub const HASH_INCREMENT: u32 = 111;
    /// `hash_increment_float`.
    pub const HASH_INCREMENT_FLOAT: u32 = 112;
    /// `hash_random_fields`.
    pub const HASH_RANDOM_FIELDS: u32 = 113;
    /// `hash_fields_matching`.
    pub const HASH_FIELDS_MATCHING: u32 = 114;
    /// `hash_set_many`.
    pub const HASH_SET_MANY: u32 = 115;
    /// `delete`.
    pub const DELETE: u32 = 200;
    /// `exists`.
    pub const EXISTS: u32 = 201;
    /// `list_keys`.
    pub const LIST_KEYS: u32 = 202;
    /// `expire`.
    pub const EXPIRE: u32 = 203;
    /// `expire_at`.
    pub const EXPIRE_AT: u32 = 204;
    /// `ttl`.
    pub const TTL: u32 = 205;
    /// `persist`.
    pub const PERSIST: u32 = 206;
    /// `create_index`.
    pub const CREATE_INDEX: u32 = 300;
    /// `alter_index`.
    pub const ALTER_INDEX: u32 = 301;
    /// `drop_index`.
    pub const DROP_INDEX: u32 = 302;
    /// `list_indexes`.
    pub const LIST_INDEXES: u32 = 303;
    /// `index_info`.
    pub const INDEX_INFO: u32 = 304;
    /// `add_alias`.
    pub const ADD_ALIAS: u32 = 305;
    /// `update_alias`.
    pub const UPDATE_ALIAS: u32 = 306;
    /// `delete_alias`.
    pub const DELETE_ALIAS: u32 = 307;
    /// `tag_values`.
    pub const TAG_VALUES: u32 = 308;
    /// `analyze`.
    pub const ANALYZE: u32 = 309;
    /// `set_synonym_group`.
    pub const SET_SYNONYM_GROUP: u32 = 310;
    /// `delete_synonym_group`.
    pub const DELETE_SYNONYM_GROUP: u32 = 311;
    /// `synonym_groups`.
    pub const SYNONYM_GROUPS: u32 = 312;
    /// `suggest_add`.
    pub const SUGGEST_ADD: u32 = 400;
    /// `suggest_get`.
    pub const SUGGEST_GET: u32 = 401;
    /// `suggest_delete`.
    pub const SUGGEST_DELETE: u32 = 402;
    /// `suggest_len`.
    pub const SUGGEST_LEN: u32 = 403;
    /// `search`.
    pub const SEARCH: u32 = 500;
    /// `aggregate`.
    pub const AGGREGATE: u32 = 501;
    /// `aggregate_cursor`.
    pub const AGGREGATE_CURSOR: u32 = 502;
    /// `cursor_read`.
    pub const CURSOR_READ: u32 = 503;
    /// `cursor_delete`.
    pub const CURSOR_DELETE: u32 = 504;
    /// `cursor_sweep`.
    pub const CURSOR_SWEEP: u32 = 505;
    /// Gives back the unused memory of one shard; answers whether there was one worth it.
    pub const FREE_UNUSED_MEMORY: u32 = 600;
}

/// Field flag bits (see the layout of a field above).
mod flag {
    pub const SORTABLE: u16 = 1 << 0;
    pub const UNF: u16 = 1 << 1;
    pub const NO_INDEX: u16 = 1 << 2;
    pub const CASE_SENSITIVE: u16 = 1 << 3;
    pub const INDEX_EMPTY: u16 = 1 << 4;
    pub const INDEX_MISSING: u16 = 1 << 5;
    pub const NO_STEM: u16 = 1 << 6;
    pub const WITH_SUFFIX_TRIE: u16 = 1 << 7;
    pub const SEPARATOR: u16 = 1 << 8;
    pub const WEIGHT: u16 = 1 << 9;
    pub const ANALYZER: u16 = 1 << 10;
    pub const LANGUAGES: u16 = 1 << 11;
    pub const ALL: u16 = (1 << 12) - 1;
}

pub(crate) struct CallError {
    pub(crate) message: String,
    pub(crate) timeout: bool,
}

impl From<String> for CallError {
    fn from(message: String) -> Self {
        Self {
            message,
            timeout: false,
        }
    }
}

impl From<rations::Error> for CallError {
    fn from(error: rations::Error) -> Self {
        Self {
            timeout: matches!(error, rations::Error::QueryTimeout(_)),
            message: error.to_string(),
        }
    }
}

/// Reads `n` items with `item`, pushing as it goes (the count is not trusted for a capacity).
pub(crate) fn many<'a, T>(
    reader: &mut Reader<'a>,
    mut item: impl FnMut(&mut Reader<'a>) -> Result<T, String>,
) -> Result<Vec<T>, String> {
    let n = reader.count()?;
    let mut items = Vec::new();
    for _ in 0..n {
        items.push(item(reader)?);
    }
    Ok(items)
}

/// An optional value: `u8` 1 and the value, or `u8` 0.
pub(crate) fn optional<'a, T>(
    reader: &mut Reader<'a>,
    item: impl FnOnce(&mut Reader<'a>) -> Result<T, String>,
) -> Result<Option<T>, String> {
    if reader.flag()? {
        item(reader).map(Some)
    } else {
        Ok(None)
    }
}

fn duration(reader: &mut Reader<'_>) -> Result<Duration, String> {
    let secs = reader.u64()?;
    let nanos = reader.u32()?;
    if nanos >= 1_000_000_000 {
        return Err("the nanoseconds of a time are below 1000000000".to_owned());
    }
    Ok(Duration::new(secs, nanos))
}

fn field(reader: &mut Reader<'_>) -> Result<IndexField, String> {
    let name = reader.str()?;
    let alias = reader.str()?;
    let mut field = match reader.u8()? {
        0 => IndexField::text(name),
        1 => IndexField::tag(name),
        2 => IndexField::numeric(name),
        other => return Err(format!("unknown field type {other}")),
    };
    let flags = reader.u16()?;
    if flags & !flag::ALL != 0 {
        return Err(format!("unknown field flags {flags:#06x}"));
    }
    if !alias.is_empty() {
        field = field.alias(alias);
    }
    for (bit, apply) in [
        (
            flag::SORTABLE,
            IndexField::sortable as fn(IndexField) -> IndexField,
        ),
        (flag::UNF, IndexField::unf),
        (flag::NO_INDEX, IndexField::no_index),
        (flag::CASE_SENSITIVE, IndexField::case_sensitive),
        (flag::INDEX_EMPTY, IndexField::index_empty),
        (flag::INDEX_MISSING, IndexField::index_missing),
        (flag::NO_STEM, IndexField::no_stem),
        (flag::WITH_SUFFIX_TRIE, IndexField::with_suffix_trie),
    ] {
        if flags & bit != 0 {
            field = apply(field);
        }
    }
    if flags & flag::SEPARATOR != 0 {
        let code = reader.u32()?;
        let separator = char::from_u32(code)
            .ok_or_else(|| format!("{code} is not a character for a separator"))?;
        field = field.separator(separator);
    }
    if flags & flag::WEIGHT != 0 {
        field = field.weight(reader.f64()?);
    }
    if flags & flag::ANALYZER != 0 {
        field = field.analyzer(reader.str()?);
    }
    if flags & flag::LANGUAGES != 0 {
        field = field.languages(&many(reader, |r| Ok((r.str()?, r.str()?)))?);
    }
    Ok(field)
}

fn definition(reader: &mut Reader<'_>) -> Result<IndexDefinition, String> {
    let mut index = IndexDefinition::new(reader.str()?);
    for prefix in many(reader, |r| r.str())? {
        index = index.prefix(prefix);
    }
    let filter = reader.str()?;
    if !filter.is_empty() {
        index = index.filter(filter);
    }
    if let Some(score) = optional(reader, |r| r.f64())? {
        index = index.default_score(score);
    }
    let language = reader.str()?;
    if !language.is_empty() {
        index = index.language(language);
    }
    for option in many(reader, |r| match r.u8()? {
        0 => Ok(StorageOption::MaxTextFields),
        1 => Ok(StorageOption::NoOffsets),
        2 => Ok(StorageOption::NoHl),
        3 => Ok(StorageOption::NoFields),
        4 => Ok(StorageOption::NoFreqs),
        other => Err(format!("unknown storage option {other}")),
    })? {
        index = index.storage_option(option);
    }
    for item in many(reader, field)? {
        index = index.field(item);
    }
    for (name, custom) in many(reader, |r| Ok((r.str()?, analyzer::definition(r)?)))? {
        index = index.analyzer(name, custom);
    }
    let priority = reader.i64()?;
    let priority = i32::try_from(priority)
        .map_err(|_| format!("the priority {priority} does not fit in 32 bits"))?;
    Ok(index.priority(priority))
}

fn nullable(items: &[Option<Vec<u8>>], out: &mut Vec<u8>) {
    out.push(tag::NULLABLE);
    put_u32(out, items.len());
    for item in items {
        match item {
            Some(item) => {
                out.push(1);
                put_bytes(out, item);
            }
            None => out.push(0),
        }
    }
}

/// Runs the operation `op` with `request` on the engine and encodes its reply; the error is
/// the text of the failure.
///
/// ```
/// use rations::db::Config;
/// use rations::engine::Rations;
/// use rations_ffi::call::{op, run};
///
/// let engine = Rations::new(Config::default());
/// let mut request = Vec::new();
/// request.extend_from_slice(&1u32.to_le_bytes());
/// request.push(b'k');
/// assert_eq!(run(&engine, op::EXISTS, &request)?, [1, 0, 0, 0, 0, 0, 0, 0, 0]);
/// assert!(run(&engine, 9999, &[]).is_err(), "an unknown operation is an error");
/// # Ok::<(), String>(())
/// ```
pub fn run(engine: &Rations, operation: u32, request: &[u8]) -> Result<Vec<u8>, String> {
    run_with_status(engine, operation, request).map_err(|error| error.message)
}

pub(crate) fn run_with_status(
    engine: &Rations,
    operation: u32,
    request: &[u8],
) -> Result<Vec<u8>, CallError> {
    let mut r = Reader::new(request);
    let mut out = Vec::new();
    match operation {
        op::HASH_SET => {
            let key = r.str()?;
            let pairs = many(&mut r, |r| Ok((r.str()?, r.bytes()?)))?;
            r.finish()?;
            int(engine.hash_set(key, &pairs)? as i64, &mut out);
        }
        op::HASH_GET => {
            let (key, name) = (r.str()?, r.str()?);
            r.finish()?;
            bulk(engine.hash_get(key, name)?, &mut out);
        }
        op::HASH_GET_MANY => {
            let key = r.str()?;
            let names = many(&mut r, |r| r.str())?;
            r.finish()?;
            nullable(&engine.hash_get_many(key, &names)?, &mut out);
        }
        op::HASH_GET_ALL => {
            let key = r.str()?;
            r.finish()?;
            pairs(&engine.hash_get_all(key)?, &mut out);
        }
        op::HASH_REMOVE => {
            let key = r.str()?;
            let names = many(&mut r, |r| r.str())?;
            r.finish()?;
            int(engine.hash_remove(key, &names)? as i64, &mut out);
        }
        op::HASH_SET_IF_ABSENT => {
            let (key, name, value) = (r.str()?, r.str()?, r.bytes()?);
            r.finish()?;
            let set = engine.hash_set_if_absent(key, name, value)?;
            int(i64::from(set), &mut out);
        }
        op::HASH_HAS => {
            let (key, name) = (r.str()?, r.str()?);
            r.finish()?;
            int(i64::from(engine.hash_has(key, name)?), &mut out);
        }
        op::HASH_LEN => {
            let key = r.str()?;
            r.finish()?;
            int(engine.hash_len(key)? as i64, &mut out);
        }
        op::HASH_FIELD_NAMES => {
            let key = r.str()?;
            r.finish()?;
            list(engine.hash_field_names(key)?, &mut out);
        }
        op::HASH_FIELD_VALUES => {
            let key = r.str()?;
            r.finish()?;
            list(engine.hash_field_values(key)?, &mut out);
        }
        op::HASH_FIELD_LEN => {
            let (key, name) = (r.str()?, r.str()?);
            r.finish()?;
            int(engine.hash_field_len(key, name)? as i64, &mut out);
        }
        op::HASH_INCREMENT => {
            let (key, name, by) = (r.str()?, r.str()?, r.i64()?);
            r.finish()?;
            int(engine.hash_increment(key, name, by)?, &mut out);
        }
        op::HASH_INCREMENT_FLOAT => {
            let (key, name, by) = (r.str()?, r.str()?, r.f64()?);
            r.finish()?;
            let next = engine.hash_increment_float(key, name, by)?;
            bulk(Some(next.into_bytes()), &mut out);
        }
        op::HASH_RANDOM_FIELDS => {
            let key = r.str()?;
            let count = optional(&mut r, |r| r.i64())?;
            r.finish()?;
            pairs(&engine.hash_random_fields(key, count)?, &mut out);
        }
        op::HASH_FIELDS_MATCHING => {
            let key = r.str()?;
            let pattern = optional(&mut r, |r| r.bytes())?;
            r.finish()?;
            pairs(&engine.hash_fields_matching(key, pattern)?, &mut out);
        }
        op::HASH_SET_MANY => {
            let entries = many(&mut r, |r| {
                Ok((r.str()?, many(r, |r| Ok((r.str()?, r.bytes()?)))?))
            })?;
            r.finish()?;
            let entries: Vec<_> = entries.iter().map(|(k, f)| (*k, f.as_slice())).collect();
            report(&engine.hash_set_many(&entries)?, &mut out);
        }
        op::DELETE => {
            let key = r.str()?;
            r.finish()?;
            int(i64::from(engine.delete(key)), &mut out);
        }
        op::EXISTS => {
            let key = r.str()?;
            r.finish()?;
            int(i64::from(engine.exists(key)), &mut out);
        }
        op::LIST_KEYS => {
            let pattern = r.str()?;
            r.finish()?;
            list(engine.list_keys(pattern)?, &mut out);
        }
        op::EXPIRE => {
            let key = r.str()?;
            let ttl = duration(&mut r)?;
            r.finish()?;
            int(i64::from(engine.expire(key, ttl)), &mut out);
        }
        op::EXPIRE_AT => {
            let key = r.str()?;
            let since_epoch = duration(&mut r)?;
            r.finish()?;
            let at = UNIX_EPOCH
                .checked_add(since_epoch)
                .ok_or_else(|| "the time is out of range".to_owned())?;
            int(i64::from(engine.expire_at(key, at)), &mut out);
        }
        op::TTL => {
            let key = r.str()?;
            r.finish()?;
            match engine.ttl(key) {
                Some(left) => int(i64::try_from(left.as_nanos()).unwrap_or(i64::MAX), &mut out),
                None => out.push(tag::NIL),
            }
        }
        op::PERSIST => {
            let key = r.str()?;
            r.finish()?;
            int(i64::from(engine.persist(key)), &mut out);
        }
        op::CREATE_INDEX => {
            let index = definition(&mut r)?;
            r.finish()?;
            engine.create_index(&index)?;
            out.push(tag::OK);
        }
        op::ALTER_INDEX => {
            let name = r.str()?;
            let fields = many(&mut r, field)?;
            r.finish()?;
            engine.alter_index(name, &fields)?;
            out.push(tag::OK);
        }
        op::DROP_INDEX => {
            let name = r.str()?;
            let delete_docs = r.flag()?;
            r.finish()?;
            engine.drop_index(name, delete_docs)?;
            out.push(tag::OK);
        }
        op::LIST_INDEXES => {
            r.finish()?;
            list(engine.list_indexes()?, &mut out);
        }
        op::INDEX_INFO => {
            let name = r.str()?;
            r.finish()?;
            index_info(&engine.index_info(name)?, &mut out);
        }
        op::ADD_ALIAS | op::UPDATE_ALIAS => {
            let (alias, index) = (r.str()?, r.str()?);
            r.finish()?;
            if operation == op::ADD_ALIAS {
                engine.add_alias(alias, index)
            } else {
                engine.update_alias(alias, index)
            }?;
            out.push(tag::OK);
        }
        op::DELETE_ALIAS => {
            let alias = r.str()?;
            r.finish()?;
            engine.delete_alias(alias)?;
            out.push(tag::OK);
        }
        op::TAG_VALUES => {
            let (index, name) = (r.str()?, r.str()?);
            r.finish()?;
            list(engine.tag_values(index, name)?, &mut out);
        }
        op::SET_SYNONYM_GROUP => {
            let (index, group) = (r.str()?, r.str()?);
            let words = many(&mut r, |r| r.str())?;
            r.finish()?;
            let set = engine.set_synonym_group(index, group, &words);
            set?;
            out.push(tag::OK);
        }
        op::DELETE_SYNONYM_GROUP => {
            let (index, group) = (r.str()?, r.str()?);
            r.finish()?;
            let deleted = engine.delete_synonym_group(index, group);
            deleted?;
            out.push(tag::OK);
        }
        op::SYNONYM_GROUPS => {
            let index = r.str()?;
            r.finish()?;
            let groups = engine.synonym_groups(index)?;
            let each_word = groups.iter().flat_map(|(group, words)| {
                let named = |word: &String| (group.clone().into_bytes(), word.clone().into_bytes());
                words.iter().map(named)
            });
            pairs(&each_word.collect::<Vec<_>>(), &mut out);
        }
        op::ANALYZE => {
            let which = analyzer::reference(&mut r)?;
            let text = r.bytes()?;
            r.finish()?;
            reply::terms(&engine.analyze(which, text)?, &mut out);
        }
        op::SUGGEST_ADD => {
            let (dict, text, score) = (r.str()?, r.str()?, r.f64()?);
            let flags = r.u8()?;
            if flags > 1 {
                return Err(format!("unknown suggestion flags {flags:#04x}").into());
            }
            let payload = optional(&mut r, |r| r.bytes())?;
            r.finish()?;
            let size = engine.suggest_add(dict, text, score, flags & 1 != 0, payload)?;
            int(size as i64, &mut out);
        }
        op::SUGGEST_GET => {
            let (dict, prefix) = (r.str()?, r.str()?);
            let flags = r.u8()?;
            if flags > 0b1111 {
                return Err(format!("unknown suggestion flags {flags:#04x}").into());
            }
            let max = optional(&mut r, |r| r.u32())?;
            r.finish()?;
            let options = GetOptions {
                fuzzy: flags & 1 != 0,
                with_scores: flags & 2 != 0,
                trim: flags & 4 != 0,
                with_payloads: flags & 8 != 0,
                max: max.map(|m| m as usize),
            };
            let hits = engine.suggest_get(dict, prefix, &options)?;
            let mut items: Vec<Option<Vec<u8>>> = Vec::new();
            for hit in hits {
                items.push(Some(hit.text.into_bytes()));
                if options.with_scores {
                    items.push(Some(hit.score.to_string().into_bytes()));
                }
                if options.with_payloads {
                    items.push(hit.payload);
                }
            }
            nullable(&items, &mut out);
        }
        op::SUGGEST_DELETE => {
            let (dict, text) = (r.str()?, r.str()?);
            r.finish()?;
            int(i64::from(engine.suggest_delete(dict, text)?), &mut out);
        }
        op::SUGGEST_LEN => {
            let dict = r.str()?;
            r.finish()?;
            int(engine.suggest_len(dict)? as i64, &mut out);
        }
        op::SEARCH => {
            let request = query::search(&mut r)?;
            r.finish()?;
            let (query, options) = (request.query, &request.options);
            let result = match request.target {
                Target::Index(index) => engine.search(index, query, options),
                Target::Prefix(prefix) => engine.search_prefix(prefix, query, options),
            }?;
            reply::search(&result, &mut out);
        }
        op::AGGREGATE => {
            let request = query::aggregate(&mut r)?;
            r.finish()?;
            let (query, options) = (request.query, &request.options);
            let result = match request.target {
                Target::Index(index) => engine.aggregate(index, query, options),
                Target::Prefix(prefix) => engine.aggregate_prefix(prefix, query, options),
            }?;
            reply::aggregate(&result, &mut out);
        }
        op::AGGREGATE_CURSOR => {
            let request = query::aggregate(&mut r)?;
            let (count, max_idle) = query::cursor_options(&mut r)?;
            r.finish()?;
            let (query, options) = (request.query, &request.options);
            let batch = match request.target {
                Target::Index(index) => {
                    engine.aggregate_cursor(index, query, options, count, max_idle)
                }
                Target::Prefix(prefix) => {
                    engine.aggregate_prefix_cursor(prefix, query, options, count, max_idle)
                }
            }?;
            reply::cursor(&batch, &mut out);
        }
        op::CURSOR_READ => {
            let (index, id) = (r.str()?, r.i64()?);
            let count = optional(&mut r, |r| r.u32())?.map(|n| n as usize);
            r.finish()?;
            let batch = engine.cursor_read(index, id, count)?;
            reply::cursor(&batch, &mut out);
        }
        op::CURSOR_DELETE => {
            let (index, id) = (r.str()?, r.i64()?);
            r.finish()?;
            engine.cursor_delete(index, id)?;
            out.push(tag::OK);
        }
        op::CURSOR_SWEEP => {
            r.finish()?;
            int(engine.cursor_sweep() as i64, &mut out);
        }
        op::FREE_UNUSED_MEMORY => {
            r.finish()?;
            int(engine.db().free_unused_memory().into(), &mut out);
        }
        other => return Err(format!("unknown operation {other}").into()),
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rations::db::Config;

    fn put_u32(out: &mut Vec<u8>, n: usize) {
        out.extend_from_slice(&(n as u32).to_le_bytes());
    }

    fn put(out: &mut Vec<u8>, bytes: &[u8]) {
        put_u32(out, bytes.len());
        out.extend_from_slice(bytes);
    }

    /// A request: the parts, each already encoded, joined.
    fn req(parts: &[&[u8]]) -> Vec<u8> {
        parts.concat()
    }

    fn s(text: &str) -> Vec<u8> {
        let mut out = Vec::new();
        put(&mut out, text.as_bytes());
        out
    }

    fn engine() -> Rations {
        Rations::new(Config::default())
    }

    fn reply(f: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
        let mut out = Vec::new();
        f(&mut out);
        out
    }

    #[test]
    fn every_hash_operation_matches_the_engine() {
        // The call runs on `called`, the same step through the library on `direct`.
        let (called, direct) = (engine(), engine());
        for e in [&called, &direct] {
            e.hash_set("h", &[("a", b"1"), ("b", b"x")]).unwrap();
            e.hash_set("one", &[("only", b"v")]).unwrap();
        }

        // hash_set
        let mut set = req(&[&s("h")]);
        put_u32(&mut set, 2);
        for (name, value) in [("b", "y"), ("c", "z")] {
            set.extend(s(name));
            set.extend(s(value));
        }
        let added = direct.hash_set("h", &[("b", b"y"), ("c", b"z")]).unwrap();
        assert_eq!(
            run(&called, op::HASH_SET, &set).unwrap(),
            reply(|o| int(added as i64, o))
        );

        let key_field = req(&[&s("h"), &s("a")]);
        assert_eq!(
            run(&called, op::HASH_GET, &key_field).unwrap(),
            reply(|o| bulk(direct.hash_get("h", "a").unwrap(), o))
        );
        assert_eq!(
            run(&called, op::HASH_GET, &req(&[&s("h"), &s("nope")])).unwrap(),
            [tag::NIL]
        );

        let mut many_names = req(&[&s("h")]);
        put_u32(&mut many_names, 3);
        for name in ["a", "nope", "c"] {
            many_names.extend(s(name));
        }
        assert_eq!(
            run(&called, op::HASH_GET_MANY, &many_names).unwrap(),
            reply(|o| nullable(&direct.hash_get_many("h", &["a", "nope", "c"]).unwrap(), o))
        );

        assert_eq!(
            run(&called, op::HASH_GET_ALL, &s("h")).unwrap(),
            reply(|o| pairs(&direct.hash_get_all("h").unwrap(), o))
        );
        assert_eq!(
            run(
                &called,
                op::HASH_SET_IF_ABSENT,
                &req(&[&s("h"), &s("a"), &s("9")])
            )
            .unwrap(),
            reply(|o| int(
                i64::from(direct.hash_set_if_absent("h", "a", b"9").unwrap()),
                o
            ))
        );
        assert_eq!(
            run(
                &called,
                op::HASH_SET_IF_ABSENT,
                &req(&[&s("h"), &s("d"), &s("9")])
            )
            .unwrap(),
            reply(|o| int(
                i64::from(direct.hash_set_if_absent("h", "d", b"9").unwrap()),
                o
            ))
        );
        assert_eq!(
            run(&called, op::HASH_HAS, &key_field).unwrap(),
            reply(|o| int(i64::from(direct.hash_has("h", "a").unwrap()), o))
        );
        assert_eq!(
            run(&called, op::HASH_LEN, &s("h")).unwrap(),
            reply(|o| int(direct.hash_len("h").unwrap() as i64, o))
        );
        assert_eq!(
            run(&called, op::HASH_FIELD_NAMES, &s("h")).unwrap(),
            reply(|o| list(direct.hash_field_names("h").unwrap(), o))
        );
        assert_eq!(
            run(&called, op::HASH_FIELD_VALUES, &s("h")).unwrap(),
            reply(|o| list(direct.hash_field_values("h").unwrap(), o))
        );
        assert_eq!(
            run(&called, op::HASH_FIELD_LEN, &req(&[&s("h"), &s("b")])).unwrap(),
            reply(|o| int(direct.hash_field_len("h", "b").unwrap() as i64, o))
        );

        let by = 5i64.to_le_bytes();
        assert_eq!(
            run(&called, op::HASH_INCREMENT, &req(&[&s("h"), &s("n"), &by])).unwrap(),
            reply(|o| int(direct.hash_increment("h", "n", 5).unwrap(), o))
        );
        let by = 1.5f64.to_le_bytes();
        assert_eq!(
            run(
                &called,
                op::HASH_INCREMENT_FLOAT,
                &req(&[&s("h"), &s("f"), &by])
            )
            .unwrap(),
            reply(|o| bulk(
                Some(
                    direct
                        .hash_increment_float("h", "f", 1.5)
                        .unwrap()
                        .into_bytes()
                ),
                o
            ))
        );

        // One field only, so a random pick and a pattern scan answer the same twice.
        assert_eq!(
            run(&called, op::HASH_RANDOM_FIELDS, &req(&[&s("one"), &[0]])).unwrap(),
            reply(|o| pairs(&direct.hash_random_fields("one", None).unwrap(), o))
        );
        let with_count = req(&[&s("one"), &[1], &(-3i64).to_le_bytes()]);
        assert_eq!(
            run(&called, op::HASH_RANDOM_FIELDS, &with_count).unwrap(),
            reply(|o| pairs(&direct.hash_random_fields("one", Some(-3)).unwrap(), o))
        );
        assert_eq!(
            run(&called, op::HASH_FIELDS_MATCHING, &req(&[&s("one"), &[0]])).unwrap(),
            reply(|o| pairs(&direct.hash_fields_matching("one", None).unwrap(), o))
        );
        assert_eq!(
            run(
                &called,
                op::HASH_FIELDS_MATCHING,
                &req(&[&s("one"), &[1], &s("on*")])
            )
            .unwrap(),
            reply(|o| pairs(
                &direct.hash_fields_matching("one", Some(b"on*")).unwrap(),
                o
            ))
        );

        let mut remove = req(&[&s("h")]);
        put_u32(&mut remove, 2);
        remove.extend(s("a"));
        remove.extend(s("nope"));
        assert_eq!(
            run(&called, op::HASH_REMOVE, &remove).unwrap(),
            reply(|o| int(direct.hash_remove("h", &["a", "nope"]).unwrap() as i64, o))
        );

        // Keys and expiry.
        assert_eq!(
            run(&called, op::EXISTS, &s("h")).unwrap(),
            reply(|o| int(i64::from(direct.exists("h")), o))
        );
        assert_eq!(run(&called, op::LIST_KEYS, &s("*")).unwrap()[0], tag::LIST);
        assert_eq!(
            run(&called, op::TTL, &s("h")).unwrap(),
            [tag::NIL],
            "no expiry: nil, as `ttl` gives None"
        );
        let in_an_hour = req(&[&s("h"), &3600u64.to_le_bytes(), &0u32.to_le_bytes()]);
        assert_eq!(
            run(&called, op::EXPIRE, &in_an_hour).unwrap(),
            reply(|o| int(i64::from(direct.expire("h", Duration::from_secs(3600))), o))
        );
        let left = run(&called, op::TTL, &s("h")).unwrap();
        assert_eq!(left[0], tag::INTEGER);
        let nanos = i64::from_le_bytes(left[1..9].try_into().unwrap());
        let wanted = direct.ttl("h").unwrap().as_nanos() as i64;
        assert!(
            (wanted - nanos).abs() < 5_000_000_000,
            "{wanted} vs {nanos}"
        );
        assert_eq!(
            run(&called, op::PERSIST, &s("h")).unwrap(),
            reply(|o| int(i64::from(direct.persist("h")), o))
        );
        assert_eq!(run(&called, op::TTL, &s("h")).unwrap(), [tag::NIL]);
        let at = UNIX_EPOCH + Duration::new(4_000_000_000, 5);
        let at_request = req(&[
            &s("h"),
            &4_000_000_000u64.to_le_bytes(),
            &5u32.to_le_bytes(),
        ]);
        assert_eq!(
            run(&called, op::EXPIRE_AT, &at_request).unwrap(),
            reply(|o| int(i64::from(direct.expire_at("h", at)), o))
        );
        assert_eq!(
            run(
                &called,
                op::EXPIRE,
                &req(&[&s("missing"), &1u64.to_le_bytes(), &0u32.to_le_bytes()])
            )
            .unwrap(),
            reply(|o| int(
                i64::from(direct.expire("missing", Duration::from_secs(1))),
                o
            ))
        );
        assert_eq!(
            run(&called, op::DELETE, &s("h")).unwrap(),
            reply(|o| int(i64::from(direct.delete("h")), o))
        );
        assert_eq!(
            run(&called, op::DELETE, &s("h")).unwrap(),
            reply(|o| int(i64::from(direct.delete("h")), o))
        );
        assert_eq!(
            run(&called, op::EXISTS, &s("h")).unwrap(),
            reply(|o| int(i64::from(direct.exists("h")), o))
        );
    }

    /// A field as the request layout writes it.
    fn field_bytes(
        name: &str,
        alias: &str,
        kind: u8,
        flags: u16,
        separator: Option<char>,
        weight: Option<f64>,
    ) -> Vec<u8> {
        let mut out = s(name);
        out.extend(s(alias));
        out.push(kind);
        out.extend(flags.to_le_bytes());
        if let Some(separator) = separator {
            out.extend((separator as u32).to_le_bytes());
        }
        if let Some(weight) = weight {
            out.extend(weight.to_le_bytes());
        }
        out
    }

    fn definition_bytes(fields: &[Vec<u8>]) -> Vec<u8> {
        let mut out = s("shop");
        put_u32(&mut out, 2);
        out.extend(s("item:"));
        out.extend(s("part:"));
        out.extend(s("@price > 0"));
        out.push(1);
        out.extend(0.5f64.to_le_bytes());
        out.extend(s("english"));
        put_u32(&mut out, 5);
        out.extend([0, 1, 2, 3, 4]);
        put_u32(&mut out, fields.len());
        for field in fields {
            out.extend(field);
        }
        // No custom analyzers.
        put_u32(&mut out, 0);
        out.extend((-7i64).to_le_bytes());
        out
    }

    #[test]
    fn a_definition_with_every_option_round_trips() {
        let all = flag::ALL & !flag::ANALYZER & !flag::LANGUAGES;
        let fields = [
            field_bytes(
                "title",
                "t",
                0,
                all & !flag::SEPARATOR & !flag::CASE_SENSITIVE & !flag::NO_INDEX,
                None,
                Some(2.5),
            ),
            field_bytes(
                "cat",
                "",
                1,
                flag::NO_INDEX
                    | flag::CASE_SENSITIVE
                    | flag::SORTABLE
                    | flag::UNF
                    | flag::SEPARATOR,
                Some('|'),
                None,
            ),
            field_bytes("price", "p", 2, flag::SORTABLE | flag::UNF, None, None),
        ];
        let called = engine();
        let request = definition_bytes(&fields);
        assert_eq!(run(&called, op::CREATE_INDEX, &request).unwrap(), [tag::OK]);

        let direct = engine();
        let typed = IndexDefinition::new("shop")
            .prefix("item:")
            .prefix("part:")
            .filter("@price > 0")
            .default_score(0.5)
            .language("english")
            .storage_option(StorageOption::MaxTextFields)
            .storage_option(StorageOption::NoOffsets)
            .storage_option(StorageOption::NoHl)
            .storage_option(StorageOption::NoFields)
            .storage_option(StorageOption::NoFreqs)
            .field(
                IndexField::text("title")
                    .alias("t")
                    .sortable()
                    .unf()
                    .index_empty()
                    .index_missing()
                    .no_stem()
                    .with_suffix_trie()
                    .weight(2.5),
            )
            .field(
                IndexField::tag("cat")
                    .sortable()
                    .unf()
                    .no_index()
                    .case_sensitive()
                    .separator('|'),
            )
            .field(IndexField::numeric("price").alias("p").sortable().unf())
            .priority(-7);
        direct.create_index(&typed).unwrap();
        assert_eq!(
            called.index_info("shop").unwrap(),
            direct.index_info("shop").unwrap()
        );
        assert_eq!(
            run(&called, op::INDEX_INFO, &s("shop")).unwrap(),
            reply(|o| index_info(&direct.index_info("shop").unwrap(), o))
        );
    }

    #[test]
    fn index_operations_match_the_engine() {
        let (called, direct) = (engine(), engine());
        let fields = [field_bytes("cat", "", 1, 0, None, None)];
        let mut create = s("shop");
        put_u32(&mut create, 1);
        create.extend(s("item:"));
        create.extend(s(""));
        create.push(0);
        create.extend(s(""));
        put_u32(&mut create, 0);
        put_u32(&mut create, 1);
        create.extend(&fields[0]);
        put_u32(&mut create, 0);
        create.extend(0i64.to_le_bytes());
        assert_eq!(run(&called, op::CREATE_INDEX, &create).unwrap(), [tag::OK]);
        direct
            .create_index(
                &IndexDefinition::new("shop")
                    .prefix("item:")
                    .field(IndexField::tag("cat")),
            )
            .unwrap();
        assert_eq!(
            run(&called, op::CREATE_INDEX, &create).unwrap_err(),
            direct
                .create_index(
                    &IndexDefinition::new("shop")
                        .prefix("item:")
                        .field(IndexField::tag("cat"))
                )
                .unwrap_err()
                .to_string(),
            "an error has the engine's text"
        );

        for e in [&called, &direct] {
            e.hash_set("item:1", &[("cat", b"a,b"), ("price", b"3")])
                .unwrap();
        }
        let mut alter = s("shop");
        put_u32(&mut alter, 1);
        alter.extend(field_bytes("price", "", 2, flag::SORTABLE, None, None));
        assert_eq!(run(&called, op::ALTER_INDEX, &alter).unwrap(), [tag::OK]);
        direct
            .alter_index("shop", &[IndexField::numeric("price").sortable()])
            .unwrap();

        assert_eq!(
            run(&called, op::LIST_INDEXES, &[]).unwrap(),
            reply(|o| list(direct.list_indexes().unwrap(), o))
        );
        assert_eq!(
            run(&called, op::INDEX_INFO, &s("shop")).unwrap(),
            reply(|o| index_info(&direct.index_info("shop").unwrap(), o))
        );
        assert_eq!(
            run(&called, op::TAG_VALUES, &req(&[&s("shop"), &s("cat")])).unwrap(),
            reply(|o| list(direct.tag_values("shop", "cat").unwrap(), o))
        );
        assert_eq!(
            run(&called, op::TAG_VALUES, &req(&[&s("shop"), &s("price")])).unwrap_err(),
            direct.tag_values("shop", "price").unwrap_err().to_string()
        );

        assert_eq!(
            run(&called, op::ADD_ALIAS, &req(&[&s("live"), &s("shop")])).unwrap(),
            [tag::OK]
        );
        direct.add_alias("live", "shop").unwrap();
        assert_eq!(
            run(&called, op::UPDATE_ALIAS, &req(&[&s("live"), &s("shop")])).unwrap(),
            [tag::OK]
        );
        direct.update_alias("live", "shop").unwrap();
        assert_eq!(
            run(&called, op::TAG_VALUES, &req(&[&s("live"), &s("cat")])).unwrap(),
            reply(|o| list(direct.tag_values("live", "cat").unwrap(), o))
        );
        assert_eq!(
            run(&called, op::DELETE_ALIAS, &s("live")).unwrap(),
            [tag::OK]
        );
        direct.delete_alias("live").unwrap();
        assert_eq!(
            run(&called, op::DELETE_ALIAS, &s("live")).unwrap_err(),
            direct.delete_alias("live").unwrap_err().to_string()
        );

        // Dropping without `delete_docs` keeps the hash; with it the hash goes.
        assert_eq!(
            run(&called, op::DROP_INDEX, &req(&[&s("shop"), &[1]])).unwrap(),
            [tag::OK]
        );
        direct.drop_index("shop", true).unwrap();
        assert_eq!(called.exists("item:1"), direct.exists("item:1"));
        assert!(!called.exists("item:1"));
        assert_eq!(
            run(&called, op::LIST_INDEXES, &[]).unwrap(),
            reply(|o| list(direct.list_indexes().unwrap(), o))
        );
        assert!(run(&called, op::DROP_INDEX, &req(&[&s("shop"), &[0]])).is_err());
    }

    #[test]
    fn suggestion_operations_match_the_engine() {
        let (called, direct) = (engine(), engine());
        for (text, score, incr, payload) in [
            ("hello", 2.0, false, Some(&b"p1"[..])),
            ("help", 1.0, false, None),
            ("hello", 1.0, true, None),
        ] {
            let mut add = req(&[&s("d"), &s(text), &f64::to_le_bytes(score)]);
            add.push(u8::from(incr));
            match payload {
                Some(payload) => {
                    add.push(1);
                    add.extend(s(std::str::from_utf8(payload).unwrap()));
                }
                None => add.push(0),
            }
            let size = direct.suggest_add("d", text, score, incr, payload).unwrap();
            assert_eq!(
                run(&called, op::SUGGEST_ADD, &add).unwrap(),
                reply(|o| int(size as i64, o))
            );
        }
        assert_eq!(
            run(&called, op::SUGGEST_LEN, &s("d")).unwrap(),
            reply(|o| int(direct.suggest_len("d").unwrap() as i64, o))
        );

        let get = |flags: u8, max: Option<u32>| {
            let mut request = req(&[&s("d"), &s("hel"), &[flags]]);
            match max {
                Some(max) => {
                    request.push(1);
                    request.extend(max.to_le_bytes());
                }
                None => request.push(0),
            }
            request
        };
        for (flags, max) in [(0u8, None), (2, None), (2 | 8, Some(1)), (1 | 4, Some(5))] {
            let options = GetOptions {
                fuzzy: flags & 1 != 0,
                with_scores: flags & 2 != 0,
                trim: flags & 4 != 0,
                with_payloads: flags & 8 != 0,
                max: max.map(|m| m as usize),
            };
            let mut items = Vec::new();
            for hit in direct.suggest_get("d", "hel", &options).unwrap() {
                items.push(Some(hit.text.into_bytes()));
                if options.with_scores {
                    items.push(Some(hit.score.to_string().into_bytes()));
                }
                if options.with_payloads {
                    items.push(hit.payload);
                }
            }
            assert!(!items.is_empty());
            assert_eq!(
                run(&called, op::SUGGEST_GET, &get(flags, max)).unwrap(),
                reply(|o| nullable(&items, o)),
                "flags {flags}"
            );
        }
        assert_eq!(
            run(&called, op::SUGGEST_DELETE, &req(&[&s("d"), &s("help")])).unwrap(),
            reply(|o| int(i64::from(direct.suggest_delete("d", "help").unwrap()), o))
        );
        assert_eq!(
            run(&called, op::SUGGEST_DELETE, &req(&[&s("d"), &s("help")])).unwrap(),
            reply(|o| int(i64::from(direct.suggest_delete("d", "help").unwrap()), o))
        );
        // A prefix the engine refuses is refused with its text.
        let short = req(&[&s("d"), &s("h"), &[0], &[0]]);
        assert_eq!(
            run(&called, op::SUGGEST_GET, &short).unwrap_err(),
            direct
                .suggest_get("d", "h", &GetOptions::default())
                .unwrap_err()
                .to_string()
        );
    }

    #[test]
    fn bad_requests_are_errors_not_panics() {
        let engine = engine();
        // A truncated request, for every operation, at every length.
        let probes: [(u32, Vec<u8>); 8] = [
            (op::CREATE_INDEX, goods_bytes()),
            (
                op::HASH_SET_MANY,
                many_of(vec![
                    [s("k"), many_of(vec![[s("f"), s("v")].concat()])].concat(),
                    [s("l"), many_of(vec![[s("f"), s("w")].concat()])].concat(),
                ]),
            ),
            (op::HASH_SET, {
                let mut r = s("k");
                put_u32(&mut r, 1);
                r.extend(s("f"));
                r.extend(s("v"));
                r
            }),
            (
                op::EXPIRE,
                req(&[&s("k"), &1u64.to_le_bytes(), &0u32.to_le_bytes()]),
            ),
            (
                op::CREATE_INDEX,
                definition_bytes(&[field_bytes("a", "", 1, 0, None, None)]),
            ),
            (op::ALTER_INDEX, {
                let mut r = s("i");
                put_u32(&mut r, 1);
                r.extend(field_bytes("a", "", 0, flag::WEIGHT, None, Some(1.0)));
                r
            }),
            (
                op::SUGGEST_ADD,
                req(&[&s("d"), &s("t"), &1f64.to_le_bytes(), &[0, 1], &s("p")]),
            ),
            (
                op::SUGGEST_GET,
                req(&[&s("d"), &s("ab"), &[0], &[1], &3u32.to_le_bytes()]),
            ),
        ];
        for (operation, full) in &probes {
            for cut in 0..full.len() {
                assert!(
                    run(&engine, *operation, &full[..cut]).is_err(),
                    "op {operation} cut at {cut}"
                );
            }
        }
        // Bytes left over.
        let mut long = s("k");
        long.push(0);
        assert!(run(&engine, op::EXISTS, &long).is_err());
        assert!(run(&engine, op::LIST_INDEXES, &[0]).is_err());
        // An operation that is not in the table, and ones reserved for later.
        for operation in [0, 1, 99, 506, 601, 9999, u32::MAX] {
            let error = run(&engine, operation, &[]).unwrap_err();
            assert!(error.contains("unknown operation"), "{error}");
        }
        // A count that the request cannot hold, a bad type, bad flags, a bad character, bad UTF-8.
        let mut huge = s("k");
        huge.extend(u32::MAX.to_le_bytes());
        assert!(run(&engine, op::HASH_SET, &huge).is_err());
        let bad_type = field_bytes("a", "", 7, 0, None, None);
        let mut alter = s("i");
        put_u32(&mut alter, 1);
        alter.extend(bad_type);
        assert!(run(&engine, op::ALTER_INDEX, &alter)
            .unwrap_err()
            .contains("field type"));
        let mut alter = s("i");
        put_u32(&mut alter, 1);
        alter.extend(field_bytes("a", "", 0, 1 << 12, None, None));
        assert!(run(&engine, op::ALTER_INDEX, &alter)
            .unwrap_err()
            .contains("flags"));
        let mut alter = s("i");
        put_u32(&mut alter, 1);
        alter.extend(field_bytes("a", "", 1, flag::SEPARATOR, None, None));
        alter.extend(0xD800u32.to_le_bytes());
        assert!(run(&engine, op::ALTER_INDEX, &alter).is_err());
        let mut bad_text = 1u32.to_le_bytes().to_vec();
        bad_text.push(0xff);
        assert!(run(&engine, op::EXISTS, &bad_text).is_err());
        assert!(run(&engine, op::DROP_INDEX, &req(&[&s("i"), &[2]])).is_err());
        let nanos = req(&[
            &s("k"),
            &1u64.to_le_bytes(),
            &1_000_000_000u32.to_le_bytes(),
        ]);
        assert!(run(&engine, op::EXPIRE, &nanos).is_err());
        // A span too long for the clock saturates (the engine caps it), it does not panic.
        let long = req(&[&s("k"), &u64::MAX.to_le_bytes(), &0u32.to_le_bytes()]);
        assert_eq!(
            run(&engine, op::EXPIRE, &long).unwrap(),
            [&[tag::INTEGER][..], &0i64.to_le_bytes()].concat()
        );
        // A time too far out for the system clock is an error too, not a panic.
        let far = req(&[&s("k"), &u64::MAX.to_le_bytes(), &0u32.to_le_bytes()]);
        assert!(run(&engine, op::EXPIRE_AT, &far).is_err());
    }

    // ---- analyzers ----

    fn sizes(kind: u8, min: u32, max: u32) -> Vec<u8> {
        [
            vec![kind],
            min.to_le_bytes().to_vec(),
            max.to_le_bytes().to_vec(),
        ]
        .concat()
    }

    /// An analyzer definition: the tokenizer as written, and its filters.
    fn analyzer_bytes(tokenizer: Vec<u8>, filters: &[u8]) -> Vec<u8> {
        let filters = filters.iter().map(|f| vec![*f]).collect();
        [tokenizer, many_of(filters)].concat()
    }

    /// An `analyze` request.
    fn analyze_bytes(which: &[u8], text: &str) -> Vec<u8> {
        req(&[which, &s(text)])
    }

    /// `goods` with a custom analyzer and a field in two languages, as a request.
    fn goods_bytes() -> Vec<u8> {
        let mut title = field_bytes("title", "", 0, flag::ANALYZER, None, None);
        title.extend(s("prefixes"));
        let mut description = field_bytes("description", "", 0, flag::LANGUAGES, None, None);
        description.extend(many_of(vec![
            [s("en"), s("english")].concat(),
            [s("es"), s("standard")].concat(),
        ]));
        [
            s("goods"),
            many_of(vec![]),
            s(""),
            vec![0],
            s(""),
            many_of(vec![]),
            many_of(vec![
                field_bytes("brand", "", 1, 0, None, None),
                field_bytes("price", "", 2, 0, None, None),
                title,
                description,
            ]),
            many_of(vec![
                [s("prefixes"), analyzer_bytes(sizes(3, 2, 4), &[0])].concat()
            ]),
            0i64.to_le_bytes().to_vec(),
        ]
        .concat()
    }

    #[test]
    fn analyzers_languages_typed_filters_and_text_match_the_engine() {
        use rations::analyzer::{AnalyzerDef, AnalyzerRef, Filter, Tokenizer};
        use rations::engine::{FieldFilter, TextQuery};

        let (called, direct) = (engine(), engine());
        assert_eq!(
            run(&called, op::CREATE_INDEX, &goods_bytes()).unwrap(),
            [tag::OK]
        );
        let prefixes = AnalyzerDef {
            tokenizer: Tokenizer::EdgeNgram { min: 2, max: 4 },
            filters: vec![Filter::Lowercase],
        };
        let typed = IndexDefinition::new("goods")
            .field(IndexField::tag("brand"))
            .field(IndexField::numeric("price"))
            .field(IndexField::text("title").analyzer("prefixes"))
            .field(
                IndexField::text("description").languages(&[("en", "english"), ("es", "standard")]),
            )
            .analyzer("prefixes", prefixes);
        direct.create_index(&typed).unwrap();
        assert_eq!(
            called.index_info("goods").unwrap(),
            direct.index_info("goods").unwrap()
        );
        for e in [&called, &direct] {
            for (key, brand, price, language) in [
                ("1", "a|b", "5", "description.en"),
                ("2", "a|b", "9", "description.en"),
                ("3", "c", "5", "description.es"),
            ] {
                let fields = [
                    ("brand", brand.as_bytes()),
                    ("price", price.as_bytes()),
                    ("title", b"Search"),
                    (language, b"red shoes"),
                ];
                e.hash_set(key, &fields).unwrap();
            }
        }

        let filters = SearchBytes {
            field_filters: vec![
                [vec![0], s("brand"), many_of(strings(&["a|b", "z"]))].concat(),
                [vec![1], s("price"), vec![0], Bound::Ex(9.0).bytes()].concat(),
            ],
            ..SearchBytes::default()
        };
        let filters_typed = SearchOptions::new().filters(vec![
            FieldFilter::Tag {
                field: "brand".to_owned(),
                values: vec!["a|b".to_owned(), "z".to_owned()],
            },
            FieldFilter::Range {
                field: "price".to_owned(),
                min: "-inf".to_owned(),
                max: "(9".to_owned(),
            },
        ]);
        let text = SearchBytes {
            text: Some(
                [
                    s("shoe"),
                    many_of(strings(&["description"])),
                    opt(Some([vec![0], s("english")].concat())),
                    opt(Some(s("en"))),
                ]
                .concat(),
            ),
            ..SearchBytes::default()
        };
        let text_typed = SearchOptions::new().text(TextQuery {
            words: "shoe".to_owned(),
            fields: vec!["description".to_owned()],
            analyzer: Some(AnalyzerRef::Builtin("english".to_owned())),
            language: Some("en".to_owned()),
        });
        // The words of `should` have an analyzer and a language of their own.
        let should = SearchBytes {
            flags: WITH_SCORES,
            text: Some([s("shoes"), many_of(vec![]), opt(None), opt(None)].concat()),
            should: Some(
                [
                    s("red"),
                    many_of(strings(&["description"])),
                    opt(Some([vec![0], s("standard")].concat())),
                    opt(Some(s("es"))),
                ]
                .concat(),
            ),
            ..SearchBytes::default()
        };
        let should_typed = SearchOptions::new()
            .with_scores()
            .text(TextQuery {
                words: "shoes".to_owned(),
                ..TextQuery::default()
            })
            .should(TextQuery {
                words: "red".to_owned(),
                fields: vec!["description".to_owned()],
                analyzer: Some(AnalyzerRef::Builtin("standard".to_owned())),
                language: Some("es".to_owned()),
            });
        let score = |options: &SearchOptions| {
            let found = direct.search("goods", "", options).unwrap();
            let third = found.documents.into_iter().find(|d| d.key == "3");
            third.unwrap().score.unwrap()
        };
        let nowhere = TextQuery {
            words: "nowhere".to_owned(),
            language: Some("es".to_owned()),
            ..TextQuery::default()
        };
        assert!(score(&should_typed) > score(&should_typed.clone().should(nowhere)));
        for (bytes, options, total) in [
            (filters, filters_typed, 1),
            (text, text_typed, 2),
            (should, should_typed, 3),
        ] {
            assert_eq!(direct.search("goods", "", &options).unwrap().total, total);
            assert_eq!(
                run(&called, op::SEARCH, &bytes.bytes("goods", "")).unwrap(),
                search_reply(&direct, "goods", "", &options)
            );
        }
        let bad = SearchBytes {
            field_filters: vec![vec![2]],
            ..SearchBytes::default()
        };
        assert!(run(&called, op::SEARCH, &bad.bytes("goods", ""))
            .unwrap_err()
            .contains("filter kind"));
    }

    #[test]
    fn analyze_replies_with_the_terms_of_every_kind_of_analyzer() {
        let engine = engine();
        run(&engine, op::CREATE_INDEX, &goods_bytes()).unwrap();
        let term = |text: &str, position: u32, start: u64, end: u64| {
            [
                s(text),
                position.to_le_bytes().to_vec(),
                start.to_le_bytes().to_vec(),
                end.to_le_bytes().to_vec(),
            ]
            .concat()
        };
        let english = [vec![0], s("english")].concat();
        assert_eq!(
            run(
                &engine,
                op::ANALYZE,
                &analyze_bytes(&english, "the red shoes")
            )
            .unwrap(),
            [
                vec![tag::TERMS],
                many_of(vec![
                    term("red", 0, 4, 7),
                    term("shoes", 1, 8, 13),
                    term("+shoe", 1, 8, 13),
                ]),
            ]
            .concat()
        );

        let texts = |which: &[u8], text: &str| {
            let reply = run(&engine, op::ANALYZE, &analyze_bytes(which, text)).unwrap();
            let mut r = Reader::new(&reply);
            assert_eq!(r.u8().unwrap(), tag::TERMS);
            let texts = many(&mut r, |r| {
                let text = r.str()?.to_owned();
                r.u32()?;
                r.u64()?;
                r.u64()?;
                Ok(text)
            })
            .unwrap();
            r.finish().unwrap();
            texts
        };
        let of_index = |name: &str| [vec![1], s("goods"), s(name)].concat();
        assert_eq!(texts(&of_index("prefixes"), "Sear"), ["se", "sea", "sear"]);
        let split = [vec![4], s("[-_]+")].concat();
        let capture = [vec![5], s(r"(\w+)@(\w+)"), 2u32.to_le_bytes().to_vec()].concat();
        for (tokenizer, filters, text, expected) in [
            (
                vec![0],
                &[0, 1, 2][..],
                "The Shoes",
                &["shoes", "+shoe"][..],
            ),
            (vec![1], &[], "A b", &["A b"]),
            (sizes(2, 2, 3), &[], "abc", &["ab", "bc", "abc"]),
            (sizes(3, 1, 2), &[], "abc", &["a", "ab"]),
            (split, &[], "a-b_c", &["a", "b", "c"]),
            (capture, &[], "me@home you@work", &["home", "work"]),
        ] {
            let inline = [vec![2], analyzer_bytes(tokenizer, filters)].concat();
            assert_eq!(texts(&inline, text), expected);
            // Cut anywhere, and with a byte too many, it is an error.
            let mut full = analyze_bytes(&inline, text);
            for cut in 0..full.len() {
                assert!(run(&engine, op::ANALYZE, &full[..cut]).is_err());
            }
            full.push(0);
            assert!(run(&engine, op::ANALYZE, &full).is_err());
        }

        for (which, expected) in [
            ([vec![0], s("klingon")].concat(), "klingon"),
            (of_index("nothing"), "nothing"),
            (vec![3], "unknown kind of analyzer"),
            (vec![2, 6], "unknown tokenizer"),
            (
                [vec![2], analyzer_bytes(vec![0], &[4])].concat(),
                "unknown analyzer filter",
            ),
            (
                [vec![2], analyzer_bytes(sizes(2, 1, 16), &[])].concat(),
                "15",
            ),
        ] {
            let error = run(&engine, op::ANALYZE, &analyze_bytes(&which, "a")).unwrap_err();
            assert!(error.contains(expected), "{error}");
        }
    }

    /// Every byte of the new requests, changed in turn: an error or an answer, never a panic.
    #[test]
    fn any_changed_byte_of_an_analyzer_request_is_an_answer_or_an_error() {
        let engine = engine();
        run(&engine, op::CREATE_INDEX, &goods_bytes()).unwrap();
        engine
            .hash_set("1", &[("title", b"Search"), ("description.en", b"shoes")])
            .unwrap();
        let capture = [vec![5], s(r"(\w+)@(\w+)"), 2u32.to_le_bytes().to_vec()].concat();
        let inline = [vec![2], analyzer_bytes(capture, &[0, 1, 2])].concat();
        let search = SearchBytes {
            flags: WITH_SCORES | WITH_PAGE_TOKEN,
            field_filters: vec![
                [vec![0], s("brand"), many_of(strings(&["a", "b"]))].concat(),
                [vec![1], s("price"), vec![0], Bound::Ex(9.0).bytes()].concat(),
            ],
            text: Some(
                [
                    s("shoe"),
                    many_of(strings(&["description"])),
                    opt(Some(inline.clone())),
                    opt(Some(s("en"))),
                ]
                .concat(),
            ),
            should: Some([s("red"), many_of(strings(&["title"])), opt(None), opt(None)].concat()),
            ..SearchBytes::default()
        };
        for (operation, full) in [
            (op::CREATE_INDEX, goods_bytes()),
            (op::SEARCH, search.bytes("goods", "")),
            (op::ANALYZE, analyze_bytes(&inline, "me@home")),
        ] {
            for at in 0..full.len() {
                for value in [0, 1, 2, 3, 6, 0x7f, 0x80, 0xff] {
                    let mut changed = full.clone();
                    changed[at] = value;
                    if operation == op::CREATE_INDEX {
                        // A definition that is still good may take any name.
                        let engine = Rations::new(Config::default());
                        let made = run(&engine, operation, &changed);
                        assert_eq!(made.is_ok(), engine.list_indexes().unwrap().len() == 1);
                    } else {
                        let _ = run(&engine, operation, &changed);
                    }
                }
            }
        }
        // The engine still answers.
        let text = SearchBytes {
            text: Some([s("shoe"), many_of(vec![]), opt(None), opt(None)].concat()),
            ..SearchBytes::default()
        };
        let reply = run(&engine, op::SEARCH, &text.bytes("goods", "")).unwrap();
        assert_eq!(reply[1..9], 1u64.to_le_bytes());
    }

    /// A caller of an earlier version ends its request before the should words: that is an error,
    /// whatever stands at the end, and so is every other cut and every bad value in them.
    #[test]
    fn a_search_request_without_the_place_of_should_is_refused() {
        let engine = engine();
        run(&engine, op::CREATE_INDEX, &goods_bytes()).unwrap();
        engine.hash_set("1", &[("title", b"red shoe")]).unwrap();
        // Words that end in the bytes of "none" and of "some", and options that are not there.
        let text = |words: &str| [s(words), many_of(vec![]), opt(None), opt(None)].concat();
        let in_a_language = [s("a"), many_of(vec![]), opt(None), opt(Some(s("en")))].concat();
        let texts = [
            None,
            Some(text("shoe")),
            Some(text("")),
            Some(text("a\0")),
            Some(text("a\u{1}")),
            Some(in_a_language),
        ];
        let filters = [
            vec![],
            vec![[vec![0], s("brand"), many_of(strings(&["a", "\0"]))].concat()],
        ];
        for text in &texts {
            for field_filters in &filters {
                for target in [on_index("goods"), on_prefix("")] {
                    for query in ["", "shoe"] {
                        let full = SearchBytes {
                            text: text.clone(),
                            field_filters: field_filters.clone(),
                            ..SearchBytes::default()
                        }
                        .bytes_on(target.clone(), query);
                        let old = &full[..full.len() - 1];
                        let error = run(&engine, op::SEARCH, old).unwrap_err();
                        assert!(error.contains("too short"), "{error}");
                    }
                }
            }
        }

        let with = |should: Vec<u8>| {
            let request = SearchBytes {
                should: Some(should),
                ..SearchBytes::default()
            };
            request.bytes("goods", "")
        };
        let full = with(
            [
                s("red"),
                many_of(strings(&["title"])),
                opt(Some([vec![0], s("standard")].concat())),
                opt(None),
            ]
            .concat(),
        );
        assert!(run(&engine, op::SEARCH, &full).is_ok());
        for cut in 0..full.len() {
            assert!(run(&engine, op::SEARCH, &full[..cut]).is_err(), "{cut}");
        }
        let one_more = [&full[..], &[0]].concat();
        assert!(run(&engine, op::SEARCH, &one_more).is_err());
        let max = u32::MAX.to_le_bytes().to_vec();
        let bad_utf8 = [&1u32.to_le_bytes()[..], &[0xff]].concat();
        for bad in [
            max.clone(),
            [s("a"), max].concat(),
            [bad_utf8.clone(), many_of(vec![]), opt(None), opt(None)].concat(),
            [s("a"), many_of(vec![bad_utf8]), opt(None), opt(None)].concat(),
            [s("a"), many_of(vec![]), vec![2], opt(None)].concat(),
            [s("a"), many_of(vec![]), opt(Some(vec![9])), opt(None)].concat(),
            [s("a"), many_of(vec![]), opt(None), vec![2]].concat(),
        ] {
            assert!(
                run(&engine, op::SEARCH, &with(bad.clone())).is_err(),
                "{bad:?}"
            );
        }
    }

    /// Counts and lengths that claim more than the request holds, at every new place.
    #[test]
    fn oversized_counts_of_analyzer_requests_are_errors() {
        let engine = engine();
        let max = || u32::MAX.to_le_bytes().to_vec();
        let start = [
            s("i"),
            many_of(vec![]),
            s(""),
            vec![0],
            s(""),
            many_of(vec![]),
        ]
        .concat();
        let field = |flags| field_bytes("a", "", 0, flags, None, None);
        let one = || 1u32.to_le_bytes().to_vec();
        let text = |tail: Vec<Vec<u8>>| SearchBytes {
            text: Some(tail.concat()),
            ..SearchBytes::default()
        };
        let filter = |tail: Vec<Vec<u8>>| SearchBytes {
            field_filters: vec![tail.concat()],
            ..SearchBytes::default()
        };
        let mut too_many_filters = SearchBytes::default().bytes("i", "*");
        let at = too_many_filters.len() - 6;
        too_many_filters.splice(at..at + 4, max());
        for (what, operation, request) in [
            (
                "languages",
                op::CREATE_INDEX,
                [start.clone(), one(), field(flag::LANGUAGES), max()].concat(),
            ),
            (
                "the name of an analyzer",
                op::CREATE_INDEX,
                [start.clone(), one(), field(flag::ANALYZER), max()].concat(),
            ),
            (
                "custom analyzers",
                op::CREATE_INDEX,
                [start.clone(), one(), field(0), max()].concat(),
            ),
            (
                "a pattern",
                op::ANALYZE,
                [vec![2, 4], max(), s("a")].concat(),
            ),
            (
                "analyzer filters",
                op::ANALYZE,
                [vec![2, 0], max(), vec![0; 100]].concat(),
            ),
            (
                "a text to analyze",
                op::ANALYZE,
                [vec![0], s("english"), max()].concat(),
            ),
            ("typed filters", op::SEARCH, too_many_filters),
            (
                "the values of a tag",
                op::SEARCH,
                filter(vec![vec![0], s("a"), max()]).bytes("i", "*"),
            ),
            (
                "the fields of a text",
                op::SEARCH,
                text(vec![s("a"), max()]).bytes("i", "*"),
            ),
            (
                "the words of a text",
                op::SEARCH,
                text(vec![max()]).bytes("i", "*"),
            ),
        ] {
            let error = run(&engine, operation, &request).unwrap_err();
            assert!(error.contains("too short"), "{what}: {error}");
        }
        assert!(engine.list_indexes().unwrap().is_empty());
    }

    /// Unknown kinds and bad values are errors, and a refused definition leaves no index.
    #[test]
    fn unknown_values_in_analyzer_requests_are_errors() {
        let engine = engine();
        run(&engine, op::CREATE_INDEX, &goods_bytes()).unwrap();
        let bad_utf8 = || [&1u32.to_le_bytes()[..], &[0xff]].concat();
        let refused = |what: &str, operation, request: Vec<u8>| {
            assert!(run(&engine, operation, &request).is_err(), "{what}");
        };

        // Definitions: the field with what follows its flags, and the custom analyzer.
        let create = |field: Vec<u8>, custom: Vec<Vec<u8>>| {
            [
                s("bad"),
                many_of(vec![]),
                s(""),
                vec![0],
                s(""),
                many_of(vec![]),
                many_of(vec![field]),
                many_of(custom),
                0i64.to_le_bytes().to_vec(),
            ]
            .concat()
        };
        let field = |kind, flags, tail: Vec<u8>| {
            [field_bytes("a", "", kind, flags, None, None), tail].concat()
        };
        let plain = || field(0, 0, vec![]);
        let own =
            |tokenizer, filters: &[u8]| [s("own"), analyzer_bytes(tokenizer, filters)].concat();
        let english = || many_of(vec![[s("en"), s("english")].concat()]);
        for (what, field, custom) in [
            ("no name", field(0, flag::ANALYZER, s("")), vec![]),
            (
                "an unknown name",
                field(0, flag::ANALYZER, s("own")),
                vec![],
            ),
            (
                "a name that is no text",
                field(0, flag::ANALYZER, bad_utf8()),
                vec![],
            ),
            (
                "a tag field",
                field(1, flag::ANALYZER, s("english")),
                vec![],
            ),
            (
                "a number with languages",
                field(2, flag::LANGUAGES, english()),
                vec![],
            ),
            (
                "an analyzer and languages",
                field(
                    0,
                    flag::ANALYZER | flag::LANGUAGES,
                    [s("english"), english()].concat(),
                ),
                vec![],
            ),
            (
                "no stem too",
                field(0, flag::ANALYZER | flag::NO_STEM, s("english")),
                vec![],
            ),
            (
                "a bad code",
                field(
                    0,
                    flag::LANGUAGES,
                    many_of(vec![[s("EN"), s("english")].concat()]),
                ),
                vec![],
            ),
            (
                "a code twice",
                field(
                    0,
                    flag::LANGUAGES,
                    many_of(vec![[s("en"), s("english")].concat(); 2]),
                ),
                vec![],
            ),
            ("an unknown tokenizer", plain(), vec![own(vec![6], &[])]),
            ("an unknown filter", plain(), vec![own(vec![0], &[4])]),
            ("no size", plain(), vec![own(sizes(2, 0, 3), &[])]),
            (
                "sizes the wrong way",
                plain(),
                vec![own(sizes(3, 4, 3), &[])],
            ),
            (
                "the largest size",
                plain(),
                vec![own(sizes(2, 1, u32::MAX), &[])],
            ),
            (
                "a broken pattern",
                plain(),
                vec![own([vec![4], s("(")].concat(), &[])],
            ),
            (
                "an empty match",
                plain(),
                vec![own([vec![4], s("a*")].concat(), &[])],
            ),
            (
                "a pattern that is no text",
                plain(),
                vec![own([vec![4], bad_utf8()].concat(), &[])],
            ),
            (
                "a long pattern",
                plain(),
                vec![own([vec![4], s(&"a".repeat(1001))].concat(), &[])],
            ),
            (
                "a group the pattern lacks",
                plain(),
                vec![own(
                    [vec![5], s("(a)"), u32::MAX.to_le_bytes().to_vec()].concat(),
                    &[],
                )],
            ),
            ("an analyzer twice", plain(), vec![own(vec![0], &[]); 2]),
            (
                "the name of a built-in",
                plain(),
                vec![[s("english"), analyzer_bytes(vec![0], &[])].concat()],
            ),
        ] {
            refused(what, op::CREATE_INDEX, create(field, custom));
            assert_eq!(engine.list_indexes().unwrap(), ["goods"], "{what}");
        }
        run(
            &engine,
            op::CREATE_INDEX,
            &create(plain(), vec![own(vec![0], &[0])]),
        )
        .unwrap();

        let text = |words: Vec<u8>, analyzer: Vec<u8>, language: Vec<u8>| SearchBytes {
            text: Some(
                [
                    words,
                    many_of(strings(&["description"])),
                    analyzer,
                    language,
                ]
                .concat(),
            ),
            ..SearchBytes::default()
        };
        let filter = |filter: Vec<Vec<u8>>| SearchBytes {
            field_filters: vec![filter.concat()],
            ..SearchBytes::default()
        };
        let price = || s("price");
        for (what, search) in [
            ("words that are no text", text(bad_utf8(), vec![0], vec![0])),
            ("an unknown kind", text(s("a"), vec![1, 3], vec![0])),
            ("a flag of 2", text(s("a"), vec![2], vec![0])),
            ("a language flag of 2", text(s("a"), vec![0], vec![2])),
            (
                "a language that is no text",
                text(s("a"), vec![0], [vec![1], bad_utf8()].concat()),
            ),
            ("an empty language", text(s("a"), vec![0], opt(Some(s(""))))),
            (
                "an unknown language",
                text(s("a"), vec![0], opt(Some(s("de")))),
            ),
            (
                "words over 4 KiB",
                text(s(&"a".repeat(4097)), vec![0], vec![0]),
            ),
            (
                "a tag without values",
                filter(vec![vec![0], s("brand"), many_of(vec![])]),
            ),
            (
                "a range of a tag",
                filter(vec![vec![1], s("brand"), vec![0], vec![0]]),
            ),
            (
                "an unknown bound",
                filter(vec![vec![1], price(), vec![3], vec![0]]),
            ),
            (
                "a bound that is no number",
                filter(vec![vec![1], price(), Bound::In(f64::NAN).bytes(), vec![0]]),
            ),
        ] {
            refused(what, op::SEARCH, search.bytes("goods", ""));
        }
        let longest = text(s(&"a".repeat(4096)), vec![0], vec![0]);
        run(&engine, op::SEARCH, &longest.bytes("goods", "")).unwrap();

        // A text to analyze is bytes, up to 64 KiB of them.
        let keyword = [vec![0], s("keyword")].concat();
        let of = |bytes: &[u8]| {
            let mut request = keyword.clone();
            put_u32(&mut request, bytes.len());
            request.extend(bytes);
            run(&engine, op::ANALYZE, &request)
        };
        let reply = of(&[0xff, 0, b'a']).unwrap();
        assert_eq!(
            reply[..12],
            [tag::TERMS, 1, 0, 0, 0, 3, 0, 0, 0, 0xff, 0, b'a']
        );
        assert_eq!(of(b"").unwrap(), [tag::TERMS, 0, 0, 0, 0]);
        assert!(of(&vec![b'a'; 65_536]).is_ok());
        assert!(of(&vec![b'a'; 65_537]).is_err());
    }

    // ---- search, aggregation and cursors ----

    use rations::engine::{
        AggregateOptions, Highlight, IndexField, Reduce, SearchOptions, Summarize,
    };
    use rations::query::Order;

    fn shop() -> Rations {
        let engine = engine();
        engine
            .create_index(
                &IndexDefinition::new("shop")
                    .prefix("item:")
                    .field(IndexField::text("title").sortable())
                    .field(IndexField::tag("cat").sortable())
                    .field(IndexField::numeric("price").sortable()),
            )
            .unwrap();
        let items = [
            ("red wool hat", "hats", "12"),
            ("red cotton hat", "hats", "7"),
            ("blue wool scarf", "scarves", "20"),
            ("green hat for hat lovers", "hats", "31"),
            ("red running shoes", "shoes", "80"),
            ("blue running shoes", "shoes", "75"),
            ("plain red scarf", "scarves", "9"),
        ];
        for (i, (title, cat, price)) in items.iter().enumerate() {
            engine
                .hash_set(
                    &format!("item:{i}"),
                    &[
                        ("title", title.as_bytes()),
                        ("cat", cat.as_bytes()),
                        ("price", price.as_bytes()),
                    ],
                )
                .unwrap();
        }
        engine
    }

    /// The target of a request: an index by its name or an alias.
    fn on_index(name: &str) -> Vec<u8> {
        [vec![0], s(name)].concat()
    }

    /// The target of a request: a key prefix.
    fn on_prefix(prefix: &str) -> Vec<u8> {
        [vec![1], s(prefix)].concat()
    }

    /// A bound of a numeric filter in a request.
    #[derive(Clone, Copy)]
    enum Bound {
        None,
        In(f64),
        Ex(f64),
    }

    impl Bound {
        fn bytes(self) -> Vec<u8> {
            match self {
                Bound::None => vec![0],
                Bound::In(x) => [&[1][..], &x.to_le_bytes()].concat(),
                Bound::Ex(x) => [&[2][..], &x.to_le_bytes()].concat(),
            }
        }
    }

    /// An optional item of a request: `u8` 1 and the item, or `u8` 0.
    fn opt(item: Option<Vec<u8>>) -> Vec<u8> {
        match item {
            Some(item) => [&[1][..], &item].concat(),
            None => vec![0],
        }
    }

    /// A count and its items.
    fn many_of(items: Vec<Vec<u8>>) -> Vec<u8> {
        let mut out = Vec::new();
        put_u32(&mut out, items.len());
        out.extend(items.concat());
        out
    }

    fn strings(items: &[&str]) -> Vec<Vec<u8>> {
        items.iter().map(|i| s(i)).collect()
    }

    /// A search request, written as the layout says.
    #[derive(Default)]
    struct SearchBytes {
        flags: u16,
        limit: Option<(u64, u64)>,
        sort: Option<(&'static str, u8)>,
        returned: Vec<(&'static str, &'static str)>,
        scorer: &'static str,
        in_fields: Vec<&'static str>,
        in_keys: Vec<&'static str>,
        filters: Vec<(&'static str, Bound, Bound)>,
        params: Vec<(&'static str, &'static str)>,
        dialect: Option<u32>,
        slop: Option<u32>,
        language: &'static str,
        timeout: Option<u64>,
        summarize: Option<Vec<u8>>,
        highlight: Option<Vec<u8>>,
        after: Option<Vec<u8>>,
        field_filters: Vec<Vec<u8>>,
        text: Option<Vec<u8>>,
        should: Option<Vec<u8>>,
    }

    impl SearchBytes {
        fn bytes(&self, index: &str, query: &str) -> Vec<u8> {
            self.bytes_on(on_index(index), query)
        }

        fn bytes_on(&self, target: Vec<u8>, query: &str) -> Vec<u8> {
            let mut out = target;
            out.extend(s(query));
            out.extend(self.flags.to_le_bytes());
            out.extend(opt(self
                .limit
                .map(|(o, c)| [o.to_le_bytes(), c.to_le_bytes()].concat())));
            out.extend(opt(self
                .sort
                .map(|(field, order)| [s(field), vec![order]].concat())));
            out.extend(many_of(
                self.returned
                    .iter()
                    .map(|(name, alias)| [s(name), s(alias)].concat())
                    .collect(),
            ));
            out.extend(s(self.scorer));
            out.extend(many_of(strings(&self.in_fields)));
            out.extend(many_of(strings(&self.in_keys)));
            out.extend(many_of(
                self.filters
                    .iter()
                    .map(|(field, min, max)| [s(field), min.bytes(), max.bytes()].concat())
                    .collect(),
            ));
            out.extend(many_of(
                self.params
                    .iter()
                    .map(|(name, value)| [s(name), s(value)].concat())
                    .collect(),
            ));
            out.extend(opt(self.dialect.map(|d| d.to_le_bytes().to_vec())));
            out.extend(opt(self.slop.map(|d| d.to_le_bytes().to_vec())));
            out.extend(s(self.language));
            out.extend(opt(self.timeout.map(|t| t.to_le_bytes().to_vec())));
            out.extend(opt(self.summarize.clone()));
            out.extend(opt(self.highlight.clone()));
            out.extend(opt(self.after.as_ref().map(|token| {
                let mut bytes = Vec::new();
                put(&mut bytes, token);
                bytes
            })));
            out.extend(many_of(self.field_filters.clone()));
            out.extend(opt(self.text.clone()));
            out.extend(opt(self.should.clone()));
            out
        }
    }

    const NO_CONTENT: u16 = 1;
    const WITH_SCORES: u16 = 2;
    const EXPLAIN: u16 = 4;
    const WITH_SORT_KEYS: u16 = 8;
    const VERBATIM: u16 = 16;
    const IN_ORDER: u16 = 32;
    const WITH_PAGE_TOKEN: u16 = 64;

    fn search_reply(
        engine: &Rations,
        index: &str,
        query: &str,
        options: &SearchOptions,
    ) -> Vec<u8> {
        let result = engine.search(index, query, options).unwrap();
        reply(|o| reply::search(&result, o))
    }

    #[test]
    fn search_with_every_option_matches_the_engine() {
        let (called, direct) = (shop(), shop());
        let call = |bytes: &[u8]| run(&called, op::SEARCH, bytes).unwrap();

        // No options: the engine's defaults.
        assert_eq!(
            call(&SearchBytes::default().bytes("shop", "red")),
            search_reply(&direct, "shop", "red", &SearchOptions::new())
        );

        // Every option that fits together on one query: scores with their explanation, sort
        // keys, limit, sort, return, in fields, in keys, a filter, params, a dialect, slop,
        // order, verbatim, a language, a timeout, summaries and highlights.
        let all = SearchBytes {
            flags: EXPLAIN | WITH_SORT_KEYS | VERBATIM | IN_ORDER,
            limit: Some((1, 2)),
            sort: Some(("price", 1)),
            returned: vec![("title", ""), ("price", "")],
            scorer: "BM25STD",
            in_fields: vec!["title"],
            in_keys: vec!["item:0", "item:1", "item:3", "item:4", "item:6"],
            filters: vec![("price", Bound::Ex(5.0), Bound::In(100.0))],
            params: vec![("colour", "red")],
            dialect: Some(2),
            slop: Some(1),
            language: "english",
            timeout: Some(500),
            summarize: Some(
                [
                    many_of(strings(&["title"])),
                    opt(Some(2u32.to_le_bytes().to_vec())),
                    opt(Some(5u32.to_le_bytes().to_vec())),
                    opt(Some(s("..."))),
                ]
                .concat(),
            ),
            highlight: Some([many_of(strings(&["title"])), s("<em>"), s("</em>")].concat()),
            after: None,
            field_filters: vec![],
            text: None,
            should: None,
        };
        let typed = SearchOptions::new()
            .explain_score()
            .with_sort_keys()
            .verbatim()
            .in_order()
            .limit(1, 2)
            .sort_by("price", Order::Desc)
            .return_fields(&["title", "price"])
            .scorer("BM25STD")
            .in_fields(&["title"])
            .in_keys(&["item:0", "item:1", "item:3", "item:4", "item:6"])
            .filter("price", "(5", "100")
            .params(&[("colour", "red")])
            .dialect(2)
            .slop(1)
            .language("english")
            .timeout_ms(500)
            .summarize_with(Summarize {
                fields: vec!["title".to_owned()],
                frags: Some(2),
                len: Some(5),
                separator: Some("...".to_owned()),
            })
            .highlight_with(Highlight {
                fields: vec!["title".to_owned()],
                open: "<em>".to_owned(),
                close: "</em>".to_owned(),
            });
        let expected = direct.search("shop", "hat", &typed).unwrap();
        assert_eq!(
            expected.documents.len(),
            2,
            "the options narrowed the result"
        );
        assert!(expected.documents.iter().all(|d| d.score.is_some()
            && d.explanation.is_some()
            && d.sort_key.is_some()
            && d.fields.len() == 2));
        assert!(
            expected.documents.iter().any(|d| d
                .fields
                .iter()
                .any(|(_, v)| v.windows(4).any(|w| w == b"<em>"))),
            "highlight tags are in the fields"
        );
        assert_eq!(
            call(&all.bytes("shop", "hat")),
            reply(|o| reply::search(&expected, o))
        );

        // Each option on its own: what it changes shows in the reply, and the reply is the
        // engine's.
        type Case = (SearchBytes, SearchOptions, &'static str);
        let cases: Vec<Case> = vec![
            (
                SearchBytes {
                    flags: NO_CONTENT,
                    ..SearchBytes::default()
                },
                SearchOptions::new().no_content(),
                "red",
            ),
            (
                SearchBytes {
                    flags: WITH_SCORES,
                    ..SearchBytes::default()
                },
                SearchOptions::new().with_scores(),
                "red",
            ),
            (
                SearchBytes {
                    flags: WITH_SCORES | EXPLAIN,
                    ..SearchBytes::default()
                },
                SearchOptions::new().explain_score(),
                "red hat",
            ),
            (
                SearchBytes {
                    flags: WITH_SORT_KEYS,
                    sort: Some(("title", 0)),
                    ..SearchBytes::default()
                },
                SearchOptions::new()
                    .with_sort_keys()
                    .sort_by("title", Order::Asc),
                "*",
            ),
            (
                SearchBytes {
                    sort: Some(("price", 0)),
                    limit: Some((2, 2)),
                    ..SearchBytes::default()
                },
                SearchOptions::new()
                    .sort_by("price", Order::Asc)
                    .limit(2, 2),
                "*",
            ),
            (
                SearchBytes {
                    returned: vec![("price", "cost")],
                    ..SearchBytes::default()
                },
                SearchOptions::new().return_as("price", "cost"),
                "red",
            ),
            (
                SearchBytes {
                    filters: vec![
                        ("price", Bound::In(9.0), Bound::None),
                        ("price", Bound::None, Bound::Ex(31.0)),
                    ],
                    ..SearchBytes::default()
                },
                SearchOptions::new()
                    .filter("price", "9", "+inf")
                    .filter("price", "-inf", "(31"),
                "*",
            ),
            (
                SearchBytes {
                    in_keys: vec!["item:2", "item:5"],
                    ..SearchBytes::default()
                },
                SearchOptions::new().in_keys(&["item:2", "item:5"]),
                "blue",
            ),
            (
                SearchBytes {
                    params: vec![("c", "scarves")],
                    dialect: Some(2),
                    ..SearchBytes::default()
                },
                SearchOptions::new().params(&[("c", "scarves")]).dialect(2),
                "@cat:{$c}",
            ),
            (
                SearchBytes {
                    flags: VERBATIM,
                    ..SearchBytes::default()
                },
                SearchOptions::new().verbatim(),
                "hats",
            ),
            (
                SearchBytes {
                    summarize: Some([many_of(vec![]), opt(None), opt(None), opt(None)].concat()),
                    highlight: Some([many_of(vec![]), s(""), s("")].concat()),
                    ..SearchBytes::default()
                },
                SearchOptions::new().summarize().highlight(),
                "wool",
            ),
        ];
        for (request, typed, query) in &cases {
            let expected = direct.search("shop", query, typed).unwrap();
            assert_eq!(
                call(&request.bytes("shop", query)),
                reply(|o| reply::search(&expected, o)),
                "{query}"
            );
        }
        // The cases changed the reply: the first one shows keys only.
        let keys_only = direct
            .search("shop", "red", &SearchOptions::new().no_content())
            .unwrap();
        assert!(keys_only.documents.iter().all(|d| d.fields.is_empty()));
        // An index that is not there, and a query the engine refuses, are the engine's errors.
        assert_eq!(
            run(
                &called,
                op::SEARCH,
                &SearchBytes::default().bytes("nope", "*")
            )
            .unwrap_err(),
            direct
                .search("nope", "*", &SearchOptions::new())
                .unwrap_err()
                .to_string()
        );
        assert_eq!(
            run(
                &called,
                op::SEARCH,
                &SearchBytes::default().bytes("shop", "@price:[")
            )
            .unwrap_err(),
            direct
                .search("shop", "@price:[", &SearchOptions::new())
                .unwrap_err()
                .to_string()
        );
    }

    #[test]
    fn search_pages_by_token_match_the_engine() {
        let (called, direct) = (shop(), shop());
        let by_price = SearchOptions::new().sort_by("price", Order::Asc);
        // By a sort, and by score.
        for (query, sort, typed, total) in [
            ("*", Some(("price", 0)), by_price, 7),
            ("red", None, SearchOptions::new(), 4),
        ] {
            let typed = typed.limit(0, 2);
            let mut request = SearchBytes {
                flags: WITH_PAGE_TOKEN,
                limit: Some((0, 2)),
                sort,
                ..SearchBytes::default()
            };
            let mut options = typed.clone().with_page_token();
            let mut keys = std::collections::BTreeSet::new();
            loop {
                let page = direct.search("shop", query, &options).unwrap();
                assert_eq!(
                    run(&called, op::SEARCH, &request.bytes("shop", query)).unwrap(),
                    reply(|o| reply::search(&page, o)),
                    "{query}"
                );
                for document in page.documents {
                    assert!(keys.insert(document.key), "a document came twice");
                }
                let Some(token) = page.page_token else { break };
                // A token asks for the next one: the flag is not needed with it.
                request.flags = 0;
                request.after = Some(token.as_bytes().to_vec());
                options = typed.clone().after(&token);
            }
            assert_eq!(keys.len(), total, "{query}");
        }

        // Damaged and empty tokens, and a token of another search, are errors.
        let first = SearchOptions::new().limit(0, 2).with_page_token();
        let token = direct.search("shop", "red", &first).unwrap().page_token;
        let token = token.unwrap().as_bytes().to_vec();
        for (after, query) in [
            (b"not a token".to_vec(), "red"),
            (Vec::new(), "red"),
            (token, "blue"),
        ] {
            let request = SearchBytes {
                after: Some(after),
                ..SearchBytes::default()
            };
            let error = run(&called, op::SEARCH, &request.bytes("shop", query)).unwrap_err();
            assert!(error.contains("page token"), "{error}");
        }
    }

    /// A step of an aggregate request.
    fn step_load(fields: &[(&str, &str)]) -> Vec<u8> {
        [
            vec![0, 0],
            many_of(
                fields
                    .iter()
                    .map(|(name, alias)| [s(name), s(alias)].concat())
                    .collect(),
            ),
        ]
        .concat()
    }

    fn step_load_all() -> Vec<u8> {
        vec![0, 1]
    }

    fn step_group_by(fields: &[&str], reducers: &[(&str, &[&str], &str)]) -> Vec<u8> {
        [
            vec![1],
            many_of(strings(fields)),
            many_of(
                reducers
                    .iter()
                    .map(|(function, args, alias)| {
                        [s(function), many_of(strings(args)), s(alias)].concat()
                    })
                    .collect(),
            ),
        ]
        .concat()
    }

    fn step_apply(expression: &str, name: &str) -> Vec<u8> {
        [vec![2], s(expression), s(name)].concat()
    }

    fn step_filter(expression: &str) -> Vec<u8> {
        [vec![3], s(expression)].concat()
    }

    fn step_sort(keys: &[(&str, u8)], max: Option<u64>) -> Vec<u8> {
        [
            vec![4],
            many_of(
                keys.iter()
                    .map(|(field, order)| [s(field), vec![*order]].concat())
                    .collect(),
            ),
            opt(max.map(|m| m.to_le_bytes().to_vec())),
        ]
        .concat()
    }

    fn step_limit(offset: u64, count: u64) -> Vec<u8> {
        [
            vec![5],
            offset.to_le_bytes().to_vec(),
            count.to_le_bytes().to_vec(),
        ]
        .concat()
    }

    /// An aggregate request: the flags, a dialect, params, a timeout, in-fields and the steps.
    fn aggregate_bytes(
        query: &str,
        flags: u8,
        dialect: Option<u32>,
        params: &[(&str, &str)],
        timeout: Option<u64>,
        in_fields: &[&str],
        steps: &[Vec<u8>],
    ) -> Vec<u8> {
        [
            on_index("shop"),
            s(query),
            vec![flags],
            opt(dialect.map(|d| d.to_le_bytes().to_vec())),
            many_of(
                params
                    .iter()
                    .map(|(name, value)| [s(name), s(value)].concat())
                    .collect(),
            ),
            opt(timeout.map(|t| t.to_le_bytes().to_vec())),
            many_of(strings(in_fields)),
            many_of(steps.to_vec()),
        ]
        .concat()
    }

    fn aggregate_reply(
        engine: &Rations,
        query: &str,
        options: &AggregateOptions,
    ) -> (Vec<u8>, usize) {
        let result = engine.aggregate("shop", query, options).unwrap();
        (reply(|o| reply::aggregate(&result, o)), result.rows.len())
    }

    #[test]
    fn aggregate_steps_match_the_engine() {
        let (called, direct) = (shop(), shop());
        let check = |query: &str, request: Vec<u8>, typed: AggregateOptions| {
            let (expected, rows) = aggregate_reply(&direct, query, &typed);
            assert_eq!(
                run(&called, op::AGGREGATE, &request).unwrap(),
                expected,
                "{query}"
            );
            rows
        };

        // No steps.
        check(
            "*",
            aggregate_bytes("*", 0, None, &[], None, &[], &[]),
            AggregateOptions::new(),
        );

        // Every step kind, in a pipeline: load, apply, filter, group by with reducers, sort by
        // with a maximum, apply on the groups, filter and limit.
        let rows = check(
            "*",
            aggregate_bytes(
                "*",
                0,
                None,
                &[],
                None,
                &[],
                &[
                    step_load(&[("price", ""), ("cat", "")]),
                    step_apply("@price * 2", "double"),
                    step_filter("@price > 5"),
                    step_group_by(
                        &["cat"],
                        &[
                            ("COUNT", &[], "n"),
                            ("SUM", &["@double"], "total"),
                            ("MAX", &["@price"], ""),
                        ],
                    ),
                    step_sort(&[("total", 1), ("cat", 0)], Some(3)),
                    step_apply("@total / @n", "mean"),
                    step_filter("@n >= 1"),
                    step_limit(1, 2),
                ],
            ),
            AggregateOptions::new()
                .load(&["price", "cat"])
                .apply("@price * 2", "double")
                .filter("@price > 5")
                .group_by(
                    &["cat"],
                    &[
                        Reduce::count().alias("n"),
                        Reduce::new("SUM", &["@double"]).alias("total"),
                        Reduce::new("MAX", &["@price"]),
                    ],
                )
                .sort_by(&[("total", Order::Desc), ("cat", Order::Asc)], Some(3))
                .apply("@total / @n", "mean")
                .filter("@n >= 1")
                .limit(1, 2),
        );
        assert_eq!(rows, 2, "the limit left two of the three groups");

        // The same kinds in another order, and some of them repeated: a sort before the
        // grouping, two groupings, two limits, two applies and two filters.
        let rows = check(
            "*",
            aggregate_bytes(
                "*",
                0,
                None,
                &[],
                None,
                &[],
                &[
                    step_load_all(),
                    step_sort(&[("price", 1)], None),
                    step_limit(0, 6),
                    step_apply("@price + 1", "up"),
                    step_apply("@up + 1", "up2"),
                    step_filter("@up2 > 10"),
                    step_group_by(&["cat"], &[("COUNT", &[], "n"), ("AVG", &["@up2"], "avg")]),
                    step_filter("@n > 0"),
                    step_group_by(
                        &["n"],
                        &[("COUNT", &[], "cats"), ("TOLIST", &["@cat"], "names")],
                    ),
                    step_limit(0, 5),
                    step_limit(0, 1),
                ],
            ),
            AggregateOptions::new()
                .load_all()
                .sort_by(&[("price", Order::Desc)], None)
                .limit(0, 6)
                .apply("@price + 1", "up")
                .apply("@up + 1", "up2")
                .filter("@up2 > 10")
                .group_by(
                    &["cat"],
                    &[
                        Reduce::count().alias("n"),
                        Reduce::new("AVG", &["@up2"]).alias("avg"),
                    ],
                )
                .filter("@n > 0")
                .group_by(
                    &["n"],
                    &[
                        Reduce::count().alias("cats"),
                        Reduce::new("TOLIST", &["@cat"]).alias("names"),
                    ],
                )
                .limit(0, 5)
                .limit(0, 1),
        );
        assert_eq!(rows, 1);

        // A load of fields with and without an alias keeps their order and names; the flags,
        // a dialect, params and a timeout are the library's.
        check(
            "@cat:{$c}",
            aggregate_bytes(
                "@cat:{$c}",
                0b11,
                Some(2),
                &[("c", "hats")],
                Some(100),
                &[],
                &[
                    step_load(&[("title", ""), ("price", "cost"), ("cat", "")]),
                    step_apply("@cost + 1", "next"),
                ],
            ),
            AggregateOptions::new()
                .verbatim()
                .add_scores()
                .dialect(2)
                .params(&[("c", "hats")])
                .timeout_ms(100)
                .load(&["title"])
                .load_as("price", "cost")
                .load(&["cat"])
                .apply("@cost + 1", "next"),
        );
        // The fields the words are looked for in.
        for (fields, left) in [(["title"], true), (["cat"], false)] {
            let rows = check(
                "red",
                aggregate_bytes(
                    "red",
                    0,
                    None,
                    &[],
                    None,
                    &fields,
                    &[step_load(&[("price", "")])],
                ),
                AggregateOptions::new().in_fields(&fields).load(&["price"]),
            );
            assert_eq!(rows > 0, left, "{fields:?}");
        }
        // The engine refuses a bad expression and an unknown index with its own text.
        let bad = aggregate_bytes("*", 0, None, &[], None, &[], &[step_apply("@price +", "x")]);
        assert_eq!(
            run(&called, op::AGGREGATE, &bad).unwrap_err(),
            direct
                .aggregate("shop", "*", &AggregateOptions::new().apply("@price +", "x"))
                .unwrap_err()
                .to_string()
        );
    }

    /// The id and the rest of a cursor batch reply.
    fn split_cursor(reply: &[u8]) -> (i64, Vec<u8>) {
        assert_eq!(reply[0], tag::CURSOR);
        let mut id = [0u8; 8];
        id.copy_from_slice(&reply[1..9]);
        (i64::from_le_bytes(id), reply[9..].to_vec())
    }

    /// An error text without the (random) cursor id it names: the text up to "id: ".
    fn no_id(text: String) -> String {
        match text.find("id: ") {
            Some(at) => text[..at].to_owned(),
            None => text,
        }
    }

    #[test]
    fn cursor_operations_match_the_engine() {
        let (called, direct) = (shop(), shop());
        let typed = AggregateOptions::new().load(&["price"]);
        let steps = [step_load(&[("price", "")])];
        let open = |count: Option<u32>, idle: Option<u32>| {
            [
                aggregate_bytes("*", 0, None, &[], None, &[], &steps),
                opt(count.map(|c| c.to_le_bytes().to_vec())),
                opt(idle.map(|c| c.to_le_bytes().to_vec())),
            ]
            .concat()
        };

        // Opened with 3 rows a batch, read to its end.
        let first_called = run(&called, op::AGGREGATE_CURSOR, &open(Some(3), None)).unwrap();
        let first_direct = direct
            .aggregate_cursor("shop", "*", &typed, Some(3), None)
            .unwrap();
        let (id_called, rest) = split_cursor(&first_called);
        assert_ne!(id_called, 0, "the cursor has more rows");
        let direct_reply = reply(|o| reply::cursor(&first_direct, o));
        assert_eq!(rest, split_cursor(&direct_reply).1);
        let id_direct = first_direct.id;

        let read = |id: i64, count: Option<u32>| {
            [
                s("shop"),
                id.to_le_bytes().to_vec(),
                opt(count.map(|c| c.to_le_bytes().to_vec())),
            ]
            .concat()
        };
        // A read of 2 rows, then the rest.
        let second_called = run(&called, op::CURSOR_READ, &read(id_called, Some(2))).unwrap();
        let second_direct = direct.cursor_read("shop", id_direct, Some(2)).unwrap();
        assert_eq!(
            split_cursor(&second_called).1,
            split_cursor(&reply(|o| reply::cursor(&second_direct, o))).1
        );
        assert_eq!(second_direct.rows.len(), 2);
        let third_called = run(&called, op::CURSOR_READ, &read(id_called, Some(10))).unwrap();
        let third_direct = direct.cursor_read("shop", id_direct, Some(10)).unwrap();
        let (last_id, last_rows) = split_cursor(&third_called);
        assert_eq!(
            last_rows,
            split_cursor(&reply(|o| reply::cursor(&third_direct, o))).1
        );
        assert_eq!(
            (last_id, third_direct.id),
            (0, 0),
            "the last batch ends the cursor"
        );
        // The cursor is gone: both fail with the engine's text.
        assert_eq!(
            no_id(run(&called, op::CURSOR_READ, &read(id_called, None)).unwrap_err()),
            no_id(
                direct
                    .cursor_read("shop", id_direct, None)
                    .unwrap_err()
                    .to_string()
            )
        );

        // Delete: the cursor goes, a second delete fails with the engine's text.
        let again_called =
            split_cursor(&run(&called, op::AGGREGATE_CURSOR, &open(Some(2), None)).unwrap()).0;
        let again_direct = direct
            .aggregate_cursor("shop", "*", &typed, Some(2), None)
            .unwrap()
            .id;
        let delete = |id: i64| [s("shop"), id.to_le_bytes().to_vec()].concat();
        assert_eq!(
            run(&called, op::CURSOR_DELETE, &delete(again_called)).unwrap(),
            [tag::OK]
        );
        direct.cursor_delete("shop", again_direct).unwrap();
        assert_eq!(
            no_id(run(&called, op::CURSOR_DELETE, &delete(again_called)).unwrap_err()),
            no_id(
                direct
                    .cursor_delete("shop", again_direct)
                    .unwrap_err()
                    .to_string()
            )
        );
        assert!(run(&called, op::CURSOR_READ, &read(again_called, None)).is_err());

        // Sweep: a cursor idle for longer than its limit is freed and counted.
        for (e, call) in [(&called, true), (&direct, false)] {
            if call {
                run(e, op::AGGREGATE_CURSOR, &open(Some(2), Some(1))).unwrap();
            } else {
                e.aggregate_cursor(
                    "shop",
                    "*",
                    &typed,
                    Some(2),
                    Some(std::time::Duration::from_millis(1)),
                )
                .unwrap();
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(30));
        let freed = direct.cursor_sweep();
        assert_eq!(freed, 1);
        assert_eq!(
            run(&called, op::CURSOR_SWEEP, &[]).unwrap(),
            reply(|o| int(freed as i64, o))
        );
        assert_eq!(
            run(&called, op::CURSOR_SWEEP, &[]).unwrap(),
            reply(|o| int(0, o))
        );

        // A cursor read through a dropped index fails as in the engine.
        let open_again =
            split_cursor(&run(&called, op::AGGREGATE_CURSOR, &open(Some(2), None)).unwrap()).0;
        let open_direct = direct
            .aggregate_cursor("shop", "*", &typed, Some(2), None)
            .unwrap()
            .id;
        for e in [&called, &direct] {
            e.drop_index("shop", false).unwrap();
        }
        assert_eq!(
            no_id(run(&called, op::CURSOR_READ, &read(open_again, None)).unwrap_err()),
            no_id(
                direct
                    .cursor_read("shop", open_direct, None)
                    .unwrap_err()
                    .to_string()
            )
        );
    }

    #[test]
    fn bad_search_and_aggregate_requests_are_errors() {
        let engine = shop();
        let first = SearchOptions::new().limit(0, 1).with_page_token();
        let token = engine.search("shop", "red", &first).unwrap().page_token;
        let full_search = SearchBytes {
            flags: EXPLAIN | WITH_SORT_KEYS,
            limit: Some((0, 5)),
            sort: Some(("price", 1)),
            returned: vec![("title", "")],
            scorer: "BM25STD",
            in_fields: vec!["title"],
            in_keys: vec!["item:0"],
            filters: vec![("price", Bound::In(0.0), Bound::Ex(100.0))],
            params: vec![("a", "b")],
            dialect: Some(2),
            slop: Some(1),
            language: "english",
            timeout: Some(5),
            summarize: Some(
                [
                    many_of(strings(&["title"])),
                    opt(Some(1u32.to_le_bytes().to_vec())),
                    opt(Some(1u32.to_le_bytes().to_vec())),
                    opt(Some(s("-"))),
                ]
                .concat(),
            ),
            highlight: Some([many_of(strings(&["title"])), s("<"), s(">")].concat()),
            after: token.map(|token| token.as_bytes().to_vec()),
            field_filters: vec![
                [vec![0], s("cat"), many_of(strings(&["shoes"]))].concat(),
                [vec![1], s("price"), vec![0], Bound::Ex(9.0).bytes()].concat(),
            ],
            text: Some(
                [
                    s("red"),
                    many_of(strings(&["title"])),
                    opt(Some([vec![0], s("english")].concat())),
                    opt(Some(s("en"))),
                ]
                .concat(),
            ),
            should: Some([s("x"), many_of(vec![]), opt(None), opt(None)].concat()),
        }
        .bytes("shop", "red");
        let full_aggregate = aggregate_bytes(
            "*",
            0b11,
            Some(2),
            &[("a", "b")],
            Some(5),
            &[],
            &[
                step_load(&[("price", "p"), ("cat", "")]),
                step_load_all(),
                step_group_by(&["cat"], &[("COUNT", &["@x"], "n")]),
                step_apply("@n", "m"),
                step_filter("@m > 0"),
                step_sort(&[("m", 1)], Some(2)),
                step_limit(0, 1),
            ],
        );
        let full_cursor = [
            full_aggregate.clone(),
            opt(Some(2u32.to_le_bytes().to_vec())),
            opt(Some(9u32.to_le_bytes().to_vec())),
        ]
        .concat();
        let full_read = [
            s("shop"),
            1i64.to_le_bytes().to_vec(),
            opt(Some(3u32.to_le_bytes().to_vec())),
        ]
        .concat();
        let full_delete = [s("shop"), 1i64.to_le_bytes().to_vec()].concat();
        let probes = [
            (op::SEARCH, full_search.clone()),
            (op::AGGREGATE, full_aggregate.clone()),
            (op::AGGREGATE_CURSOR, full_cursor),
            (op::CURSOR_READ, full_read),
            (op::CURSOR_DELETE, full_delete),
        ];
        // A truncated request, for every operation, at every length.
        for (operation, full) in &probes {
            for cut in 0..full.len() {
                assert!(
                    run(&engine, *operation, &full[..cut]).is_err(),
                    "op {operation} cut at {cut}"
                );
            }
            // Bytes left over.
            let mut long = full.clone();
            long.push(0);
            assert!(
                run(&engine, *operation, &long).is_err(),
                "op {operation} long"
            );
        }
        assert!(run(&engine, op::CURSOR_SWEEP, &[0]).is_err());

        let bad_search = |change: &dyn Fn(&mut SearchBytes)| {
            let mut request = SearchBytes::default();
            change(&mut request);
            run(&engine, op::SEARCH, &request.bytes("shop", "*")).unwrap_err()
        };
        assert!(bad_search(&|r| r.flags = 1 << 7).contains("flags"));
        assert!(bad_search(&|r| r.sort = Some(("price", 2))).contains("order"));
        assert!(bad_search(&|r| r.dialect = Some(300)).contains("dialect"));
        assert!(
            bad_search(&|r| r.returned = vec![("title", "a"), ("price", "")]).contains("alias")
        );
        assert!(
            bad_search(&|r| r.filters = vec![("price", Bound::In(f64::NAN), Bound::None)])
                .contains("not a number")
        );
        // A bound kind that is not 0, 1 or 2.
        let mut odd_bound = SearchBytes {
            filters: vec![("price", Bound::None, Bound::None)],
            ..SearchBytes::default()
        }
        .bytes("shop", "*");
        // The filter is followed by params (0), dialect, slop, language, timeout, summarize,
        // highlight, page token, typed filters (0) and text (all absent): u32 + u8 + u8 + u32 +
        // u8 + u8 + u8 + u8 + u32 + u8 bytes.
        let tail = 4 + 1 + 1 + 4 + 1 + 1 + 1 + 1 + 4 + 1;
        let kind_at = odd_bound.len() - tail - 2;
        odd_bound[kind_at] = 3;
        assert!(run(&engine, op::SEARCH, &odd_bound)
            .unwrap_err()
            .contains("bound kind"));
        // Not UTF-8 in a query, and a count that the request cannot hold.
        let mut bad_text = on_index("shop");
        bad_text.extend(1u32.to_le_bytes());
        bad_text.push(0xff);
        assert!(run(&engine, op::SEARCH, &bad_text).is_err());
        let mut huge = [on_index("shop"), s("*")].concat();
        huge.extend(0u16.to_le_bytes());
        huge.extend([0, 0]);
        huge.extend(u32::MAX.to_le_bytes());
        assert!(run(&engine, op::SEARCH, &huge).is_err());
        // The engine's refusals are errors with its text.
        for (index, query) in [("nope", "*"), ("shop", "@price:[")] {
            assert!(run(
                &engine,
                op::SEARCH,
                &SearchBytes::default().bytes(index, query)
            )
            .is_err());
        }

        // Aggregation: flags, a step kind, a load mode, an order, a huge count of steps.
        let aggregate = |flags: u8, steps: &[Vec<u8>]| {
            run(
                &engine,
                op::AGGREGATE,
                &aggregate_bytes("*", flags, None, &[], None, &[], steps),
            )
            .unwrap_err()
        };
        assert!(aggregate(0b100, &[]).contains("flags"));
        assert!(aggregate(0, &[vec![9]]).contains("step"));
        assert!(aggregate(0, &[vec![0, 2]]).contains("load mode"));
        assert!(aggregate(0, &[step_sort(&[("price", 2)], None)]).contains("order"));
        assert_eq!(
            aggregate(0, &[step_apply("@price +", "x")]),
            engine
                .aggregate("shop", "*", &AggregateOptions::new().apply("@price +", "x"))
                .unwrap_err()
                .to_string()
        );
        let mut huge = aggregate_bytes("*", 0, None, &[], None, &[], &[]);
        let n = huge.len() - 4;
        huge[n..].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(run(&engine, op::AGGREGATE, &huge).is_err());
        // A cursor request cut off after its aggregate request, and a count the engine refuses.
        let cut = [
            aggregate_bytes("*", 0, None, &[], None, &[], &[]),
            vec![1, 1, 0],
        ]
        .concat();
        assert!(run(&engine, op::AGGREGATE_CURSOR, &cut).is_err());
        // A read of a cursor that is not there.
        let none = [s("shop"), 7i64.to_le_bytes().to_vec(), vec![0]].concat();
        assert!(run(&engine, op::CURSOR_READ, &none).is_err());
        assert!(run(
            &engine,
            op::CURSOR_DELETE,
            &[s("shop"), 7i64.to_le_bytes().to_vec()].concat()
        )
        .is_err());
    }

    #[test]
    fn calls_by_prefix_match_the_engine() {
        let (called, direct) = (shop(), shop());
        // `cats` is picked for its priority where it has the fields, else `shop` is.
        let cats = [
            s("cats"),
            many_of(strings(&["item:"])),
            s(""),
            vec![0],
            s(""),
            many_of(vec![]),
            many_of(vec![field_bytes("cat", "", 1, 0, None, None)]),
            many_of(vec![]),
        ]
        .concat();
        let with_priority =
            |priority: i64| [cats.clone(), priority.to_le_bytes().to_vec()].concat();
        for wrong in [i64::from(i32::MAX) + 1, i64::from(i32::MIN) - 1] {
            let error = run(&called, op::CREATE_INDEX, &with_priority(wrong)).unwrap_err();
            assert!(error.contains("32 bits"), "{error}");
        }
        run(&called, op::CREATE_INDEX, &with_priority(3)).unwrap();
        let typed = IndexDefinition::new("cats")
            .prefix("item:")
            .field(IndexField::tag("cat"))
            .priority(3);
        direct.create_index(&typed).unwrap();
        assert_eq!(
            called.index_info("cats").unwrap().definition,
            direct.index_info("cats").unwrap().definition
        );

        for (query, index) in [("@cat:{hats}", "cats"), ("@price:[5 40]", "shop")] {
            let request = SearchBytes {
                sort: Some(("cat", 0)),
                ..SearchBytes::default()
            };
            let options = SearchOptions::new().sort_by("cat", Order::Asc);
            let expected = direct.search_prefix("item:", query, &options).unwrap();
            assert_eq!(expected.index, index);
            assert_eq!(
                run(
                    &called,
                    op::SEARCH,
                    &request.bytes_on(on_prefix("item:"), query)
                )
                .unwrap(),
                reply(|o| reply::search(&expected, o))
            );
        }

        for (field, index) in [("cat", "cats"), ("price", "shop")] {
            let step = step_group_by(&[field], &[("COUNT", &[], "n")]);
            let by_index = aggregate_bytes("*", 0, None, &[], None, &[], &[step]);
            let rest = &by_index[on_index("shop").len()..];
            let request = [&on_prefix("item:"), rest].concat();
            let options = AggregateOptions::new().group_by(&[field], &[Reduce::count().alias("n")]);
            let expected = direct.aggregate_prefix("item:", "*", &options).unwrap();
            assert_eq!(expected.index, index);
            assert_eq!(
                run(&called, op::AGGREGATE, &request).unwrap(),
                reply(|o| reply::aggregate(&expected, o))
            );

            let two = opt(Some(2u32.to_le_bytes().to_vec()));
            let open = [request, two, vec![0]].concat();
            let opened = run(&called, op::AGGREGATE_CURSOR, &open).unwrap();
            let expected = direct
                .aggregate_prefix_cursor("item:", "*", &options, Some(2), None)
                .unwrap();
            assert_eq!(expected.index, index);
            let expected_id = expected.id;
            let expected = reply(|o| reply::cursor(&expected, o));
            let (id, batch) = split_cursor(&opened);
            assert_eq!(batch, split_cursor(&expected).1);
            // The rest is read through the index that the reply named.
            let read = [s(index), id.to_le_bytes().to_vec(), vec![0]].concat();
            let rest = run(&called, op::CURSOR_READ, &read).unwrap();
            let expected = direct.cursor_read(index, expected_id, None).unwrap();
            let expected = reply(|o| reply::cursor(&expected, o));
            assert_eq!(split_cursor(&rest).1, split_cursor(&expected).1);
        }

        // The errors are the engine's, and a target of another kind is one too.
        for (prefix, query) in [("item:", "@nope:{x}"), ("shoe:", "*")] {
            let request = SearchBytes::default().bytes_on(on_prefix(prefix), query);
            let expected = direct.search_prefix(prefix, query, &SearchOptions::new());
            assert_eq!(
                run(&called, op::SEARCH, &request).unwrap_err(),
                expected.unwrap_err().to_string()
            );
        }
        let odd = [vec![2], s("shop")].concat();
        let error = run(
            &called,
            op::SEARCH,
            &SearchBytes::default().bytes_on(odd, "*"),
        );
        assert!(error.unwrap_err().contains("target"));
    }

    /// Every cut of a request with a target is an error, and so is a target that is not one.
    #[test]
    fn a_cut_or_garbled_target_is_an_error() {
        let engine = shop();
        let steps = [step_group_by(&["cat"], &[("COUNT", &[], "n")])];
        let by_index = aggregate_bytes("*", 0, None, &[], None, &[], &steps);
        let rest = &by_index[on_index("shop").len()..];
        for target in [on_index("shop"), on_prefix("item:")] {
            let aggregate = [&target[..], rest].concat();
            let two = opt(Some(2u32.to_le_bytes().to_vec()));
            let whole = [
                (
                    op::SEARCH,
                    SearchBytes::default().bytes_on(target.clone(), "*"),
                ),
                (op::AGGREGATE, aggregate.clone()),
                (op::AGGREGATE_CURSOR, [aggregate, two, vec![0]].concat()),
            ];
            for (operation, request) in whole {
                run(&engine, operation, &request).unwrap();
                for cut in 0..request.len() {
                    let cut = &request[..cut];
                    assert!(run(&engine, operation, cut).is_err(), "{operation} {cut:?}");
                }
                let longer = [&request[..], &[0]].concat();
                assert!(run(&engine, operation, &longer).is_err());
                for kind in 2..=u8::MAX {
                    let mut odd = request.clone();
                    odd[0] = kind;
                    let error = run(&engine, operation, &odd).unwrap_err();
                    assert!(error.contains("target"), "{error}");
                }
                // A name longer than the request, and one that is not UTF-8.
                let mut long = request.clone();
                long[1..5].copy_from_slice(&u32::MAX.to_le_bytes());
                assert!(run(&engine, operation, &long).is_err());
                let mut bytes = request.clone();
                bytes[5] = 0xff;
                assert!(run(&engine, operation, &bytes).is_err());
            }
        }
        // The empty prefix is one, which no index here has; an empty name is no index.
        for target in [on_prefix(""), on_index("")] {
            let request = SearchBytes::default().bytes_on(target, "*");
            assert!(run(&engine, op::SEARCH, &request).is_err());
        }
    }

    #[test]
    fn free_unused_memory_says_whether_it_freed_some() {
        let engine = engine();
        for i in 0..5000 {
            engine
                .hash_set(&format!("h{i}"), &[("a", i.to_string().as_bytes())])
                .unwrap();
        }
        let free = || run(&engine, op::FREE_UNUSED_MEMORY, &[]).unwrap();
        assert_eq!(free(), reply(|out| int(0, out)));
        for i in 0..4000 {
            engine.delete(&format!("h{i}"));
        }
        assert_eq!(free(), reply(|out| int(1, out)));
        while free() == reply(|out| int(1, out)) {}
        assert!(!engine.db().has_unused_memory());
        assert_eq!(engine.list_keys("*").unwrap().len(), 1000);
        assert!(run(&engine, op::FREE_UNUSED_MEMORY, &[0]).is_err());
    }
}

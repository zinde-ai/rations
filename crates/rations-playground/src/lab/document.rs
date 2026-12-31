//! Document and key routes of the Search lab (see [`super`] for the conventions). A document is a
//! hash; these routes work on any key, whether an index covers it or not.
//!
//! `{*key}` is the whole rest of the path, so a key may hold `/`. A page percent-encodes the key
//! (`encodeURIComponent`). A browser resolves the path segments `.` and `..` away (also as
//! `%2E`), so a page cannot reach a key that is exactly one of them here; such a key, and the
//! empty key, can still be listed, and deleted with `POST /api/lab/keys/delete`.
//!
//! `GET /api/lab/keys?prefix=&after=&limit=` lists the keys that start with `prefix` (absent:
//! every key), sorted by bytes. The prefix is taken literally: `*`, `?`, `[` and `\` match only
//! themselves. `after` starts the page behind that key, which need not exist; `limit` is 1 to 500,
//! 50 when absent, else a 400. The server sends every matching key and the playground cuts the
//! page, then reads the fields of the page's keys. It answers
//! `{"total": n, "keys": [{"key", "kind", "fields", "binary"}], "next": "..."}`:
//!
//! - `total` counts every key under the prefix, whatever `after` is.
//! - `kind` is `"hash"`, or `"suggestions"` for a key that holds a suggestion dictionary; the
//!   `fields` of a dictionary are empty.
//! - `next` is the `after` of the next page, or `null` on the last one. A key that is deleted or
//!   expires while the page is read is left out, so a page can be shorter than `limit` and still
//!   have a `next`.
//!
//! `fields` is always an object of field names and values as lossy UTF-8 text. `binary` names the
//! fields whose bytes are not UTF-8: their text is not the stored value, so a page must not write
//! it back.
//!
//! | Call on `/api/lab/documents/{*key}` | Answers |
//! |---|---|
//! | `GET` | `{"key", "found", "fields", "binary"}`; a missing key has `found` false and no fields |
//! | `PATCH {"fields": {...}}` | `{"key", "added"}`: sets the fields, the others stay; `added` counts the new ones |
//! | `PUT {"fields": {...}}` | `{"key", "added", "removed"}`: the document has exactly these fields afterwards |
//! | `DELETE` | `{"key", "deleted"}`; `deleted` is false if there was no such key |
//!
//! The values of a body are JSON strings; at least one field is needed. `PATCH` and `PUT` create a
//! missing document and keep the expiry of an existing one.
//!
//! **`PUT` is not one atomic write.** It sets the fields (`HashSet`), then removes the ones the
//! body does not name (`HashRemove`, with the names read in between). The key is never missing,
//! but a reader can see new and old fields together for a moment, and if the second write fails
//! the old fields stay; sending the same `PUT` again finishes it.
//!
//! `POST /api/lab/keys/exists` and `POST /api/lab/keys/delete` take `{"keys": [...]}` and answer
//! `{"count": n}`: the keys that exist (a key named twice counts twice), or that were deleted. An
//! empty list is the server's 400. Deleting also deletes suggestion dictionaries.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures::stream::{self, StreamExt, TryStreamExt};
use rations_server::pb;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::search::invalid;
use super::{parse_body, LabResult};
use crate::data::DataService;

/// How many keys a page has when a call gives no `limit`.
pub const DEFAULT_LIMIT: usize = 50;
/// The most keys of one page.
pub const MAX_LIMIT: usize = 500;
/// How many `HashGetAll` calls of a page are in flight at once.
const PARALLEL_READS: usize = 16;

/// Query of `GET /api/lab/keys`.
#[derive(Debug, Default, Deserialize)]
pub struct KeysQuery {
    /// The literal prefix of the keys; absent or empty means every key.
    #[serde(default)]
    pub prefix: String,
    /// Only keys behind this one; absent means from the first.
    pub after: Option<String>,
    /// Keys in the page, 1 to [`MAX_LIMIT`]; absent means [`DEFAULT_LIMIT`].
    pub limit: Option<usize>,
}

/// Body of `PATCH` and `PUT /api/lab/documents/{*key}`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FieldsBody {
    /// The fields to write, as text.
    pub fields: BTreeMap<String, String>,
}

/// Body of `POST /api/lab/keys/exists` and `POST /api/lab/keys/delete`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeysBody {
    /// The keys to count or delete.
    pub keys: Vec<String>,
}

/// What a listed key holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyKind {
    /// A hash (a document).
    Hash,
    /// A suggestion dictionary; it has no fields.
    Suggestions,
}

/// The fields of a hash as JSON: values as lossy text, and which of them are not text.
#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct DocumentFields {
    /// Field name to value, as lossy UTF-8 text.
    pub fields: BTreeMap<String, String>,
    /// The names of the fields whose bytes are not UTF-8, sorted.
    pub binary: Vec<String>,
}

impl DocumentFields {
    fn from_pb(fields: Vec<pb::Field>) -> Self {
        let mut out = Self::default();
        for field in fields {
            let text = String::from_utf8(field.value).unwrap_or_else(|e| {
                out.binary.push(field.name.clone());
                String::from_utf8_lossy(e.as_bytes()).into_owned()
            });
            out.fields.insert(field.name, text);
        }
        out.binary.sort_unstable();
        out
    }
}

/// One key of a `GET /api/lab/keys` page.
#[derive(Debug, Serialize)]
pub struct ListedKey {
    /// The key.
    pub key: String,
    /// What it holds.
    pub kind: KeyKind,
    /// Its fields; none for a suggestion dictionary.
    #[serde(flatten)]
    pub document: DocumentFields,
}

/// The document and key routes, to be merged into [`super::router`].
pub(crate) fn routes() -> Router<Arc<DataService>> {
    Router::new()
        .route("/api/lab/keys", get(list))
        .route("/api/lab/keys/exists", post(exists))
        .route("/api/lab/keys/delete", post(delete_many))
        .route(
            "/api/lab/documents/{*key}",
            get(read).patch(patch).put(replace).delete(delete_one),
        )
}

/// `text` with the characters a key glob gives a meaning (`*`, `?`, `[`, `\`) escaped, so the
/// pattern matches only the text itself. Append `*` to match every key that starts with it.
pub(crate) fn escape_glob(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        if matches!(c, '*' | '?' | '[' | '\\') {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// Cuts one page out of sorted `keys`: at most `limit` keys behind `after`, and the `after` of the
/// next page if there are more.
fn page(keys: Vec<String>, after: Option<&str>, limit: usize) -> (Vec<String>, Option<String>) {
    let start = after.map_or(0, |after| keys.partition_point(|k| k.as_str() <= after));
    let more = keys.len() - start > limit;
    let page: Vec<String> = keys.into_iter().skip(start).take(limit).collect();
    let next = if more { page.last().cloned() } else { None };
    (page, next)
}

type Svc = State<Arc<DataService>>;

/// Reads one key of a page; `None` if it is gone by now.
async fn read_listed(service: &DataService, key: String) -> LabResult<Option<ListedKey>> {
    let reply = service
        .rations()
        .hash_get_all(pb::HashKeyRequest { key: key.clone() })
        .await;
    match reply {
        Ok(reply) => {
            let fields = reply.into_inner().fields;
            // A hash has at least one field, so none means the key was deleted or expired.
            Ok((!fields.is_empty()).then(|| ListedKey {
                key,
                kind: KeyKind::Hash,
                document: DocumentFields::from_pb(fields),
            }))
        }
        // The only other thing a key holds is a suggestion dictionary. The code alone does not
        // say so: a call that reached a replica has the same one.
        Err(status)
            if status.code() == tonic::Code::FailedPrecondition
                && status.message().starts_with("WRONGTYPE ") =>
        {
            Ok(Some(ListedKey {
                key,
                kind: KeyKind::Suggestions,
                document: DocumentFields::default(),
            }))
        }
        Err(status) => Err(status.into()),
    }
}

async fn list(State(service): Svc, Query(query): Query<KeysQuery>) -> LabResult<Json<Value>> {
    let limit = query.limit.unwrap_or(DEFAULT_LIMIT);
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Err(invalid(&format!("limit is 1 to {MAX_LIMIT}")));
    }
    let keys = service
        .rations()
        .list_keys(pb::ListKeysRequest {
            pattern: format!("{}*", escape_glob(&query.prefix)),
        })
        .await?
        .into_inner()
        .keys;
    let total = keys.len();
    let (keys, next) = page(keys, query.after.as_deref(), limit);
    let service = &service;
    let listed: Vec<Option<ListedKey>> = stream::iter(keys)
        .map(|key| read_listed(service, key))
        .buffered(PARALLEL_READS)
        .try_collect()
        .await?;
    let listed: Vec<ListedKey> = listed.into_iter().flatten().collect();
    Ok(Json(
        json!({ "total": total, "keys": listed, "next": next }),
    ))
}

async fn read(State(service): Svc, Path(key): Path<String>) -> LabResult<Json<Value>> {
    let fields = service
        .rations()
        .hash_get_all(pb::HashKeyRequest { key: key.clone() })
        .await?
        .into_inner()
        .fields;
    let found = !fields.is_empty();
    let DocumentFields { fields, binary } = DocumentFields::from_pb(fields);
    Ok(Json(
        json!({ "key": key, "found": found, "fields": fields, "binary": binary }),
    ))
}

/// Sets fields of a hash with one `HashSet`; how many are new.
async fn set(service: &DataService, key: &str, fields: BTreeMap<String, String>) -> LabResult<u64> {
    let reply = service
        .rations()
        .hash_set(pb::HashSetRequest {
            key: key.to_owned(),
            fields: fields
                .into_iter()
                .map(|(name, value)| pb::Field {
                    name,
                    value: value.into_bytes(),
                })
                .collect(),
        })
        .await?;
    Ok(reply.into_inner().added)
}

async fn patch(
    State(service): Svc,
    Path(key): Path<String>,
    body: axum::body::Bytes,
) -> LabResult<Json<Value>> {
    let body: FieldsBody = parse_body(&body)?;
    let added = set(&service, &key, body.fields).await?;
    Ok(Json(json!({ "key": key, "added": added })))
}

async fn replace(
    State(service): Svc,
    Path(key): Path<String>,
    body: axum::body::Bytes,
) -> LabResult<Json<Value>> {
    let body: FieldsBody = parse_body(&body)?;
    // Set first, so the hash always has a field and the key (with its expiry) stays.
    let added = set(&service, &key, body.fields.clone()).await?;
    let mut client = service.rations();
    let mut old = client
        .hash_field_names(pb::HashKeyRequest { key: key.clone() })
        .await?
        .into_inner()
        .names;
    old.retain(|name| !body.fields.contains_key(name));
    let removed = if old.is_empty() {
        0
    } else {
        client
            .hash_remove(pb::HashRemoveRequest {
                key: key.clone(),
                fields: old,
            })
            .await?
            .into_inner()
            .removed
    };
    Ok(Json(
        json!({ "key": key, "added": added, "removed": removed }),
    ))
}

async fn delete_one(State(service): Svc, Path(key): Path<String>) -> LabResult<Json<Value>> {
    let count = service
        .rations()
        .delete_keys(pb::KeysRequest {
            keys: vec![key.clone()],
        })
        .await?
        .into_inner()
        .count;
    Ok(Json(json!({ "key": key, "deleted": count > 0 })))
}

async fn exists(State(service): Svc, body: axum::body::Bytes) -> LabResult<Json<Value>> {
    let KeysBody { keys } = parse_body(&body)?;
    let reply = service
        .rations()
        .key_exists(pb::KeysRequest { keys })
        .await?;
    Ok(Json(json!({ "count": reply.into_inner().count })))
}

async fn delete_many(State(service): Svc, body: axum::body::Bytes) -> LabResult<Json<Value>> {
    let KeysBody { keys } = parse_body(&body)?;
    let reply = service
        .rations()
        .delete_keys(pb::KeysRequest { keys })
        .await?;
    Ok(Json(json!({ "count": reply.into_inner().count })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rations::hash::number::glob;

    #[test]
    fn escaped_text_matches_only_itself() {
        // Every character the glob gives a meaning, alone, in a class, and next to the others.
        for text in [
            "*", "?", "[", "]", "\\", "^", "-", "a*b", "a?b", "[ab]", "[^a]", "[a-c]", "[a", "a\\",
            "\\*", "\\\\", "**", "*?[]^-\\", "é*日", "", "plain:",
        ] {
            let pattern = escape_glob(text);
            assert!(glob(pattern.as_bytes(), text.as_bytes()), "{text:?}");
            let open = format!("{pattern}*");
            for tail in ["", "1", "*", "\\"] {
                let key = format!("{text}{tail}");
                assert!(glob(open.as_bytes(), key.as_bytes()), "{text:?} {key:?}");
            }
            for other in ["a", "b", "ab", "axb", "x", "\\x", "xx", "a]", "éx日"] {
                assert!(!glob(pattern.as_bytes(), other.as_bytes()), "{text:?}");
                assert_eq!(
                    glob(open.as_bytes(), other.as_bytes()),
                    other.starts_with(text),
                    "{text:?} {other:?}"
                );
            }
        }
        assert_eq!(escape_glob(r"a*?[\]"), r"a\*\?\[\\]");
    }

    #[test]
    fn pages_cut_behind_a_key_that_need_not_exist() {
        let keys = || ["", "a", "b", "d"].map(str::to_owned).to_vec();
        let cut = |after, limit| page(keys(), after, limit);
        let some = |s: &str| Some(s.to_owned());
        assert_eq!(cut(None, 2), (vec!["".into(), "a".into()], some("a")));
        assert_eq!(cut(Some("a"), 2), (vec!["b".into(), "d".into()], None));
        assert_eq!(cut(Some("c"), 2), (vec!["d".into()], None));
        assert_eq!(cut(Some("d"), 2), (vec![], None));
        assert_eq!(cut(None, 1), (vec!["".into()], some("")));
        assert_eq!(cut(Some(""), 1), (vec!["a".into()], some("a")));
        assert_eq!(page(vec![], None, 5), (vec![], None));
    }

    #[test]
    fn fields_that_are_not_utf8_are_named() {
        let field = |name: &str, value: &[u8]| pb::Field {
            name: name.into(),
            value: value.to_vec(),
        };
        let out = DocumentFields::from_pb(vec![
            field("z", b"\xff"),
            field("t", "é".as_bytes()),
            field("b", b"a\xc3"),
        ]);
        assert_eq!(out.binary, ["b", "z"]);
        assert_eq!(out.fields["t"], "é");
        assert_eq!(out.fields["b"], "a\u{fffd}");
    }

    #[test]
    fn a_fields_body_takes_text_values_only() {
        let parse = |s: &'static str| {
            parse_body::<FieldsBody>(&axum::body::Bytes::from_static(s.as_bytes()))
        };
        assert_eq!(parse(r#"{"fields": {"a": "1"}}"#).unwrap().fields["a"], "1");
        for bad in [
            r#"{}"#,
            r#"{"fields": ["a"]}"#,
            r#"{"fields": {"a": 1}}"#,
            r#"{"fields": {"a": "1"}, "x": 1}"#,
        ] {
            assert!(parse(bad).is_err(), "{bad}");
        }
    }
}

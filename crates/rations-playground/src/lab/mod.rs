//! The Search lab: JSON routes over the typed `Rations` calls, so the playground page can create
//! indexes, load documents and run searches and aggregations by hand. They work in both modes
//! (local and Kubernetes): the calls go through the same Service channel as the data routes.
//!
//! There is **no authentication**: local clusters only. [`data::router`](crate::data::router)
//! merges [`router`] before it applies the guard, so every `POST`, `PUT` and `DELETE` here refuses
//! blind and cross-site calls like the data routes do ([`crate::guard`]).
//!
//! | Route | Does |
//! |---|---|
//! | `GET /api/lab/indexes` | the index names (`ListIndexes`) |
//! | `GET /api/lab/indexes/{name}` | one definition and its document count (`GetIndex`) |
//! | `POST /api/lab/indexes` | creates an index (`CreateIndex`) |
//! | `POST /api/lab/indexes/{name}/fields` | adds fields (`AlterIndex`) |
//! | `DELETE /api/lab/indexes/{name}` | drops an index (`DropIndex`) |
//! | `GET /api/lab/indexes/{name}/synonyms` | the synonym groups of an index (`SynonymGroups`) |
//! | `PUT /api/lab/indexes/{name}/synonyms/{group}` | sets a whole group (`SetSynonymGroup`) |
//! | `DELETE /api/lab/indexes/{name}/synonyms/{group}` | deletes a group (`DeleteSynonymGroup`) |
//! | `POST /api/lab/aliases/{alias}` | adds an alias, or moves it with `replace` (`AddAlias`, `UpdateAlias`) |
//! | `DELETE /api/lab/aliases/{alias}` | deletes an alias (`DeleteAlias`) |
//! | `GET /api/lab/indexes/{name}/tags/{field}` | the distinct values of a tag field (`TagValues`) |
//! | `POST /api/lab/analyze` | the terms an analyzer makes of a text (`Analyze`) |
//! | `POST /api/lab/search` | a full-text search with its options (`Search`) |
//! | `POST /api/lab/aggregate` | an aggregation pipeline, with the rows after each step on request (`Aggregate`) |
//! | `POST /api/lab/cursors` | opens an aggregation cursor and answers its first batch (`AggregateCursor`) |
//! | `POST /api/lab/cursors/read` | the next batch of a cursor (`CursorRead`) |
//! | `DELETE /api/lab/cursors/{index}/{id}` | frees a cursor (`CursorDelete`) |
//! | `GET /api/lab/keys` | a page of the keys under a prefix, with their fields (`ListKeys`, `HashGetAll`) |
//! | `POST /api/lab/keys/exists` | counts the keys that exist (`KeyExists`) |
//! | `POST /api/lab/keys/delete` | deletes keys (`DeleteKeys`) |
//! | `GET /api/lab/documents/{*key}` | the fields of one hash (`HashGetAll`) |
//! | `PATCH /api/lab/documents/{*key}` | sets fields, the others stay (`HashSet`) |
//! | `PUT /api/lab/documents/{*key}` | replaces the fields (`HashSet`, `HashFieldNames`, `HashRemove`) |
//! | `DELETE /api/lab/documents/{*key}` | deletes one key (`DeleteKeys`) |
//! | `GET /api/lab/ttl/{*key}` | what is left of a key's time to live (`KeyTtl`) |
//! | `PUT /api/lab/ttl/{*key}` | lets a key expire (`ExpireKey`, `ExpireKeyAt`) |
//! | `DELETE /api/lab/ttl/{*key}` | removes the expiry of a key (`PersistKey`) |
//! | `POST /api/lab/fields/get` | one value (`HashGet`) |
//! | `POST /api/lab/fields/get-many` | the values of several fields (`HashGetMany`) |
//! | `POST /api/lab/fields/has` | whether a field exists (`HashHas`) |
//! | `POST /api/lab/fields/count` | the number of fields (`HashLen`) |
//! | `POST /api/lab/fields/names` | the field names (`HashFieldNames`) |
//! | `POST /api/lab/fields/values` | the field values (`HashFieldValues`) |
//! | `POST /api/lab/fields/length` | the bytes of a value (`HashFieldLen`) |
//! | `POST /api/lab/fields/random` | random fields (`HashRandomFields`) |
//! | `POST /api/lab/fields/matching` | the fields whose name matches a glob (`HashFieldsMatching`) |
//! | `POST /api/lab/fields/set-if-absent` | sets a field that is not there yet (`HashSetIfAbsent`) |
//! | `POST /api/lab/fields/remove` | removes fields (`HashRemove`) |
//! | `POST /api/lab/fields/increment` | adds to an integer field (`HashIncrement`) |
//! | `POST /api/lab/fields/increment-float` | adds to a float field (`HashIncrementFloat`) |
//! | `POST /api/lab/suggestions/add` | adds a string to a suggestion dictionary (`SuggestAdd`) |
//! | `POST /api/lab/suggestions/get` | the strings that start with a prefix (`SuggestGet`) |
//! | `POST /api/lab/suggestions/delete` | deletes a string (`SuggestDelete`) |
//! | `POST /api/lab/suggestions/len` | how many strings a dictionary has (`SuggestLen`) |
//! | `POST /api/lab/suggestions/fill` | adds the values of a tag field (`TagValues`, `SuggestAdd`) |
//!
//! Conventions of every lab route:
//!
//! - Bodies and answers are JSON with snake_case names.
//! - Byte values (hash field values, tag values) are shown as lossy UTF-8 text.
//! - 64-bit ids (cursors) travel as strings, so JavaScript does not round them.
//! - An error is `{"error": "<Code>: <server text>"}`, with the status [`DataError`] maps from the
//!   server's gRPC code (`InvalidArgument` 400, `NotFound` 404, `AlreadyExists` 409, ...). A
//!   request the playground itself finds wrong is a 400 with its own text, before any call.
//! - The same holds for requests axum rejects before a handler runs (a malformed path segment or
//!   query value): [`router`] rewrites their plain-text 4xx/5xx answers into this shape
//!   (`InvalidArgument: <text>` for a 400). An unmatched route stays an empty 404.
//!
//! Index fields (`fields` in the bodies and the answers) have the shape
//! [`index::FieldJson`]; `type` is `"text"`, `"tag"` or `"numeric"`.
//!
//! The body and the answer of each route are in the docs of its module: [`index`], [`alias`] (aliases
//! and tag values), [`synonyms`], [`analyzer`], [`search`], [`aggregate`], [`cursor`], [`document`]
//! (documents and keys), [`ttl`], [`field`] and [`suggest`]. No call lists aliases or suggestion dictionaries.

use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::http::{header, HeaderValue, Response};
use axum::middleware;
use axum::Router;
use std::marker::PhantomData;

use serde::de::value::MapAccessDeserializer;
use serde::de::{DeserializeOwned, MapAccess, Visitor};
use serde::Deserialize;

use crate::data::{DataError, DataService};

pub mod aggregate;
pub mod alias;
pub mod analyzer;
pub mod cursor;
pub mod document;
pub mod field;
pub mod index;
pub mod search;
pub mod suggest;
pub mod synonyms;
pub mod ttl;

/// What a lab handler returns: the answer, or an error that becomes `{"error": ...}`.
pub(crate) type LabResult<T> = Result<T, DataError>;

/// The lab routes (see the module docs). They are not guarded here:
/// [`data::router`](crate::data::router) adds the guard.
pub fn router(service: Arc<DataService>) -> Router {
    Router::new()
        .merge(index::routes())
        .merge(alias::routes())
        .merge(synonyms::routes())
        .merge(analyzer::routes())
        .merge(search::routes())
        .merge(aggregate::routes())
        .merge(cursor::routes())
        .merge(document::routes())
        .merge(ttl::routes())
        .merge(field::routes())
        .merge(suggest::routes())
        .with_state(service)
        .layer(middleware::map_response(json_rejections))
}

/// The most of a plain-text rejection body that is read to rewrite it (rejections are short).
const REJECTION_LIMIT: usize = 64 * 1024;

/// Turns a plain-text 4xx/5xx answer (an axum extractor rejection) into `{"error": ...}` with the
/// same status. Answers that are already JSON, have another type or have no body pass unchanged.
pub(crate) async fn json_rejections(response: Response<Body>) -> Response<Body> {
    let status = response.status();
    let is_plain_text = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.trim_start()
                .to_ascii_lowercase()
                .starts_with("text/plain")
        });
    if !(status.is_client_error() || status.is_server_error()) || !is_plain_text {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, REJECTION_LIMIT).await else {
        return Response::from_parts(parts, Body::empty());
    };
    let text = String::from_utf8_lossy(&bytes);
    let text = text.trim();
    let message = if status == axum::http::StatusCode::BAD_REQUEST {
        format!("InvalidArgument: {text}")
    } else {
        text.to_string()
    };
    let payload = serde_json::json!({ "error": message }).to_string();
    parts.headers.remove(header::CONTENT_LENGTH);
    parts.headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    Response::from_parts(parts, Body::from(payload))
}

/// Reads a required JSON body; a missing or malformed body is a 400 with the reason. The body
/// must be a JSON object: serde would read an array as the fields of a struct in order, which
/// the lab routes never mean (see [`option_object`] and [`objects`] for nested structs).
pub(crate) fn parse_body<T: DeserializeOwned>(body: &Bytes) -> LabResult<T> {
    if body.is_empty() {
        return Err(DataError::Bad("a JSON body is required".into()));
    }
    let bad = |e: serde_json::Error| DataError::Bad(format!("bad JSON body: {e}"));
    let mut de = serde_json::Deserializer::from_slice(body);
    let value = object(&mut de).map_err(bad)?;
    de.end().map_err(bad)?;
    Ok(value)
}

/// Reads `T` from a JSON object only; any other JSON value is an error. Unlike `T::deserialize`,
/// a sequence is not taken as the fields of a struct in order. Duplicate and unknown names are
/// left to `T`.
pub(crate) fn object<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    struct ObjectOnly<T>(PhantomData<T>);

    impl<'de, T: Deserialize<'de>> Visitor<'de> for ObjectOnly<T> {
        type Value = T;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a JSON object")
        }

        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
            T::deserialize(MapAccessDeserializer::new(map))
        }
    }

    deserializer.deserialize_map(ObjectOnly(PhantomData))
}

/// An item of a list that must be a JSON object (see [`object`]).
struct Obj<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Obj<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        object(deserializer).map(Obj)
    }
}

/// `deserialize_with` for an optional nested struct field: the value must be a JSON object, not
/// an array (serde's derived `Deserialize` takes an array as the struct's fields in order);
/// `null` is `None`.
pub(crate) fn option_object<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Ok(Option::<Obj<T>>::deserialize(deserializer)?.map(|o| o.0))
}

/// `deserialize_with` for a list of nested structs: every item must be a JSON object.
pub(crate) fn objects<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Ok(Vec::<Obj<T>>::deserialize(deserializer)?
        .into_iter()
        .map(|o| o.0)
        .collect())
}

/// [`objects`] for a list that may be left out or `null`, which is `None`.
pub(crate) fn optional_objects<'de, D, T>(deserializer: D) -> Result<Option<Vec<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    let items = Option::<Vec<Obj<T>>>::deserialize(deserializer)?;
    Ok(items.map(|items| items.into_iter().map(|o| o.0).collect()))
}

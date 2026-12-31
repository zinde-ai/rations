//! Field operations of one hash (see [`super`] for the conventions): one route per call, all
//! `POST /api/lab/fields/<op>` with the key in the body, so a key may hold any character.
//!
//! | `<op>` | Call | Body besides `key` | Answer |
//! |---|---|---|---|
//! | `get` | `HashGet` | `field` | `{"found", "value"}` |
//! | `get-many` | `HashGetMany` | `fields` | `{"values": [{"found", "value"}]}`, one per field, in order |
//! | `has` | `HashHas` | `field` | `{"exists"}` |
//! | `count` | `HashLen` | | `{"len"}`, the number of fields |
//! | `names` | `HashFieldNames` | | `{"names": [...]}` |
//! | `values` | `HashFieldValues` | | `{"values": [...]}` |
//! | `length` | `HashFieldLen` | `field` | `{"len"}`, the bytes of the value |
//! | `random` | `HashRandomFields` | `count`, `with_values` | `{"fields": [{"name", "value"}]}` |
//! | `matching` | `HashFieldsMatching` | `pattern`, `no_values` | `{"fields": [{"name", "value"}]}` |
//! | `set-if-absent` | `HashSetIfAbsent` | `field`, `value` | `{"set"}` |
//! | `remove` | `HashRemove` | `fields` | `{"removed"}` |
//! | `increment` | `HashIncrement` | `field`, `by` | `{"value"}` |
//! | `increment-float` | `HashIncrementFloat` | `field`, `by` | `{"value"}` |
//!
//! - The answers have the names of the gRPC answers. A missing key or field is an answer, not an
//!   error: `found` is `false` with an empty `value`, a count is 0, a list is empty.
//! - `random` without `count` gives one field, a positive `count` gives distinct fields, a
//!   negative one may repeat them. `with_values` needs a `count`. `matching` without `pattern`
//!   gives every field. `value` is empty where the values were not asked for.
//! - `by` of `increment` is a string holding a signed 64-bit integer (`"5"`, `"-3"`), and its
//!   answer is a string too, because a 64-bit number is not exact in a browser. A JSON number is
//!   a 400. `by` of `increment-float` is a JSON number; the answer is the server's decimal text.
//! - `count`, `with_values`, `pattern` and `no_values` are optional. Any other name that is
//!   missing is a 400 from the playground before any call, and so is an unknown one.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::State;
use axum::routing::post;
use axum::{Json, Router};
use rations_server::pb;
use serde::Deserialize;
use serde_json::{json, Value};

use super::search::invalid;
use super::{parse_body, LabResult};
use crate::data::DataService;

/// Body of `count`, `names` and `values`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyBody {
    /// The key of the hash.
    pub key: String,
}

/// Body of `get`, `has` and `length`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FieldBody {
    /// The key of the hash.
    pub key: String,
    /// The field name.
    pub field: String,
}

/// Body of `get-many` and `remove`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FieldsBody {
    /// The key of the hash.
    pub key: String,
    /// The field names; the server refuses an empty list.
    pub fields: Vec<String>,
}

/// Body of `random`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RandomBody {
    /// The key of the hash.
    pub key: String,
    /// How many fields; absent gives one, a negative number may repeat fields.
    pub count: Option<i64>,
    /// Give the values too; needs `count`.
    #[serde(default)]
    pub with_values: bool,
}

/// Body of `matching`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MatchingBody {
    /// The key of the hash.
    pub key: String,
    /// A glob over the field names; absent or empty matches all.
    #[serde(default)]
    pub pattern: String,
    /// Give the names only.
    #[serde(default)]
    pub no_values: bool,
}

/// Body of `set-if-absent`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SetIfAbsentBody {
    /// The key of the hash.
    pub key: String,
    /// The field name.
    pub field: String,
    /// The value to set if the field is not there yet.
    pub value: String,
}

/// Body of `increment`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IncrementBody {
    /// The key of the hash.
    pub key: String,
    /// The field name.
    pub field: String,
    /// What to add: a signed 64-bit integer as text (see [`parse_integer`]).
    pub by: String,
}

/// Body of `increment-float`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IncrementFloatBody {
    /// The key of the hash.
    pub key: String,
    /// The field name.
    pub field: String,
    /// What to add.
    pub by: f64,
}

/// The field routes, to be merged into [`super::router`].
pub(crate) fn routes() -> Router<Arc<DataService>> {
    Router::new()
        .route("/api/lab/fields/get", post(get))
        .route("/api/lab/fields/get-many", post(get_many))
        .route("/api/lab/fields/has", post(has))
        .route("/api/lab/fields/count", post(count))
        .route("/api/lab/fields/names", post(names))
        .route("/api/lab/fields/values", post(values))
        .route("/api/lab/fields/length", post(length))
        .route("/api/lab/fields/random", post(random))
        .route("/api/lab/fields/matching", post(matching))
        .route("/api/lab/fields/set-if-absent", post(set_if_absent))
        .route("/api/lab/fields/remove", post(remove))
        .route("/api/lab/fields/increment", post(increment))
        .route("/api/lab/fields/increment-float", post(increment_float))
}

/// The signed 64-bit integer a string names; anything else is a 400 that shows the text.
pub fn parse_integer(text: &str) -> LabResult<i64> {
    text.parse::<i64>().map_err(|_| {
        invalid(&format!(
            "by is a string holding a signed 64-bit integer, got {text:?}"
        ))
    })
}

type Svc = State<Arc<DataService>>;

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// The answer of the calls that give fields.
fn fields_json(reply: &pb::HashFieldsResponse) -> Json<Value> {
    let fields: Vec<Value> = reply
        .fields
        .iter()
        .map(|f| json!({ "name": f.name, "value": text(&f.value) }))
        .collect();
    Json(json!({ "fields": fields }))
}

async fn get(State(service): Svc, body: Bytes) -> LabResult<Json<Value>> {
    let FieldBody { key, field } = parse_body(&body)?;
    let reply = service
        .rations()
        .hash_get(pb::HashGetRequest { key, field })
        .await?
        .into_inner();
    Ok(Json(
        json!({ "found": reply.found, "value": text(&reply.value) }),
    ))
}

async fn get_many(State(service): Svc, body: Bytes) -> LabResult<Json<Value>> {
    let FieldsBody { key, fields } = parse_body(&body)?;
    let reply = service
        .rations()
        .hash_get_many(pb::HashGetManyRequest { key, fields })
        .await?
        .into_inner();
    let values: Vec<Value> = reply
        .values
        .iter()
        .map(|v| json!({ "found": v.found, "value": text(&v.value) }))
        .collect();
    Ok(Json(json!({ "values": values })))
}

async fn has(State(service): Svc, body: Bytes) -> LabResult<Json<Value>> {
    let FieldBody { key, field } = parse_body(&body)?;
    let reply = service
        .rations()
        .hash_has(pb::HashFieldRequest { key, field })
        .await?
        .into_inner();
    Ok(Json(json!({ "exists": reply.exists })))
}

async fn count(State(service): Svc, body: Bytes) -> LabResult<Json<Value>> {
    let KeyBody { key } = parse_body(&body)?;
    let reply = service
        .rations()
        .hash_len(pb::HashKeyRequest { key })
        .await?
        .into_inner();
    Ok(Json(json!({ "len": reply.len })))
}

async fn names(State(service): Svc, body: Bytes) -> LabResult<Json<Value>> {
    let KeyBody { key } = parse_body(&body)?;
    let reply = service
        .rations()
        .hash_field_names(pb::HashKeyRequest { key })
        .await?
        .into_inner();
    Ok(Json(json!({ "names": reply.names })))
}

async fn values(State(service): Svc, body: Bytes) -> LabResult<Json<Value>> {
    let KeyBody { key } = parse_body(&body)?;
    let reply = service
        .rations()
        .hash_field_values(pb::HashKeyRequest { key })
        .await?
        .into_inner();
    let values: Vec<String> = reply.values.iter().map(|v| text(v)).collect();
    Ok(Json(json!({ "values": values })))
}

async fn length(State(service): Svc, body: Bytes) -> LabResult<Json<Value>> {
    let FieldBody { key, field } = parse_body(&body)?;
    let reply = service
        .rations()
        .hash_field_len(pb::HashFieldRequest { key, field })
        .await?
        .into_inner();
    Ok(Json(json!({ "len": reply.len })))
}

async fn random(State(service): Svc, body: Bytes) -> LabResult<Json<Value>> {
    let RandomBody {
        key,
        count,
        with_values,
    } = parse_body(&body)?;
    let reply = service
        .rations()
        .hash_random_fields(pb::HashRandomFieldsRequest {
            key,
            count,
            with_values,
        })
        .await?
        .into_inner();
    Ok(fields_json(&reply))
}

async fn matching(State(service): Svc, body: Bytes) -> LabResult<Json<Value>> {
    let MatchingBody {
        key,
        pattern,
        no_values,
    } = parse_body(&body)?;
    let reply = service
        .rations()
        .hash_fields_matching(pb::HashFieldsMatchingRequest {
            key,
            pattern,
            no_values,
        })
        .await?
        .into_inner();
    Ok(fields_json(&reply))
}

async fn set_if_absent(State(service): Svc, body: Bytes) -> LabResult<Json<Value>> {
    let SetIfAbsentBody { key, field, value } = parse_body(&body)?;
    let reply = service
        .rations()
        .hash_set_if_absent(pb::HashFieldValueRequest {
            key,
            field,
            value: value.into_bytes(),
        })
        .await?
        .into_inner();
    Ok(Json(json!({ "set": reply.set })))
}

async fn remove(State(service): Svc, body: Bytes) -> LabResult<Json<Value>> {
    let FieldsBody { key, fields } = parse_body(&body)?;
    let reply = service
        .rations()
        .hash_remove(pb::HashRemoveRequest { key, fields })
        .await?
        .into_inner();
    Ok(Json(json!({ "removed": reply.removed })))
}

async fn increment(State(service): Svc, body: Bytes) -> LabResult<Json<Value>> {
    let IncrementBody { key, field, by } = parse_body(&body)?;
    let by = parse_integer(&by)?;
    let reply = service
        .rations()
        .hash_increment(pb::HashIncrementRequest { key, field, by })
        .await?
        .into_inner();
    Ok(Json(json!({ "value": reply.value.to_string() })))
}

async fn increment_float(State(service): Svc, body: Bytes) -> LabResult<Json<Value>> {
    let IncrementFloatBody { key, field, by } = parse_body(&body)?;
    let reply = service
        .rations()
        .hash_increment_float(pb::HashIncrementFloatRequest { key, field, by })
        .await?
        .into_inner();
    Ok(Json(json!({ "value": reply.value })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::DataError;

    #[test]
    fn integers_are_read_from_text_over_the_whole_range() {
        for n in [0, 5, -3, (1 << 53) + 1, i64::MAX, i64::MIN] {
            assert_eq!(parse_integer(&n.to_string()).unwrap(), n);
        }
        for wrong in ["", " 1", "1.5", "1e3", "x", "9223372036854775808"] {
            let err = parse_integer(wrong).unwrap_err();
            assert!(
                matches!(&err, DataError::Bad(m) if m.contains(&format!("{wrong:?}"))),
                "{wrong:?}: {err:?}"
            );
        }
    }

    #[test]
    fn bodies_need_their_names_and_refuse_others() {
        fn error<T: serde::de::DeserializeOwned + std::fmt::Debug>(body: &'static str) -> String {
            match parse_body::<T>(&Bytes::from_static(body.as_bytes())) {
                Err(DataError::Bad(m)) => m,
                other => panic!("{body}: {other:?}"),
            }
        }
        assert!(error::<KeyBody>("{}").contains("`key`"));
        assert!(error::<FieldBody>(r#"{"key": "k"}"#).contains("`field`"));
        assert!(error::<SetIfAbsentBody>(r#"{"key": "k", "field": "f"}"#).contains("`value`"));
        assert!(error::<RandomBody>(r#"{"key": "k", "cuont": 1}"#).contains("cuont"));
        // A number may have lost digits before it got here.
        assert!(
            error::<IncrementBody>(r#"{"key": "k", "field": "f", "by": 1}"#).contains("string")
        );

        let random: RandomBody = parse_body(&Bytes::from_static(br#"{"key": "k"}"#)).unwrap();
        assert!(random.count.is_none() && !random.with_values);
        let matching: MatchingBody = parse_body(&Bytes::from_static(br#"{"key": "k"}"#)).unwrap();
        assert!(matching.pattern.is_empty() && !matching.no_values);
    }
}

//! Time-to-live routes of the Search lab (see [`super`] for the conventions, and
//! [`document`](super::document) for `{*key}`). They work on any key, suggestion dictionaries
//! included.
//!
//! | Call on `/api/lab/ttl/{*key}` | Answers |
//! |---|---|
//! | `GET` | `{"key", "found", "has_expiry", "remaining_ms"}` (`KeyTtl`) |
//! | `PUT {"seconds": n}` | `{"key", "applied"}`: the key expires `n` seconds from now (`ExpireKey`) |
//! | `PUT {"at": unix_seconds}` | `{"key", "applied"}`: the key expires at that time (`ExpireKeyAt`) |
//! | `DELETE` | `{"key", "applied"}`: the key does not expire any more (`PersistKey`) |
//!
//! A `PUT` body has exactly one of `seconds` and `at`: both or neither (a `null` counts as
//! absent) is a 400 before any call. `seconds` of 0 or less, or a time that has passed, deletes
//! the key.
//!
//! A missing key is not an error: `found` or `applied` is false. `remaining_ms` is 0 when
//! `has_expiry` is false. `applied` of a `DELETE` is true only if there was an expiry.

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::routing::get;
use axum::{Json, Router};
use rations_server::pb;
use serde::Deserialize;
use serde_json::{json, Value};

use super::search::invalid;
use super::{parse_body, LabResult};
use crate::data::DataService;

/// Body of `PUT /api/lab/ttl/{*key}`: exactly one of the two.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TtlBody {
    /// Seconds from now.
    pub seconds: Option<i64>,
    /// A Unix time in seconds.
    pub at: Option<i64>,
}

/// The time-to-live routes, to be merged into [`super::router`].
pub(crate) fn routes() -> Router<Arc<DataService>> {
    Router::new().route("/api/lab/ttl/{*key}", get(read).put(expire).delete(persist))
}

type Svc = State<Arc<DataService>>;

async fn read(State(service): Svc, Path(key): Path<String>) -> LabResult<Json<Value>> {
    let reply = service
        .rations()
        .key_ttl(pb::HashKeyRequest { key: key.clone() })
        .await?
        .into_inner();
    Ok(Json(json!({
        "key": key,
        "found": reply.found,
        "has_expiry": reply.has_expiry,
        "remaining_ms": reply.remaining_ms,
    })))
}

async fn expire(
    State(service): Svc,
    Path(key): Path<String>,
    body: axum::body::Bytes,
) -> LabResult<Json<Value>> {
    let body: TtlBody = parse_body(&body)?;
    let mut client = service.rations();
    let request = |seconds| pb::ExpireKeyRequest {
        key: key.clone(),
        seconds,
    };
    let reply = match (body.seconds, body.at) {
        (Some(seconds), None) => client.expire_key(request(seconds)).await?,
        (None, Some(at)) => client.expire_key_at(request(at)).await?,
        _ => return Err(invalid("give exactly one of seconds and at")),
    };
    Ok(Json(
        json!({ "key": key, "applied": reply.into_inner().applied }),
    ))
}

async fn persist(State(service): Svc, Path(key): Path<String>) -> LabResult<Json<Value>> {
    let reply = service
        .rations()
        .persist_key(pb::HashKeyRequest { key: key.clone() })
        .await?;
    Ok(Json(
        json!({ "key": key, "applied": reply.into_inner().applied }),
    ))
}

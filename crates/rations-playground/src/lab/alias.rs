//! Alias and tag-value routes of the Search lab (see [`super`] for the conventions).
//!
//! `POST /api/lab/aliases/{alias}` takes `{"index": "articles", "replace": false}`. Without
//! `replace` (or with `false`) it adds the alias (`AddAlias`; an alias that exists is a 409). With
//! `"replace": true` it adds the alias or moves it to the index (`UpdateAlias`). `index` is
//! required: a missing or empty one is a 400 from the playground before any call; an index that
//! does not exist is the server's 404. It answers `{"alias": ..., "index": ..., "replace": ...}`.
//! An alias named `.` or `..` is a 400 from the playground before any call: a browser resolves
//! those path segments away (also as `%2E`), so the alias could never be reached from the page.
//! A search against the alias answers like a search against the index.
//!
//! `DELETE /api/lab/aliases/{alias}` removes the alias (`DeleteAlias`) and answers
//! `{"alias": ...}`; an alias that does not exist is the server's error.
//!
//! **There is no call that lists aliases**, and the contract does not change for the lab: a client
//! that wants to show them keeps the ones it added or moved itself (the page does so for the
//! session). Dropping an index deletes its aliases. Neither `GetIndex` nor `ListIndexes` mention
//! aliases.
//!
//! `GET /api/lab/indexes/{name}/tags/{field}` answers `{"values": [...]}`, the distinct values of
//! a tag field in the order the server gives them (sorted by bytes), shown as lossy UTF-8 text.
//! A field that is not a tag field, or an index that does not exist, is the server's error.

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::routing::{get, post};
use axum::{Json, Router};
use rations_server::pb;
use serde::Deserialize;
use serde_json::{json, Value};

use super::{parse_body, LabResult};
use crate::data::{DataError, DataService};

/// Body of `POST /api/lab/aliases/{alias}`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AliasBody {
    /// The index the alias points to; missing or empty is a 400 before any call.
    pub index: String,
    /// Move the alias if it exists (`UpdateAlias`) instead of failing (`AddAlias`).
    pub replace: bool,
}

/// The alias and tag-value routes, to be merged into [`super::router`].
pub(crate) fn routes() -> Router<Arc<DataService>> {
    Router::new()
        .route(
            "/api/lab/aliases/{alias}",
            post(put_alias).delete(delete_alias),
        )
        .route("/api/lab/indexes/{name}/tags/{field}", get(tag_values))
}

type Svc = State<Arc<DataService>>;

async fn put_alias(
    State(service): Svc,
    Path(alias): Path<String>,
    body: axum::body::Bytes,
) -> LabResult<Json<Value>> {
    let body: AliasBody = parse_body(&body)?;
    if body.index.is_empty() {
        // Written in the shape of a server error (`Code: text`) so the page shows it like one.
        return Err(DataError::Bad(
            "InvalidArgument: an index name is required".into(),
        ));
    }
    if alias == "." || alias == ".." {
        return Err(DataError::Bad(
            "InvalidArgument: an alias name cannot be . or ..".into(),
        ));
    }
    let request = pb::AliasRequest {
        alias: alias.clone(),
        index: body.index.clone(),
    };
    let mut client = service.rations();
    if body.replace {
        client.update_alias(request).await?;
    } else {
        client.add_alias(request).await?;
    }
    Ok(Json(
        json!({ "alias": alias, "index": body.index, "replace": body.replace }),
    ))
}

async fn delete_alias(State(service): Svc, Path(alias): Path<String>) -> LabResult<Json<Value>> {
    service
        .rations()
        .delete_alias(pb::AliasRequest {
            alias: alias.clone(),
            index: String::new(),
        })
        .await?;
    Ok(Json(json!({ "alias": alias })))
}

async fn tag_values(
    State(service): Svc,
    Path((index, field)): Path<(String, String)>,
) -> LabResult<Json<Value>> {
    let reply = service
        .rations()
        .tag_values(pb::TagValuesRequest { index, field })
        .await?
        .into_inner();
    let values: Vec<String> = reply
        .values
        .iter()
        .map(|v| String::from_utf8_lossy(v).into_owned())
        .collect();
    Ok(Json(json!({ "values": values })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_body_defaults_replace_to_false_and_refuses_unknown_names() {
        let ok =
            parse_body::<AliasBody>(&axum::body::Bytes::from_static(br#"{"index": "a"}"#)).unwrap();
        assert_eq!((ok.index.as_str(), ok.replace), ("a", false));
        let err = parse_body::<AliasBody>(&axum::body::Bytes::from_static(
            br#"{"index": "a", "replce": true}"#,
        ))
        .unwrap_err();
        assert!(matches!(err, DataError::Bad(m) if m.contains("replce")));
    }
}

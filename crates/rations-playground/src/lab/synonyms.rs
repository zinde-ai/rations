//! Synonym group routes of the Search lab (see [`super`] for the conventions).
//!
//! `GET /api/lab/indexes/{name}/synonyms` answers `{"groups": [{"name": ..., "words": [...]}]}`,
//! the groups of the index in the order of their names (`SynonymGroups`; an alias works too).
//!
//! `PUT /api/lab/indexes/{name}/synonyms/{group}` takes `{"words": ["car", "auto"]}` and sets the
//! whole group, in place of the words it had (`SetSynonymGroup`). It answers
//! `{"index": ..., "group": ..., "words": [...]}`. What the server refuses (no words, a word that
//! is empty or has white space, too many words or groups, an index that is not there) is its error.
//!
//! `DELETE /api/lab/indexes/{name}/synonyms/{group}` deletes the group (`DeleteSynonymGroup`) and
//! answers `{"index": ..., "group": ...}`; a group that is not there is the server's error.
//!
//! A `PUT` of a group named `.` or `..` is a 400 from the playground before any call: a browser
//! resolves those path segments away, so the group could never be reached from the page.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::routing::{get, put};
use axum::{Json, Router};
use rations_server::pb;
use serde::Deserialize;
use serde_json::{json, Value};

use super::{parse_body, LabResult};
use crate::data::{DataError, DataService};

/// Body of `PUT /api/lab/indexes/{name}/synonyms/{group}`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupBody {
    /// All the words of the group.
    pub words: Vec<String>,
}

/// The synonym group routes, to be merged into [`super::router`].
pub(crate) fn routes() -> Router<Arc<DataService>> {
    Router::new()
        .route("/api/lab/indexes/{name}/synonyms", get(list_groups))
        .route(
            "/api/lab/indexes/{name}/synonyms/{group}",
            put(set_group).delete(delete_group),
        )
}

type Svc = State<Arc<DataService>>;

async fn list_groups(State(service): Svc, Path(index): Path<String>) -> LabResult<Json<Value>> {
    let reply = service
        .rations()
        .synonym_groups(pb::SynonymGroupsRequest { index })
        .await?
        .into_inner();
    let groups: Vec<Value> = reply
        .groups
        .into_iter()
        .map(|g| json!({ "name": g.name, "words": g.words }))
        .collect();
    Ok(Json(json!({ "groups": groups })))
}

async fn set_group(
    State(service): Svc,
    Path((index, group)): Path<(String, String)>,
    body: Bytes,
) -> LabResult<Json<Value>> {
    let GroupBody { words } = parse_body(&body)?;
    if group == "." || group == ".." {
        return Err(DataError::Bad(
            "InvalidArgument: a group name cannot be . or ..".into(),
        ));
    }
    service
        .rations()
        .set_synonym_group(pb::SetSynonymGroupRequest {
            index: index.clone(),
            group: group.clone(),
            words: words.clone(),
        })
        .await?;
    Ok(Json(
        json!({ "index": index, "group": group, "words": words }),
    ))
}

async fn delete_group(
    State(service): Svc,
    Path((index, group)): Path<(String, String)>,
) -> LabResult<Json<Value>> {
    service
        .rations()
        .delete_synonym_group(pb::DeleteSynonymGroupRequest {
            index: index.clone(),
            group: group.clone(),
        })
        .await?;
    Ok(Json(json!({ "index": index, "group": group })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_body_needs_words_and_refuses_unknown_names() {
        let parse = |text: &'static str| parse_body::<GroupBody>(&Bytes::from(text));
        assert_eq!(parse(r#"{"words": ["a"]}"#).unwrap().words, ["a"]);
        assert!(parse("{}").is_err());
        assert!(parse(r#"{"words": [], "word": "a"}"#).is_err());
    }
}

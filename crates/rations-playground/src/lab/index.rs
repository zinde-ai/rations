//! Index routes of the Search lab: list, read, create, extend and drop (see [`super`] for the
//! conventions).
//!
//! `POST /api/lab/indexes` takes
//!
//! ```json
//! { "name": "articles", "prefixes": ["article:"], "filter": "@price > 0", "default_score": 1.0,
//!   "priority": 0, "language": "english",
//!   "fields": [ {"name": "title", "type": "text", "weight": 2.0},
//!               {"name": "tags", "type": "tag", "separator": ","},
//!               {"name": "price", "type": "numeric", "sortable": true},
//!               {"name": "code", "type": "text", "analyzer": "prefixes"},
//!               {"name": "description", "type": "text",
//!                "languages": [{"code": "en", "analyzer": "english"},
//!                              {"code": "es", "analyzer": "standard"}]} ],
//!   "analyzers": [ {"name": "prefixes",
//!                   "definition": {"tokenizer": {"edge_ngram": {"min": 2, "max": 4}},
//!                                  "filters": ["lowercase"]}} ] }
//! ```
//!
//! Only `name` is required. `prefixes` empty means every hash, `filter` empty means no filter and
//! a missing `default_score` means 1. Of several indexes that can answer a call by key prefix, the one with
//! the highest `priority` does (a 32-bit whole number, 0 when missing). `language` is the analyzer of the
//! text fields that name none (`english` when missing). `storage_options` is not exposed. It answers
//! `201 {"name": ...}`. A field without `type`, or with another type than `text`, `tag` or
//! `numeric`, is a 400 from the playground before any call; so is an unknown name in a field, and
//! so is an index named `.` or `..` (a browser resolves those path segments away).
//!
//! `analyzers` defines the custom analyzers of the index (see [`super::analyzer`]). The `analyzer`
//! of a text field, or of each of its `languages`, is one of them or a built-in one. Whether they
//! fit is for the server to say.
//!
//! `POST /api/lab/indexes/{name}/fields` takes `{"fields": [...]}` (the shape above) and answers
//! `{"name": ..., "added": <count>}`.
//!
//! `GET /api/lab/indexes/{name}` answers `{"name", "prefixes", "filter", "default_score", "priority",
//! "fields", "analyzers", "num_docs"}`; a field lists every option (`alias`, `sortable`, `unf`, `no_index`,
//! `separator`, `case_sensitive`, `index_empty`, `index_missing`, `no_stem`, `weight`,
//! `with_suffix_trie`, `analyzer`, `languages`, `language`). A field with languages comes back as one
//! field for each of them, named `description.en`, with its code in `language` and no `languages`;
//! the server refuses a `language` in a request. `GET /api/lab/indexes` answers `{"names": [...]}`, sorted.
//!
//! `DELETE /api/lab/indexes/{name}?delete_documents=true` drops the index and its hashes; without
//! the query (or with `false`) the hashes stay. It answers
//! `{"name": ..., "deleted_documents": true|false}`.

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use rations_server::pb;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::analyzer::NamedAnalyzerJson;
use super::{parse_body, LabResult};
use crate::data::{DataError, DataService};

/// A language of a text field, and the analyzer of the text in it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LanguageJson {
    /// The code (`en`, `pt-br`): the text is in the hash field `name.code`.
    pub code: String,
    /// A built-in analyzer or one of the `analyzers` of the index.
    pub analyzer: String,
}

/// One field of an index schema, as the lab routes take and give it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FieldJson {
    /// The hash field it reads.
    pub name: String,
    /// The name queries use; empty means the hash field's name.
    pub alias: String,
    /// `text`, `tag` or `numeric`; required in a request.
    #[serde(rename = "type")]
    pub kind: Option<String>,
    /// Keep the value sortable.
    pub sortable: bool,
    /// A sortable field sorts by its value as written.
    pub unf: bool,
    /// Stored but not indexed.
    pub no_index: bool,
    /// A tag's separator, one byte; empty means ",".
    pub separator: String,
    /// A tag's `case_sensitive`.
    pub case_sensitive: bool,
    /// Index empty values.
    pub index_empty: bool,
    /// Index missing values.
    pub index_missing: bool,
    /// A text field's `no_stem`.
    pub no_stem: bool,
    /// A text field's `weight`; absent means 1.
    pub weight: Option<f64>,
    /// Build a suffix trie (for `*suffix` wildcards).
    pub with_suffix_trie: bool,
    /// A text field's analyzer: a built-in one or one of the `analyzers` of the index.
    pub analyzer: Option<String>,
    /// A text field's languages, in a request.
    #[serde(deserialize_with = "super::objects")]
    pub languages: Vec<LanguageJson>,
    /// The code of a version of a field with languages, in an answer.
    pub language: Option<String>,
}

impl FieldJson {
    /// The protobuf field; a missing or unknown type is a 400.
    fn to_pb(&self) -> LabResult<pb::IndexField> {
        let kind = match self.kind.as_deref() {
            Some("text") => pb::IndexFieldType::Text,
            Some("tag") => pb::IndexFieldType::Tag,
            Some("numeric") => pb::IndexFieldType::Numeric,
            Some(other) => {
                return Err(DataError::Bad(format!(
                    "field {}: unknown type {other:?}, use text, tag or numeric",
                    self.name
                )))
            }
            None => {
                return Err(DataError::Bad(format!(
                    "field {}: type is required (text, tag or numeric)",
                    self.name
                )))
            }
        };
        Ok(pb::IndexField {
            name: self.name.clone(),
            alias: self.alias.clone(),
            r#type: kind.into(),
            sortable: self.sortable,
            unf: self.unf,
            no_index: self.no_index,
            separator: self.separator.clone(),
            case_sensitive: self.case_sensitive,
            index_empty: self.index_empty,
            index_missing: self.index_missing,
            no_stem: self.no_stem,
            weight: self.weight,
            with_suffix_trie: self.with_suffix_trie,
            analyzer: self.analyzer.clone(),
            languages: self
                .languages
                .iter()
                .map(|language| pb::FieldLanguage {
                    code: language.code.clone(),
                    analyzer: language.analyzer.clone(),
                })
                .collect(),
            language: self.language.clone(),
        })
    }

    pub(crate) fn from_pb(field: &pb::IndexField) -> Self {
        let kind = match pb::IndexFieldType::try_from(field.r#type) {
            Ok(pb::IndexFieldType::Text) => Some("text"),
            Ok(pb::IndexFieldType::Tag) => Some("tag"),
            Ok(pb::IndexFieldType::Numeric) => Some("numeric"),
            _ => None,
        };
        Self {
            name: field.name.clone(),
            alias: field.alias.clone(),
            kind: kind.map(str::to_owned),
            sortable: field.sortable,
            unf: field.unf,
            no_index: field.no_index,
            separator: field.separator.clone(),
            case_sensitive: field.case_sensitive,
            index_empty: field.index_empty,
            index_missing: field.index_missing,
            no_stem: field.no_stem,
            weight: field.weight,
            with_suffix_trie: field.with_suffix_trie,
            analyzer: field.analyzer.clone(),
            languages: field
                .languages
                .iter()
                .map(|language| LanguageJson {
                    code: language.code.clone(),
                    analyzer: language.analyzer.clone(),
                })
                .collect(),
            language: field.language.clone(),
        }
    }
}

/// The protobuf fields of a schema; a missing or unknown type is a 400.
pub(crate) fn fields_to_pb(fields: &[FieldJson]) -> LabResult<Vec<pb::IndexField>> {
    fields.iter().map(FieldJson::to_pb).collect()
}

/// Body of `POST /api/lab/indexes`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CreateBody {
    /// The index name; missing or empty is a 400 before any call.
    pub name: String,
    /// The key prefixes whose hashes it holds; empty means every hash.
    pub prefixes: Vec<String>,
    /// A filter expression (`@price > 10`); empty means none.
    pub filter: String,
    /// The default score, 0 to 1; absent means 1.
    pub default_score: Option<f64>,
    /// Which of several indexes answers a call by key prefix: the highest; absent means 0.
    pub priority: i32,
    /// The language of the text fields that name no analyzer; empty means english.
    pub language: String,
    /// The schema.
    #[serde(deserialize_with = "super::objects")]
    pub fields: Vec<FieldJson>,
    /// The custom analyzers, which the text fields name.
    #[serde(deserialize_with = "super::objects")]
    pub analyzers: Vec<NamedAnalyzerJson>,
}

/// Body of `POST /api/lab/indexes/{name}/fields`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AlterBody {
    /// The fields to add.
    #[serde(deserialize_with = "super::objects")]
    pub fields: Vec<FieldJson>,
}

/// Query of `DELETE /api/lab/indexes/{name}`.
#[derive(Debug, Default, Deserialize)]
pub struct DropQuery {
    /// Delete the hashes too.
    pub delete_documents: Option<bool>,
}

/// The index routes, to be merged into [`super::router`].
pub(crate) fn routes() -> Router<Arc<DataService>> {
    Router::new()
        .route("/api/lab/indexes", get(list).post(create))
        .route("/api/lab/indexes/{name}", get(read).delete(drop_index))
        .route("/api/lab/indexes/{name}/fields", post(alter))
}

type Svc = State<Arc<DataService>>;

async fn list(State(service): Svc) -> LabResult<Json<Value>> {
    let reply = service
        .rations()
        .list_indexes(pb::ListIndexesRequest {})
        .await?
        .into_inner();
    Ok(Json(json!({ "names": reply.names })))
}

async fn read(State(service): Svc, Path(name): Path<String>) -> LabResult<Json<Value>> {
    let reply = service
        .rations()
        .get_index(pb::GetIndexRequest { name })
        .await?
        .into_inner();
    let fields: Vec<FieldJson> = reply.fields.iter().map(FieldJson::from_pb).collect();
    let analyzers = reply.analyzers.into_iter();
    let analyzers: Vec<NamedAnalyzerJson> = analyzers.map(Into::into).collect();
    Ok(Json(json!({
        "name": reply.name,
        "prefixes": reply.prefixes,
        "filter": reply.filter,
        "default_score": reply.default_score,
        "priority": reply.priority,
        "fields": fields,
        "analyzers": analyzers,
        "num_docs": reply.num_docs,
    })))
}

async fn create(
    State(service): Svc,
    body: axum::body::Bytes,
) -> LabResult<(StatusCode, Json<Value>)> {
    let body: CreateBody = parse_body(&body)?;
    if body.name.is_empty() {
        // Written in the shape of a server error (`Code: text`) so the page shows it like one.
        return Err(DataError::Bad(
            "InvalidArgument: an index name is required".into(),
        ));
    }
    // A browser resolves `.` and `..` segments away (also as `%2E`), so such an index could never be
    // read back from the page.
    if body.name == "." || body.name == ".." {
        return Err(DataError::Bad(
            "InvalidArgument: an index name cannot be . or ..".into(),
        ));
    }
    let fields = fields_to_pb(&body.fields)?;
    service
        .rations()
        .create_index(pb::CreateIndexRequest {
            name: body.name.clone(),
            prefixes: body.prefixes,
            filter: body.filter,
            default_score: body.default_score,
            language: body.language,
            storage_options: Vec::new(),
            fields,
            analyzers: body.analyzers.into_iter().map(Into::into).collect(),
            priority: body.priority,
        })
        .await?;
    Ok((StatusCode::CREATED, Json(json!({ "name": body.name }))))
}

async fn alter(
    State(service): Svc,
    Path(name): Path<String>,
    body: axum::body::Bytes,
) -> LabResult<Json<Value>> {
    let body: AlterBody = parse_body(&body)?;
    let add_fields = fields_to_pb(&body.fields)?;
    let added = add_fields.len();
    service
        .rations()
        .alter_index(pb::AlterIndexRequest {
            name: name.clone(),
            add_fields,
        })
        .await?;
    Ok(Json(json!({ "name": name, "added": added })))
}

async fn drop_index(
    State(service): Svc,
    Path(name): Path<String>,
    Query(query): Query<DropQuery>,
) -> LabResult<Json<Value>> {
    let delete_documents = query.delete_documents.unwrap_or(false);
    service
        .rations()
        .drop_index(pb::DropIndexRequest {
            name: name.clone(),
            delete_documents,
        })
        .await?;
    Ok(Json(
        json!({ "name": name, "deleted_documents": delete_documents }),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_field_needs_a_known_type() {
        let field = |kind: Option<&str>| FieldJson {
            name: "title".into(),
            kind: kind.map(str::to_owned),
            ..FieldJson::default()
        };
        assert!(matches!(field(None).to_pb(), Err(DataError::Bad(m)) if m.contains("required")));
        assert!(
            matches!(field(Some("date")).to_pb(), Err(DataError::Bad(m)) if m.contains("unknown type"))
        );
        let tag = field(Some("tag")).to_pb().unwrap();
        assert_eq!(tag.r#type, i32::from(pb::IndexFieldType::Tag));
    }

    #[test]
    fn a_field_round_trips_through_the_protobuf_shape() {
        let field = FieldJson {
            name: "title".into(),
            alias: "t".into(),
            kind: Some("text".into()),
            sortable: true,
            weight: Some(2.5),
            with_suffix_trie: true,
            analyzer: Some("standard".into()),
            languages: vec![LanguageJson {
                code: "en".into(),
                analyzer: "english".into(),
            }],
            language: Some("en".into()),
            ..FieldJson::default()
        };
        assert_eq!(FieldJson::from_pb(&field.to_pb().unwrap()), field);
    }

    #[test]
    fn an_unknown_field_option_is_refused() {
        let body = br#"{"fields": [{"name": "a", "type": "text", "sortble": true}]}"#;
        let err = parse_body::<AlterBody>(&axum::body::Bytes::from_static(body)).unwrap_err();
        assert!(matches!(err, DataError::Bad(m) if m.contains("sortble")));
    }
}

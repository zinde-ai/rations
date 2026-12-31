//! Lists the datasets and drops one (see [`super`]).
//!
//! `GET /api/datasets` answers
//!
//! ```json
//! { "datasets": [ { "prefixes": ["movies:"], "data_bytes": 5210, "index_bytes": 1904,
//!                   "indexes": [ {"name": "movies", "num_docs": 3, "filter": "", "fields": [],
//!                                 "data_bytes": 5210, "index_bytes": 1904} ] } ] }
//! ```
//!
//! Indexes with the same set of prefixes, in any order, are one dataset. An index without a prefix,
//! or with the empty prefix among others, holds every key: its dataset has `"prefixes": []`.
//! Datasets are sorted by their prefixes, indexes by name; `fields` has the shape of
//! [`FieldJson`].
//!
//! `data_bytes` and `index_bytes` estimate the memory of the records and of what only searches use,
//! as `GetIndex` tells them. Those of a dataset are the sums over its indexes, because each index
//! keeps its own copy of the records; both are `null` when an index with records tells 0 and 0,
//! which means unknown.
//!
//! The two drop routes take `{"prefixes": ["movies:"]}`, in any order:
//!
//! - `POST /api/datasets/preview-drop` writes nothing and answers
//!   `{"prefixes", "indexes", "keys", "overlapping"}`: the indexes and the number of keys a drop
//!   removes, and the other datasets (as in the list) that share keys with this one or could.
//! - `POST /api/datasets/drop` answers `{"prefixes", "indexes", "deleted_keys"}`, `indexes` being the
//!   names of the dropped ones (two drops at the same moment may both name one).
//!
//! Both answer 404 for a set of prefixes no index has, and 409 for "all keys" (`[]`), which is
//! never dropped as a whole.
//!
//! A drop deletes **every key under the prefixes**: hashes a filter leaves out of the indexes,
//! suggestion dictionaries, and keys that an overlapping dataset holds too. It never deletes a key
//! that starts with none of the prefixes. It is not one atomic step: the keys are listed first, so
//! a failure there changes nothing; then the indexes go, then the keys. If deleting keys fails, the
//! error says how many are gone, and the rest stay as plain hashes without an index. A key written
//! while the drop runs can stay too.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::State;
use axum::routing::{get, post};
use axum::{Json, Router};
use futures::stream::{self, StreamExt, TryStreamExt};
use rations_server::pb;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::data::{DataError, DataService};
use crate::lab::document::escape_glob;
use crate::lab::index::FieldJson;
use crate::lab::{parse_body, LabResult};

/// How many `GetIndex` calls are in flight at once.
const PARALLEL_READS: usize = 16;
/// How many keys one `DeleteKeys` call takes.
const DELETE_CHUNK: usize = 500;
/// How many bytes of keys one `DeleteKeys` call takes, unless it holds a single key: far below the
/// 4 MiB a server accepts in one message.
const DELETE_CHUNK_BYTES: usize = 1024 * 1024;

/// One index of a dataset.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DatasetIndex {
    /// The index name.
    pub name: String,
    /// How many hashes it holds.
    pub num_docs: u64,
    /// Its filter expression; empty means none.
    pub filter: String,
    /// Its schema.
    pub fields: Vec<FieldJson>,
    /// About how many bytes of memory its copy of the records takes.
    pub data_bytes: u64,
    /// About how many bytes what only searches use takes; 0 for both means unknown.
    pub index_bytes: u64,
}

/// A set of key prefixes and the indexes over exactly that set.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Dataset {
    /// The prefixes, sorted and without repeats; empty means every key.
    pub prefixes: Vec<String>,
    /// The indexes, sorted by name.
    pub indexes: Vec<DatasetIndex>,
    /// The sum of the `data_bytes` of the indexes; `None` when one with records does not know.
    pub data_bytes: Option<u64>,
    /// The sum of the `index_bytes`; `None` when `data_bytes` is.
    pub index_bytes: Option<u64>,
}

/// Body of `POST /api/datasets/preview-drop` and `POST /api/datasets/drop`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrefixesBody {
    /// The prefixes that name the dataset, in any order.
    pub prefixes: Vec<String>,
}

/// The list and drop routes, to be merged into [`super::router`].
pub(crate) fn routes() -> Router<Arc<DataService>> {
    Router::new()
        .route("/api/datasets", get(list))
        .route("/api/datasets/preview-drop", post(preview_drop))
        .route("/api/datasets/drop", post(drop_dataset))
}

/// The prefixes that identify a dataset: sorted, without repeats, and none at all if one of them
/// is empty, because every key starts with the empty prefix.
pub(super) fn identity(prefixes: Vec<String>) -> Vec<String> {
    let set: BTreeSet<String> = prefixes.into_iter().collect();
    if set.contains("") {
        return Vec::new();
    }
    set.into_iter().collect()
}

/// The data and the index bytes of all `indexes` together, or `None` if one that has records tells
/// 0 for both: its size is unknown, so any sum would be too low.
fn total_size(indexes: &[DatasetIndex]) -> Option<(u64, u64)> {
    indexes.iter().try_fold((0u64, 0u64), |(data, index), i| {
        let unknown = i.num_docs > 0 && i.data_bytes == 0 && i.index_bytes == 0;
        (!unknown).then(|| {
            (
                data.saturating_add(i.data_bytes),
                index.saturating_add(i.index_bytes),
            )
        })
    })
}

/// Groups indexes into datasets.
fn group(indexes: Vec<pb::GetIndexResponse>) -> Vec<Dataset> {
    let mut datasets: BTreeMap<Vec<String>, Vec<DatasetIndex>> = BTreeMap::new();
    for index in indexes {
        datasets
            .entry(identity(index.prefixes))
            .or_default()
            .push(DatasetIndex {
                name: index.name,
                num_docs: index.num_docs,
                filter: index.filter,
                fields: index.fields.iter().map(FieldJson::from_pb).collect(),
                data_bytes: index.data_bytes,
                index_bytes: index.index_bytes,
            });
    }
    datasets
        .into_iter()
        .map(|(prefixes, mut indexes)| {
            indexes.sort_by(|a, b| a.name.cmp(&b.name));
            let size = total_size(&indexes);
            Dataset {
                prefixes,
                indexes,
                data_bytes: size.map(|(data, _)| data),
                index_bytes: size.map(|(_, index)| index),
            }
        })
        .collect()
}

/// Whether a key can be under both sets of prefixes; an empty set is every key.
fn overlap(a: &[String], b: &[String]) -> bool {
    a.is_empty()
        || b.is_empty()
        || a.iter()
            .any(|p| b.iter().any(|q| p.starts_with(q) || q.starts_with(p)))
}

/// Every dataset the server has now. An index that is dropped meanwhile is left out.
async fn datasets(service: &DataService) -> LabResult<Vec<Dataset>> {
    let names = service
        .rations()
        .list_indexes(pb::ListIndexesRequest {})
        .await?
        .into_inner()
        .names;
    let indexes: Vec<Option<pb::GetIndexResponse>> = stream::iter(names)
        .map(|name| async move {
            match service
                .rations()
                .get_index(pb::GetIndexRequest { name })
                .await
            {
                Ok(reply) => Ok(Some(reply.into_inner())),
                Err(status) if status.code() == tonic::Code::NotFound => Ok(None),
                Err(status) => Err(DataError::from(status)),
            }
        })
        .buffered(PARALLEL_READS)
        .try_collect()
        .await?;
    Ok(group(indexes.into_iter().flatten().collect()))
}

/// The dataset a drop body names, and the others. "All keys" is a 409, an unknown one a 404.
async fn find(service: &DataService, body: &Bytes) -> LabResult<(Dataset, Vec<Dataset>)> {
    let PrefixesBody { prefixes } = parse_body(body)?;
    let prefixes = identity(prefixes);
    if prefixes.is_empty() {
        return Err(DataError::Conflict(
            "the dataset of all keys is not dropped as a whole; drop its indexes one by one".into(),
        ));
    }
    let mut all = datasets(service).await?;
    match all.iter().position(|d| d.prefixes == prefixes) {
        Some(at) => {
            let dataset = all.remove(at);
            Ok((dataset, all))
        }
        None => Err(DataError::NotFound(format!(
            "no dataset has the prefixes {prefixes:?}"
        ))),
    }
}

/// Every key that starts with one of `prefixes`, each once.
async fn keys_under(service: &DataService, prefixes: &[String]) -> LabResult<Vec<String>> {
    let mut found = BTreeSet::new();
    for prefix in prefixes {
        let keys = service
            .rations()
            .list_keys(pb::ListKeysRequest {
                pattern: format!("{}*", escape_glob(prefix)),
            })
            .await?
            .into_inner()
            .keys;
        // These keys get deleted, so the prefix is checked here again and not left to the glob.
        found.extend(keys.into_iter().filter(|key| key.starts_with(prefix)));
    }
    Ok(found.into_iter().collect())
}

type Svc = State<Arc<DataService>>;

async fn list(State(service): Svc) -> LabResult<Json<Value>> {
    Ok(Json(json!({ "datasets": datasets(&service).await? })))
}

async fn preview_drop(State(service): Svc, body: Bytes) -> LabResult<Json<Value>> {
    let (dataset, mut others) = find(&service, &body).await?;
    let keys = keys_under(&service, &dataset.prefixes).await?.len();
    others.retain(|other| overlap(&dataset.prefixes, &other.prefixes));
    Ok(Json(json!({
        "prefixes": dataset.prefixes,
        "indexes": dataset.indexes,
        "keys": keys,
        "overlapping": others,
    })))
}

async fn drop_dataset(State(service): Svc, body: Bytes) -> LabResult<Json<Value>> {
    let (dataset, _) = find(&service, &body).await?;
    let keys = keys_under(&service, &dataset.prefixes).await?;
    let mut client = service.rations();
    let mut dropped = Vec::new();
    for index in dataset.indexes {
        let request = pb::DropIndexRequest {
            name: index.name.clone(),
            delete_documents: false,
        };
        match client.drop_index(request).await {
            Ok(_) => dropped.push(index.name),
            // Someone else dropped it meanwhile.
            Err(status) if status.code() == tonic::Code::NotFound => {}
            Err(status) => return Err(status.into()),
        }
    }
    let mut deleted = 0;
    for chunk in key_chunks(&keys) {
        let request = pb::KeysRequest {
            keys: chunk.to_vec(),
        };
        let reply = client.delete_keys(request).await.map_err(|status| {
            tonic::Status::new(
                status.code(),
                format!(
                    "the indexes are dropped, but only {deleted} of {} keys are deleted: {}",
                    keys.len(),
                    status.message()
                ),
            )
        })?;
        deleted += reply.into_inner().count;
    }
    Ok(Json(json!({
        "prefixes": dataset.prefixes,
        "indexes": dropped,
        "deleted_keys": deleted,
    })))
}

/// Cuts the keys into the chunks of one `DeleteKeys` or `KeyExists` call each: at most [`DELETE_CHUNK`] keys and
/// [`DELETE_CHUNK_BYTES`] bytes, but never less than one key.
pub(super) fn key_chunks(keys: &[String]) -> impl Iterator<Item = &[String]> {
    let mut rest = keys;
    std::iter::from_fn(move || {
        let mut bytes = 0;
        let fitting = rest
            .iter()
            .take(DELETE_CHUNK)
            .take_while(|key| {
                bytes += key.len();
                bytes <= DELETE_CHUNK_BYTES
            })
            .count();
        let (chunk, after) = rest.split_at(fitting.max(1).min(rest.len()));
        rest = after;
        (!chunk.is_empty()).then_some(chunk)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strings(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn key_chunks_are_bounded_in_keys_and_bytes_and_lose_nothing() {
        let sizes = |keys: &[String]| key_chunks(keys).map(<[String]>::len).collect::<Vec<_>>();
        assert!(sizes(&[]).is_empty());
        assert_eq!(sizes(&vec!["k".to_owned(); 1101]), [500, 500, 101]);
        let half = "k".repeat(DELETE_CHUNK_BYTES / 2);
        assert_eq!(sizes(&vec![half; 5]), [2, 2, 1]);
        let huge = "k".repeat(DELETE_CHUNK_BYTES + 1);
        assert_eq!(sizes(&["a".to_owned(), huge, "b".to_owned()]), [1, 1, 1]);
    }

    #[test]
    fn a_set_of_prefixes_has_one_identity() {
        let id = |items: &[&str]| identity(strings(items));
        assert_eq!(id(&["b:", "a:", "b:"]), ["a:", "b:"]);
        assert_eq!(id(&[]), [""; 0]);
        // The empty prefix covers every key, whatever stands next to it.
        assert_eq!(id(&[""]), [""; 0]);
        assert_eq!(id(&["a:", ""]), [""; 0]);
    }

    #[test]
    fn indexes_are_grouped_and_sorted() {
        let index = |name: &str, prefixes: &[&str]| pb::GetIndexResponse {
            name: name.into(),
            prefixes: strings(prefixes),
            ..Default::default()
        };
        let out: Vec<(Vec<String>, Vec<String>)> = group(vec![
            index("z", &["b:", "a:"]),
            index("m", &["b:"]),
            index("a", &["a:", "b:"]),
            index("every", &[]),
            index("every2", &["", "a:"]),
        ])
        .into_iter()
        .map(|d| (d.prefixes, d.indexes.into_iter().map(|i| i.name).collect()))
        .collect();
        assert_eq!(
            out,
            [
                (vec![], strings(&["every", "every2"])),
                (strings(&["a:", "b:"]), strings(&["a", "z"])),
                (strings(&["b:"]), strings(&["m"])),
            ]
        );
    }

    #[test]
    fn an_unknown_size_is_not_zero() {
        let index = |name: &str, num_docs, data_bytes, index_bytes| pb::GetIndexResponse {
            name: name.into(),
            prefixes: strings(&["a:"]),
            num_docs,
            data_bytes,
            index_bytes,
            ..Default::default()
        };
        let sums = |indexes: Vec<pb::GetIndexResponse>| {
            let out = json!(group(indexes));
            assert_eq!(out.as_array().unwrap().len(), 1);
            (out[0]["data_bytes"].clone(), out[0]["index_bytes"].clone())
        };
        let known = index("known", 3, 500, 40);
        assert_eq!(
            sums(vec![known.clone(), index("too", 3, 500, 7)]),
            (json!(1000), json!(47))
        );
        assert_eq!(
            sums(vec![known.clone(), index("unknown", 3, 0, 0)]),
            (Value::Null, Value::Null)
        );
        // Only one of the two is 0, or there is nothing to count: that is known.
        assert_eq!(
            sums(vec![known.clone(), index("no index part", 3, 9, 0)]),
            (json!(509), json!(40))
        );
        assert_eq!(
            sums(vec![known, index("empty", 0, 0, 0)]),
            (json!(500), json!(40))
        );
    }

    #[test]
    fn prefixes_overlap_when_one_starts_with_the_other() {
        let o = |a: &[&str], b: &[&str]| overlap(&strings(a), &strings(b));
        assert!(o(&["movies:"], &["movies:old:"]));
        assert!(o(&["movies:old:"], &["x:", "movies:"]));
        assert!(o(&["a:"], &[]));
        assert!(!o(&["movies:"], &["movie:", "music:"]));
    }
}

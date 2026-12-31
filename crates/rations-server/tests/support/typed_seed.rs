//! Seeding and reading through the typed calls of the `Rations` service: create an index, set
//! one hash or many, read a hash back. Each helper takes the pod to call, so a test can seed
//! through one pod and read through another.

use rations_server::pb::{self, IndexFieldType as Type};

use super::{typed, Pod};

/// A field of an index schema: its name and type, plus the options a test sets.
pub fn index_field(name: &str, kind: Type, sortable: bool) -> pb::IndexField {
    pb::IndexField {
        name: name.to_owned(),
        r#type: kind as i32,
        sortable,
        ..Default::default()
    }
}

/// A `TAG` field.
pub fn tag(name: &str) -> pb::IndexField {
    index_field(name, Type::Tag, false)
}

/// A `NUMERIC` field.
pub fn numeric(name: &str) -> pb::IndexField {
    index_field(name, Type::Numeric, false)
}

/// A `NUMERIC` field that can be sorted by.
pub fn numeric_sortable(name: &str) -> pb::IndexField {
    index_field(name, Type::Numeric, true)
}

/// A `TEXT` field.
pub fn text(name: &str) -> pb::IndexField {
    index_field(name, Type::Text, false)
}

/// A small index definition: a name, the key prefixes it holds and its fields.
pub struct IndexSpec<'a> {
    pub name: &'a str,
    pub prefixes: &'a [&'a str],
    pub fields: Vec<pb::IndexField>,
}

impl IndexSpec<'_> {
    /// The create request this definition stands for.
    pub fn request(&self) -> pb::CreateIndexRequest {
        pb::CreateIndexRequest {
            name: self.name.to_owned(),
            prefixes: self.prefixes.iter().map(|p| (*p).to_owned()).collect(),
            fields: self.fields.clone(),
            ..Default::default()
        }
    }
}

/// Creates the index of `spec` through `pod`.
pub async fn create_index(pod: &Pod, spec: &IndexSpec<'_>) {
    create_index_request(pod, spec.request()).await;
}

/// Creates an index from a full request through `pod`.
pub async fn create_index_request(pod: &Pod, request: pb::CreateIndexRequest) {
    typed(pod).await.create_index(request).await.unwrap();
}

fn fields(pairs: &[(&str, &str)]) -> Vec<pb::Field> {
    pairs
        .iter()
        .map(|(name, value)| pb::Field {
            name: (*name).to_owned(),
            value: value.as_bytes().to_vec(),
        })
        .collect()
}

/// Sets the fields of the hash `key` through `pod`.
pub async fn hash_set(pod: &Pod, key: &str, pairs: &[(&str, &str)]) {
    typed(pod)
        .await
        .hash_set(pb::HashSetRequest {
            key: key.to_owned(),
            fields: fields(pairs),
        })
        .await
        .unwrap();
}

/// Sets several hashes, the `i`th through `pods[i % pods.len()]`.
pub async fn hash_set_many(pods: &[Pod], hashes: &[(String, Vec<(String, String)>)]) {
    for (i, (key, pairs)) in hashes.iter().enumerate() {
        let pairs: Vec<(&str, &str)> = pairs
            .iter()
            .map(|(n, v)| (n.as_str(), v.as_str()))
            .collect();
        hash_set(&pods[i % pods.len()], key, &pairs).await;
    }
}

/// The value of one field of a hash, read through `pod`; `None` when it is not there.
pub async fn hash_get(pod: &Pod, key: &str, field: &str) -> Option<Vec<u8>> {
    let reply = typed(pod)
        .await
        .hash_get(pb::HashGetRequest {
            key: key.to_owned(),
            field: field.to_owned(),
        })
        .await
        .unwrap()
        .into_inner();
    reply.found.then_some(reply.value)
}

/// Every field of a hash, read through `pod`, sorted by name.
pub async fn hash_get_all(pod: &Pod, key: &str) -> Vec<(String, Vec<u8>)> {
    let reply = typed(pod)
        .await
        .hash_get_all(pb::HashKeyRequest {
            key: key.to_owned(),
        })
        .await
        .unwrap()
        .into_inner();
    let mut all: Vec<(String, Vec<u8>)> = reply
        .fields
        .into_iter()
        .map(|f| (f.name, f.value))
        .collect();
    all.sort();
    all
}

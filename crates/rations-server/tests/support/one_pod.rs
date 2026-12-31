//! Index changes that have reached one partition only: the index command goes to that partition's pod
//! alone, by the internal call that brings it there when a pod changes an index on every partition.

use rations_server::pb::{
    self, forward_reply::Kind, internal_client::InternalClient, IndexFieldType as Type,
};

use super::raw::channel;
use super::typed_seed::{index_field, IndexSpec};
use super::Pod;

/// Creates the index of `spec` on the partition of `pod` alone.
pub async fn create_on(pod: &Pod, spec: &IndexSpec<'_>) {
    let count = spec.prefixes.len().to_string();
    let mut words = vec!["FT.CREATE", spec.name, "ON", "HASH", "PREFIX", &count];
    words.extend(spec.prefixes);
    words.push("SCHEMA");
    words.extend(schema(&spec.fields));
    change(pod, &words).await;
}

/// Adds `fields` to the index `name` on the partition of `pod` alone.
pub async fn alter_on(pod: &Pod, name: &str, fields: &[pb::IndexField]) {
    let mut words = vec!["FT.ALTER", name, "SCHEMA", "ADD"];
    words.extend(schema(fields));
    change(pod, &words).await;
}

/// Drops the index `name` on the partition of `pod` alone; its hashes stay.
pub async fn drop_on(pod: &Pod, name: &str) {
    change(pod, &["FT.DROPINDEX", name]).await;
}

/// The words of `fields`, which have a name, a type and `sortable` only.
fn schema(fields: &[pb::IndexField]) -> Vec<&str> {
    let mut words = Vec::new();
    for field in fields {
        let plain = index_field(&field.name, field.r#type(), field.sortable);
        assert_eq!(field, &plain, "an option that is not written here");
        let kind = match field.r#type() {
            Type::Text => "TEXT",
            Type::Tag => "TAG",
            Type::Numeric => "NUMERIC",
            Type::Unspecified => panic!("{} has no type", field.name),
        };
        words.extend([field.name.as_str(), kind]);
        words.extend(field.sortable.then_some("SORTABLE"));
    }
    words
}

/// Has the pod run the command `words` on its own partition.
async fn change(pod: &Pod, words: &[&str]) {
    let request = pb::ForwardRequest {
        args: words.iter().map(|word| word.as_bytes().to_vec()).collect(),
    };
    let mut client = InternalClient::new(channel(pod.grpc).await);
    let reply = client.forward(request).await.unwrap().into_inner();
    assert_eq!(reply.kind, Some(Kind::Simple("OK".to_owned())), "{words:?}");
}

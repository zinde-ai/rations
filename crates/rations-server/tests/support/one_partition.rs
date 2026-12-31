//! An index change that only some partitions have: how a test makes one, and what each partition
//! itself holds, whatever the calls of the service say.
#![allow(dead_code)] // each test file uses some of these

use rations::index::Attribute;
use rations_server::pb::{
    self, forward_reply::Kind, internal_client::InternalClient, rations_client::RationsClient,
};
use tonic::transport::Channel;
use tonic::Status;

use super::support::{raw::channel, Pod};

/// Runs the index command `words` on the partition of `pod` alone, as another pod would ask for it.
pub async fn on_one(pod: &Pod, words: &str) {
    let args = words.split(' ').map(|w| w.as_bytes().to_vec()).collect();
    let mut client = InternalClient::new(channel(pod.grpc).await);
    let reply = client.forward(pb::ForwardRequest { args }).await.unwrap();
    let kind = reply.into_inner().kind;
    assert!(
        kind.is_some() && !matches!(kind, Some(Kind::Error(_))),
        "{words}: {kind:?}"
    );
}

/// The numbers of the partitions that hold the index `name`: its definition or its records.
pub fn holders(pods: &[Pod], name: &str) -> Vec<usize> {
    let holds = |pod: &Pod| {
        let db = pod.node.database();
        let defs = rations::registry::definitions(db).unwrap();
        defs.iter().any(|def| def.name == name) || db.collection(name).is_ok()
    };
    (0..pods.len()).filter(|&p| holds(&pods[p])).collect()
}

/// The fields of the index `name` as the partition of `pod` holds them; `None` without the index.
pub fn fields_on(pod: &Pod, name: &str) -> Option<Vec<Attribute>> {
    let defs = rations::registry::definitions(pod.node.database()).unwrap();
    let def = defs.into_iter().find(|def| def.name == name)?;
    Some(def.attributes)
}

pub async fn drop_index(
    client: &mut RationsClient<Channel>,
    name: &str,
    delete_documents: bool,
) -> Result<(), Status> {
    let request = pb::DropIndexRequest {
        name: name.to_owned(),
        delete_documents,
    };
    client.drop_index(request).await.map(|_| ())
}

pub async fn index_names(client: &mut RationsClient<Channel>) -> Vec<String> {
    let reply = client.list_indexes(pb::ListIndexesRequest {}).await;
    reply.unwrap().into_inner().names
}

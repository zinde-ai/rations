//! The gRPC `Rations` service: each call decodes to one typed operation (`typed`).

use std::sync::Arc;

use tonic::{Request, Response, Status};

use crate::query_limit::{apart, QueryLimit};
use crate::{pb, typed, Node};

/// Serves the `Rations` service on a node.
pub(crate) struct RationsService {
    node: Arc<Node>,
}

impl RationsService {
    pub(crate) fn new(node: Arc<Node>) -> RationsService {
        RationsService { node }
    }

    /// The time limit of the query `request`, whose option is `timeout_ms`.
    fn limit<T>(&self, request: &Request<T>, timeout_ms: Option<u64>) -> QueryLimit {
        QueryLimit::of_call(&self.node.acks, request.metadata(), timeout_ms)
    }
}

#[tonic::async_trait]
impl pb::rations_server::Rations for RationsService {
    async fn create_index(
        &self,
        request: Request<pb::CreateIndexRequest>,
    ) -> Result<Response<pb::CreateIndexResponse>, Status> {
        typed::indexes::create(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn set_synonym_group(
        &self,
        request: Request<pb::SetSynonymGroupRequest>,
    ) -> Result<Response<pb::SetSynonymGroupResponse>, Status> {
        typed::indexes::set_synonym_group(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn delete_synonym_group(
        &self,
        request: Request<pb::DeleteSynonymGroupRequest>,
    ) -> Result<Response<pb::DeleteSynonymGroupResponse>, Status> {
        typed::indexes::delete_synonym_group(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn synonym_groups(
        &self,
        request: Request<pb::SynonymGroupsRequest>,
    ) -> Result<Response<pb::SynonymGroupsResponse>, Status> {
        typed::indexes::synonym_groups(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn alter_index(
        &self,
        request: Request<pb::AlterIndexRequest>,
    ) -> Result<Response<pb::AlterIndexResponse>, Status> {
        typed::indexes::alter(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn drop_index(
        &self,
        request: Request<pb::DropIndexRequest>,
    ) -> Result<Response<pb::DropIndexResponse>, Status> {
        typed::indexes::drop_index(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn list_indexes(
        &self,
        _request: Request<pb::ListIndexesRequest>,
    ) -> Result<Response<pb::ListIndexesResponse>, Status> {
        typed::indexes::list(&self.node).await.map(Response::new)
    }

    async fn get_index(
        &self,
        request: Request<pb::GetIndexRequest>,
    ) -> Result<Response<pb::GetIndexResponse>, Status> {
        typed::indexes::get(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn add_alias(
        &self,
        request: Request<pb::AliasRequest>,
    ) -> Result<Response<pb::AliasResponse>, Status> {
        typed::indexes::alias(&self.node, "FT.ALIASADD", request.into_inner())
            .await
            .map(Response::new)
    }

    async fn update_alias(
        &self,
        request: Request<pb::AliasRequest>,
    ) -> Result<Response<pb::AliasResponse>, Status> {
        typed::indexes::alias(&self.node, "FT.ALIASUPDATE", request.into_inner())
            .await
            .map(Response::new)
    }

    async fn delete_alias(
        &self,
        request: Request<pb::AliasRequest>,
    ) -> Result<Response<pb::AliasResponse>, Status> {
        typed::indexes::alias(&self.node, "FT.ALIASDEL", request.into_inner())
            .await
            .map(Response::new)
    }

    async fn tag_values(
        &self,
        request: Request<pb::TagValuesRequest>,
    ) -> Result<Response<pb::TagValuesResponse>, Status> {
        typed::indexes::tag_values(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn analyze(
        &self,
        request: Request<pb::AnalyzeRequest>,
    ) -> Result<Response<pb::AnalyzeResponse>, Status> {
        typed::analyzers::analyze(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn hash_set(
        &self,
        request: Request<pb::HashSetRequest>,
    ) -> Result<Response<pb::HashSetResponse>, Status> {
        typed::hashes::hash_set(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn hash_set_many(
        &self,
        request: Request<pb::HashSetManyRequest>,
    ) -> Result<Response<pb::HashSetManyResponse>, Status> {
        typed::hashes::hash_set_many(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn hash_get(
        &self,
        request: Request<pb::HashGetRequest>,
    ) -> Result<Response<pb::HashGetResponse>, Status> {
        typed::hashes::hash_get(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn hash_get_many(
        &self,
        request: Request<pb::HashGetManyRequest>,
    ) -> Result<Response<pb::HashGetManyResponse>, Status> {
        typed::hashes::hash_get_many(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn hash_get_all(
        &self,
        request: Request<pb::HashKeyRequest>,
    ) -> Result<Response<pb::HashGetAllResponse>, Status> {
        typed::hashes::hash_get_all(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn hash_remove(
        &self,
        request: Request<pb::HashRemoveRequest>,
    ) -> Result<Response<pb::HashRemoveResponse>, Status> {
        typed::hashes::hash_remove(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn hash_set_if_absent(
        &self,
        request: Request<pb::HashFieldValueRequest>,
    ) -> Result<Response<pb::HashSetIfAbsentResponse>, Status> {
        typed::hashes::hash_set_if_absent(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn hash_has(
        &self,
        request: Request<pb::HashFieldRequest>,
    ) -> Result<Response<pb::HashHasResponse>, Status> {
        typed::hashes::hash_has(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn hash_len(
        &self,
        request: Request<pb::HashKeyRequest>,
    ) -> Result<Response<pb::HashLenResponse>, Status> {
        typed::hashes::hash_len(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn hash_field_names(
        &self,
        request: Request<pb::HashKeyRequest>,
    ) -> Result<Response<pb::HashFieldNamesResponse>, Status> {
        typed::hashes::hash_field_names(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn hash_field_values(
        &self,
        request: Request<pb::HashKeyRequest>,
    ) -> Result<Response<pb::HashFieldValuesResponse>, Status> {
        typed::hashes::hash_field_values(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn hash_field_len(
        &self,
        request: Request<pb::HashFieldRequest>,
    ) -> Result<Response<pb::HashLenResponse>, Status> {
        typed::hashes::hash_field_len(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn hash_increment(
        &self,
        request: Request<pb::HashIncrementRequest>,
    ) -> Result<Response<pb::HashIncrementResponse>, Status> {
        typed::hashes::hash_increment(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn hash_increment_float(
        &self,
        request: Request<pb::HashIncrementFloatRequest>,
    ) -> Result<Response<pb::HashIncrementFloatResponse>, Status> {
        typed::hashes::hash_increment_float(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn hash_random_fields(
        &self,
        request: Request<pb::HashRandomFieldsRequest>,
    ) -> Result<Response<pb::HashFieldsResponse>, Status> {
        typed::hashes::hash_random_fields(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn hash_fields_matching(
        &self,
        request: Request<pb::HashFieldsMatchingRequest>,
    ) -> Result<Response<pb::HashFieldsResponse>, Status> {
        typed::hashes::hash_fields_matching(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn delete_keys(
        &self,
        request: Request<pb::KeysRequest>,
    ) -> Result<Response<pb::KeyCountResponse>, Status> {
        typed::hashes::del(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn key_exists(
        &self,
        request: Request<pb::KeysRequest>,
    ) -> Result<Response<pb::KeyCountResponse>, Status> {
        typed::hashes::exists(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn list_keys(
        &self,
        request: Request<pb::ListKeysRequest>,
    ) -> Result<Response<pb::ListKeysResponse>, Status> {
        typed::hashes::list_keys(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn key_ttl(
        &self,
        request: Request<pb::HashKeyRequest>,
    ) -> Result<Response<pb::KeyTtlResponse>, Status> {
        typed::hashes::ttl(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn persist_key(
        &self,
        request: Request<pb::HashKeyRequest>,
    ) -> Result<Response<pb::AppliedResponse>, Status> {
        typed::hashes::persist(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn expire_key(
        &self,
        request: Request<pb::ExpireKeyRequest>,
    ) -> Result<Response<pb::AppliedResponse>, Status> {
        typed::hashes::expire(&self.node, false, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn expire_key_at(
        &self,
        request: Request<pb::ExpireKeyRequest>,
    ) -> Result<Response<pb::AppliedResponse>, Status> {
        typed::hashes::expire(&self.node, true, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn search(
        &self,
        request: Request<pb::SearchRequest>,
    ) -> Result<Response<pb::SearchResponse>, Status> {
        let limit = self.limit(&request, request.get_ref().timeout_ms);
        let (node, request) = (Arc::clone(&self.node), request.into_inner());
        let work = Box::pin(async move { typed::search::search(&node, request).await });
        let answer = limit.hold(async { apart(work).await? }).await;
        answer.map(Response::new)
    }

    async fn aggregate(
        &self,
        request: Request<pb::AggregateRequest>,
    ) -> Result<Response<pb::AggregateResponse>, Status> {
        let limit = self.limit(&request, request.get_ref().timeout_ms);
        let (node, request) = (Arc::clone(&self.node), request.into_inner());
        let work = Box::pin(async move { typed::aggregate::aggregate(&node, request).await });
        let answer = limit.hold(async { apart(work).await? }).await;
        answer.map(Response::new)
    }

    async fn aggregate_cursor(
        &self,
        request: Request<pb::AggregateCursorRequest>,
    ) -> Result<Response<pb::CursorBatchResponse>, Status> {
        // Only the rows are made apart: a cursor must not open after the limit ended the call.
        let aggregate = request.get_ref().aggregate.as_ref();
        let limit = self.limit(&request, aggregate.and_then(|a| a.timeout_ms));
        limit
            .hold(Box::pin(typed::aggregate::aggregate_cursor(
                &self.node,
                request.into_inner(),
            )))
            .await
            .map(Response::new)
    }

    async fn cursor_read(
        &self,
        request: Request<pb::CursorReadRequest>,
    ) -> Result<Response<pb::CursorBatchResponse>, Status> {
        typed::aggregate::cursor_read(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn cursor_delete(
        &self,
        request: Request<pb::CursorRequest>,
    ) -> Result<Response<pb::CursorDeleteResponse>, Status> {
        typed::aggregate::cursor_delete(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn cursor_sweep(
        &self,
        request: Request<pb::CursorSweepRequest>,
    ) -> Result<Response<pb::CursorSweepResponse>, Status> {
        typed::aggregate::cursor_sweep(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn suggest_add(
        &self,
        request: Request<pb::SuggestAddRequest>,
    ) -> Result<Response<pb::SuggestAddResponse>, Status> {
        typed::suggest::add(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn suggest_get(
        &self,
        request: Request<pb::SuggestGetRequest>,
    ) -> Result<Response<pb::SuggestGetResponse>, Status> {
        typed::suggest::get(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn suggest_delete(
        &self,
        request: Request<pb::SuggestDeleteRequest>,
    ) -> Result<Response<pb::SuggestDeleteResponse>, Status> {
        typed::suggest::delete(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn suggest_len(
        &self,
        request: Request<pb::SuggestLenRequest>,
    ) -> Result<Response<pb::SuggestLenResponse>, Status> {
        typed::suggest::len(&self.node, request.into_inner())
            .await
            .map(Response::new)
    }
}

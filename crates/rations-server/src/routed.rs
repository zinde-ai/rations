//! The services a client talks to when the node has a [`Router`]: they
//! answer from this node's database when the request belongs to its partition and this node
//! can take it, and otherwise forward it to the pod that can, fan queries out to every
//! partition and merge the results, and send collection changes to every partition.
//!
//! Without a router each service passes every call straight to the single-partition service
//! of [`crate::service`].

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Instant;

use rations::query::parts::QueryParts;
use rations::query::Query;
use tonic::metadata::MetadataMap;
use tonic::transport::Channel;
use tonic::{Request, Response, Status, Streaming};

use crate::call_limit::finish;
use crate::commands::reply::Reply;
use crate::commands::Access;
use crate::convert::{self, status_from};
use crate::pb;
use crate::pb::admin_client::AdminClient;
use crate::pb::admin_server::Admin;
use crate::pb::data_client::DataClient;
use crate::pb::data_server::Data;
use crate::pb::internal_client::InternalClient;
use crate::query_limit::QueryLimit;
use crate::route::{every_partition, one_table, Route};
use crate::router::{Router, Target, FORWARDED, MAX_INTERNAL_MESSAGE_BYTES};
use crate::service::{blocking, AdminService, DataService};
use crate::Node;

/// `true` if another pod forwarded this request here.
fn forwarded<T>(request: &Request<T>) -> bool {
    request.metadata().contains_key(FORWARDED)
}

/// Whether a request writes, or reads with the given preference (`true`: `REPLICA_OK`).
#[derive(Clone, Copy)]
enum Kind {
    Write,
    Read(bool),
}

/// The `Data` service of a node that may have a router.
#[derive(Clone, Debug)]
pub(crate) struct RoutedData {
    local: DataService,
    node: Arc<Node>,
}

impl RoutedData {
    /// Must be called inside a tokio runtime (see [`DataService::new`]).
    pub(crate) fn new(node: Arc<Node>) -> Self {
        Self {
            local: DataService::new(Arc::clone(&node)),
            node,
        }
    }

    /// Answers a request for one key: locally if the key is this partition's and this node
    /// can take it, else from the pod that can.
    async fn route<T, R, L, LF, F, FF>(
        &self,
        request: Request<T>,
        key: &str,
        kind: Kind,
        local: L,
        remote: F,
    ) -> Result<Response<R>, Status>
    where
        T: Clone,
        L: Fn(DataService, Request<T>) -> LF + Copy,
        LF: Future<Output = Result<Response<R>, Status>>,
        F: Fn(DataClient<Channel>, Request<T>) -> FF,
        FF: Future<Output = Result<Response<R>, Status>>,
    {
        let Some(router) = self.node.router.as_ref() else {
            return local(self.local.clone(), request).await;
        };
        if forwarded(&request) {
            router.catch_up(request.metadata()).await;
            router.check_keys([key])?;
            // A write is not marked as such a read, and a replica refuses it.
            let stand_in = self.node.stand_in(request.metadata())?;
            let reply = local(self.local.clone(), request).await?;
            self.node.still_stands_in(stand_in).await?;
            if matches!(kind, Kind::Read(_)) {
                router.recheck_keys(&[key]).await?;
            }
            return Ok(reply);
        }
        let here = |route: &Route| {
            route.partition_of(key) == router.partition()
                && match kind {
                    Kind::Write => self.node.check_writable().is_ok(),
                    Kind::Read(replica_ok) => self.node.check_read(replica_ok).is_ok(),
                }
        };
        let answer = |route: Arc<Route>, request| async move {
            let reply = local(self.local.clone(), request).await;
            let reply = match (reply, kind) {
                (Ok(reply), Kind::Read(_)) => router.recheck_keys(&[key]).await.map(|()| reply),
                (reply, _) => reply,
            };
            reply.map_err(|status| route.refused(&status).unwrap_or(status))
        };
        let answer = &answer;
        // The common case, without a copy of the message: no partition waits for slots, so the key
        // does not change owner meanwhile. (Should it all the same, the client has to try again.)
        let route = router.route();
        if here(&route) && !route.has_waiting() {
            return answer(Arc::new(route), request).await;
        }
        let (metadata, _, message) = request.into_parts();
        let (here, remote) = (&here, &remote);
        let (metadata, message) = (&metadata, &message);
        one_table(&self.node, |route| async move {
            if here(&route) {
                let mut request = Request::new(message.clone());
                *request.metadata_mut() = metadata.clone();
                return answer(route, request).await;
            }
            let partition = route.partition_of(key);
            let forward = |channel, no_master| {
                let mut forward = Request::new(message.clone());
                route.mark_read(&mut forward, no_master);
                remote(
                    DataClient::new(channel).max_decoding_message_size(MAX_INTERNAL_MESSAGE_BYTES),
                    forward,
                )
            };
            let (target, idempotent) = match kind {
                Kind::Read(false) => return router.read(&route, partition, forward).await,
                Kind::Read(true) => (Target::Any, true),
                Kind::Write => (Target::Master, false),
            };
            let send = |channel| forward(channel, false);
            router
                .call(&route, partition, target, idempotent, send)
                .await
        })
        .await
    }

    /// Writes the records of one message on the master of `partition`: the count written and the
    /// rejections (`None` if nothing is known about their fate), and the generations. The part comes
    /// back with the error.
    async fn batch_part(
        &self,
        router: &Router,
        route: &Route,
        partition: u32,
        part: pb::WriteBatchRequest,
        client_deadline: Option<Instant>,
    ) -> Result<BatchReply, (Status, Vec<pb::BatchRecord>)> {
        if partition == router.partition() && self.node.check_writable().is_ok() {
            if let Err(stale) = router.check_route(route) {
                return Err((stale, part.records));
            }
            // Kept only if the keys may change owner meanwhile.
            let records = match route.has_waiting() {
                true => part.records.clone(),
                false => Vec::new(),
            };
            let outcome = self.local.batch_message(part, 0, client_deadline).await;
            let outcome =
                outcome.map_err(|status| (route.refused(&status).unwrap_or(status), records))?;
            return Ok((outcome, self.node.generations()));
        }
        let reply = router
            .call(route, partition, Target::Master, false, |channel| {
                let mut forward = Request::new(tokio_stream::iter(vec![part.clone()]));
                route.mark(&mut forward);
                async move {
                    DataClient::new(channel)
                        .max_decoding_message_size(MAX_INTERNAL_MESSAGE_BYTES)
                        .write_batch(forward)
                        .await
                }
            })
            .await;
        match reply {
            Ok(reply) => {
                let reply = reply.into_inner();
                Ok((Some((reply.written, reply.rejected)), reply.generations))
            }
            Err(status) => Err((status, part.records)),
        }
    }

    /// Writes one message of a batch from a client: each partition's records on its master, a
    /// partition after another. `base` is the position of its first record in the stream. The
    /// generations of the result are not merged.
    async fn write_message(
        &self,
        router: &Router,
        message: pb::WriteBatchRequest,
        base: u64,
        client_deadline: Option<Instant>,
    ) -> Result<pb::WriteBatchResponse, Status> {
        let mut records: Vec<(u64, pb::BatchRecord)> = (base..).zip(message.records).collect();
        let mut written = 0u64;
        let mut rejected = Vec::new();
        let mut generations = BTreeMap::new();
        let mut route = router.route();
        let mut retried = false;
        // Once, and again for the records refused because the slot table is old.
        while !records.is_empty() {
            // Split by owner; remember each record's position in the stream.
            let mut groups: BTreeMap<u32, (Vec<u64>, Vec<pb::BatchRecord>)> = BTreeMap::new();
            for (position, record) in records.drain(..) {
                let group = groups.entry(route.partition_of(&record.key)).or_default();
                group.0.push(position);
                group.1.push(record);
            }
            let mut stale = None;
            for (partition, (positions, group)) in groups {
                if stale.is_some() {
                    records.extend(positions.into_iter().zip(group));
                    continue;
                }
                let count = positions.len() as u64;
                let part = pb::WriteBatchRequest {
                    collection: message.collection.clone(),
                    records: group,
                    acks: message.acks,
                };
                let reply = self
                    .batch_part(router, &route, partition, part, client_deadline)
                    .await;
                let (outcome, gens) = match reply {
                    Ok(reply) => reply,
                    Err((status, group)) if route.is_stale() && !retried => {
                        records.extend(positions.into_iter().zip(group));
                        stale = Some(status);
                        continue;
                    }
                    Err((status, _)) => return Err(status),
                };
                for g in gens {
                    generations.insert(g.partition, g.generation);
                }
                match outcome {
                    Some((ok, bad)) => {
                        written += ok;
                        rejected.extend(bad.into_iter().map(|mut r| {
                            // Back to the position in the client's stream.
                            if let Some(&at) =
                                usize::try_from(r.index).ok().and_then(|i| positions.get(i))
                            {
                                r.index = at;
                            }
                            r
                        }));
                    }
                    // NONE: the records were accepted; nothing is known about their fate.
                    None => written += count,
                }
            }
            if let Some(status) = stale {
                route = self.node.newer_route(&route).await.ok_or(status)?;
                retried = true;
            }
        }
        Ok(pb::WriteBatchResponse {
            written,
            rejected,
            generations: merge_generations(generations),
        })
    }

    /// The part of a query over this node's partition, or the one a pod of each other
    /// partition makes.
    async fn part(
        &self,
        router: &Router,
        route: &Route,
        partition: u32,
        request: &pb::QueryRequest,
        count_only: bool,
        replica_ok: bool,
    ) -> Result<(QueryParts, Vec<pb::PartitionGeneration>), Status> {
        if partition == router.partition() && self.node.check_read(replica_ok).is_ok() {
            let _reading = self.node.reading().await?;
            router.check_route(route)?;
            let query = part_query(request, count_only)?;
            let node = Arc::clone(&self.node);
            let parts = self
                .local
                .with_collection(&request.collection, move |c| {
                    let parts = node.query_parts_of(&node.view(c), &query);
                    parts.map_err(|e| status_from(&e))
                })
                .await?;
            router.recheck_route(route, None).await?;
            return Ok((parts, self.node.generations()));
        }
        let message = pb::PartsRequest {
            query: Some(request.clone()),
            count_only,
        };
        let forward = |channel, no_master| {
            let mut forward = Request::new(message.clone());
            route.mark_read(&mut forward, no_master);
            async move {
                InternalClient::new(channel)
                    .max_decoding_message_size(MAX_INTERNAL_MESSAGE_BYTES)
                    .query_parts(forward)
                    .await
            }
        };
        let reply = if replica_ok {
            let any = |channel| forward(channel, false);
            router.call(route, partition, Target::Any, true, any).await
        } else {
            router.read(route, partition, forward).await
        };
        let reply = reply?.into_inner();
        let parts = QueryParts::decode(&reply.parts).map_err(|e| status_from(&e))?;
        Ok((parts, reply.generations))
    }

    /// The parts of a query from every partition, all by one slot table, and the generation of each
    /// partition they came from.
    async fn parts(
        &self,
        router: &Router,
        request: &pb::QueryRequest,
        count_only: bool,
    ) -> Result<(Vec<QueryParts>, Vec<pb::PartitionGeneration>), Status> {
        one_table(&self.node, |route| async move {
            self.parts_by(router, &route, request, count_only).await
        })
        .await
    }

    async fn parts_by(
        &self,
        router: &Router,
        route: &Route,
        request: &pb::QueryRequest,
        count_only: bool,
    ) -> Result<(Vec<QueryParts>, Vec<pb::PartitionGeneration>), Status> {
        let replica_ok = convert::read_preference(request.read_preference)?;
        let all = route
            .holders()
            .iter()
            .map(|&partition| self.part(router, route, partition, request, count_only, replica_ok));
        let mut parts = Vec::new();
        let mut generations = BTreeMap::new();
        for (part, gens) in futures::future::try_join_all(all).await? {
            parts.push(part);
            for g in gens {
                generations.insert(g.partition, g.generation);
            }
        }
        Ok((parts, merge_generations(generations)))
    }
}

/// What became of a part of a batch: [`DataService::batch_message`]'s outcome and the generations.
type BatchReply = (
    Option<(u64, Vec<pb::RejectedRecord>)>,
    Vec<pb::PartitionGeneration>,
);

/// The library query a part is made for.
fn part_query(request: &pb::QueryRequest, count_only: bool) -> Result<Query, Status> {
    if count_only {
        Ok(Query::new()
            .filter(convert::filter(request.filter.as_ref())?)
            .count_only())
    } else {
        convert::query(request)
    }
}

fn merge_generations(by_partition: BTreeMap<u32, u64>) -> Vec<pb::PartitionGeneration> {
    by_partition
        .into_iter()
        .map(|(partition, generation)| pb::PartitionGeneration {
            partition,
            generation,
        })
        .collect()
}

#[tonic::async_trait]
impl Data for RoutedData {
    async fn insert(
        &self,
        request: Request<pb::InsertRequest>,
    ) -> Result<Response<pb::WriteResponse>, Status> {
        let key = request.get_ref().key.clone();
        self.route(
            request,
            &key,
            Kind::Write,
            |local, r| async move { local.insert(r).await },
            |mut client, r| async move { client.insert(r).await },
        )
        .await
    }

    async fn replace(
        &self,
        request: Request<pb::InsertRequest>,
    ) -> Result<Response<pb::WriteResponse>, Status> {
        let key = request.get_ref().key.clone();
        self.route(
            request,
            &key,
            Kind::Write,
            |local, r| async move { local.replace(r).await },
            |mut client, r| async move { client.replace(r).await },
        )
        .await
    }

    async fn set_fields(
        &self,
        request: Request<pb::SetFieldsRequest>,
    ) -> Result<Response<pb::WriteResponse>, Status> {
        let key = request.get_ref().key.clone();
        self.route(
            request,
            &key,
            Kind::Write,
            |local, r| async move { local.set_fields(r).await },
            |mut client, r| async move { client.set_fields(r).await },
        )
        .await
    }

    async fn remove_fields(
        &self,
        request: Request<pb::RemoveFieldsRequest>,
    ) -> Result<Response<pb::RemoveFieldsResponse>, Status> {
        let key = request.get_ref().key.clone();
        self.route(
            request,
            &key,
            Kind::Write,
            |local, r| async move { local.remove_fields(r).await },
            |mut client, r| async move { client.remove_fields(r).await },
        )
        .await
    }

    async fn delete(
        &self,
        request: Request<pb::KeyRequest>,
    ) -> Result<Response<pb::DeleteResponse>, Status> {
        let key = request.get_ref().key.clone();
        self.route(
            request,
            &key,
            Kind::Write,
            |local, r| async move { local.delete(r).await },
            |mut client, r| async move { client.delete(r).await },
        )
        .await
    }

    async fn get(
        &self,
        request: Request<pb::GetRequest>,
    ) -> Result<Response<pb::GetResponse>, Status> {
        let key = request.get_ref().key.clone();
        let kind = Kind::Read(convert::read_preference(request.get_ref().read_preference)?);
        self.route(
            request,
            &key,
            kind,
            |local, r| async move { local.get(r).await },
            |mut client, r| async move { client.get(r).await },
        )
        .await
    }

    async fn exists(
        &self,
        request: Request<pb::ExistsRequest>,
    ) -> Result<Response<pb::ExistsResponse>, Status> {
        let key = request.get_ref().key.clone();
        let kind = Kind::Read(convert::read_preference(request.get_ref().read_preference)?);
        self.route(
            request,
            &key,
            kind,
            |local, r| async move { local.exists(r).await },
            |mut client, r| async move { client.exists(r).await },
        )
        .await
    }

    async fn expire(
        &self,
        request: Request<pb::ExpireRequest>,
    ) -> Result<Response<pb::ExpireResponse>, Status> {
        let key = request.get_ref().key.clone();
        self.route(
            request,
            &key,
            Kind::Write,
            |local, r| async move { local.expire(r).await },
            |mut client, r| async move { client.expire(r).await },
        )
        .await
    }

    async fn persist(
        &self,
        request: Request<pb::KeyRequest>,
    ) -> Result<Response<pb::PersistResponse>, Status> {
        let key = request.get_ref().key.clone();
        self.route(
            request,
            &key,
            Kind::Write,
            |local, r| async move { local.persist(r).await },
            |mut client, r| async move { client.persist(r).await },
        )
        .await
    }

    async fn ttl(
        &self,
        request: Request<pb::TtlRequest>,
    ) -> Result<Response<pb::TtlResponse>, Status> {
        let key = request.get_ref().key.clone();
        let kind = Kind::Read(convert::read_preference(request.get_ref().read_preference)?);
        self.route(
            request,
            &key,
            kind,
            |local, r| async move { local.ttl(r).await },
            |mut client, r| async move { client.ttl(r).await },
        )
        .await
    }

    async fn write_batch(
        &self,
        request: Request<Streaming<pb::WriteBatchRequest>>,
    ) -> Result<Response<pb::WriteBatchResponse>, Status> {
        let Some(router) = self.node.router.clone() else {
            return self.local.write_batch(request).await;
        };
        if forwarded(&request) {
            router.catch_up(request.metadata()).await;
            return self.local.write_batch(request).await;
        }
        let client_deadline = self.node.acks.client_deadline(request.metadata());
        let mut stream = request.into_inner();
        let mut written = 0u64;
        let mut rejected = Vec::new();
        let mut index = 0u64;
        let mut generations = BTreeMap::new();
        while let Some(message) = stream.message().await? {
            let base = index;
            index += message.records.len() as u64;
            // A message goes to its partitions one after another, so it is run to its end also
            // if the call is given up meanwhile.
            let (this, router) = (self.clone(), Arc::clone(&router));
            let write = async move {
                this.write_message(&router, message, base, client_deadline)
                    .await
            };
            let done = finish(write).await??;
            written += done.written;
            rejected.extend(done.rejected);
            for g in done.generations {
                generations.insert(g.partition, g.generation);
            }
        }
        rejected.sort_by_key(|r| r.index);
        Ok(Response::new(pb::WriteBatchResponse {
            written,
            rejected,
            generations: merge_generations(generations),
        }))
    }

    async fn query(
        &self,
        request: Request<pb::QueryRequest>,
    ) -> Result<Response<pb::QueryResponse>, Status> {
        let Some(router) = self.node.router.clone().filter(|_| !forwarded(&request)) else {
            return self.local.query(request).await;
        };
        let request = request.into_inner();
        let query = convert::query(&request)?;
        let (parts, generations) = self.parts(&router, &request, false).await?;
        let result = QueryParts::merge_within(parts, &query, self.node.reply_limit())
            .map_err(|e| status_from(&e))?;
        Ok(Response::new(convert::query_response(result, generations)))
    }

    async fn count(
        &self,
        request: Request<pb::CountRequest>,
    ) -> Result<Response<pb::CountResponse>, Status> {
        let Some(router) = self.node.router.clone().filter(|_| !forwarded(&request)) else {
            return self.local.count(request).await;
        };
        let request = request.into_inner();
        let as_query = pb::QueryRequest {
            collection: request.collection,
            filter: request.filter,
            read_preference: request.read_preference,
            ..Default::default()
        };
        let query = part_query(&as_query, true)?;
        let (parts, generations) = self.parts(&router, &as_query, true).await?;
        let result = QueryParts::merge(parts, &query).map_err(|e| status_from(&e))?;
        Ok(Response::new(pb::CountResponse {
            count: result.total,
            generations,
        }))
    }
}

/// The `Admin` service of a node that may have a router.
#[derive(Clone, Debug)]
pub(crate) struct RoutedAdmin {
    local: AdminService,
    node: Arc<Node>,
}

impl RoutedAdmin {
    pub(crate) fn new(node: Arc<Node>) -> Self {
        Self {
            local: AdminService::new(Arc::clone(&node)),
            node,
        }
    }

    /// Sends a collection change to the master of every partition, concurrently. `local`
    /// runs it here (for this node's own partition, if this node is its master); `remote`
    /// runs it on the master of another one. Returns every partition's answer.
    async fn everywhere<T, R, L, LF, F, FF>(
        &self,
        router: &Router,
        message: T,
        local: L,
        remote: F,
    ) -> Result<Vec<R>, Status>
    where
        T: Clone,
        L: Fn(AdminService, Request<T>) -> LF,
        LF: Future<Output = Result<Response<R>, Status>>,
        F: Fn(AdminClient<Channel>, Request<T>) -> FF,
        FF: Future<Output = Result<Response<R>, Status>>,
    {
        let (local, remote, message) = (&local, &remote, &message);
        let replies = every_partition(&self.node, |route, partition| async move {
            if partition == router.partition() && self.node.check_writable().is_ok() {
                // Marked, so that it is refused if the table changes before it is applied.
                let mut request = Request::new(message.clone());
                route.mark(&mut request);
                router.check_route(&route)?;
                let reply = local(self.local.clone(), request).await;
                let reply = reply.map_err(|s| route.refused(&s).unwrap_or(s))?;
                return Ok(reply.into_inner());
            }
            let reply = router
                .call(&route, partition, Target::Master, true, |channel| {
                    let mut forward = Request::new(message.clone());
                    route.mark(&mut forward);
                    remote(
                        AdminClient::new(channel)
                            .max_decoding_message_size(MAX_INTERNAL_MESSAGE_BYTES),
                        forward,
                    )
                })
                .await?;
            Ok(reply.into_inner())
        })
        .await;
        replies.into_iter().collect()
    }

    /// Checks a call over all partitions that another pod forwarded here: it must be by this pod's
    /// slot table.
    async fn check_forwarded<T>(&self, request: &Request<T>) -> Result<(), Status> {
        if let Some(router) = &self.node.router {
            let version = router.catch_up(request.metadata()).await;
            router.check_version(version)?;
        }
        Ok(())
    }
}

fn generations_of(
    lists: impl IntoIterator<Item = Vec<pb::PartitionGeneration>>,
) -> Vec<pb::PartitionGeneration> {
    let mut by_partition = BTreeMap::new();
    for g in lists.into_iter().flatten() {
        by_partition.insert(g.partition, g.generation);
    }
    merge_generations(by_partition)
}

#[tonic::async_trait]
impl Admin for RoutedAdmin {
    async fn create_collection(
        &self,
        request: Request<pb::CreateCollectionRequest>,
    ) -> Result<Response<pb::CreateCollectionResponse>, Status> {
        let Some(router) = self.node.router.clone().filter(|_| !forwarded(&request)) else {
            self.check_forwarded(&request).await?;
            return self.local.create_collection(request).await;
        };
        let name = &request.get_ref().name;
        crate::commands::index::check_room_for_collection(&self.node, name).await?;
        let (this, message) = (self.clone(), request.into_inner());
        // Run to its end also if the call is given up: every partition is to get the change.
        let write = async move {
            this.everywhere(
                &router,
                message,
                |local, r| async move { local.create_collection(r).await },
                |mut client, r| async move { client.create_collection(r).await },
            )
            .await
        };
        let replies = finish(write).await??;
        Ok(Response::new(pb::CreateCollectionResponse {
            created: replies.iter().any(|r| r.created),
            generations: generations_of(replies.into_iter().map(|r| r.generations)),
        }))
    }

    async fn drop_collection(
        &self,
        request: Request<pb::DropCollectionRequest>,
    ) -> Result<Response<pb::DropCollectionResponse>, Status> {
        let Some(router) = self.node.router.clone().filter(|_| !forwarded(&request)) else {
            self.check_forwarded(&request).await?;
            return self.local.drop_collection(request).await;
        };
        let (this, message) = (self.clone(), request.into_inner());
        // Run to its end also if the call is given up: every partition is to get the change.
        let write = async move {
            this.everywhere(
                &router,
                message,
                |local, r| async move { local.drop_collection(r).await },
                |mut client, r| async move { client.drop_collection(r).await },
            )
            .await
        };
        let replies = finish(write).await??;
        Ok(Response::new(pb::DropCollectionResponse {
            dropped: replies.iter().any(|r| r.dropped),
            generations: generations_of(replies.into_iter().map(|r| r.generations)),
        }))
    }

    async fn list_collections(
        &self,
        request: Request<pb::ListCollectionsRequest>,
    ) -> Result<Response<pb::ListCollectionsResponse>, Status> {
        // Every collection exists in every partition that holds keys: this node's list is the
        // answer, unless its partition holds none.
        let Some(router) = self.node.router.as_ref().filter(|_| !forwarded(&request)) else {
            self.check_forwarded(&request).await?;
            return self.local.list_collections(request).await;
        };
        one_table(&self.node, |route| async move {
            let Some(partition) = self.node.partition_to_ask(&route) else {
                let request = Request::new(pb::ListCollectionsRequest {});
                return self.local.list_collections(request).await;
            };
            router
                .call(&route, partition, Target::Any, true, |channel| {
                    let mut forward = Request::new(pb::ListCollectionsRequest {});
                    route.mark(&mut forward);
                    async move {
                        AdminClient::new(channel)
                            .max_decoding_message_size(MAX_INTERNAL_MESSAGE_BYTES)
                            .list_collections(forward)
                            .await
                    }
                })
                .await
        })
        .await
    }

    async fn cluster_status(
        &self,
        request: Request<pb::ClusterStatusRequest>,
    ) -> Result<Response<pb::ClusterStatusResponse>, Status> {
        let Some(router) = self.node.router.clone() else {
            return self.local.cluster_status(request).await;
        };
        if forwarded(&request) {
            if request.get_ref().master_only && !self.node.is_master() {
                // It refuses; the store need not be read for that.
                return self.local.cluster_status(request).await;
            }
            // The sender says by its table how many slots this partition has. If some have gone,
            // this pod must know it too, or it would not say that it still has their records.
            let version = router.catch_up(request.metadata()).await;
            // Before the answer: a table that arrives later may not be in it.
            let behind = version.is_some_and(|version| router.table().version() < version);
            // Asked before the answer, so that a master that steps down meanwhile still counts as one.
            let master = self.node.is_master();
            let mut reply = self.local.cluster_status(request).await?;
            if behind && master {
                // It cannot tell, and must not pass for a partition at rest.
                for status in &mut reply.get_mut().partitions {
                    status.cleaning = true;
                }
            }
            return Ok(reply);
        }
        // A pod answers for itself, so its table need not be the same.
        let route = &router.route();
        let all = (0..router.partitions()).map(|partition| {
            let router = &router;
            async move {
                // The master knows its replicas; fall back to this node's own view of its
                // partition if the master cannot be reached.
                let remote = router
                    .call(route, partition, Target::Master, true, |channel| {
                        let mut forward =
                            Request::new(pb::ClusterStatusRequest { master_only: true });
                        route.mark(&mut forward);
                        async move {
                            AdminClient::new(channel)
                                .max_decoding_message_size(MAX_INTERNAL_MESSAGE_BYTES)
                                .cluster_status(forward)
                                .await
                        }
                    })
                    .await;
                let reply = match remote {
                    Ok(reply) => reply.into_inner(),
                    Err(e) if partition == router.partition() => {
                        let mut local =
                            Request::new(pb::ClusterStatusRequest { master_only: false });
                        route.mark(&mut local);
                        self.local
                            .cluster_status(local)
                            .await
                            .map_err(|_| e)?
                            .into_inner()
                    }
                    Err(e) => return Err(e),
                };
                Ok::<_, Status>(reply.partitions)
            }
        });
        let mut partitions: Vec<pb::PartitionStatus> = futures::future::try_join_all(all)
            .await?
            .into_iter()
            .flatten()
            .collect();
        partitions.sort_by_key(|p| p.partition);
        // By one table, or a slot that moves meanwhile would count twice or not at all.
        if let Some(layout) = route.layout() {
            for status in &mut partitions {
                status.slots = layout.table.slots_of(status.partition);
            }
        }
        Ok(Response::new(pb::ClusterStatusResponse { partitions }))
    }
}

/// The `Internal` service: parts of queries for the pods that fan them out.
#[derive(Clone, Debug)]
pub(crate) struct InternalService {
    node: Arc<Node>,
}

impl InternalService {
    pub(crate) fn new(node: Arc<Node>) -> Self {
        Self { node }
    }

    /// Runs the index command `args`, which is called `name`, on this partition for another pod.
    async fn index_command(
        &self,
        metadata: &MetadataMap,
        args: Vec<Vec<u8>>,
        name: &str,
        access: Access,
    ) -> Result<Reply, Status> {
        // A cursor is on the pod that made it, whatever the slots are now.
        let router = self.node.router.as_ref();
        let router = router.filter(|_| name != "ft._cursor");
        let mut version = None;
        if let Some(router) = router {
            version = router.catch_up(metadata).await;
            router.check_version(version)?;
        }
        let _reading = self.node.reading().await?;
        let stand_in = match access {
            Access::Read => self.node.stand_in(metadata)?,
            _ => None,
        };
        let replica_ok = stand_in.is_some();
        let reply = crate::commands::index::local(&self.node, args, version, replica_ok).await?;
        self.node.still_stands_in(stand_in).await?;
        if let Some(router) = router.filter(|_| !access.writes()) {
            router.recheck_version(version).await?;
        }
        Ok(reply)
    }
}

#[tonic::async_trait]
impl pb::internal_server::Internal for InternalService {
    async fn forward(
        &self,
        request: Request<pb::ForwardRequest>,
    ) -> Result<Response<pb::ForwardReply>, Status> {
        let (metadata, _, message) = request.into_parts();
        let args = message.args;
        let router = self.node.router.as_ref();
        // Index management commands run on this partition only: the pod that received them
        // from the client sent one to every partition.
        if let Some(name) = args
            .first()
            .map(|n| String::from_utf8_lossy(n).to_ascii_lowercase())
        {
            if let Some(access) = crate::commands::index::access(&name) {
                // Only the parts of a query come with one. A write is done whole or not at all.
                let limit = match access {
                    Access::Read => QueryLimit::of_part(&metadata),
                    _ => QueryLimit::default(),
                };
                let part = Box::pin(self.index_command(&metadata, args, &name, access));
                let reply = limit.hold(part).await?;
                return Ok(Response::new(crate::commands::keys::to_proto(&reply)));
            }
        }
        let mut version = None;
        if let Some(router) = router {
            version = router.catch_up(&metadata).await;
        }
        let access = crate::commands::keys::forwarded(&self.node, &args)?;
        // `KEYS` is a part of a call over all keys.
        let part = router.filter(|_| args[0].eq_ignore_ascii_case(b"_keys"));
        let mut reading = None;
        if let Some(router) = part {
            reading = Some(self.node.reading().await?);
            router.check_version(version)?;
        }
        // Forwarded here because this pod owns the keys: run them, never route again.
        // The arguments of a write can be large, and are not needed again.
        let read = if access.writes() {
            Vec::new()
        } else {
            args.clone()
        };
        let stand_in = match access {
            Access::Read => self.node.stand_in(&metadata)?,
            _ => None,
        };
        let replica_ok = stand_in.is_some();
        let reply = crate::commands::keys::local(&self.node, args, access, replica_ok).await?;
        drop(reading);
        self.node.still_stands_in(stand_in).await?;
        if let Some(router) = part {
            router.recheck_version(version).await?;
        } else if let Some(router) = router.filter(|_| !access.writes()) {
            let keys = crate::commands::keys::command_keys(&read);
            let keys: Vec<&str> = keys.into_iter().flat_map(std::str::from_utf8).collect();
            router.recheck_keys(&keys).await?;
        }
        Ok(Response::new(crate::commands::keys::to_proto(&reply)))
    }

    async fn query_parts(
        &self,
        request: Request<pb::PartsRequest>,
    ) -> Result<Response<pb::PartsResponse>, Status> {
        let (metadata, _, request) = request.into_parts();
        let router = self.node.router.as_ref();
        let mut version = None;
        if let Some(router) = router {
            version = router.catch_up(&metadata).await;
        }
        let _reading = self.node.reading().await?;
        if let Some(router) = router {
            router.check_version(version)?;
        }
        let inner = request.query.unwrap_or_default();
        let stand_in = self.node.stand_in(&metadata)?;
        let replica_ok = convert::read_preference(inner.read_preference)? || stand_in.is_some();
        self.node.check_read(replica_ok)?;
        let query = part_query(&inner, request.count_only)?;
        let node = Arc::clone(&self.node);
        let collection = inner.collection;
        let parts = blocking(move || {
            let c = node
                .db
                .collection(&collection)
                .map_err(|e| status_from(&e))?;
            let parts = node.query_parts_of(&node.view(c), &query);
            parts.map_err(|e| status_from(&e))
        })
        .await?;
        self.node.still_stands_in(stand_in).await?;
        if let Some(router) = router {
            router.recheck_version(version).await?;
        }
        Ok(Response::new(pb::PartsResponse {
            parts: parts.encode(),
            generations: self.node.generations(),
        }))
    }
}

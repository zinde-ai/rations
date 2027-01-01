//! The `Data` and `Admin` gRPC services.

use std::sync::Arc;
use std::time::{Duration, Instant};

use rations::collection::Collection;
use rations::query::parts::QueryParts;
use rations::query::Query;
use rations::schema::{FieldType, Schema};
use tokio::sync::mpsc;
use tonic::{Request, Response, Status, Streaming};

use crate::call_limit::Place;
use crate::commands::Access;
use crate::AckLevel;

use crate::convert::{self, status_from};
use crate::gate::{Pass, Touches};
use crate::orphan::no_master;
use crate::pb;
use crate::query_limit::QueryLimit;
use crate::route::version_in;
use crate::Node;

/// Runs a library call on the blocking pool so it cannot stall the async runtime. It runs to its end
/// also when the caller gives up, so it keeps the call's place under the limit of calls until then. Only
/// the work of a query with a time limit ends at that, and never begins after it ([`QueryLimit`]).
pub(crate) async fn blocking<T, F>(f: F) -> Result<T, Status>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, Status> + Send + 'static,
{
    let (place, limit) = (Place::current(), QueryLimit::current());
    tokio::task::spawn_blocking(move || {
        let _place = place;
        limit.run(f)
    })
    .await
    .map_err(|e| Status::internal(format!("server task failed: {e}")))?
}

/// [`blocking`] under [`Node::index_lock`] for reading: it waits while an index is altered, created
/// or dropped, here and not on a blocking thread, which the replication stream needs. `ask_again`
/// runs before `f` if it had to wait, as this node may have lost its lease or role meanwhile.
///
/// `f` runs with the lock held. To take it again it must use `read_recursive`: `read` can deadlock
/// with an index change that has queued up since.
pub(crate) async fn blocking_indexed<T, F>(
    node: &Arc<Node>,
    ask_again: impl Fn(&Node) -> Result<(), Status> + Copy + Send + 'static,
    mut f: F,
) -> Result<T, Status>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, Status> + Send + 'static,
{
    let mut waited = false;
    let mut pause = Duration::from_millis(1);
    loop {
        if node.index_lock.try_read().is_some() {
            let node = Arc::clone(node);
            let ran = blocking(move || {
                // Taken again by an index change since: wait once more.
                let Some(_index) = node.index_lock.try_read() else {
                    return Ok(Err(f));
                };
                if waited {
                    ask_again(&node)?;
                }
                f().map(Ok)
            })
            .await?;
            match ran {
                Ok(out) => return Ok(out),
                Err(again) => f = again,
            }
        }
        waited = true;
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(INDEX_WAIT);
    }
}

/// A `NONE` write waiting to be applied.
type Job = Box<dyn FnOnce() + Send>;

/// How many `NONE` writes may wait to be applied; a full queue holds the caller back.
const NONE_QUEUE: usize = 4096;

/// The longest pause between two looks whether an index change that a call waits for is over.
const INDEX_WAIT: Duration = Duration::from_millis(20);

/// Most `NONE` writes applied in one blocking task.
const NONE_BATCH: usize = 256;

/// Applies `NONE` writes one at a time, in the order they arrived. Writes that queued up
/// meanwhile run together in one blocking task, which saves a thread hand-off each.
async fn run_none_queue(mut jobs: mpsc::Receiver<Job>) {
    while let Some(first) = jobs.recv().await {
        let mut batch = vec![first];
        while batch.len() < NONE_BATCH {
            match jobs.try_recv() {
                Ok(job) => batch.push(job),
                Err(_) => break,
            }
        }
        let _ = tokio::task::spawn_blocking(move || {
            for job in batch {
                job();
            }
        })
        .await;
    }
}

/// The `Data` service of one node.
#[derive(Clone, Debug)]
pub struct DataService {
    node: Arc<Node>,
    /// Feeds the task that applies `NONE` writes.
    none_writes: mpsc::Sender<Job>,
}

impl DataService {
    /// Must be called inside a tokio runtime: it starts the `NONE` apply task, which ends
    /// when the service is dropped.
    pub(crate) fn new(node: Arc<Node>) -> Self {
        let (none_writes, jobs) = mpsc::channel(NONE_QUEUE);
        tokio::spawn(run_none_queue(jobs));
        Self { node, none_writes }
    }

    /// Runs a write on the named collection with the given acks.
    ///
    /// `NONE` queues it and returns `None` at once, outcome and errors dropped. `LEADER`
    /// applies it and returns its outcome. `ALL` checks `min_insync_replicas` first, then
    /// applies it and waits until every in-sync replica has the entry, for at most the ack
    /// timeout and not past `client_deadline`.
    ///
    /// `pass` is the right to write ([`Node::admit`]), which ends once the write is applied.
    ///
    /// A nearly full node refuses a write that adds data ([`Node::check_room`]); with `NONE` that
    /// error is dropped like the others.
    async fn write<T, F>(
        &self,
        access: Access,
        pass: Pass,
        acks: AckLevel,
        client_deadline: Option<Instant>,
        collection: &str,
        f: F,
    ) -> Result<Option<T>, Status>
    where
        T: Send + 'static,
        F: FnOnce(Collection) -> Result<(T, Option<u64>), Status> + Send + 'static,
    {
        let adds = access == Access::Add;
        // Ends when `f` has run, on whatever thread, or with it.
        let f = move |c| {
            let _pass = pass;
            f(c)
        };
        if adds && acks != AckLevel::None {
            self.node.check_room()?;
        }
        match acks {
            AckLevel::None => {
                let node = Arc::clone(&self.node);
                let name = collection.to_owned();
                let job: Job = Box::new(move || {
                    if adds && node.check_room().is_err() {
                        return;
                    }
                    let locked = node
                        .locked_for_write(node.index_lock.try_read(), || node.index_lock.read());
                    let Ok(_index) = locked else {
                        return;
                    };
                    if let Ok(c) = node.db.collection(&name) {
                        // Fire and forget: the caller has gone and nobody hears about errors.
                        let _ = f(c);
                    }
                    node.after_write();
                });
                self.none_writes
                    .send(job)
                    .await
                    .map_err(|_| Status::unavailable("the server is shutting down"))?;
                Ok(None)
            }
            AckLevel::Leader => {
                let (out, _) = self.write_collection(collection, f).await?;
                self.node.after_write();
                Ok(Some(out))
            }
            AckLevel::All => {
                let deadline = self.node.acks.deadline(client_deadline);
                self.node.check_min_insync()?;
                let (out, lsn) = self.write_collection(collection, f).await?;
                self.node.after_write();
                if let Some(lsn) = lsn {
                    self.node.wait_for_acks(lsn, deadline).await?;
                }
                Ok(Some(out))
            }
        }
    }

    /// [`with_collection`](Self::with_collection) for a write: it waits while an index is altered,
    /// created or dropped. A write to the collection that an alter replaces would be confirmed and
    /// lost.
    async fn write_collection<T, F>(&self, name: &str, f: F) -> Result<T, Status>
    where
        T: Send + 'static,
        F: FnOnce(Collection) -> Result<T, Status> + Send + 'static,
    {
        let node = Arc::clone(&self.node);
        let name = name.to_owned();
        let write = move || {
            let collection = node.db.collection(&name).map_err(|e| status_from(&e))?;
            f(collection)
        };
        // The lease or the role may be gone after a wait.
        let ask_again = |node: &Node| node.check_writable().map(drop);
        blocking_indexed(&self.node, ask_again, write).await
    }

    /// Runs `f` on the named collection on the blocking pool.
    pub(crate) async fn with_collection<T, F>(&self, name: &str, f: F) -> Result<T, Status>
    where
        T: Send + 'static,
        F: FnOnce(Collection) -> Result<T, Status> + Send + 'static,
    {
        let node = Arc::clone(&self.node);
        let name = name.to_owned();
        blocking(move || {
            let collection = node.db.collection(&name).map_err(|e| status_from(&e))?;
            f(collection)
        })
        .await
    }
}

impl DataService {
    /// Writes one message of a batch with its own acks; `first_index` is the position of
    /// its first record, counted in the rejections. `None` means `NONE` acks: the records
    /// were accepted and nothing is known about their fate.
    pub(crate) async fn batch_message(
        &self,
        message: pb::WriteBatchRequest,
        first_index: u64,
        client_deadline: Option<Instant>,
    ) -> Result<Option<(u64, Vec<pb::RejectedRecord>)>, Status> {
        let _writing = self.node.check_writable()?;
        let acks = self.node.acks.resolve(message.acks)?;
        let keys: Vec<&str> = message.records.iter().map(|r| r.key.as_str()).collect();
        let pass = self.node.admit(Touches::Keys(&keys)).await?;
        let collection = message.collection.clone();
        self.write(
            Access::Add,
            pass,
            acks,
            client_deadline,
            &collection,
            move |c| Ok(write_records(&c, &message.records, first_index)),
        )
        .await
    }
}

fn write_response(node: &Node) -> Response<pb::WriteResponse> {
    Response::new(pb::WriteResponse {
        generations: node.generations(),
    })
}

#[tonic::async_trait]
impl pb::data_server::Data for DataService {
    async fn insert(
        &self,
        request: Request<pb::InsertRequest>,
    ) -> Result<Response<pb::WriteResponse>, Status> {
        let client_deadline = self.node.acks.client_deadline(request.metadata());
        let req = request.into_inner();
        let _writing = self.node.check_writable()?;
        let acks = self.node.acks.resolve(req.acks)?;
        let pass = self.node.admit(Touches::Keys(&[&req.key])).await?;
        let collection = req.collection.clone();
        self.write(
            Access::Add,
            pass,
            acks,
            client_deadline,
            &collection,
            move |c| {
                let fields = convert::field_refs(&req.fields);
                match req.ttl_ms {
                    Some(ms) => c.insert_with_ttl_lsn(&req.key, &fields, convert::ttl(ms)),
                    None => c.insert_lsn(&req.key, &fields),
                }
                .map(|lsn| ((), lsn))
                .map_err(|e| status_from(&e))
            },
        )
        .await?;
        Ok(write_response(&self.node))
    }

    async fn replace(
        &self,
        request: Request<pb::InsertRequest>,
    ) -> Result<Response<pb::WriteResponse>, Status> {
        self.insert(request).await
    }

    async fn set_fields(
        &self,
        request: Request<pb::SetFieldsRequest>,
    ) -> Result<Response<pb::WriteResponse>, Status> {
        let client_deadline = self.node.acks.client_deadline(request.metadata());
        let req = request.into_inner();
        let _writing = self.node.check_writable()?;
        let acks = self.node.acks.resolve(req.acks)?;
        let pass = self.node.admit(Touches::Keys(&[&req.key])).await?;
        let collection = req.collection.clone();
        self.write(
            Access::Add,
            pass,
            acks,
            client_deadline,
            &collection,
            move |c| {
                c.set_fields_lsn(&req.key, &convert::field_refs(&req.fields))
                    .map(|lsn| ((), lsn))
                    .map_err(|e| status_from(&e))
            },
        )
        .await?;
        Ok(write_response(&self.node))
    }

    async fn remove_fields(
        &self,
        request: Request<pb::RemoveFieldsRequest>,
    ) -> Result<Response<pb::RemoveFieldsResponse>, Status> {
        let client_deadline = self.node.acks.client_deadline(request.metadata());
        let req = request.into_inner();
        let _writing = self.node.check_writable()?;
        let acks = self.node.acks.resolve(req.acks)?;
        let pass = self.node.admit(Touches::Keys(&[&req.key])).await?;
        let collection = req.collection.clone();
        let removed = self
            .write(
                Access::Keep,
                pass,
                acks,
                client_deadline,
                &collection,
                move |c| {
                    let names: Vec<&str> = req.names.iter().map(String::as_str).collect();
                    Ok(c.remove_fields_lsn(&req.key, &names))
                },
            )
            .await?
            .unwrap_or_default();
        Ok(Response::new(pb::RemoveFieldsResponse {
            removed: removed as u64,
            generations: self.node.generations(),
        }))
    }

    async fn delete(
        &self,
        request: Request<pb::KeyRequest>,
    ) -> Result<Response<pb::DeleteResponse>, Status> {
        let client_deadline = self.node.acks.client_deadline(request.metadata());
        let req = request.into_inner();
        let _writing = self.node.check_writable()?;
        let acks = self.node.acks.resolve(req.acks)?;
        let pass = self.node.admit(Touches::Keys(&[&req.key])).await?;
        let collection = req.collection.clone();
        let deleted = self
            .write(
                Access::Keep,
                pass,
                acks,
                client_deadline,
                &collection,
                move |c| Ok(c.delete_lsn(&req.key)),
            )
            .await?
            .unwrap_or_default();
        Ok(Response::new(pb::DeleteResponse {
            deleted,
            generations: self.node.generations(),
        }))
    }

    async fn get(
        &self,
        request: Request<pb::GetRequest>,
    ) -> Result<Response<pb::GetResponse>, Status> {
        let found_none = no_master(request.metadata());
        let req = request.into_inner();
        let replica_ok = convert::read_preference(req.read_preference)? || found_none;
        self.node.check_read(replica_ok)?;
        let record = self
            .with_collection(&req.collection, move |c| Ok(c.with_leaving().get(&req.key)))
            .await?;
        Ok(Response::new(pb::GetResponse {
            found: record.is_some(),
            fields: record.map(convert::fields_to_pb).unwrap_or_default(),
            generations: self.node.generations(),
        }))
    }

    async fn exists(
        &self,
        request: Request<pb::ExistsRequest>,
    ) -> Result<Response<pb::ExistsResponse>, Status> {
        let found_none = no_master(request.metadata());
        let req = request.into_inner();
        let replica_ok = convert::read_preference(req.read_preference)? || found_none;
        self.node.check_read(replica_ok)?;
        let exists = self
            .with_collection(&req.collection, move |c| {
                Ok(c.with_leaving().exists(&req.key))
            })
            .await?;
        Ok(Response::new(pb::ExistsResponse {
            exists,
            generations: self.node.generations(),
        }))
    }

    async fn expire(
        &self,
        request: Request<pb::ExpireRequest>,
    ) -> Result<Response<pb::ExpireResponse>, Status> {
        let client_deadline = self.node.acks.client_deadline(request.metadata());
        let req = request.into_inner();
        let _writing = self.node.check_writable()?;
        let acks = self.node.acks.resolve(req.acks)?;
        let pass = self.node.admit(Touches::Keys(&[&req.key])).await?;
        let collection = req.collection.clone();
        let found = self
            .write(
                Access::Keep,
                pass,
                acks,
                client_deadline,
                &collection,
                move |c| Ok(c.expire_lsn(&req.key, convert::ttl(req.ttl_ms))),
            )
            .await?
            .unwrap_or_default();
        Ok(Response::new(pb::ExpireResponse {
            found,
            generations: self.node.generations(),
        }))
    }

    async fn persist(
        &self,
        request: Request<pb::KeyRequest>,
    ) -> Result<Response<pb::PersistResponse>, Status> {
        let client_deadline = self.node.acks.client_deadline(request.metadata());
        let req = request.into_inner();
        let _writing = self.node.check_writable()?;
        let acks = self.node.acks.resolve(req.acks)?;
        let pass = self.node.admit(Touches::Keys(&[&req.key])).await?;
        let collection = req.collection.clone();
        let had_expiry = self
            .write(
                Access::Keep,
                pass,
                acks,
                client_deadline,
                &collection,
                move |c| Ok(c.persist_lsn(&req.key)),
            )
            .await?
            .unwrap_or_default();
        Ok(Response::new(pb::PersistResponse {
            had_expiry,
            generations: self.node.generations(),
        }))
    }

    async fn ttl(
        &self,
        request: Request<pb::TtlRequest>,
    ) -> Result<Response<pb::TtlResponse>, Status> {
        let found_none = no_master(request.metadata());
        let req = request.into_inner();
        let replica_ok = convert::read_preference(req.read_preference)? || found_none;
        self.node.check_read(replica_ok)?;
        let ttl = self
            .with_collection(&req.collection, move |c| Ok(c.with_leaving().ttl(&req.key)))
            .await?;
        let (found, has_expiry, remaining_ms) = match ttl {
            None => (false, false, 0),
            Some(None) => (true, false, 0),
            Some(Some(left)) => (
                true,
                true,
                u64::try_from(left.as_millis()).unwrap_or(u64::MAX),
            ),
        };
        Ok(Response::new(pb::TtlResponse {
            found,
            has_expiry,
            remaining_ms,
            generations: self.node.generations(),
        }))
    }

    async fn write_batch(
        &self,
        request: Request<Streaming<pb::WriteBatchRequest>>,
    ) -> Result<Response<pb::WriteBatchResponse>, Status> {
        // Each message is admitted by itself, so a stop does not wait for a client that sends
        // nothing.
        drop(self.node.check_writable()?);
        let client_deadline = self.node.acks.client_deadline(request.metadata());
        let mut stream = request.into_inner();
        let mut written = 0u64;
        let mut rejected = Vec::new();
        let mut index = 0u64;
        while let Some(message) = stream.message().await? {
            let first = index;
            let count = message.records.len() as u64;
            index += count;
            let outcome = self.batch_message(message, first, client_deadline).await?;
            match outcome {
                Some((ok, bad)) => {
                    written += ok;
                    rejected.extend(bad);
                }
                // NONE: the records were accepted; nothing is known about their fate.
                None => written += count,
            }
        }
        Ok(Response::new(pb::WriteBatchResponse {
            written,
            rejected,
            generations: self.node.generations(),
        }))
    }

    async fn query(
        &self,
        request: Request<pb::QueryRequest>,
    ) -> Result<Response<pb::QueryResponse>, Status> {
        let found_none = no_master(request.metadata());
        let req = request.into_inner();
        let replica_ok = convert::read_preference(req.read_preference)? || found_none;
        self.node.check_read(replica_ok)?;
        let query = convert::query(&req)?;
        // An aggregation has no limit of its reply.
        let limited = req.group_by.is_empty() && req.reducers.is_empty();
        let node = Arc::clone(&self.node);
        let result = self
            .with_collection(&req.collection, move |c| {
                let c = node.view(c);
                let result = match node.reply_limit() {
                    max if limited && max < usize::MAX => c
                        .query_parts_within(&query, max)
                        .and_then(|part| QueryParts::merge_within([part], &query, max)),
                    _ => c.query(&query),
                };
                result.map_err(|e| status_from(&e))
            })
            .await?;
        Ok(Response::new(convert::query_response(
            result,
            self.node.generations(),
        )))
    }

    async fn count(
        &self,
        request: Request<pb::CountRequest>,
    ) -> Result<Response<pb::CountResponse>, Status> {
        let found_none = no_master(request.metadata());
        let req = request.into_inner();
        let replica_ok = convert::read_preference(req.read_preference)? || found_none;
        self.node.check_read(replica_ok)?;
        let query = Query::new()
            .filter(convert::filter(req.filter.as_ref())?)
            .count_only();
        let node = Arc::clone(&self.node);
        let result = self
            .with_collection(&req.collection, move |c| {
                node.view(c).query(&query).map_err(|e| status_from(&e))
            })
            .await?;
        Ok(Response::new(pb::CountResponse {
            count: result.total,
            generations: self.node.generations(),
        }))
    }
}

/// Writes one batch message; returns how many records were stored and which were
/// rejected (with their position in the whole stream).
fn write_records(
    collection: &Collection,
    records: &[pb::BatchRecord],
    first_index: u64,
) -> ((u64, Vec<pb::RejectedRecord>), Option<u64>) {
    let mut last_lsn = None;
    let mut written = 0;
    let mut rejected = Vec::new();
    for (i, record) in records.iter().enumerate() {
        let fields = convert::field_refs(&record.fields);
        let outcome = match record.ttl_ms {
            Some(ms) => collection.insert_with_ttl_lsn(&record.key, &fields, convert::ttl(ms)),
            None => collection.insert_lsn(&record.key, &fields),
        };
        match outcome {
            Ok(lsn) => {
                written += 1;
                last_lsn = last_lsn.max(lsn);
            }
            Err(e) => {
                let status = status_from(&e);
                rejected.push(pb::RejectedRecord {
                    index: first_index + i as u64,
                    key: record.key.clone(),
                    code: status.code() as i32,
                    message: status.message().to_owned(),
                });
            }
        }
    }
    ((written, rejected), last_lsn)
}

/// The `Admin` service of one node.
#[derive(Clone, Debug)]
pub struct AdminService {
    node: Arc<Node>,
}

impl AdminService {
    pub(crate) fn new(node: Arc<Node>) -> Self {
        Self { node }
    }
}

#[tonic::async_trait]
impl pb::admin_server::Admin for AdminService {
    async fn create_collection(
        &self,
        request: Request<pb::CreateCollectionRequest>,
    ) -> Result<Response<pb::CreateCollectionResponse>, Status> {
        let _writing = self.node.check_writable()?;
        let version = version_in(request.metadata());
        let pass = self.node.admit(Touches::All(version)).await?;
        let req = request.into_inner();
        let mut fields = convert::schema_fields(&req.schema)?;
        fields.sort_by(|a, b| a.0.cmp(&b.0));
        // A repeated field is invalid whether or not the collection exists.
        if let Some(pair) = fields.windows(2).find(|pair| pair[0].0 == pair[1].0) {
            return Err(status_from(&rations::Error::DuplicateField(
                pair[0].0.clone(),
            )));
        }
        let node = Arc::clone(&self.node);
        let created = blocking(move || {
            let _pass = pass;
            let _serial = node.admin.lock();
            if let Ok(existing) = node.db.collection(&req.name) {
                // Idempotent: the same name and schema succeeds again, also
                // for a collection restored from a snapshot.
                let mut existing: Vec<(String, FieldType)> = existing
                    .schema()
                    .into_iter()
                    .map(|(name, field_type)| (name.to_string(), field_type))
                    .collect();
                existing.sort_by(|a, b| a.0.cmp(&b.0));
                return if existing == fields {
                    Ok(false)
                } else {
                    Err(Status::already_exists(format!(
                        "collection {:?} exists with a different schema",
                        req.name
                    )))
                };
            }
            // Only now: a repeat, which adds nothing, succeeds on a nearly full partition.
            node.check_room()?;
            let mut schema = Schema::new();
            for (name, field_type) in &fields {
                schema = schema.typed(name, field_type.clone());
            }
            let _indexes =
                node.locked_for_write(node.index_lock.try_write(), || node.index_lock.write())?;
            node.db
                .create_collection(&req.name, schema)
                .map_err(|e| status_from(&e))?;
            crate::commands::index::forget_indexes(&node);
            node.after_write();
            Ok(true)
        })
        .await?;
        Ok(Response::new(pb::CreateCollectionResponse {
            created,
            generations: self.node.generations(),
        }))
    }

    async fn drop_collection(
        &self,
        request: Request<pb::DropCollectionRequest>,
    ) -> Result<Response<pb::DropCollectionResponse>, Status> {
        let _writing = self.node.check_writable()?;
        let version = version_in(request.metadata());
        let pass = self.node.admit(Touches::All(version)).await?;
        let req = request.into_inner();
        let node = Arc::clone(&self.node);
        let dropped = blocking(move || {
            let _pass = pass;
            let _serial = node.admin.lock();
            // No key command runs with the old list of indexes while
            // the collection goes, nor after.
            let _indexes =
                node.locked_for_write(node.index_lock.try_write(), || node.index_lock.write())?;
            match rations::registry::drop_collection(&node.db, &req.name) {
                Ok(()) => {
                    crate::commands::index::forget_indexes(&node);
                    node.after_write();
                    Ok(true)
                }
                // Idempotent: dropping what is not there succeeds.
                Err(rations::Error::UnknownCollection(_)) => Ok(false),
                Err(e) => Err(status_from(&e)),
            }
        })
        .await?;
        Ok(Response::new(pb::DropCollectionResponse {
            dropped,
            generations: self.node.generations(),
        }))
    }

    async fn list_collections(
        &self,
        _request: Request<pb::ListCollectionsRequest>,
    ) -> Result<Response<pb::ListCollectionsResponse>, Status> {
        // A master that is still loading would list a half-loaded database.
        if self.node.is_restoring() {
            return Err(crate::restoring_status());
        }
        let node = Arc::clone(&self.node);
        // The reserved collections of the keys exist only in the partitions that got a
        // key; they are not part of the gRPC API's namespace.
        let names = blocking(move || {
            let mut names = node.db.list_collections();
            names.retain(|name| !crate::commands::keys::is_reserved(name));
            Ok(names)
        })
        .await?;
        Ok(Response::new(pb::ListCollectionsResponse {
            names,
            generations: self.node.generations(),
        }))
    }

    async fn cluster_status(
        &self,
        request: Request<pb::ClusterStatusRequest>,
    ) -> Result<Response<pb::ClusterStatusResponse>, Status> {
        if request.get_ref().master_only && !self.node.is_master() {
            return Err(Status::failed_precondition(
                "this node is a replica; ask the master for the full status",
            ));
        }
        let node = Arc::clone(&self.node);
        let view = blocking(move || Ok(node.partition_view())).await?;
        Ok(Response::new(pb::ClusterStatusResponse {
            partitions: vec![pb::PartitionStatus {
                partition: self.node.partition,
                generation: view.generation,
                master: view.master,
                replicas: view.replicas,
                master_lsn: view.master_lsn,
                last_uploaded_lsn: self.node.last_uploaded_lsn(),
                upload_errors: self
                    .node
                    .sink
                    .errors
                    .load(std::sync::atomic::Ordering::Relaxed),
                last_upload_error: self.node.sink.last_error.lock().clone(),
                last_change_reason: view.change_reason,
                last_change_unix_ms: view.change_unix_ms,
                last_change_lsn: view.change_lsn,
                restoring: view.restoring,
                waiting_for_eligible_replica: view.waiting_for_eligible_replica,
                restore_note: self.node.restore_note(),
                memory_used_bytes: view.memory.live_bytes,
                memory_process_bytes: view.memory.process_bytes,
                memory_limit_bytes: view.memory.limit_bytes,
                writes_refused: view.writes_refused,
                memory_log_bytes: view.log_bytes,
                split: view.split,
                memory_guard_bytes: view.guard_bytes,
                slots: view.slots,
                cleaning: view.cleaning,
                memory_cached_bytes: view.cached_bytes,
                last_snapshot_unix_ms: view.snapshot.unix_ms,
                last_snapshot_error: view.snapshot.error,
            }],
        }))
    }
}

#[cfg(test)]
mod tests {
    use pb::data_server::Data as _;
    use rations::db::{Config, Database};

    use super::*;
    use crate::commands::reply::Reply;
    use crate::commands::{index, keys};

    /// A master with the collection `items` on a runtime with two blocking threads.
    fn master() -> (tokio::runtime::Runtime, Arc<Node>, DataService) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .max_blocking_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let db = Database::new(Config::default());
        db.create_collection("items", Schema::new()).unwrap();
        let node = Arc::new(Node::new(db, "master"));
        let inside = runtime.enter();
        let data = DataService::new(Arc::clone(&node));
        drop(inside);
        (runtime, node, data)
    }

    fn insert(key: &str) -> Request<pb::InsertRequest> {
        Request::new(pb::InsertRequest {
            collection: "items".into(),
            key: key.into(),
            ..pb::InsertRequest::default()
        })
    }

    #[test]
    fn writes_that_wait_for_an_alter_leave_the_blocking_threads_free() {
        let (runtime, node, data) = master();
        let altering = node.index_lock.write();
        let waiting: Vec<_> = (0..4)
            .map(|n| {
                let data = data.clone();
                runtime.spawn(async move { data.insert(insert(&format!("k{n}"))).await })
            })
            .collect();
        std::thread::sleep(Duration::from_millis(100));
        // What the replication stream does for every read of the log.
        let other = runtime.block_on(async {
            let plan = tokio::task::spawn_blocking(|| ());
            tokio::time::timeout(Duration::from_secs(5), plan).await
        });
        drop(altering);
        for write in waiting {
            runtime.block_on(write).unwrap().unwrap();
        }
        assert!(other.is_ok(), "no blocking thread was left");
    }

    #[test]
    fn an_alter_on_one_node_does_not_hold_up_another_in_the_same_process() {
        let (_runtime, altered, _) = master();
        let (runtime, _, data) = master();
        let _altering = altered.index_lock.write();
        let write =
            async { tokio::time::timeout(Duration::from_secs(10), data.insert(insert("k"))).await };
        let written = runtime.block_on(write);
        written
            .expect("the write waited for the other node")
            .unwrap();
    }

    #[test]
    fn a_write_that_waited_for_an_alter_asks_again_whether_it_may() {
        let (runtime, node, data) = master();
        let altering = node.index_lock.write();
        let write = runtime.spawn(async move { data.insert(insert("k")).await });
        std::thread::sleep(Duration::from_millis(100));
        // The lease runs out meanwhile.
        node.cluster.write().valid_until = Some(Instant::now());
        drop(altering);
        let refused = runtime.block_on(write).unwrap().unwrap_err();
        assert_eq!(refused.code(), tonic::Code::Unavailable);
        assert!(!node.db.collection("items").unwrap().exists("k"));
    }

    /// A master on a runtime with two blocking threads that has the index `goods` with two hashes.
    fn indexed() -> (tokio::runtime::Runtime, Arc<Node>) {
        let (runtime, node, _) = master();
        let create = "FT.CREATE goods ON HASH PREFIX 1 g: SCHEMA brand TAG";
        for command in [create, "FT.SYNSET goods makers acme maker"] {
            let done = runtime.block_on(index::local(&node, words(command), None, false));
            assert_eq!(done.unwrap(), Reply::Simple("OK"), "{command}");
        }
        for key in ["g:1", "g:2"] {
            let set = words(&format!("HSET {key} brand acme"));
            let done = runtime.block_on(keys::local(&node, set, Access::Add, false));
            assert_eq!(done.unwrap(), Reply::Integer(1));
        }
        (runtime, node)
    }

    fn words(command: &str) -> Vec<Vec<u8>> {
        command.split(' ').map(|w| w.as_bytes().to_vec()).collect()
    }

    /// Runs the read `command` as the call of another pod does.
    async fn read(node: Arc<Node>, command: &str) -> Result<Reply, Status> {
        if command.starts_with("FT.") {
            index::local(&node, words(command), None, false).await
        } else {
            keys::local(&node, words(command), Access::Read, false).await
        }
    }

    /// Has each of `commands` wait twice for an index change, more reads than there are blocking
    /// threads.
    fn wait_for_an_alter(commands: &[&'static str]) {
        let (runtime, node) = indexed();
        let altering = node.index_lock.write();
        let waiting: Vec<_> = (commands.iter().chain(commands))
            .map(|&command| (command, runtime.spawn(read(Arc::clone(&node), command))))
            .collect();
        std::thread::sleep(Duration::from_millis(100));
        let other = runtime.block_on(async {
            let plan = tokio::task::spawn_blocking(|| ());
            tokio::time::timeout(Duration::from_secs(5), plan).await
        });
        let early: Vec<_> = (waiting.iter())
            .filter(|(_, read)| read.is_finished())
            .map(|(command, _)| command)
            .collect();
        assert!(early.is_empty(), "answered during the change: {early:?}");
        drop(altering);
        for (command, read) in waiting {
            let reply = runtime.block_on(read).unwrap().unwrap();
            assert!(!matches!(reply, Reply::Error(_)), "{command}: {reply:?}");
        }
        assert!(other.is_ok(), "no blocking thread was left");
    }

    #[test]
    fn searches_waiting_for_an_alter_leave_the_blocking_threads() {
        wait_for_an_alter(&[
            "FT._PARTS goods *",
            "FT._STATS goods *",
            "FT._APARTS goods * GROUPBY 1 @brand",
        ]);
    }

    #[test]
    fn other_reads_waiting_for_an_alter_leave_the_blocking_threads() {
        wait_for_an_alter(&[
            "HGET g:1 brand",
            "EXISTS g:1",
            "FT._DEF goods",
            "FT._DEFS",
            "FT._LIST",
            "FT._COUNT goods",
            "FT._SIZE goods",
            "FT._TAGVALS goods brand",
            "FT._ALTERCHECK goods SCHEMA ADD size NUMERIC",
            "FT._CHECK other ON HASH PREFIX 1 o: SCHEMA f TAG",
            "FT._SYNCHECK goods makers firm",
            "FT._SYNHAS goods makers",
            "FT._ALIASCHECK aliasadd wares goods",
        ]);
    }

    #[test]
    fn a_read_that_waited_for_an_alter_asks_again_whether_it_may() {
        let (runtime, node) = indexed();
        let altering = node.index_lock.write();
        let waiting = ["FT._PARTS goods *", "HGET g:1 brand"]
            .map(|command| (command, runtime.spawn(read(Arc::clone(&node), command))));
        std::thread::sleep(Duration::from_millis(100));
        // The role is lost meanwhile.
        node.cluster.write().master = false;
        drop(altering);
        for (command, waited) in waiting {
            let refused = runtime.block_on(waited).unwrap().unwrap_err();
            let new = runtime.block_on(read(Arc::clone(&node), command));
            assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
            assert_eq!(refused.message(), new.unwrap_err().message(), "{command}");
        }
    }
}

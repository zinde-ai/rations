//! Indexes: `FT.CREATE`, `FT.DROPINDEX`, `FT.INFO`, `FT._LIST`.
//!
//! An index is a Rations collection named like the index, whose records are the hashes under
//! the index's prefixes (a hash's fields are the record's fields). Its definition is kept in
//! the reserved collection `__rations_indexes` (one record per index, field `def`), in every
//! partition, so the master that owns a key can tell from its own data which index, if any,
//! the key's hash belongs to.
//!
//! `FT.CREATE` and `FT.DROPINDEX` run on every partition's master: the pod the client talked
//! to checks first, then applies (a failure between partitions can leave some applied, which
//! sending `FT.DROPINDEX` or `FT.ALTER` again finishes; run index management from one client at
//! a time).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
#[cfg(test)]
use std::time::Duration;
use std::time::Instant;

use parking_lot::RwLockWriteGuard;
use rations::collection::{Collection, MemoryEstimate};
use rations::query::Query;
use tonic::{Request, Status};

use rations::index::{decode_stored, decode_stored_reusing, encode, OPTIONS};
pub use rations::index::{Attribute, IndexDef, Kind};
use rations::registry;
pub use rations::wire::{parse_alter, parse_create};

use super::keys;
use super::reply::Reply;
use super::search::not_supported;
use super::Access;
use crate::gate::Touches;
use crate::query_limit::QueryLimit;
use crate::reserved::HASHES;
use crate::route::{every_partition, one_table, Route};
use crate::router::Target;
use crate::Node;

/// What [`cached`] and [`held`] keep: the definitions and the indexes with their collections,
/// valid for one generation and term of the node (a promotion changes both, and the new master
/// may hold definitions its predecessor never read), and on a replica that answers in place of its
/// master for as long as no master changes its data.
#[derive(Clone, Debug)]
pub(crate) struct Cached {
    generation: u64,
    term: u64,
    /// [`Node::orphaned_at`].
    orphaned_at: Option<Instant>,
    /// Every definition in name order, also one whose collection is missing.
    definitions: Arc<Vec<IndexDef>>,
    indexes: Arc<Vec<(IndexDef, Collection)>>,
}

/// The indexes of this node and their collections, whose handles also see the records that are
/// about to be handed over ([`Collection::with_leaving`]), read once and kept (T074) until
/// `FT.CREATE`, `FT.ALTER`, `FT.DROPINDEX`, a collection created or dropped through the gRPC
/// API or a batch of a slot copy ([`forget_indexes`]) or a change of generation or term. The caller holds [`Node::index_lock`] for
/// reading, so no `FT.CREATE` or `FT.DROPINDEX` changes the definitions meanwhile.
pub(crate) fn cached(node: &Node) -> Result<Arc<Vec<(IndexDef, Collection)>>, Reply> {
    current(node).map(|cached| cached.indexes)
}

/// What [`definitions`] gives, kept and renewed like the list of [`cached`], under the same lock.
pub(crate) fn held(node: &Node) -> Result<Arc<Vec<IndexDef>>, Reply> {
    current(node).map(|cached| cached.definitions)
}

/// What is kept, read first if it is not fresh. Only a master that is not restoring may ask, or a
/// replica that answers in place of its master: a replica applies changes of the definitions and full
/// syncs without forgetting what is kept here, and the term it is promoted in, the generation after a
/// restore, or the next time without a master makes it read them again.
fn current(node: &Node) -> Result<Cached, Reply> {
    let (generation, term) = {
        let cluster = node.cluster.read();
        (cluster.generation, cluster.term)
    };
    let orphaned_at = node.orphaned_at();
    let fresh = |cached: &Cached| {
        (cached.generation, cached.term, cached.orphaned_at) == (generation, term, orphaned_at)
    };
    // A hit takes a shared lock only.
    if let Some(cached) = node.index_cache.read().as_ref().filter(|c| fresh(c)) {
        return Ok(cached.clone());
    }
    let mut slot = node.index_cache.write();
    if let Some(cached) = slot.as_ref().filter(|c| fresh(c)) {
        return Ok(cached.clone());
    }
    let mut indexes = Vec::new();
    let definitions = definitions(node)?;
    for def in &definitions {
        if let Ok(collection) = node.db.collection(&def.name) {
            indexes.push((def.clone(), collection.with_leaving()));
        }
    }
    let read = Cached {
        generation,
        term,
        orphaned_at,
        definitions: Arc::new(definitions),
        indexes: Arc::new(indexes),
    };
    *slot = Some(read.clone());
    Ok(read)
}

/// Drops the cache when it goes out of scope.
struct Forget<'a>(&'a Node);

impl Drop for Forget<'_> {
    fn drop(&mut self) {
        forget_indexes(self.0);
    }
}

/// Drops what [`cached`] kept: the definitions or their collections changed.
pub(crate) fn forget_indexes(node: &Node) {
    *node.index_cache.write() = None;
    forget_dropped(node);
}

/// Forgets the definitions that searches have read of indexes this node's database no longer has.
/// Every index has a collection of its name, so one that is dropped, on a master or by the log on a
/// replica, has none. One that is only not here yet is read again from its bytes.
pub(crate) fn forget_dropped(node: &Node) {
    let mut read = node.read_defs.lock();
    read.retain(|name, _| node.db.collection(name).is_ok());
}

// ------------------------------------------------------------------ the definitions

// ------------------------------------------------------------------ local operations

/// Parses `FT.ALIASADD alias index`, `FT.ALIASUPDATE alias index` or `FT.ALIASDEL alias`
/// (`op` the lower-case command name without `ft.`): the alias and, for the first two, the index.
fn parse_alias(op: &str, args: &[Vec<u8>]) -> Result<(String, Option<String>), Reply> {
    let wanted = if op == "aliasdel" { 2 } else { 3 };
    if args.len() != wanted {
        return Err(arity(&format!("FT.{}", op.to_ascii_uppercase())));
    }
    let name = |arg: &Vec<u8>| {
        std::str::from_utf8(arg)
            .map(str::to_owned)
            .map_err(|_| Reply::err("aliases and index names must be valid UTF-8"))
    };
    let alias = name(&args[1])?;
    let index = args.get(2).map(name).transpose()?;
    Ok((alias, index))
}

// ------------------------------------------------------------------ definitions, create, drop, alter

/// Every index definition on this node's database, in name order.
pub fn definitions(node: &Node) -> Result<Vec<IndexDef>, Reply> {
    registry::definitions(&node.db).map_err(Reply::from)
}

/// [`Node::index_lock`] for an index change that was let in, see [`Node::locked_for_write`].
fn changing(node: &Node) -> Result<RwLockWriteGuard<'_, ()>, Reply> {
    node.locked_for_write(node.index_lock.try_write(), || node.index_lock.write())
        .map_err(|status| keys::status_reply(&status, true))
}

/// What `FT.CREATE` would do on this partition, without doing it: its errors, if any.
pub fn check_create(node: &Node, def: &IndexDef) -> Result<(), Reply> {
    let _lock = node.index_lock.read_recursive();
    registry::check_name(&node.db, def, &keys::is_reserved).map_err(Reply::from)?;
    // With the name free, what is left to be wrong is the definition, or a hash it would hold.
    registry::check_create(&node.db, def, HASHES, &keys::is_reserved).map_err(Reply::refused)
}

/// Creates the index on this partition and moves the plain hashes under its prefixes into it
/// (copying those another index holds, T171). Returns the newest LSN written.
pub fn create_local(node: &Node, def: &IndexDef) -> Result<Option<u64>, Reply> {
    let _lock = changing(node)?;
    // Forgotten on the way out, whichever way, before key commands can read again: the
    // create may have changed what is there.
    let _forget = Forget(node);
    registry::create(&node.db, def, HASHES, &keys::is_reserved).map_err(Reply::from)
}

/// Drops the index on this partition. Its hashes go back to the plain hashes (or are deleted
/// with `delete_hashes`). Returns the newest LSN written.
pub fn drop_local(node: &Node, name: &str, delete_hashes: bool) -> Result<Option<u64>, Reply> {
    let _lock = changing(node)?;
    let _forget = Forget(node);
    registry::drop_index(&node.db, name, delete_hashes, HASHES, &mut |_| {}).map_err(Reply::from)
}

/// What `FT.ALTER` would do on this partition, without doing it: its errors, if any.
pub fn check_alter(node: &Node, name: &str, added: &[Attribute]) -> Result<(), Reply> {
    let _lock = node.index_lock.read_recursive();
    // With the index there, what is left to be wrong is the change.
    if !definitions(node)?.iter().any(|def| def.name == name) {
        return Err(Reply::error("Unknown index name"));
    }
    registry::check_alter(&node.db, name, added).map_err(Reply::refused)
}

/// Adds `added` to the schema of index `name` on this partition and indexes its hashes under
/// the new fields. Returns the newest LSN written.
pub fn alter_local(node: &Node, name: &str, added: &[Attribute]) -> Result<Option<u64>, Reply> {
    let _lock = changing(node)?;
    let _forget = Forget(node);
    registry::alter(&node.db, name, added).map_err(Reply::from)
}

/// What setting the synonym group `group` of index `name` to `words` would do on this partition,
/// without doing it: its errors, if any.
fn check_synonyms(node: &Node, name: &str, group: &str, words: Vec<String>) -> Result<(), Reply> {
    let _lock = node.index_lock.read_recursive();
    if !registry::is_defined(&node.db, name) {
        return Err(no_such_index(name));
    }
    registry::check_synonym_group(&node.db, name, group, words).map_err(Reply::refused)
}

/// Whether the index `name` of this partition has the synonym group `group`.
fn has_synonyms(node: &Node, name: &str, group: &str) -> Result<bool, Reply> {
    let _lock = node.index_lock.read_recursive();
    let def = definition_here(node, name)?;
    Ok(def.synonyms.contains_group(group))
}

/// The definition of the index `name` (no alias) on this partition.
fn definition_here(node: &Node, name: &str) -> Result<IndexDef, Reply> {
    if !registry::is_defined(&node.db, name) {
        return Err(no_such_index(name));
    }
    registry::definition_of(&node.db, name).map_err(Reply::from)
}

/// Sets the synonym group on this partition. Returns the newest LSN written.
fn set_synonyms_local(
    node: &Node,
    name: &str,
    group: &str,
    words: Vec<String>,
) -> Result<Option<u64>, Reply> {
    let _lock = changing(node)?;
    let _forget = Forget(node);
    if !registry::is_defined(&node.db, name) {
        return Err(no_such_index(name));
    }
    registry::set_synonym_group(&node.db, name, group, words).map_err(Reply::refused)
}

/// Deletes the synonym group on this partition, if it has it: one that does not was done before.
/// Returns the newest LSN written.
fn delete_synonyms_local(node: &Node, name: &str, group: &str) -> Result<Option<u64>, Reply> {
    let _lock = changing(node)?;
    let _forget = Forget(node);
    let def = definition_here(node, name)?;
    if !def.synonyms.contains_group(group) {
        return Ok(None);
    }
    registry::delete_synonym_group(&node.db, name, group).map_err(Reply::refused)
}

/// The index the alias `name` stands for on this partition, if it is one (T157).
pub(crate) fn alias_target(node: &Node, name: &str) -> Option<String> {
    registry::alias_target(&node.db, name)
}

/// The index the alias `name` stands for, if it is one: as this partition has it, or, if it holds
/// no slot and so has no aliases, as the first partition that holds one does.
pub(crate) async fn alias_of(node: &Arc<Node>, name: &str, asks: Asks) -> Option<String> {
    if node.partition_to_ask(&node.route()).is_none() {
        return alias_target(node, name);
    }
    let args = [b"FT._ALIAS".to_vec(), name.as_bytes().to_vec()];
    match first_partition(node, &args, asks).await {
        Reply::Bulk(index) => String::from_utf8(index).ok(),
        // No alias; or the partition cannot be reached, which reading the definition reports.
        _ => None,
    }
}

/// The name of the index that `name`, its name or an alias, stands for.
pub(crate) async fn name_of(node: &Arc<Node>, name: &str) -> String {
    let index = alias_of(node, name, Asks::Read).await;
    index.unwrap_or_else(|| name.to_owned())
}

/// Why the alias command could not be done on this partition, or `Ok`.
fn alias_check_local(node: &Node, op: &str, alias: &str, index: Option<&str>) -> Result<(), Reply> {
    let _lock = node.index_lock.read_recursive();
    registry::alias_plan(&node.db, op, alias, index).map_err(Reply::from)
}

/// Runs `FT.ALIASADD`, `FT.ALIASUPDATE` or `FT.ALIASDEL` on this partition (T157). Returns the
/// newest LSN written.
fn alias_local(
    node: &Node,
    op: &str,
    alias: &str,
    index: Option<&str>,
) -> Result<Option<u64>, Reply> {
    let _lock = changing(node)?;
    registry::alias(&node.db, op, alias, index).map_err(Reply::from)
}

/// How many hashes the index holds on this partition.
pub fn count_local(node: &Node, name: &str) -> Result<usize, Reply> {
    let _lock = node.index_lock.read_recursive();
    let count = registry::count(&node.db, name)?;
    let collection = node.db.collection(name);
    Ok(collection.map_or(count, |c| node.view(c).len()))
}

/// `FT._SIZE idx`: about how many bytes the records of the index take on this partition, and how
/// many what searches use.
fn size_local(node: &Node, name: &str) -> Reply {
    let _lock = node.index_lock.read_recursive();
    let size = registry::memory_estimate(&node.db, name);
    let bytes = [size.data_bytes, size.index_bytes];
    Reply::Array(bytes.map(|n| Reply::Integer(n as i64)).to_vec())
}

/// The sum of the replies of the partitions to `FT._SIZE`. If one did not tell, such as a pod of a
/// version without the command, nothing is known: 0 for both.
fn total_size(replies: &[Reply]) -> MemoryEstimate {
    let mut total = MemoryEstimate::default();
    for reply in replies {
        let Reply::Array(numbers) = reply else {
            return MemoryEstimate::default();
        };
        let [Reply::Integer(data), Reply::Integer(index)] = numbers[..] else {
            return MemoryEstimate::default();
        };
        let (Ok(data), Ok(index)) = (u64::try_from(data), u64::try_from(index)) else {
            return MemoryEstimate::default();
        };
        total.data_bytes = total.data_bytes.saturating_add(data);
        total.index_bytes = total.index_bytes.saturating_add(index);
    }
    total
}

/// Which index named `name` this node holds (T111): see [`registry::made`].
pub(crate) fn made(node: &Node, name: &str) -> Option<Vec<u8>> {
    registry::made(&node.db, name)
}

pub(crate) fn no_such_index(name: &str) -> Reply {
    Reply::from(registry::no_such_index(name))
}

/// Writes a hash as the record `key` of an index's collection, keeping a TTL if given.
#[cfg(test)]
pub(crate) fn store_hash(
    collection: &Collection,
    key: &str,
    fields: &[(Vec<u8>, Vec<u8>)],
    ttl: Option<Duration>,
) -> Result<Option<u64>, Reply> {
    rations::hash::store_indexed(collection, key, fields, ttl).map_err(Reply::from)
}

// ------------------------------------------------------------------ routing to partitions

/// What a partition is asked for, which says who may answer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Asks {
    /// A read of a client: the master, or if there is none a replica that had caught up
    /// ([`Router::read`](crate::Router)).
    Read,
    /// An index change, or a question before it: only the master.
    Change,
}

/// Runs `args` (an `FT.*` command with a local meaning) on the master of `partition`: here if
/// this node owns it, else through the internal call.
async fn on_partition(
    node: &Arc<Node>,
    route: &Route,
    partition: u32,
    args: Vec<Vec<u8>>,
    asks: Asks,
) -> Reply {
    let Some(access) = access_of(&args) else {
        return unknown_command();
    };
    let writes = access.writes();
    let Some(router) = node.router.as_ref() else {
        return local(node, args, None, false)
            .await
            .unwrap_or_else(|status| keys::status_reply(&status, writes));
    };
    let here = if writes {
        node.check_writable().is_ok()
    } else {
        node.check_read(false).is_ok()
    };
    if partition == router.partition() && here {
        let table = |status: Status| keys::status_reply(&status, writes);
        let reply = async {
            let _reading = node.reading().await.map_err(table)?;
            router.check_route(route).map_err(table)?;
            let reply = local(node, args, Some(route.version()), false).await;
            let reply = reply.map_err(|status| match route.refused(&status) {
                Some(stale) => table(stale),
                None => table(status),
            })?;
            // Not after a write: that is done, and a stale route would have it sent again.
            if !writes {
                router.recheck_route(route, None).await.map_err(table)?;
            }
            Ok(reply)
        };
        return reply.await.unwrap_or_else(|error: Reply| error);
    }
    let message = crate::pb::ForwardRequest { args };
    let forward = |channel, no_master| {
        let mut forward = Request::new(message.clone());
        route.mark_read(&mut forward, no_master);
        QueryLimit::current().mark(&mut forward);
        async move {
            crate::pb::internal_client::InternalClient::new(channel)
                .max_decoding_message_size(crate::router::MAX_INTERNAL_MESSAGE_BYTES)
                .forward(forward)
                .await
        }
    };
    let reply = match asks {
        Asks::Read => router.read(route, partition, forward).await,
        Asks::Change => {
            let ask = |channel| forward(channel, false);
            router
                .call(route, partition, Target::Master, !writes, ask)
                .await
        }
    };
    match reply {
        Ok(reply) => keys::from_proto(reply.into_inner()),
        Err(status) => keys::status_reply(&status, writes),
    }
}

fn unknown_command() -> Reply {
    Reply::err("unknown index command")
}

/// The refusal of the first partition that is nearly full and has no collection `name`, if any:
/// asked before the collection is created on every partition, so that none has it if one refuses.
pub(crate) async fn check_room_for_collection(node: &Arc<Node>, name: &str) -> Result<(), Status> {
    let command = [b"FT._ROOM".to_vec(), name.as_bytes().to_vec()];
    for reply in all_partitions(node, &command, Asks::Change).await {
        if let Reply::Error(text) = reply {
            let status = crate::typed::status_of(&text);
            // Any other failure is for the change itself to report.
            if status.code() == tonic::Code::ResourceExhausted {
                return Err(status);
            }
        }
    }
    Ok(())
}

/// Runs `args` on the master of each partition that holds keys: the replies in the order of the
/// partitions, all by one slot table. A write that some partition refused for an old table is sent
/// again only where it was not done.
async fn all_partitions(node: &Arc<Node>, args: &[Vec<u8>], asks: Asks) -> Vec<Reply> {
    if access_of(args).is_some_and(Access::writes) {
        return every_partition(node, |route, partition| async move {
            on_partition(node, &route, partition, args.to_vec(), asks).await
        })
        .await;
    }
    one_table(node, |route| async move {
        partitions_of(node, &route, args, asks).await
    })
    .await
}

/// Runs `args` on the master of each partition that holds keys by `route`: the replies in the order
/// of [`Route::holders`]. The caller tries again if `route` was refused.
pub(crate) async fn partitions_of(
    node: &Arc<Node>,
    route: &Route,
    args: &[Vec<u8>],
    asks: Asks,
) -> Vec<Reply> {
    let calls = route
        .holders()
        .iter()
        .map(|&p| on_partition(node, route, p, args.to_vec(), asks));
    futures::future::join_all(calls).await
}

/// Runs the read `args` on the master of the first partition that holds keys: every partition has
/// the same definitions and aliases.
async fn first_partition(node: &Arc<Node>, args: &[Vec<u8>], asks: Asks) -> Reply {
    one_table(node, |route| async move {
        let first = route.holders().first().copied().unwrap_or_default();
        on_partition(node, &route, first, args.to_vec(), asks).await
    })
    .await
}

/// Runs an `FT.*` command with its local meaning on this node's database: writes go through
/// the node's acks like every other write. `version` is that of the slot table the call goes by,
/// if known: a write is refused if this node has another one by the time it is applied. Reads are for
/// a master, or for a replica that answers in its place (`replica_ok`, [`Node::stand_in`]).
pub(crate) async fn local(
    node: &Arc<Node>,
    args: Vec<Vec<u8>>,
    version: Option<u64>,
    replica_ok: bool,
) -> Result<Reply, Status> {
    use crate::acks::AckLevel;
    let Some(access) = access_of(&args) else {
        return Ok(unknown_command());
    };
    if args
        .first()
        .is_some_and(|name| name.eq_ignore_ascii_case(b"FT._CURSOR"))
    {
        // A cursor's rows are already made: the pod keeping them answers whatever its state.
        return Ok(super::cursor::internal(node, &args));
    }
    if !access.writes() {
        node.check_read(replica_ok)?;
        access.check_room(node)?;
        let db = Arc::clone(node);
        // These two take no index lock, so they answer during an index change.
        let unlocked = args.first().is_some_and(|name| {
            name.eq_ignore_ascii_case(b"FT._ALIAS") || name.eq_ignore_ascii_case(b"FT._ROOM")
        });
        let read = move || Ok(execute_local(&db, &args).0);
        if unlocked {
            return crate::service::blocking(read).await;
        }
        let ask_again = move |node: &Node| node.check_read(replica_ok);
        return crate::service::blocking_indexed(node, ask_again, read).await;
    }
    let _writing = node.check_writable()?;
    access.check_room(node)?;
    let acks = node.acks.default_acks;
    if acks == AckLevel::All {
        node.check_min_insync()?;
    }
    let pass = node.admit(Touches::All(version)).await?;
    let db = Arc::clone(node);
    let (reply, lsn) = crate::service::blocking(move || {
        let _pass = pass;
        Ok(execute_local(&db, &args))
    })
    .await?;
    node.after_write();
    if let (AckLevel::All, Some(lsn)) = (acks, lsn) {
        node.wait_for_acks(lsn, node.acks.deadline(None)).await?;
    }
    Ok(reply)
}

/// The local meaning of the internal commands: `FT.CREATE` (apply), `FT._CHECK`
/// (`FT.CREATE` without applying), `FT.DROPINDEX`, `FT._COUNT`, `FT._SIZE`. The reply and the
/// newest LSN a write produced.
fn execute_local(node: &Node, args: &[Vec<u8>]) -> (Reply, Option<u64>) {
    let name = String::from_utf8_lossy(&args[0]).to_ascii_lowercase();
    let index = args
        .get(1)
        .map(|n| String::from_utf8_lossy(n).into_owned())
        .unwrap_or_default();
    if args.len() < 2 && !matches!(name.as_str(), "ft._list" | "ft._defs") {
        return (arity(&name.to_ascii_uppercase()), None);
    }
    let done = match name.as_str() {
        "ft.create" => parse_create(args)
            .map_err(Reply::from)
            .and_then(|def| create_local(node, &def))
            .map(|lsn| (Reply::Simple("OK"), lsn)),
        "ft._check" => parse_create(args)
            .map_err(Reply::from)
            .and_then(|def| check_create(node, &def))
            .map(|()| (Reply::Simple("OK"), None)),
        // Whether this partition can create the collection. One that has it can, however full it
        // is: that adds nothing, or fails because the schema is another.
        "ft._room" => match node.db.collection(&index) {
            Ok(_) => Ok((Reply::Simple("OK"), None)),
            Err(_) => node
                .check_room()
                .map(|()| (Reply::Simple("OK"), None))
                .map_err(|status| keys::status_reply(&status, true)),
        },
        "ft.alter" => parse_alter(args)
            .map_err(Reply::from)
            .and_then(|(name, added)| alter_local(node, &name, &added))
            .map(|lsn| (Reply::Simple("OK"), lsn)),
        "ft.aliasadd" | "ft.aliasupdate" | "ft.aliasdel" => {
            let op = &name["ft.".len()..];
            parse_alias(op, args).and_then(|(alias, index)| {
                alias_local(node, op, &alias, index.as_deref())
                    .map(|lsn| (Reply::Simple("OK"), lsn))
            })
        }
        // `FT._ALIASCHECK op alias [index]`: the alias command `op` without doing it.
        "ft._aliascheck" => {
            let op =
                String::from_utf8_lossy(args.get(1).map_or(&[][..], |a| a)).to_ascii_lowercase();
            let mut inner = args[1..].to_vec();
            inner[0] = format!("FT.{op}").into_bytes();
            parse_alias(&op, &inner).and_then(|(alias, index)| {
                alias_check_local(node, &op, &alias, index.as_deref())
                    .map(|()| (Reply::Simple("OK"), None))
            })
        }
        "ft._altercheck" => parse_alter(args)
            .map_err(Reply::from)
            .and_then(|(name, added)| check_alter(node, &name, &added))
            .map(|()| (Reply::Simple("OK"), None)),
        "ft._syncheck" => synonym_args(args)
            .and_then(|(group, words)| check_synonyms(node, &index, &group, words))
            .map(|()| (Reply::Simple("OK"), None)),
        "ft.synset" => synonym_args(args)
            .and_then(|(group, words)| set_synonyms_local(node, &index, &group, words))
            .map(|lsn| (Reply::Simple("OK"), lsn)),
        "ft._synhas" => synonym_args(args)
            .and_then(|(group, _)| has_synonyms(node, &index, &group))
            .map(|has| (Reply::Integer(has.into()), None)),
        "ft.syndel" => synonym_args(args)
            .and_then(|(group, _)| delete_synonyms_local(node, &index, &group))
            .map(|lsn| (Reply::Simple("OK"), lsn)),
        "ft.dropindex" => {
            drop_local(node, &index, args.len() > 2).map(|lsn| (Reply::Simple("OK"), lsn))
        }
        "ft._parts" => super::search::parts_local(node, args).map(|reply| (reply, None)),
        "ft._stats" => super::search::stats_local(node, args).map(|reply| (reply, None)),
        "ft._aparts" => super::aggregate::parts_local(node, args).map(|reply| (reply, None)),
        "ft._count" => count_local(node, &index).map(|n| (Reply::Integer(n as i64), None)),
        "ft._size" => Ok((size_local(node, &index), None)),
        "ft._tagvals" => {
            tagvals_local(node, &index, args.get(2).map_or(&[][..], |f| f)).map(|tags| {
                (
                    Reply::Array(tags.into_iter().map(Reply::Bulk).collect()),
                    None,
                )
            })
        }
        "ft._alias" => {
            let target = alias_target(node, &index);
            let reply = target.map_or(Reply::Null, |name| Reply::Bulk(name.into_bytes()));
            Ok((reply, None))
        }
        "ft._list" => list_names(node).map(|names| {
            (
                Reply::Array(names.into_iter().map(Reply::text).collect()),
                None,
            )
        }),
        "ft._def" => {
            let _lock = node.index_lock.read_recursive();
            held(node).and_then(|defs| {
                defs.iter()
                    .find(|d| d.name == index)
                    .map(|d| (Reply::Bulk(encode(d)), None))
                    .ok_or_else(|| no_such_index(&index))
            })
        }
        // Every definition: the name of each index and its bytes, in turn.
        "ft._defs" => {
            let _lock = node.index_lock.read_recursive();
            held(node).map(|defs| {
                let each = |def: &IndexDef| {
                    let name = def.name.clone().into_bytes();
                    [Reply::Bulk(name), Reply::Bulk(encode(def))]
                };
                (Reply::Array(defs.iter().flat_map(each).collect()), None)
            })
        }
        _ => Err(unknown_command()),
    };
    done.unwrap_or_else(|reply| (reply, None))
}

/// What the internal index command `name` does to the data; `None` if it is no such command.
pub(crate) fn access(name: &str) -> Option<Access> {
    Some(match name {
        "ft.create" | "ft.alter" | "ft.synset" => Access::Add,
        "ft._check" | "ft._altercheck" | "ft._syncheck" => Access::CheckAdd,
        "ft.dropindex" | "ft.aliasadd" | "ft.aliasupdate" | "ft.aliasdel" | "ft.syndel" => {
            Access::Keep
        }
        "ft._aliascheck" | "ft._count" | "ft._list" | "ft._def" | "ft._defs" | "ft._parts"
        | "ft._stats" | "ft._aparts" | "ft._alias" | "ft._cursor" | "ft._tagvals" | "ft._room"
        | "ft._size" | "ft._synhas" => Access::Read,
        _ => return None,
    })
}

/// [`access`] of the command `args`.
fn access_of(args: &[Vec<u8>]) -> Option<Access> {
    access(&String::from_utf8_lossy(args.first()?).to_ascii_lowercase())
}

// ------------------------------------------------------------------ the commands

fn arity(name: &str) -> Reply {
    Reply::err(format!("wrong number of arguments for '{name}' command"))
}

/// Runs a client's index command (`FT.CREATE`, `FT.INFO`, `FT.CURSOR`, ...), or returns `None`.
pub(crate) async fn run(node: &Arc<Node>, args: &[Vec<u8>]) -> Option<Reply> {
    let name = String::from_utf8_lossy(&args[0]).to_ascii_lowercase();
    // An alias stands for its index in the commands that read one (T157). `FT.CURSOR` names its
    // index after the subcommand, and resolves it itself.
    let named;
    let args = if matches!(name.as_str(), "ft.info" | "ft.tagvals") {
        match args.get(1).and_then(|n| std::str::from_utf8(n).ok()) {
            Some(first) => match alias_of(node, first, Asks::Read).await {
                Some(index) => {
                    let mut rewritten = args.to_vec();
                    rewritten[1] = index.into_bytes();
                    named = rewritten;
                    &named[..]
                }
                None => args,
            },
            None => args,
        }
    } else {
        args
    };
    Some(match name.as_str() {
        "ft.aliasadd" | "ft.aliasupdate" | "ft.aliasdel" => {
            alias_command(node, &name["ft.".len()..], args).await
        }
        "ft.create" => {
            if args.len() < 2 {
                return Some(arity("FT.CREATE"));
            }
            create(node, args).await
        }
        "ft.alter" => {
            if args.len() < 2 {
                return Some(arity("FT.ALTER"));
            }
            alter(node, args).await
        }
        "ft.dropindex" => {
            if args.len() < 2 {
                return Some(arity("FT.DROPINDEX"));
            }
            drop_index(node, args).await
        }
        "ft.synset" => {
            if args.len() < 3 {
                return Some(arity("FT.SYNSET"));
            }
            set_synonyms(node, args).await
        }
        "ft.syndel" => {
            if args.len() != 3 {
                return Some(arity("FT.SYNDEL"));
            }
            delete_synonyms(node, args).await
        }
        "ft.info" => {
            if args.len() != 2 {
                return Some(arity("FT.INFO"));
            }
            info(node, args).await
        }
        "ft._list" => {
            // Redis ignores any arguments.
            list(node).await
        }
        "ft.cursor" => super::cursor::run(node, args).await,
        "ft.tagvals" => {
            if args.len() < 3 {
                return Some(arity("FT.TAGVALS"));
            }
            tagvals(node, args).await
        }
        _ => return None,
    })
}

async fn create(node: &Arc<Node>, args: &[Vec<u8>]) -> Reply {
    if let Err(error) = parse_create(args) {
        return error.into();
    }
    // One table for all steps, or all of them again; but not on top of what could not be undone,
    // which would only say that the index already exists.
    let route = node.route();
    let error = match create_by(node, &route, args).await {
        Ok(reply) => reply,
        Err(error) => return error,
    };
    match node.newer_route(&route).await {
        Some(next) => create_by(node, &next, args).await.unwrap_or_else(|e| e),
        None => error,
    }
}

/// `FT.CREATE` with one slot table. `Err` is the error of a create that left the index on some
/// partition, because it could not be undone there.
async fn create_by(node: &Arc<Node>, route: &Route, args: &[Vec<u8>]) -> Result<Reply, Reply> {
    let mut check = args.to_vec();
    check[0] = b"FT._CHECK".to_vec();
    // Everything is checked on every partition before anything is applied.
    for reply in partitions_of(node, route, &check, Asks::Change).await {
        if let Reply::Error(_) = reply {
            return Ok(reply);
        }
    }
    let replies = partitions_of(node, route, args, Asks::Change).await;
    if let Some(error) = replies.iter().find(|r| matches!(r, Reply::Error(_))) {
        // Undo the partitions that did apply it, so a retry is not blocked by a leftover.
        let made = route.holders().iter().zip(&replies);
        let made = made.filter(|(_, reply)| !matches!(reply, Reply::Error(_)));
        let made = made.map(|(&partition, _)| partition).collect();
        return if undo_create(node, route, made, &args[1]).await {
            Ok(error.clone())
        } else {
            Err(error.clone())
        };
    }
    Ok(Reply::Simple("OK"))
}

/// Drops the index `name` that a failed `FT.CREATE` by `route` made on `partitions`, with the
/// newest slot table, also if that changes meanwhile. Returns whether none of them has it now.
async fn undo_create(
    node: &Arc<Node>,
    route: &Route,
    mut partitions: Vec<u32>,
    name: &[u8],
) -> bool {
    let undo = [b"FT.DROPINDEX".to_vec(), name.to_vec()];
    let missing = no_such_index(&String::from_utf8_lossy(name));
    let newer = node.newer_route(route).await;
    let mut route = newer.unwrap_or_else(|| route.part());
    loop {
        let mut left = Vec::new();
        for partition in partitions {
            let reply = on_partition(node, &route, partition, undo.to_vec(), Asks::Change).await;
            if matches!(reply, Reply::Error(_)) && reply != missing {
                left.push(partition);
            }
        }
        if left.is_empty() {
            return true;
        }
        // Again only if the table changed: every round has a newer one.
        let Some(next) = node.newer_route(&route).await else {
            return false;
        };
        (route, partitions) = (next, left);
    }
}

async fn alias_command(node: &Arc<Node>, op: &str, args: &[Vec<u8>]) -> Reply {
    if let Err(error) = parse_alias(op, args) {
        return error;
    }
    // Checked on every partition before anything is applied, as `FT.CREATE` is.
    let mut check = vec![b"FT._ALIASCHECK".to_vec(), op.as_bytes().to_vec()];
    check.extend_from_slice(&args[1..]);
    for reply in all_partitions(node, &check, Asks::Change).await {
        if let Reply::Error(_) = reply {
            return reply;
        }
    }
    match all_partitions(node, args, Asks::Change)
        .await
        .into_iter()
        .find(|r| matches!(r, Reply::Error(_)))
    {
        Some(error) => error,
        None => Reply::Simple("OK"),
    }
}

async fn alter(node: &Arc<Node>, args: &[Vec<u8>]) -> Reply {
    let (name, added) = match parse_alter(args) {
        Ok(parsed) => parsed,
        Err(error) => return error.into(),
    };
    if let Some(name) = args.get(1).and_then(|n| std::str::from_utf8(n).ok()) {
        if alias_of(node, name, Asks::Change).await.is_some() {
            return not_supported("altering an index by an alias");
        }
    }
    let (name, added) = (name.as_str(), added.as_slice());
    let mut check = args.to_vec();
    check[0] = b"FT._ALTERCHECK".to_vec();
    let check = check.as_slice();
    // Everything is checked on every partition before anything is applied. A partition that has
    // the fields already, from a change that failed half way, has nothing to check or to do.
    let checked = one_table(node, |route| async move {
        let reads = route
            .holders()
            .iter()
            .map(|&p| definition_on(node, &route, p, name));
        let reads = futures::future::join_all(reads).await;
        let defs = match reads.into_iter().collect::<Result<Vec<_>, _>>() {
            Ok(defs) => defs,
            Err(error) => return vec![Some(error)],
        };
        let done = done_already(&defs, added);
        let calls = route.holders().iter().zip(done).map(|(&p, done)| {
            let route = &route;
            async move {
                if done {
                    return None;
                }
                Some(on_partition(node, route, p, check.to_vec(), Asks::Change).await)
            }
        });
        futures::future::join_all(calls).await
    })
    .await;
    // All of them have the fields: there is nothing to finish. No partition is asked again, as a
    // full one would name the room that it lacks and not the fields that it has.
    if checked.iter().all(Option::is_none) {
        return already_there(added);
    }
    let refused = |r: &Reply| matches!(r, Reply::Error(_));
    if let Some(error) = checked.into_iter().flatten().find(refused) {
        return error;
    }
    // A partition that fails after the check (a failover, a full disk) leaves the others
    // altered: sending the change again finishes it.
    let applied = every_partition(node, |route, partition| async move {
        // The check has passed, so a partition with the fields is one that has made the change.
        match definition_on(node, &route, partition, name).await {
            Ok(Some(def)) if has_all(&def, added) => Reply::Simple("OK"),
            Ok(_) => on_partition(node, &route, partition, args.to_vec(), Asks::Change).await,
            Err(error) => error,
        }
    })
    .await;
    first_error(applied)
}

/// The definition of index `name` on the partition; `None` if it has no such index. `Err` is why
/// it cannot be read. For an alter, so only the master tells.
async fn definition_on(
    node: &Arc<Node>,
    route: &Route,
    partition: u32,
    name: &str,
) -> Result<Option<IndexDef>, Reply> {
    // Pods of the previous version know `FT._DEF` too.
    let read = vec![b"FT._DEF".to_vec(), name.as_bytes().to_vec()];
    match on_partition(node, route, partition, read, Asks::Change).await {
        Reply::Bulk(blob) => decode_stored(name, &blob)
            .map(Some)
            .map_err(|e| Reply::err(e.to_string())),
        reply if reply == no_such_index(name) => Ok(None),
        error @ Reply::Error(_) => Err(error),
        _ => Err(Reply::err(
            "unexpected reply while reading the definition of the index",
        )),
    }
}

/// For each partition, by its definition, whether it has made the change that adds `added`: it has
/// each of these fields with the same options, and the other language versions under their names
/// are those of every partition that has not made the change.
fn done_already(defs: &[Option<IndexDef>], added: &[Attribute]) -> Vec<bool> {
    let others = |def: &IndexDef| -> Vec<Attribute> {
        let named = |a: &&Attribute| added.iter().any(|b| b.field_name() == a.field_name());
        let versions = def.attributes.iter().filter(named);
        let added = def.in_its_language(added);
        versions.filter(|a| !added.contains(a)).cloned().collect()
    };
    let lacking = defs.iter().flatten().filter(|def| !has_all(def, added));
    let lacking: Vec<Vec<Attribute>> = lacking.map(others).collect();
    let done = |def: &IndexDef| {
        let here = others(def);
        let same = |there: &Vec<Attribute>| {
            there.len() == here.len() && there.iter().all(|a| here.contains(a))
        };
        has_all(def, added) && lacking.iter().all(same)
    };
    defs.iter()
        .map(|def| def.as_ref().is_some_and(done))
        .collect()
}

/// Whether `def` has each of `added` with the same options, those that its language gives included.
fn has_all(def: &IndexDef, added: &[Attribute]) -> bool {
    def.in_its_language(added)
        .iter()
        .all(|a| def.attributes.contains(a))
}

/// The refusal of a change whose fields `added` are all there, worded as `FT._ALTERCHECK` does.
fn already_there(added: &[Attribute]) -> Reply {
    let Some(first) = added.first() else {
        return Reply::Simple("OK");
    };
    let name = first.field_name();
    Reply::refused(match &first.language {
        Some(code) => rations::Error::InvalidArgument(format!(
            "field `{name}` already has the language `{code}`"
        )),
        None => rations::Error::Syntax(format!("Duplicate field in schema - {name}")),
    })
}

/// The group and the words of `FT.SYNSET index group word...` and the commands like it.
fn synonym_args(args: &[Vec<u8>]) -> Result<(String, Vec<String>), Reply> {
    let text = |arg: &Vec<u8>| {
        String::from_utf8(arg.clone()).map_err(|_| Reply::err("synonyms must be valid UTF-8"))
    };
    let group = args.get(2).ok_or_else(|| arity("FT.SYNSET"))?;
    let words = args.iter().skip(3).map(text).collect::<Result<_, _>>()?;
    Ok((text(group)?, words))
}

/// `FT.SYNSET`: checked on every partition before anything is applied, as `FT.ALTER` is. Sent
/// again after a partition failed it completes the change.
async fn set_synonyms(node: &Arc<Node>, args: &[Vec<u8>]) -> Reply {
    let mut check = args.to_vec();
    check[0] = b"FT._SYNCHECK".to_vec();
    for reply in all_partitions(node, &check, Asks::Change).await {
        if let Reply::Error(_) = reply {
            return reply;
        }
    }
    first_error(all_partitions(node, args, Asks::Change).await)
}

/// `FT.SYNDEL index group`: there must be the group on some partition; one that lacks it, after
/// an earlier delete that failed half way, has nothing to do.
async fn delete_synonyms(node: &Arc<Node>, args: &[Vec<u8>]) -> Reply {
    let mut has = args.to_vec();
    has[0] = b"FT._SYNHAS".to_vec();
    let mut found = false;
    for reply in all_partitions(node, &has, Asks::Change).await {
        match reply {
            Reply::Error(_) => return reply,
            reply => found |= reply == Reply::Integer(1),
        }
    }
    if !found {
        let group = String::from_utf8_lossy(&args[2]);
        let missing = format!("no synonym group `{group}`");
        return Reply::refused(rations::Error::InvalidArgument(missing));
    }
    first_error(all_partitions(node, args, Asks::Change).await)
}

/// The first error of the partitions' replies to a change, or `OK`.
fn first_error(replies: Vec<Reply>) -> Reply {
    let error = replies.into_iter().find(|r| matches!(r, Reply::Error(_)));
    error.unwrap_or(Reply::Simple("OK"))
}

/// The names of the indexes defined on this node's database.
fn list_names(node: &Node) -> Result<Vec<String>, Reply> {
    let _lock = node.index_lock.read_recursive();
    Ok(definitions(node)?.into_iter().map(|d| d.name).collect())
}

/// The names of the indexes, as the master of the first partition has them: every partition has the
/// same definitions, and a master's copy is current where a lagging replica's may not be.
async fn index_names(node: &Arc<Node>) -> Result<Vec<String>, Reply> {
    names_in(first_partition(node, &[b"FT._LIST".to_vec()], Asks::Read).await)
}

/// The names in a reply to `FT._LIST`.
fn names_in(reply: Reply) -> Result<Vec<String>, Reply> {
    match reply {
        Reply::Array(items) => Ok(items
            .into_iter()
            .filter_map(|item| match item {
                Reply::Bulk(name) => String::from_utf8(name).ok(),
                _ => None,
            })
            .collect()),
        Reply::Error(text) => Err(Reply::Error(text)),
        _ => Err(Reply::err("unexpected reply while listing the indexes")),
    }
}

async fn drop_index(node: &Arc<Node>, args: &[Vec<u8>]) -> Reply {
    let name = String::from_utf8_lossy(&args[1]).into_owned();
    // The `DD` flag travels in the arguments each partition receives.
    if args.len() > 3 || (args.len() == 3 && !args[2].eq_ignore_ascii_case(b"DD")) {
        return Reply::error("Unknown argument");
    }
    // Every partition is asked before anything is dropped: one may hold an index that the others
    // lack, left by a change that failed half way, and one that cannot be reached stops the drop.
    let mut found = false;
    for reply in all_partitions(node, &[b"FT._LIST".to_vec()], Asks::Change).await {
        match names_in(reply) {
            Ok(names) => found |= names.contains(&name),
            Err(error) => return error,
        }
    }
    if !found {
        return match alias_of(node, &name, Asks::Change).await {
            Some(_) => not_supported("dropping an index by an alias"),
            None => no_such_index(&name),
        };
    }
    // A partition without the index has nothing to drop, which is the state the client asked for.
    let missing = no_such_index(&name);
    for reply in all_partitions(node, args, Asks::Change).await {
        if matches!(reply, Reply::Error(_)) && reply != missing {
            return reply;
        }
    }
    Reply::Simple("OK")
}

async fn list(node: &Arc<Node>) -> Reply {
    match index_names(node).await {
        Ok(names) => Reply::Set(names.into_iter().map(Reply::Status).collect()),
        Err(error) => error,
    }
}

/// Each definition a search has read, by the name of its index, with the bytes it was read from. A
/// definition keeps what it found of the words of its synonym groups, which a definition decoded
/// anew would have to find again.
pub(crate) type ReadDefs = parking_lot::Mutex<HashMap<String, (Arc<[u8]>, IndexDef)>>;

/// The definition `blob` of the index `name`, for the analyzers that this node has: the one kept,
/// if it was read from the same bytes.
fn read_here(node: &Node, name: &str, blob: &[u8]) -> Result<IndexDef, Reply> {
    // The bytes may be large: they are compared with the lock let go.
    let kept = node.read_defs.lock().get(name).cloned();
    if let Some((of, def)) = &kept {
        if **of == *blob {
            return Ok(def.clone());
        }
    }
    let previous = kept.as_ref().map(|(_, def)| &def.synonyms);
    let def = decode_stored_reusing(name, blob, previous)
        .map(|def| def.with_features(node.database().features()))
        .map_err(|e| Reply::err(e.to_string()))?;
    let kept = (Arc::from(blob), def.clone());
    node.read_defs.lock().insert(name.to_owned(), kept);
    Ok(def)
}

/// The definition of index `name`, as the master of the first partition has it.
pub(crate) async fn fetch_def(node: &Arc<Node>, name: &str) -> Result<IndexDef, Reply> {
    let read = [b"FT._DEF".to_vec(), name.as_bytes().to_vec()];
    match first_partition(node, &read, Asks::Read).await {
        Reply::Bulk(blob) => read_here(node, name, &blob),
        other => {
            if other == no_such_index(name) {
                node.read_defs.lock().remove(name);
            }
            Err(other)
        }
    }
}

/// The definition of every index, as the master of the first partition has them.
pub(crate) async fn fetch_defs(node: &Arc<Node>) -> Result<Vec<IndexDef>, Reply> {
    let unexpected = || Reply::err("unexpected reply while reading the definitions of the indexes");
    let items = match first_partition(node, &[b"FT._DEFS".to_vec()], Asks::Read).await {
        Reply::Array(items) => items,
        Reply::Error(text) => return Err(Reply::Error(text)),
        _ => return Err(unexpected()),
    };
    // Nothing is kept of an index that is gone.
    let listed: HashSet<&[u8]> = items
        .iter()
        .step_by(2)
        .filter_map(|item| match item {
            Reply::Bulk(name) => Some(name.as_slice()),
            _ => None,
        })
        .collect();
    node.read_defs
        .lock()
        .retain(|name, _| listed.contains(name.as_bytes()));
    items
        .chunks(2)
        .map(|pair| {
            let [Reply::Bulk(name), Reply::Bulk(blob)] = pair else {
                return Err(unexpected());
            };
            read_here(node, &String::from_utf8_lossy(name), blob)
        })
        .collect()
}

/// The definition of index `name` (or of the index an alias names), how many documents it holds
/// over every partition and about how much memory it takes there, 0 if unknown: what `FT.INFO`
/// and the typed `GetIndex` answer.
pub(crate) async fn describe(
    node: &Arc<Node>,
    name: &str,
) -> Result<(IndexDef, i64, MemoryEstimate), Reply> {
    let name = name_of(node, name).await;
    let def = fetch_def(node, &name).await?;
    let mut docs = 0;
    let count = [b"FT._COUNT".to_vec(), name.as_bytes().to_vec()];
    let size = [b"FT._SIZE".to_vec(), name.into_bytes()];
    let (counts, sizes) = futures::future::join(
        all_partitions(node, &count, Asks::Read),
        all_partitions(node, &size, Asks::Read),
    )
    .await;
    for reply in counts {
        match reply {
            Reply::Integer(n) => docs += n,
            other => return Err(other),
        }
    }
    Ok((def, docs, total_size(&sizes)))
}

async fn info(node: &Arc<Node>, args: &[Vec<u8>]) -> Reply {
    let name = String::from_utf8_lossy(&args[1]).into_owned();
    match describe(node, &name).await {
        Ok((def, docs, _)) => render_info(&def, docs),
        Err(error) => error,
    }
}

// ------------------------------------------------------------------ FT.TAGVALS

/// `FT.TAGVALS idx field` (T116): the distinct tags of a `TAG` field across every partition, as
/// the index keeps them. Checks in Redis 8.2.3's order: at least 3 arguments, the index, exactly
/// 3 arguments (Redis names its internal command then), the field by its alias, its type.
async fn tagvals(node: &Arc<Node>, args: &[Vec<u8>]) -> Reply {
    let name = String::from_utf8_lossy(&args[1]).into_owned();
    let def = match fetch_def(node, &name).await {
        Ok(def) => def,
        Err(error) => return error,
    };
    if args.len() != 3 {
        return arity("_FT.TAGVALS");
    }
    let field = String::from_utf8_lossy(&args[2]);
    let Some(attribute) = def.attributes.iter().find(|a| a.alias == field) else {
        return Reply::error("No such field");
    };
    if attribute.kind != Kind::Tag {
        return Reply::error("Not a tag field");
    }
    let mut tags = std::collections::BTreeSet::new();
    if !attribute.noindex {
        let command = vec![
            b"FT._TAGVALS".to_vec(),
            args[1].clone(),
            attribute.identifier.as_bytes().to_vec(),
        ];
        for reply in all_partitions(node, &command, Asks::Read).await {
            match reply {
                Reply::Array(items) => {
                    tags.extend(items.into_iter().filter_map(|item| match item {
                        Reply::Bulk(tag) => Some(tag),
                        _ => None,
                    }))
                }
                Reply::Error(text) => return Reply::Error(text),
                _ => return Reply::err("unexpected reply from a partition"),
            }
        }
    }
    // An array in RESP2, a set in RESP3, as in Redis.
    Reply::Set(tags.into_iter().map(Reply::Bulk).collect())
}

/// `FT._TAGVALS idx field`: this partition's distinct tags of the indexed `TAG` field whose hash
/// field is `field`. A field of an index created before T082 is a plain text field whose tags
/// are its whole values: its distinct values are its groups.
fn tagvals_local(node: &Node, name: &str, field: &[u8]) -> Result<Vec<Vec<u8>>, Reply> {
    let _lock = node.index_lock.read_recursive();
    let def = definitions(node)?
        .into_iter()
        .find(|d| d.name == name)
        .ok_or_else(|| no_such_index(name))?;
    let field = String::from_utf8_lossy(field);
    let attribute = def
        .attributes
        .iter()
        .find(|a| a.identifier == field && !a.noindex && a.kind == Kind::Tag)
        .ok_or_else(|| Reply::error("Not a tag field"))?;
    let Ok(collection) = node.db.collection(name) else {
        return Ok(Vec::new());
    };
    let collection = node.view(collection);
    if attribute.library_tag().is_some() {
        return collection
            .tag_tokens(&attribute.identifier)
            .map_err(|e| Reply::err(e.to_string()));
    }
    let groups = collection
        .query(&Query::new().group_by([attribute.identifier.as_str()]))
        .map_err(|e| Reply::err(e.to_string()))?;
    Ok(groups
        .groups
        .into_iter()
        .filter_map(|group| group.values.into_iter().next().flatten())
        .collect())
}

// ------------------------------------------------------------------ FT.INFO

/// A string value: Redis sends most of `FT.INFO`'s names and identifiers as simple strings.
fn status(text: &str) -> Reply {
    Reply::Status(text.to_owned())
}

fn bulk(text: &str) -> Reply {
    Reply::text(text)
}

fn pair(key: &str, value: Reply) -> (Reply, Reply) {
    (status(key), value)
}

fn error_stats() -> Reply {
    Reply::Map(vec![
        pair("indexing failures", Reply::Integer(0)),
        pair("last indexing error", Reply::Simple("N/A")),
        pair("last indexing error key", bulk("N/A")),
    ])
}

fn attribute(a: &Attribute, nested: bool) -> Reply {
    let flags: Vec<&'static str> = [
        (a.casesensitive, "CASESENSITIVE"),
        (a.sortable, "SORTABLE"),
        (a.unf, "UNF"),
        (a.noindex, "NOINDEX"),
        (a.nostem, "NOSTEM"),
        (a.suffixtrie, "WITHSUFFIXTRIE"),
        (a.indexempty, "INDEXEMPTY"),
        (a.indexmissing, "INDEXMISSING"),
    ]
    .into_iter()
    .filter_map(|(on, name)| on.then_some(name))
    .collect();
    let mut items = vec![
        pair("identifier", status(&a.identifier)),
        pair("attribute", status(&a.alias)),
        pair("type", Reply::Status(a.kind.name().to_owned())),
    ];
    match a.kind {
        Kind::Tag => items.push(pair(
            "SEPARATOR",
            Reply::Status(String::from_utf8_lossy(&[a.separator]).into_owned()),
        )),
        Kind::Text => items.push(pair("WEIGHT", Reply::Double(a.weight))),
        Kind::Numeric => {}
    }
    if nested {
        items.push(pair(
            "flags",
            Reply::Array(
                flags
                    .into_iter()
                    .map(|f| Reply::Status(f.to_owned()))
                    .collect(),
            ),
        ));
        Reply::Map(items)
    } else {
        // RESP2: the flags follow inline, as simple strings.
        let mut flat: Vec<Reply> = items.into_iter().flat_map(|(k, v)| [k, v]).collect();
        flat.extend(flags.into_iter().map(|f| Reply::Status(f.to_owned())));
        Reply::Array(flat)
    }
}

fn info_for(def: &IndexDef, docs: i64, nested: bool) -> Reply {
    let zero = |x: f64| Reply::Double(x);
    let mut fields = Vec::new();
    for a in &def.attributes {
        fields.push(Reply::Map(vec![
            pair("identifier", status(&a.identifier)),
            pair("attribute", status(&a.alias)),
            pair("Index Errors", error_stats()),
        ]));
    }
    let mut definition = vec![
        pair("key_type", Reply::Simple("HASH")),
        pair(
            "prefixes",
            Reply::Array(
                def.prefixes
                    .iter()
                    .map(|p| Reply::Status(p.clone()))
                    .collect(),
            ),
        ),
    ];
    // Redis lists the filter right after the prefixes (T170).
    if let Some(filter) = &def.filter {
        definition.push(pair("filter", status(filter.source())));
    }
    definition.extend([
        pair("default_score", zero(def.default_score)),
        pair(
            "indexes_all",
            Reply::Simple(if def.prefixes == [String::new()] {
                "true"
            } else {
                "false"
            }),
        ),
    ]);
    Reply::Map(vec![
        pair("index_name", Reply::Status(def.name.clone())),
        pair(
            "index_options",
            Reply::Array(
                OPTIONS
                    .iter()
                    .filter(|(_, bit)| def.options & bit != 0)
                    .map(|(name, _)| Reply::Status((*name).to_owned()))
                    .collect(),
            ),
        ),
        pair("index_definition", Reply::Map(definition)),
        pair(
            "attributes",
            Reply::Array(
                def.attributes
                    .iter()
                    .map(|a| attribute(a, nested))
                    .collect(),
            ),
        ),
        pair("num_docs", Reply::Integer(docs)),
        pair("max_doc_id", Reply::Integer(docs)),
        pair("num_terms", Reply::Integer(0)),
        pair("num_records", Reply::Integer(0)),
        pair("inverted_sz_mb", zero(0.0)),
        pair("vector_index_sz_mb", zero(0.0)),
        pair("total_inverted_index_blocks", Reply::Integer(0)),
        pair("offset_vectors_sz_mb", zero(0.0)),
        pair("doc_table_size_mb", zero(0.0)),
        pair("sortable_values_size_mb", zero(0.0)),
        pair("key_table_size_mb", zero(0.0)),
        pair("tag_overhead_sz_mb", zero(0.0)),
        pair("text_overhead_sz_mb", zero(0.0)),
        pair("total_index_memory_sz_mb", zero(0.0)),
        pair("geoshapes_sz_mb", zero(0.0)),
        pair("records_per_doc_avg", zero(0.0)),
        pair("bytes_per_record_avg", zero(0.0)),
        pair("offsets_per_term_avg", zero(0.0)),
        pair("offset_bits_per_record_avg", zero(f64::NAN)),
        pair("hash_indexing_failures", Reply::Integer(0)),
        pair("total_indexing_time", zero(0.0)),
        pair("indexing", Reply::Integer(0)),
        pair("percent_indexed", zero(1.0)),
        pair("number_of_uses", Reply::Integer(0)),
        pair("cleaning", Reply::Integer(0)),
        pair(
            "gc_stats",
            Reply::Map(vec![
                pair("bytes_collected", zero(0.0)),
                pair("total_ms_run", zero(0.0)),
                pair("total_cycles", zero(0.0)),
                pair("average_cycle_time_ms", zero(f64::NAN)),
                pair("last_run_time_ms", zero(0.0)),
                pair("gc_numeric_trees_missed", zero(0.0)),
                pair("gc_blocks_denied", zero(0.0)),
            ]),
        ),
        pair(
            "cursor_stats",
            Reply::Map(vec![
                pair("global_idle", Reply::Integer(0)),
                pair("global_total", Reply::Integer(0)),
                pair("index_capacity", Reply::Integer(128)),
                pair("index_total", Reply::Integer(0)),
            ]),
        ),
        pair(
            "dialect_stats",
            Reply::Map(vec![
                pair("dialect_1", Reply::Integer(0)),
                pair("dialect_2", Reply::Integer(0)),
                pair("dialect_3", Reply::Integer(0)),
                pair("dialect_4", Reply::Integer(0)),
            ]),
        ),
        pair("Index Errors", error_stats()),
        pair("field statistics", Reply::Array(fields)),
    ])
}

/// `FT.INFO`'s reply, whose attribute entries differ between RESP2 and RESP3.
fn render_info(def: &IndexDef, docs: i64) -> Reply {
    Reply::ByProto(
        Box::new(info_for(def, docs, false)),
        Box::new(info_for(def, docs, true)),
    )
}

#[cfg(test)]
mod tests {
    use rations::db::{Config, Database};
    use rations::index::decode;
    use rations::schema::Schema;

    use super::*;
    use crate::reserved::{ALIASES, INDEXES};

    fn args(line: &str) -> Vec<Vec<u8>> {
        line.split(' ').map(|s| s.as_bytes().to_vec()).collect()
    }

    fn def(line: &str) -> IndexDef {
        parse_create(&args(line)).unwrap_or_else(|e| panic!("{line}: {e:?}"))
    }

    fn error(line: &str) -> String {
        match parse_create(&args(line)).map_err(Reply::from) {
            Err(Reply::Error(text)) => String::from_utf8(text).unwrap(),
            other => panic!("{line}: expected an error, got {other:?}"),
        }
    }

    #[test]
    fn a_definition_from_before_tag_tokens_keeps_whole_value_matching() {
        let mut d = def("FT.CREATE x SCHEMA f TAG SORTABLE");
        // The blob of T071-T081: flags without bit 4 or a separator.
        d.attributes[0].tokenized = false;
        let blob = encode(&d);
        let decoded = decode("x", &blob).expect("decodes");
        assert!(!decoded.attributes[0].tokenized);
        assert_eq!(decoded.attributes[0].separator, b',');
        assert_eq!(
            decoded.schema().fields().next().map(|(_, t)| t),
            Some(rations::schema::FieldType::Text)
        );
    }

    #[tokio::test]
    async fn undoing_a_create_follows_the_table_and_tells_what_is_left() {
        use crate::router::{Router, RouterConfig};
        use crate::slots::SlotTable;

        // Nobody listens at the address of partition 1.
        let pods = vec![vec!["127.0.0.1:1".to_owned()]; 2];
        let mut config = RouterConfig::new(0, pods.clone());
        config.retry_delay = Duration::from_millis(1);
        let router = Arc::new(Router::new(config).unwrap());
        let node = Arc::new(node().with_router(Arc::clone(&router)));
        let idx = def("FT.CREATE idx PREFIX 1 p: SCHEMA a TAG");
        create_local(&node, &idx).unwrap();

        // The table changes after the undo chose the one it uses.
        let route = node.route();
        let slots = (0..crate::slots::SLOTS).map(|slot| slot % 2).collect();
        let next = SlotTable::new(router.table().version() + 1, slots, pods).unwrap();
        assert!(router.set_table(next).unwrap());
        assert!(undo_create(&node, &route, vec![0], b"idx").await);
        assert!(definitions(&node).unwrap().is_empty());
        // Nothing to drop is as good as dropped.
        assert!(undo_create(&node, &node.route(), vec![0], b"idx").await);

        // A partition that cannot be reached may keep it; the others do not.
        create_local(&node, &idx).unwrap();
        assert!(!undo_create(&node, &node.route(), vec![1, 0], b"idx").await);
        assert!(definitions(&node).unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_local_index_write_is_not_sent_again_when_the_table_changes_during_it() {
        use crate::acks::{AckConfig, AckLevel};
        use crate::router::{Router, RouterConfig};
        use crate::slots::SlotTable;

        let pods = vec![vec!["127.0.0.1:1".to_owned()]];
        let router = Arc::new(Router::new(RouterConfig::new(0, pods.clone())).unwrap());
        let acks = AckConfig {
            default_acks: AckLevel::All,
            ..AckConfig::default()
        };
        let node = node()
            .with_ack_config(acks)
            .with_router(Arc::clone(&router));
        let node = Arc::new(node);
        for line in [
            "FT.CREATE idx PREFIX 1 p: SCHEMA a TAG",
            "FT.ALTER idx SCHEMA ADD b TAG",
            "FT.ALIASADD other idx",
        ] {
            let before = node.db.latest_lsn();
            let report = |applied| node.tracker.report("r", 1, applied, Default::default());
            report(before);
            // The write waits for the replica, which reports it only after the table has changed.
            let change = async {
                while node.db.latest_lsn() == before {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                let slots = vec![0; crate::slots::SLOTS as usize];
                let version = router.table().version() + 1;
                let next = SlotTable::new(version, slots, pods.clone()).unwrap();
                assert!(router.set_table(next).unwrap());
                report(u64::MAX);
            };
            let command = args(line);
            let both = async { tokio::join!(run(&node, &command), change) };
            let (reply, ()) = tokio::time::timeout(Duration::from_secs(20), both)
                .await
                .unwrap_or_else(|_| panic!("{line}: nothing was written"));
            assert_eq!(reply, Some(Reply::Simple("OK")), "{line}");
        }
        let defs = definitions(&node).unwrap();
        assert_eq!(defs.len(), 1);
        assert_eq!(defs[0].attributes.len(), 2);
        assert_eq!(alias_target(&node, "other").as_deref(), Some("idx"));
    }

    fn node() -> Node {
        Node::new(
            Database::new(Config {
                log_enabled: true,
                ..Config::default()
            }),
            "m",
        )
    }

    #[test]
    fn indexmissing_follows_the_spec() {
        let d = def(
            "FT.CREATE x SCHEMA t TAG indexmissing SORTABLE n NUMERIC INDEXMISSING x AS y TEXT INDEXMISSING INDEXMISSING p TAG",
        );
        let flags: Vec<bool> = d.attributes.iter().map(|a| a.indexmissing).collect();
        assert_eq!(flags, [true, true, true, false]);
        assert!(d.attributes[0].sortable);
        // It round-trips; a definition without it encodes as before T112, and reads back
        // without it.
        assert_eq!(decode("x", &encode(&d)).as_ref(), Some(&d));
        let plain = def("FT.CREATE x SCHEMA t TAG");
        let decoded = decode("x", &encode(&plain)).expect("decodes");
        assert!(!decoded.attributes[0].indexmissing);
        // After SORTABLE, UNF or NOINDEX it starts the next field, as in Redis.
        for line in [
            "FT.CREATE x SCHEMA t TAG SORTABLE INDEXMISSING",
            "FT.CREATE x SCHEMA n NUMERIC NOINDEX INDEXMISSING",
            "FT.CREATE x SCHEMA x TEXT SORTABLE UNF INDEXMISSING",
        ] {
            assert_eq!(
                error(line),
                "Field `INDEXMISSING` does not have a type",
                "{line}"
            );
        }
        // Not with NOINDEX: the text names the alias.
        assert_eq!(
            error("FT.CREATE x SCHEMA t AS u TAG INDEXMISSING SORTABLE NOINDEX"),
            "Field `u` cannot be defined with both `no_index` and `index_missing`"
        );
        // FT.INFO shows it last among the flags.
        match attribute(&d.attributes[0], false) {
            Reply::Array(items) => assert_eq!(
                items[items.len() - 2..],
                [
                    Reply::Status("SORTABLE".to_owned()),
                    Reply::Status("INDEXMISSING".to_owned())
                ]
            ),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn indexempty_follows_the_spec() {
        let d = def(
            "FT.CREATE x SCHEMA t TAG indexempty INDEXMISSING SORTABLE x TEXT INDEXEMPTY INDEXEMPTY z TAG INDEXEMPTY NOINDEX p TAG",
        );
        let flags: Vec<bool> = d.attributes.iter().map(|a| a.indexempty).collect();
        assert_eq!(flags, [true, true, true, false]);
        assert!(d.attributes[0].indexmissing && d.attributes[0].sortable);
        // A tag with it keeps its empty tags; a text field's whole value is its token anyway.
        let tag = d.attributes[0].library_tag().expect("a tag field");
        assert!(tag.keep_empty);
        assert!(
            !d.attributes[3]
                .library_tag()
                .expect("a tag field")
                .keep_empty
        );
        // It round-trips; a definition from before T113 reads back without it.
        assert_eq!(decode("x", &encode(&d)).as_ref(), Some(&d));
        let mut old = d.clone();
        for a in &mut old.attributes {
            a.indexempty = false;
        }
        let decoded = decode("x", &encode(&old)).expect("decodes");
        assert!(decoded.attributes.iter().all(|a| !a.indexempty));
        // After SORTABLE, UNF or NOINDEX, and on a NUMERIC, it starts the next field, as in Redis.
        for line in [
            "FT.CREATE x SCHEMA t TAG SORTABLE INDEXEMPTY",
            "FT.CREATE x SCHEMA x TEXT SORTABLE UNF INDEXEMPTY",
            "FT.CREATE x SCHEMA x TEXT NOINDEX INDEXEMPTY",
            "FT.CREATE x SCHEMA n NUMERIC INDEXEMPTY",
        ] {
            assert_eq!(
                error(line),
                "Field `INDEXEMPTY` does not have a type",
                "{line}"
            );
        }
        // FT.INFO shows it after NOINDEX and before INDEXMISSING, as Redis does.
        let shown = |a: &Attribute| match attribute(a, false) {
            Reply::Array(items) => items,
            other => panic!("{other:?}"),
        };
        let status = |s: &str| Reply::Status(s.to_owned());
        let t = shown(&d.attributes[0]);
        assert_eq!(
            t[t.len() - 3..],
            [
                status("SORTABLE"),
                status("INDEXEMPTY"),
                status("INDEXMISSING")
            ]
        );
        let z = shown(&d.attributes[2]);
        assert_eq!(z[z.len() - 2..], [status("NOINDEX"), status("INDEXEMPTY")]);
    }

    #[test]
    fn the_indexes_are_read_once_and_again_after_a_change_or_a_new_generation() {
        let node = node();
        assert!(cached(&node).unwrap().is_empty());
        create_local(&node, &def("FT.CREATE a PREFIX 1 a: SCHEMA f TAG")).unwrap();
        let first = cached(&node).unwrap();
        assert_eq!(first.len(), 1);
        // Nothing changed: the very same list comes back, not a new read.
        assert!(Arc::ptr_eq(&first, &cached(&node).unwrap()));
        create_local(&node, &def("FT.CREATE b PREFIX 1 b: SCHEMA f TAG")).unwrap();
        assert_eq!(cached(&node).unwrap().len(), 2);
        drop_local(&node, "a", false).unwrap();
        let names: Vec<_> = cached(&node)
            .unwrap()
            .iter()
            .map(|(d, _)| d.name.clone())
            .collect();
        assert_eq!(names, ["b"]);
        // A failed create changes nothing, and the cache is read again either way.
        assert!(create_local(&node, &def("FT.CREATE b PREFIX 1 c: SCHEMA f TAG")).is_err());
        assert_eq!(cached(&node).unwrap().len(), 1);
        // A change made behind the commands' back is seen once the generation moves on (a
        // failover), and at once when a collection is created or dropped through gRPC.
        node.db.drop_collection("b").unwrap();
        assert_eq!(cached(&node).unwrap().len(), 1, "still the old list");
        node.cluster.write().generation += 1;
        assert!(cached(&node).unwrap().is_empty());
        create_local(&node, &def("FT.CREATE d PREFIX 1 d: SCHEMA f TAG")).unwrap();
        assert_eq!(cached(&node).unwrap().len(), 1);
        node.db.drop_collection("d").unwrap();
        forget_indexes(&node);
        assert!(cached(&node).unwrap().is_empty());
        node.cluster.write().term += 1;
        create_local(&node, &def("FT.CREATE e PREFIX 1 e: SCHEMA f TAG")).unwrap();
        let before = cached(&node).unwrap();
        node.cluster.write().term += 1;
        assert!(
            !Arc::ptr_eq(&before, &cached(&node).unwrap()),
            "a new term reads again"
        );
    }

    #[test]
    fn a_create_that_fails_while_moving_leaves_the_partition_as_it_was() {
        // Room for the schema's `a` and one more field name, but the hash has five.
        let node = Node::new(
            Database::new(Config {
                log_enabled: true,
                max_field_names: 2,
                ..Config::default()
            }),
            "m",
        );
        let hashes = keys::open_hashes(&node).unwrap();
        let fields: Vec<_> = ["a", "b", "c", "d", "e"]
            .iter()
            .map(|n| (n.as_bytes().to_vec(), b"1".to_vec()))
            .collect();
        keys::store_plain_hash(&hashes, "p:1", &fields, None).unwrap();
        let idx = def("FT.CREATE idx PREFIX 1 p: SCHEMA a TAG");
        assert!(
            check_create(&node, &idx).is_ok(),
            "the check cannot see the name limit"
        );
        assert!(matches!(create_local(&node, &idx), Err(Reply::Error(_))));
        assert!(
            node.db.collection("idx").is_err(),
            "the half-built collection is dropped"
        );
        assert!(definitions(&node).unwrap().is_empty());
        assert!(
            node.db.collection(HASHES).unwrap().exists("p:1"),
            "the hash is still plain"
        );
        // A retry is not blocked by a leftover.
        assert!(
            matches!(create_local(&node, &idx), Err(Reply::Error(t)) if !String::from_utf8_lossy(&t).contains("exists"))
        );
    }

    #[test]
    fn a_partition_lists_the_live_tags_of_a_field() {
        let node = node();
        create_local(
            &node,
            &def("FT.CREATE t PREFIX 1 t: SCHEMA c TAG cs TAG CASESENSITIVE n NUMERIC"),
        )
        .unwrap();
        let mut legacy = def("FT.CREATE old PREFIX 1 o: SCHEMA c TAG");
        legacy.attributes[0].tokenized = false;
        create_local(&node, &legacy).unwrap();
        let tags = |line: &str| match execute_local(&node, &args(line)).0 {
            Reply::Array(items) => items
                .into_iter()
                .map(|item| match item {
                    Reply::Bulk(tag) => String::from_utf8(tag).unwrap(),
                    other => panic!("{other:?}"),
                })
                .collect::<Vec<_>>(),
            other => panic!("{line}: {other:?}"),
        };
        assert!(tags("FT._TAGVALS t c").is_empty());
        let t = node.db.collection("t").unwrap();
        t.insert("t:1", &[("c", b"Red, blue"), ("cs", b"Red,red")])
            .unwrap();
        t.insert("t:2", &[("c", b"RED,green"), ("cs", b"x")])
            .unwrap();
        t.insert_with_ttl("t:3", &[("c", b"zed")], Duration::ZERO)
            .unwrap();
        assert_eq!(tags("FT._TAGVALS t c"), ["blue", "green", "red"]);
        assert_eq!(tags("FT._TAGVALS t cs"), ["Red", "red", "x"]);
        // The last record holding a tag goes: so does the tag.
        assert!(t.delete("t:2"));
        assert_eq!(tags("FT._TAGVALS t c"), ["blue", "red"]);
        // An index created before T082 lists whole values, as it matches them.
        let old = node.db.collection("old").unwrap();
        old.insert("o:1", &[("c", b"A,b")]).unwrap();
        old.insert("o:2", &[("c", b"A,b")]).unwrap();
        old.insert("o:3", &[("c", b"c")]).unwrap();
        assert_eq!(tags("FT._TAGVALS old c"), ["A,b", "c"]);
        for (line, want) in [
            ("FT._TAGVALS t n", "Not a tag field"),
            ("FT._TAGVALS nope c", "nope: no such index"),
        ] {
            assert_eq!(
                execute_local(&node, &args(line)).0,
                Reply::error(want),
                "{line}"
            );
        }
    }

    /// The definition is gone from the database behind the commands' back, so what still answers
    /// has not read it there.
    #[test]
    fn searches_and_aggregations_use_the_definitions_held_in_memory() {
        let node = node();
        create_local(&node, &def("FT.CREATE a PREFIX 1 a: SCHEMA f TAG")).unwrap();
        assert_eq!(held(&node).unwrap().len(), 1);
        node.db.collection(INDEXES).unwrap().delete("a");
        assert!(definitions(&node).unwrap().is_empty());
        let lines = [
            "FT._DEF a",
            "FT._PARTS a *",
            "FT._STATS a *",
            "FT._APARTS a * GROUPBY 1 @f",
        ];
        for line in lines {
            let reply = execute_local(&node, &args(line)).0;
            assert!(matches!(reply, Reply::Bulk(_)), "{line}: {reply:?}");
        }
        let all = |node| execute_local(node, &args("FT._DEFS")).0;
        assert!(matches!(all(&node), Reply::Array(items) if items.len() == 2));
        forget_indexes(&node);
        for line in lines {
            let reply = execute_local(&node, &args(line)).0;
            assert!(matches!(reply, Reply::Error(_)), "{line}: {reply:?}");
        }
        assert_eq!(all(&node), Reply::Array(Vec::new()));
    }

    /// A search reads the definition from its bytes. What was found of the words of its synonym
    /// groups stays with it until the bytes are others.
    #[test]
    fn a_definition_read_twice_keeps_what_its_synonyms_looked_up() {
        let node = Node::new(Database::new(Default::default()), "p0".to_owned());
        let words = ["FT.CREATE", "ads", "SCHEMA", "title", "TEXT"];
        let words: Vec<Vec<u8>> = words.iter().map(|w| w.as_bytes().to_vec()).collect();
        create_local(&node, &parse_create(&words).unwrap()).unwrap();
        let group = |word: &str| vec![word.to_owned()];
        set_synonyms_local(&node, "ads", "g", group("car")).unwrap();
        let blob = encode(&definitions(&node).unwrap()[0]);
        let first = read_here(&node, "ads", &blob).unwrap();
        let again = read_here(&node, "ads", &blob).unwrap();
        assert!(first.synonyms.shares_lookups(&again.synonyms));
        set_synonyms_local(&node, "ads", "g", group("auto")).unwrap();
        let blob = encode(&definitions(&node).unwrap()[0]);
        let changed = read_here(&node, "ads", &blob).unwrap();
        assert!(!first.synonyms.shares_lookups(&changed.synonyms));
        assert_eq!(changed.synonyms.groups()[0].1, ["auto"]);
    }

    /// Nothing that a search kept of an index stays on the pod once the index is dropped: on the
    /// master that drops it, and on a replica that applies the drop from the log.
    #[test]
    fn a_dropped_index_leaves_no_definition_that_a_search_kept() {
        let node = Node::new(Database::new(Default::default()), "p0".to_owned());
        for line in [
            "FT.CREATE ads SCHEMA t TEXT",
            "FT.CREATE cars SCHEMA t TEXT",
        ] {
            create_local(&node, &def(line)).unwrap();
        }
        for found in definitions(&node).unwrap() {
            read_here(&node, &found.name, &encode(&found)).unwrap();
        }
        drop_local(&node, "ads", false).unwrap();
        assert_eq!(node.read_defs.lock().keys().collect::<Vec<_>>(), ["cars"]);
        // What a replica does after it applied a drop.
        rations::registry::drop_index(&node.db, "cars", false, HASHES, &mut |_| {}).unwrap();
        forget_dropped(&node);
        assert!(node.read_defs.lock().is_empty());
    }

    #[test]
    fn the_master_read_commands_return_names_and_definitions() {
        let node = node();
        create_local(&node, &def("FT.CREATE b PREFIX 1 b: SCHEMA f TAG")).unwrap();
        create_local(&node, &def("FT.CREATE a PREFIX 1 a: SCHEMA g NUMERIC")).unwrap();
        let (names, lsn) = execute_local(&node, &args("FT._LIST"));
        assert_eq!(
            (names, lsn),
            (Reply::Array(vec![Reply::text("a"), Reply::text("b")]), None)
        );
        let (found, _) = execute_local(&node, &args("FT._DEF a"));
        let Reply::Bulk(blob) = found else {
            panic!("{found:?}")
        };
        assert_eq!(
            decode("a", &blob).unwrap().attributes[0].kind,
            Kind::Numeric
        );
        assert!(
            matches!(execute_local(&node, &args("FT._DEF nope")).0, Reply::Error(t) if t == b"nope: no such index")
        );
        assert!(matches!(
            execute_local(&node, &args("FT._DEF")).0,
            Reply::Error(_)
        ));
        assert_eq!(
            execute_local(&node, &args("FT._COUNT a")).0,
            Reply::Integer(0)
        );
    }

    #[test]
    fn sizes_add_up_without_overflow() {
        let size = |data, index| Reply::Array(vec![Reply::Integer(data), Reply::Integer(index)]);
        let sum = |replies: &[Reply]| {
            let total = total_size(replies);
            (total.data_bytes, total.index_bytes)
        };
        assert_eq!(sum(&[size(1, 2), size(30, 40)]), (31, 42));
        let most = size(i64::MAX, 1);
        assert_eq!(sum(&[most.clone(), most.clone(), most]), (u64::MAX, 3));
        assert_eq!(sum(&[size(1, 2), size(-1, 2)]), (0, 0));
        assert_eq!(sum(&[size(1, 2), Reply::Integer(3)]), (0, 0));
    }

    /// The pod of a version without `FT._SIZE`: it is asked for a command that no version knows.
    struct Older(crate::pb::internal_client::InternalClient<tonic::transport::Channel>);

    #[tonic::async_trait]
    impl crate::pb::internal_server::Internal for Older {
        async fn forward(
            &self,
            mut request: Request<crate::pb::ForwardRequest>,
        ) -> Result<tonic::Response<crate::pb::ForwardReply>, Status> {
            let command = &mut request.get_mut().args[0];
            if command == b"FT._SIZE" {
                *command = b"FT._UNHEARDOF".to_vec();
            }
            self.0.clone().forward(request).await
        }

        async fn query_parts(
            &self,
            request: Request<crate::pb::PartsRequest>,
        ) -> Result<tonic::Response<crate::pb::PartsResponse>, Status> {
            self.0.clone().query_parts(request).await
        }
    }

    #[tokio::test]
    async fn an_older_partition_leaves_the_size_unknown() {
        use crate::pb::{internal_client, internal_server, GetIndexRequest};
        use crate::router::{Router, RouterConfig};
        use tokio::net::TcpListener;
        use tokio_stream::wrappers::TcpListenerStream;
        use tonic::transport::{Channel, Server};

        let bind = || TcpListener::bind("127.0.0.1:0");
        let (first, second, older) = (bind().await, bind().await, bind().await);
        let (first, second, older) = (first.unwrap(), second.unwrap(), older.unwrap());
        let address = |listener: &TcpListener| listener.local_addr().unwrap().to_string();
        let channel = Channel::from_shared(format!("http://{}", address(&second)));
        let behind = internal_client::InternalClient::new(channel.unwrap().connect_lazy());
        // The first pod reaches the second as if that were older; the second knows the command.
        let through = vec![vec![address(&first)], vec![address(&older)]];
        let direct = vec![vec![address(&first)], vec![address(&second)]];
        let service = internal_server::InternalServer::new(Older(behind));
        tokio::spawn(
            Server::builder()
                .add_service(service)
                .serve_with_incoming(TcpListenerStream::new(older)),
        );
        let mut nodes = Vec::new();
        for (partition, listener, pods) in [(0, first, through), (1, second, direct)] {
            let router = Router::new(RouterConfig::new(partition, pods)).unwrap();
            let node = Arc::new(node().with_router(Arc::new(router)));
            create_local(&node, &def("FT.CREATE idx PREFIX 1 p: SCHEMA a TAG")).unwrap();
            let docs = node.db.collection("idx").unwrap();
            for i in 0..5 {
                let key = format!("p:{partition}:{i}");
                store_hash(&docs, &key, &[(b"a".to_vec(), b"x".to_vec())], None).unwrap();
            }
            let serve = crate::serve(Arc::clone(&node), listener, std::future::pending());
            tokio::spawn(serve);
            nodes.push(node);
        }
        let get = |node| {
            let name = "idx".to_owned();
            crate::typed::indexes::get(node, GetIndexRequest { name })
        };
        let info = get(&nodes[0]).await.unwrap();
        assert_eq!(
            (info.num_docs, info.data_bytes, info.index_bytes),
            (10, 0, 0)
        );
        let info = get(&nodes[1]).await.unwrap();
        assert_eq!(info.num_docs, 10);
        assert!(info.data_bytes > 0 && info.index_bytes > 0, "{info:?}");
    }

    #[test]
    fn alias_commands_check_their_arguments() {
        let parse = |op: &str, line: &str| parse_alias(op, &args(line));
        assert_eq!(
            parse("aliasadd", "FT.ALIASADD a idx").unwrap(),
            ("a".to_owned(), Some("idx".to_owned()))
        );
        assert_eq!(
            parse("aliasdel", "FT.ALIASDEL a").unwrap(),
            ("a".to_owned(), None)
        );
        for (op, line) in [
            ("aliasadd", "FT.ALIASADD a"),
            ("aliasupdate", "FT.ALIASUPDATE a b c"),
            ("aliasdel", "FT.ALIASDEL a b"),
            ("aliasdel", "FT.ALIASDEL"),
        ] {
            let Err(Reply::Error(text)) = parse(op, line) else {
                panic!("{line}: expected an error");
            };
            assert!(
                String::from_utf8(text)
                    .unwrap()
                    .contains("wrong number of arguments"),
                "{line}"
            );
        }
    }

    #[test]
    fn alter_parses_its_fields_and_refuses_the_rest() {
        let ok = |line: &str| parse_alter(&args(line)).unwrap_or_else(|e| panic!("{line}: {e:?}"));
        let (name, added) = ok("FT.ALTER idx SCHEMA ADD a TAG SORTABLE b AS c NUMERIC");
        assert_eq!(name, "idx");
        assert_eq!(
            added.iter().map(|a| a.alias.as_str()).collect::<Vec<_>>(),
            ["a", "c"]
        );
        // `SKIPINITIALSCAN` is accepted in any case and changes nothing; so are the words.
        assert_eq!(
            ok("ft.alter idx skipinitialscan schema add a tag").1,
            ok("FT.ALTER idx SCHEMA ADD a TAG").1
        );
        let error = |line: &str| match parse_alter(&args(line)).map_err(Reply::from) {
            Err(Reply::Error(text)) => String::from_utf8(text).unwrap(),
            other => panic!("{line}: expected an error, got {other:?}"),
        };
        assert_eq!(error("FT.ALTER idx SCHEMA a TAG"), "Unknown argument `a`");
        assert_eq!(error("FT.ALTER idx a"), "Unknown argument `a`");
        assert_eq!(error("FT.ALTER idx"), "Fields arguments are missing");
        assert_eq!(
            error("FT.ALTER idx SCHEMA ADD"),
            "Fields arguments are missing"
        );
        assert!(error("FT.ALTER idx SCHEMA ADD a GEO").contains("not supported"));
    }

    #[test]
    fn an_index_moves_existing_hashes_in_keeps_their_expiry_and_gives_them_back() {
        let node = node();
        let plain = |key: &str, ttl: Option<u64>| {
            let hashes = keys::open_hashes(&node).unwrap();
            let fields = vec![
                (b"a".to_vec(), b"1".to_vec()),
                (b"b".to_vec(), b"x".to_vec()),
            ];
            keys::store_plain_hash(&hashes, key, &fields, ttl.map(Duration::from_secs)).unwrap();
        };
        plain("p:1", Some(100));
        plain("p:2", None);
        plain("other:1", None);
        let idx = def("FT.CREATE idx PREFIX 1 p: SCHEMA a NUMERIC b TAG");
        check_create(&node, &idx).unwrap();
        assert!(
            node.db.collection("idx").is_err(),
            "a check creates nothing"
        );
        create_local(&node, &idx).unwrap();
        let collection = node.db.collection("idx").unwrap();
        assert_eq!(collection.len(), 2);
        assert!(collection
            .ttl("p:1")
            .flatten()
            .is_some_and(|d| d.as_secs() > 90));
        assert_eq!(collection.ttl("p:2"), Some(None));
        let hashes = node.db.collection(HASHES).unwrap();
        assert!(!hashes.exists("p:1") && !hashes.exists("p:2") && hashes.exists("other:1"));
        assert_eq!(count_local(&node, "idx").unwrap(), 2);
        assert_eq!(definitions(&node).unwrap(), vec![idx.clone()]);
        // A second index with the same name is refused; one with an overlapping prefix is not
        // (T171).
        assert!(
            matches!(check_create(&node, &idx), Err(Reply::Error(t)) if t == b"Index already exists")
        );
        let overlapping = def("FT.CREATE other PREFIX 1 p:x SCHEMA a TAG");
        check_create(&node, &overlapping).unwrap();
        // Dropping gives the hashes back, expiry included.
        drop_local(&node, "idx", false).unwrap();
        assert!(node.db.collection("idx").is_err());
        assert!(definitions(&node).unwrap().is_empty());
        let hashes = node.db.collection(HASHES).unwrap();
        assert!(hashes.exists("p:1") && hashes.exists("p:2"));
        assert!(hashes
            .ttl("p:1")
            .flatten()
            .is_some_and(|d| d.as_secs() > 90));
        assert!(
            matches!(count_local(&node, "idx"), Err(Reply::Error(t)) if t == b"idx: no such index")
        );
        assert!(matches!(
            drop_local(&node, "idx", false),
            Err(Reply::Error(_))
        ));
    }

    #[test]
    fn dropping_with_dd_deletes_the_hashes() {
        let node = node();
        create_local(&node, &def("FT.CREATE idx PREFIX 1 p: SCHEMA a TAG")).unwrap();
        let collection = node.db.collection("idx").unwrap();
        collection.insert("p:1", &[("a", b"x")]).unwrap();
        drop_local(&node, "idx", true).unwrap();
        assert!(node.db.collection("idx").is_err());
        assert!(node
            .db
            .collection(HASHES)
            .map_or(true, |h| !h.exists("p:1")));
    }

    #[test]
    fn a_hash_that_cannot_be_indexed_stops_the_create_before_anything_changes() {
        let node = node();
        let hashes = keys::open_hashes(&node).unwrap();
        keys::store_plain_hash(
            &hashes,
            "p:1",
            &[(b"a".to_vec(), b"not a number".to_vec())],
            None,
        )
        .unwrap();
        let idx = def("FT.CREATE idx PREFIX 1 p: SCHEMA a NUMERIC");
        for result in [
            check_create(&node, &idx),
            create_local(&node, &idx).map(|_| ()),
        ] {
            assert!(
                matches!(&result, Err(Reply::Error(t)) if String::from_utf8_lossy(t).contains("p:1")),
                "{result:?}"
            );
        }
        assert!(node.db.collection("idx").is_err());
        assert!(definitions(&node).unwrap().is_empty());
        assert!(node.db.collection(HASHES).unwrap().exists("p:1"));
    }

    #[test]
    fn an_index_cannot_take_the_name_of_a_collection() {
        let node = node();
        node.db.create_collection("taken", Schema::new()).unwrap();
        let idx = def("FT.CREATE taken PREFIX 1 p: SCHEMA a TAG");
        assert!(
            matches!(check_create(&node, &idx), Err(Reply::Error(t)) if String::from_utf8_lossy(&t).contains("already exists"))
        );
        for reserved in [HASHES, INDEXES, ALIASES] {
            let idx = def(&format!("FT.CREATE {reserved} PREFIX 1 p: SCHEMA a TAG"));
            assert!(check_create(&node, &idx).is_err(), "{reserved}");
        }
    }

    #[test]
    fn info_lists_the_flags_of_an_attribute_inline() {
        let d = def(
            "FT.CREATE idx PREFIX 1 p: SCHEMA a TAG SORTABLE n NUMERIC SORTABLE t TEXT NOINDEX",
        );
        let reply = render_info(&d, 7);
        let shown = keys::shown(&reply);
        let crate::pb::forward_reply::Kind::Array(list) = keys::to_client(&reply).kind.unwrap()
        else {
            panic!("not an array")
        };
        assert_eq!(list.items.len(), 68);
        assert!(
            shown.contains("+type +TAG +SEPARATOR +, +SORTABLE"),
            "{shown}"
        );
        assert!(shown.contains("+type +NUMERIC +SORTABLE +UNF"), "{shown}");
        assert!(shown.contains("+WEIGHT $1 +NOINDEX"), "{shown}");
        assert!(shown.contains("+num_docs :7"), "{shown}");
    }

    #[test]
    fn info_reports_the_default_score() {
        let shown = |line: &str| keys::shown(&render_info(&def(line), 0));
        assert!(shown("FT.CREATE idx SCORE 0.5 SCHEMA a TAG").contains("+default_score $0.5"));
        assert!(shown("FT.CREATE idx SCHEMA a TAG").contains("+default_score $1"));
    }

    #[test]
    fn nostem_and_the_stems_of_a_definition_are_stored_and_older_ones_do_not_stem() {
        let d = def("FT.CREATE x SCHEMA a TEXT b TEXT NOSTEM SORTABLE c TEXT NOINDEX n NUMERIC");
        let stems: Vec<(bool, bool)> = d.attributes.iter().map(|a| (a.nostem, a.stems)).collect();
        assert_eq!(
            stems,
            [(false, true), (true, false), (false, false), (false, false)]
        );
        assert_eq!(
            d.attributes[0].library_tag().map(|t| t.stem),
            Some(true),
            "a new TEXT stems"
        );
        assert_eq!(d.attributes[1].library_tag().map(|t| t.stem), Some(false));
        assert_eq!(decode("x", &encode(&d)).as_ref(), Some(&d));
        // `FT.INFO` lists NOSTEM among the field's flags.
        let shown = |a: &Attribute| format!("{:?}", attribute(a, false));
        assert!(shown(&d.attributes[1]).contains("NOSTEM"));
        assert!(!shown(&d.attributes[0]).contains("NOSTEM"));
        // The definition of T161 to T163 has bit 7 and not bits 16 and 17: words, not stems.
        let mut older = d.clone();
        older.attributes.iter_mut().for_each(|a| {
            a.nostem = false;
            a.stems = false;
        });
        let decoded = decode("x", &encode(&older)).expect("decodes");
        assert!(decoded.attributes[0].words && !decoded.attributes[0].stems);
        assert_eq!(
            decoded.attributes[0].library_tag().map(|t| t.stem),
            Some(false)
        );
        // The option is a TEXT's only, and a language is refused by name if there is none like it, also
        // without a TEXT. It is read in any case.
        for language in ["klingon", "Klingon", "standard", "keyword"] {
            assert_eq!(
                error(&format!("FT.CREATE x LANGUAGE {language} SCHEMA f TAG")),
                format!("ERR the language {language} is not supported by Rations")
            );
        }
        for (language, analyzer) in [("English", "english"), ("Spanish", "spanish")] {
            let line = format!("FT.CREATE x LANGUAGE {language} SCHEMA f TEXT g TEXT NOSTEM");
            let fields = parse_create(&args(&line)).unwrap().attributes;
            let analyzers: Vec<_> = fields.iter().map(Attribute::analyzer_name).collect();
            assert_eq!(analyzers, [Some(analyzer), Some("standard")]);
        }
        // A hash field that names the language of its record stays refused.
        assert!(error("FT.CREATE x LANGUAGE_FIELD l SCHEMA f TEXT").contains("LANGUAGE_FIELD"));
    }

    #[test]
    fn withsuffixtrie_is_stored_and_shown_and_changes_nothing_else() {
        let d =
            def("FT.CREATE x SCHEMA a TEXT WITHSUFFIXTRIE t TAG WITHSUFFIXTRIE SORTABLE b TEXT");
        let flags: Vec<bool> = d.attributes.iter().map(|a| a.suffixtrie).collect();
        assert_eq!(flags, [true, true, false]);
        assert_eq!(decode("x", &encode(&d)).as_ref(), Some(&d));
        let shown = |a: &Attribute| format!("{:?}", attribute(a, false));
        assert!(shown(&d.attributes[0]).contains("WITHSUFFIXTRIE"));
        assert!(!shown(&d.attributes[2]).contains("WITHSUFFIXTRIE"));
        // A definition from before has bit 18 clear.
        assert!(decode("x", &encode(&def("FT.CREATE x SCHEMA a TEXT")))
            .is_some_and(|d| !d.attributes[0].suffixtrie));
        // The option is not a number's.
        assert!(parse_create(&args("FT.CREATE x SCHEMA n NUMERIC WITHSUFFIXTRIE")).is_err());
    }

    #[test]
    fn storage_options_are_accepted_kept_and_reported() {
        // Any order, repeated, in any case, between the other options (T158).
        let d = def(
            "FT.CREATE idx nofreqs ON HASH NOOFFSETS PREFIX 1 p: MAXTEXTFIELDS NOFREQS nohl SCHEMA a TAG",
        );
        assert_eq!(d.options, 1 | 2 | 4 | 16);
        assert_eq!(def("FT.CREATE idx SCHEMA a TAG").options, 0);
        assert_eq!(def("FT.CREATE idx NOFIELDS SCHEMA a TAG").options, 8);
        // With and without a score, the definition decodes as written; an older one has none.
        for line in [
            "FT.CREATE idx NOHL SCHEMA a TAG",
            "FT.CREATE idx SCORE 0.5 NOHL NOFIELDS SCHEMA a TAG",
            "FT.CREATE idx SCORE 0.5 SCHEMA a TAG",
        ] {
            let d = def(line);
            assert_eq!(decode("idx", &encode(&d)), Some(d), "{line}");
        }
        let plain = def("FT.CREATE idx SCHEMA a TAG");
        assert_eq!(
            encode(&plain),
            encode(&IndexDef {
                options: 0,
                ..plain.clone()
            })
        );
        // `FT.INFO` lists them in one order, whatever the order given.
        let render = |line: &str| keys::shown(&info_for(&def(line), 0, false));
        assert!(render("FT.CREATE idx NOFREQS NOOFFSETS SCHEMA a TAG")
            .contains("+index_options [ +NOOFFSETS +NOFREQS ]"));
        assert!(render("FT.CREATE idx SCHEMA a TAG").contains("+index_options [  ]"));
    }
}

//! Key commands: hashes, expiry, `DEL`/`EXISTS`.
//!
//! Every key command runs on the master of its key's partition, under a per-key lock, so
//! read-modify-write commands (`HINCRBY`) are atomic and a key is never a hash and a
//! suggestion dictionary at once. A pod that does not own the key forwards the command
//! (internal `Forward`); multi-key commands are split by partition and their replies
//! merged.
//!
//! Storage: a hash (with no index, T071) is a record of `__rations_hashes` whose fields are kept
//! together, in insertion order, in one encoded value: field names may be any
//! bytes and never use the database's field-name table.

use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use rations::collection::{Collection, RecordInput};
use rations::hash::Hashes;
use rations::schema::Schema;
use tonic::{Request, Status};

use super::index::{self, IndexDef};
use super::many;
use super::reply::Reply;
use super::Access;
use crate::acks::AckLevel;
use crate::call_limit::Place;
use crate::gate::{Pass, Touches};
use crate::pb;
use crate::reserved::{ALIASES, COPY_MARKS, HASHES, INDEXES};
use crate::route::{one_table, Route};
use crate::router::Target;
use crate::service::{blocking, blocking_indexed};
use crate::Node;

/// Whether `name` is one of the collections the server keeps its keys in.
pub fn is_reserved(name: &str) -> bool {
    name == HASHES
        || name == INDEXES
        || name == ALIASES
        || name == super::suggest::SUGGESTIONS
        || name == super::suggest::DICTS
        || name.starts_with(COPY_MARKS)
}

/// How a key command is routed.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Shape {
    /// One key, `args[1]`.
    Single,
    /// Keys `args[1..]`, replies merged: the integers summed (`DEL`, `EXISTS`).
    Keys,
    /// Keys each followed by its fields ([`super::many`]).
    Entries,
}

/// `(arity, access, shape)`: the arity as Redis declares it (a positive one is exact, a negative
/// one a minimum) and what the command does to the data.
fn spec(name: &str) -> Option<(i32, Access, Shape)> {
    use Access::{Add, Keep, Read};
    use Shape::*;
    Some(match name {
        // Suggestion dictionaries (T169): Redis's arities; SUGADD and SUGGET also have a
        // largest one, checked by the command.
        "ft.sugadd" => (-4, Add, Single),
        "ft.sugget" => (-3, Read, Single),
        "ft.sugdel" => (3, Keep, Single),
        "ft.suglen" => (2, Read, Single),
        "hset" | "hmset" => (-4, Add, Single),
        many::NAME => (-1, Add, Entries),
        "hsetnx" => (4, Add, Single),
        "hget" => (3, Read, Single),
        "hmget" => (-3, Read, Single),
        "hgetall" | "hkeys" | "hvals" | "hlen" => (2, Read, Single),
        "hdel" => (-3, Keep, Single),
        "hexists" => (3, Read, Single),
        "hincrby" | "hincrbyfloat" => (4, Add, Single),
        "hstrlen" => (3, Read, Single),
        "hrandfield" => (-2, Read, Single),
        "hscan" => (-3, Read, Single),
        "ttl" | "pttl" => (2, Read, Single),
        "persist" => (2, Keep, Single),
        "expire" | "expireat" => (3, Keep, Single),
        "del" => (-2, Keep, Keys),
        "exists" => (-2, Read, Keys),
        _ => return None,
    })
}

fn arity_error(name: &str) -> Reply {
    Reply::err(format!("wrong number of arguments for '{name}' command"))
}

/// What a request is, once its argument count is right: what it does to the data and how its keys
/// are laid out. `None` if it is no key command; `Some(Err(..))` with Redis's arity error if the
/// argument count is wrong. Used for client requests and for commands forwarded by other pods.
pub(crate) fn classify(args: &[Vec<u8>]) -> Option<Result<(Access, Shape), Reply>> {
    let name = String::from_utf8_lossy(args.first()?).to_ascii_lowercase();
    let (arity, access, shape) = spec(&name)?;
    let n = args.len() as i32;
    if (arity > 0 && n != arity) || (arity < 0 && n < -arity) {
        return Some(Err(arity_error(&name)));
    }
    if matches!(name.as_str(), "hset" | "hmset") && !(args.len() - 2).is_multiple_of(2) {
        return Some(Err(arity_error(&name)));
    }
    if shape == Shape::Entries && many::entries(args).is_none() {
        return Some(Err(arity_error(&name)));
    }
    Some(Ok((access, shape)))
}

/// Checks a command forwarded by another pod: what it does to the data, or why it is refused. Every
/// key must belong to this pod's partition ([`Router::check_keys`](crate::Router)).
pub(crate) fn forwarded(node: &Node, args: &[Vec<u8>]) -> Result<Access, Status> {
    let name = args
        .first()
        .map(|n| String::from_utf8_lossy(n).to_ascii_lowercase());
    // `KEYS` reads this partition's own keys only.
    if matches!(name.as_deref(), Some("_keys")) {
        return Ok(Access::Read);
    }
    let access = match classify(args) {
        Some(Ok((access, _))) => access,
        Some(Err(_)) => return Err(Status::invalid_argument("wrong number of arguments")),
        None => return Err(Status::invalid_argument("not a key command")),
    };
    if let Some(router) = node.router.as_ref() {
        let keys = command_keys(args)
            .into_iter()
            .map(std::str::from_utf8)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| Status::invalid_argument("keys must be valid UTF-8"))?;
        router.check_keys(keys)?;
    }
    Ok(access)
}

/// Runs a key command and returns its reply, or `None` if `args` is not a key command.
pub(crate) async fn run(node: &Arc<Node>, args: &[Vec<u8>]) -> Option<Reply> {
    if let Some(reply) = super::scan::run(node, args).await {
        return Some(reply);
    }
    let (access, shape) = match classify(args)? {
        Ok(found) => found,
        Err(reply) => return Some(reply),
    };
    Some(match shape {
        Shape::Single => single(node, args, access).await,
        Shape::Keys => multi(node, args, access).await,
        Shape::Entries => many::route(node, args).await,
    })
}

/// Runs a command whose keys all belong to one partition (`args[1]`'s): here, or on that
/// partition's master.
async fn single(node: &Arc<Node>, args: &[Vec<u8>], access: Access) -> Reply {
    let Ok(key) = std::str::from_utf8(&args[1]) else {
        return not_utf8();
    };
    one_table(node, |route| async move {
        route_to(node, &route, route.partition_of(key), args.to_vec(), access).await
    })
    .await
}

/// The partition of `key`, or the error for a key that is not UTF-8.
pub(crate) fn partition_of(route: &Route, key: &[u8]) -> Result<u32, Reply> {
    let key = std::str::from_utf8(key).map_err(|_| not_utf8())?;
    Ok(route.partition_of(key))
}

/// Runs a command on `partition`'s master: here, or forwarded there. A read is answered by a replica
/// that had caught up if the partition has no master ([`Router::read`](crate::Router)).
pub(crate) async fn route_to(
    node: &Arc<Node>,
    route: &Route,
    partition: u32,
    args: Vec<Vec<u8>>,
    access: Access,
) -> Reply {
    let writes = access.writes();
    let Some(router) = node.router.as_ref() else {
        return local(node, args, access, false)
            .await
            .unwrap_or_else(|status| status_reply(&status, writes));
    };
    let here = if writes {
        node.check_writable().is_ok()
    } else {
        node.check_read(false).is_ok()
    };
    if partition == router.partition() && here {
        let run = async {
            router.check_route(route)?;
            // `KEYS` is over all keys.
            let all = args[0].eq_ignore_ascii_case(b"_keys");
            let _reading = match all {
                true => Some(node.reading().await?),
                false => None,
            };
            // Only a partition that may be giving slots away needs to know which keys were read.
            let read = (!writes && !all && route.has_waiting()).then(|| args.clone());
            let reply = local(node, args, access, false).await?;
            if !writes {
                let keys: Option<Vec<&str>> = read.as_ref().map(|args| {
                    let keys = command_keys(args).into_iter();
                    keys.flat_map(std::str::from_utf8).collect()
                });
                router.recheck_route(route, keys.as_deref()).await?;
            }
            Ok(reply)
        };
        return run.await.unwrap_or_else(|status: Status| {
            status_reply(&route.refused(&status).unwrap_or(status), writes)
        });
    }
    // Kept to rebuild the reply's shape when it comes back.
    let command = (args.len() == 4).then(|| args.clone());
    let message = pb::ForwardRequest { args };
    let forward = |channel, no_master| {
        let mut forward = Request::new(message.clone());
        route.mark_read(&mut forward, no_master);
        async move {
            pb::internal_client::InternalClient::new(channel)
                .max_decoding_message_size(crate::router::MAX_INTERNAL_MESSAGE_BYTES)
                .forward(forward)
                .await
        }
    };
    let reply = if writes {
        let write = |channel| forward(channel, false);
        router
            .call(route, partition, Target::Master, false, write)
            .await
    } else {
        router.read(route, partition, forward).await
    };
    match reply {
        Ok(reply) => {
            let reply = from_proto(reply.into_inner());
            match &command {
                Some(args) => reshape(args, reply),
                None => reply,
            }
        }
        Err(status) => status_reply(&status, writes),
    }
}

/// A key command split by partition: each part's partition, the positions of its keys in
/// the command, and its arguments.
pub(crate) type Parts = Vec<(u32, Vec<usize>, Vec<Vec<u8>>)>;

/// Splits a key command by the partitions of its keys (one part for a single-key command).
pub(crate) fn split(route: &Route, args: &[Vec<u8>]) -> Result<Parts, Reply> {
    let name = String::from_utf8_lossy(&args[0]).to_ascii_lowercase();
    let shape = spec(&name).map_or(Shape::Single, |s| s.2);
    if shape == Shape::Single {
        return Ok(vec![(
            partition_of(route, &args[1])?,
            vec![0],
            args.to_vec(),
        )]);
    }
    let mut groups: Parts = Vec::new();
    for (position, key) in args[1..].iter().enumerate() {
        let chunk = std::slice::from_ref(key);
        let partition = partition_of(route, key)?;
        match groups.iter_mut().find(|(p, _, _)| *p == partition) {
            Some((_, positions, part)) => {
                positions.push(position);
                part.extend_from_slice(chunk);
            }
            None => groups.push((
                partition,
                vec![position],
                [vec![args[0].clone()], chunk.to_vec()].concat(),
            )),
        }
    }
    Ok(groups)
}

/// The reply of a key command from its parts' replies (in the order of [`split`]'s parts):
/// the first error, or the integers summed.
pub(crate) fn merge(args: &[Vec<u8>], replies: Vec<Reply>) -> Reply {
    let name = String::from_utf8_lossy(&args[0]).to_ascii_lowercase();
    if spec(&name).map_or(Shape::Single, |s| s.2) == Shape::Single {
        return replies.into_iter().next().unwrap_or(Reply::Null);
    }
    if let Some(error) = replies.iter().find(|r| matches!(r, Reply::Error(_))) {
        return error.clone();
    }
    Reply::Integer(
        replies
            .iter()
            .map(|r| if let Reply::Integer(n) = r { *n } else { 0 })
            .sum(),
    )
}

/// Splits a multi-key command by partition, runs the parts, and merges their replies. The keys of a
/// part that was refused because the slot table is old are placed again, once; the other parts are
/// done.
async fn multi(node: &Arc<Node>, args: &[Vec<u8>], access: Access) -> Reply {
    let route = node.route();
    let parts = match split(&route, args) {
        Ok(parts) => parts,
        Err(reply) => return reply,
    };
    let (mut replies, refused) = run_parts(node, &route, parts, access).await;
    if let Some(next) = node.newer_route(&route).await {
        let mut left = vec![args[0].clone()];
        for (part, _) in refused {
            left.extend(part.into_iter().skip(1));
        }
        let parts = match split(&next, &left) {
            Ok(parts) => parts,
            Err(reply) => return reply,
        };
        let (more, refused) = run_parts(node, &next, parts, access).await;
        replies.extend(more);
        replies.extend(refused.into_iter().map(|(_, reply)| reply));
    } else {
        replies.extend(refused.into_iter().map(|(_, reply)| reply));
    }
    merge(args, replies)
}

/// The arguments of a part whose partition refused the slot table, and its error.
type Refused = (Vec<Vec<u8>>, Reply);

/// Runs the parts of a command side by side: the replies, and the parts that were refused because
/// `route` is old.
async fn run_parts(
    node: &Arc<Node>,
    route: &Route,
    parts: Parts,
    access: Access,
) -> (Vec<Reply>, Vec<Refused>) {
    let calls = parts.into_iter().map(|(partition, _, args)| async move {
        let part = route.part();
        let reply = route_to(node, &part, partition, args.clone(), access).await;
        (args, reply, part)
    });
    let (mut replies, mut refused) = (Vec::new(), Vec::new());
    for (args, reply, part) in futures::future::join_all(calls).await {
        route.note(&part);
        if part.is_stale() {
            refused.push((args, reply));
        } else {
            replies.push(reply);
        }
    }
    (replies, refused)
}

fn not_utf8() -> Reply {
    Reply::err("Rations needs keys to be valid UTF-8")
}

/// Starts the error reply of a nearly full partition ([`Node::check_room`]); `typed::status_of`
/// takes it off again.
pub(crate) const FULL: &str = "OOM ";

/// The code of a failed call: the status's own, except where tonic reports a deadline or a broken
/// connection as another one. A pod's own `INTERNAL` comes without a source and stays.
pub(crate) fn code_of(status: &Status) -> tonic::Code {
    use std::error::Error as _;
    use tonic::Code;
    // The texts of tonic for a connection that broke, where it attaches no source.
    const BROKEN: [&str; 6] = [
        "transport error",
        "h2 protocol error",
        "operation was canceled",
        "connection",
        "Unexpected EOF decoding stream",
        "Missing response message",
    ];
    let broken =
        || status.source().is_some() || BROKEN.iter().any(|t| status.message().starts_with(t));
    match status.code() {
        Code::Cancelled if status.message() == "Timeout expired" => Code::DeadlineExceeded,
        Code::Unknown | Code::Cancelled | Code::Internal if broken() => Code::Unavailable,
        code => code,
    }
}

/// A gRPC failure (no master, failover, …) as a Redis error. A write refused by a replica is
/// `READONLY`, as Redis says it; a refused read is a plain error.
pub(crate) fn status_reply(status: &Status, writes: bool) -> Reply {
    if writes
        && status.code() == tonic::Code::FailedPrecondition
        && status.message().contains("takes no writes")
    {
        return Reply::error("READONLY You can't write against a read only replica.");
    }
    // A partition that is failing over or cannot be reached, a call that ran out of time or a
    // partition that is nearly full keeps its meaning for the typed calls (`typed::status_of`).
    match code_of(status) {
        tonic::Code::Unavailable => Reply::error(format!("TRYAGAIN {}", status.message())),
        tonic::Code::DeadlineExceeded => Reply::error(format!("TIMEOUT {}", status.message())),
        tonic::Code::ResourceExhausted => Reply::error(format!("{FULL}{}", status.message())),
        _ => Reply::err(status.message().to_owned()),
    }
}

/// Runs a command on this node's database: writes only on a master, with the node's acks. Reads too,
/// as a replica may be behind, unless it answers in place of the master (`replica_ok`,
/// [`Node::stand_in`]).
pub(crate) async fn local(
    node: &Arc<Node>,
    args: Vec<Vec<u8>>,
    access: Access,
    replica_ok: bool,
) -> Result<Reply, Status> {
    if !access.writes() {
        node.check_read(replica_ok)?;
        let db = Arc::clone(node);
        // `_KEYS` takes no index lock, so it answers during an index change.
        let unlocked = args
            .first()
            .is_some_and(|name| name.eq_ignore_ascii_case(b"_KEYS"));
        let read = move || Ok(execute(&db, &args, false).0);
        if unlocked {
            return blocking(read).await;
        }
        let ask_again = move |node: &Node| node.check_read(replica_ok);
        return blocking_indexed(node, ask_again, read).await;
    }
    let _writing = node.check_writable()?;
    access.check_room(node)?;
    let acks = node.acks.default_acks;
    if acks == AckLevel::All {
        node.check_min_insync()?;
    }
    let keys: Vec<&str> = command_keys(&args)
        .into_iter()
        // The command refuses any other key.
        .filter_map(|key| std::str::from_utf8(key).ok())
        .collect();
    let pass = node.admit(Touches::Keys(&keys)).await?;
    // In the next write round with the other callers' writes (T110), which tells the
    // replicas about them.
    let (mut replies, lsn) = queue_round(node, vec![args], pass)
        .await
        .map_err(|_| Status::internal("server task failed"))?;
    let reply = replies
        .pop()
        .unwrap_or_else(|| Reply::err("server task failed"));
    if let (AckLevel::All, Some(lsn)) = (acks, lsn) {
        node.wait_for_acks(lsn, node.acks.deadline(None)).await?;
    }
    Ok(reply)
}

/// Queues `batch` (write commands) for the node's next write round, at once: the answer
/// gives its replies and the LSN its writes reached, or an error if the round failed
/// (panicked).
fn queue_round(
    node: &Arc<Node>,
    batch: Vec<Vec<Vec<u8>>>,
    pass: Pass,
) -> tokio::sync::oneshot::Receiver<RunResult> {
    let (done, ran) = tokio::sync::oneshot::channel();
    if node.write_rounds.wait(batch, pass, done) {
        let db = Arc::clone(node);
        tokio::task::spawn_blocking(move || apply_rounds(&db));
    }
    ran
}

/// Most keys one write round writes, so that a round does not keep the queries waiting for
/// long; a round takes at least one connection's run, however long.
const MAX_ROUND: usize = 4 * 1024;

/// The replies to a run of write commands and the LSN its writes reached (`None`: no write).
type RunResult = (Vec<Reply>, Option<u64>);

/// A connection's run of write commands, waiting for the next round.
struct Waiting {
    batch: Vec<Vec<Vec<u8>>>,
    /// The keys its commands name: what it counts for in a round.
    keys: usize,
    /// The right to write them, until the round is over.
    _pass: Pass,
    /// The caller's place under the limit of calls: the run is applied even if the caller gives up.
    place: Place,
    done: tokio::sync::oneshot::Sender<RunResult>,
}

impl Waiting {
    fn new(
        batch: Vec<Vec<Vec<u8>>>,
        pass: Pass,
        done: tokio::sync::oneshot::Sender<RunResult>,
    ) -> Waiting {
        let keys = batch.iter().map(|args| command_keys(args).len().max(1));
        Waiting {
            keys: keys.sum(),
            _pass: pass,
            place: Place::current(),
            batch,
            done,
        }
    }
}

/// The write runs waiting for the next round, and whether a task is applying rounds.
#[derive(Default)]
struct RoundsState {
    waiting: Vec<Waiting>,
    applying: bool,
}

/// A node's write rounds (T110): the runs of pipelined write commands that connections wait
/// to have applied. One task at a time applies them, a round after another, until none is
/// waiting.
#[derive(Default)]
pub(crate) struct WriteRounds {
    state: Mutex<RoundsState>,
}

impl std::fmt::Debug for WriteRounds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteRounds").finish_non_exhaustive()
    }
}

impl WriteRounds {
    /// Queues `batch`, whose result goes to `done`. `true` if no task is applying rounds: the
    /// caller must then start one ([`apply_rounds`]).
    fn wait(
        &self,
        batch: Vec<Vec<Vec<u8>>>,
        pass: Pass,
        done: tokio::sync::oneshot::Sender<RunResult>,
    ) -> bool {
        let waiting = Waiting::new(batch, pass, done);
        let mut state = self.state.lock();
        state.waiting.push(waiting);
        !std::mem::replace(&mut state.applying, true)
    }

    /// The runs waiting now, oldest first, up to `budget` keys and as long as `admit`
    /// takes each (a run it refuses and those after it wait for the next round).
    fn late(&self, budget: usize, mut admit: impl FnMut(&[Vec<Vec<u8>>]) -> bool) -> Vec<Waiting> {
        let mut state = self.state.lock();
        let mut size = 0;
        let mut take = 0;
        for run in &state.waiting {
            if size + run.keys > budget || !admit(&run.batch) {
                break;
            }
            size += run.keys;
            take += 1;
        }
        state.waiting.drain(..take).collect()
    }

    /// Whether no run waits or is being applied: every run queued so far has been applied and
    /// the replicas were told about its writes (for a shutdown, which waits for the writes it
    /// admitted).
    pub(crate) fn idle(&self) -> bool {
        !self.state.lock().applying
    }

    /// The runs of the next round, oldest first; empty when none is waiting, and then no task
    /// is applying rounds any more.
    fn next_round(&self) -> Vec<Waiting> {
        let mut state = self.state.lock();
        let mut size = 0;
        let take = state
            .waiting
            .iter()
            .take_while(|w| {
                let first = size == 0;
                size += w.keys;
                first || size <= MAX_ROUND
            })
            .count();
        if take == 0 {
            state.applying = false;
        }
        state.waiting.drain(..take).collect()
    }
}

/// Applies the node's write rounds until none is waiting, and tells the replicas about each
/// round's writes. A command that panics fails alone ([`execute_run`]); a round that panics
/// otherwise answers none of its runs (their connections reply with an error), and the rounds
/// after it still run.
fn apply_rounds(node: &Node) {
    loop {
        let mut round = node.write_rounds.next_round();
        if round.is_empty() {
            return;
        }
        let ran = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            rations::lock::write_session(|| execute_round(node, &mut round))
        }));
        node.after_write();
        // Answered after the session ends, so the queries it held back go first.
        if let Ok(results) = ran {
            for (waiting, result) in round.into_iter().zip(results) {
                let Waiting { place, done, .. } = waiting;
                // Before the caller hears of the end, so that its next call finds the place free.
                drop(place);
                // A connection that went away takes no answer.
                let _ = done.send(result);
            }
        }
    }
}

/// Key locks a write round holds: their stripes, in order.
#[derive(Default)]
struct HeldKeys {
    stripes: Vec<usize>,
    guards: Vec<parking_lot::MutexGuard<'static, ()>>,
}

impl HeldKeys {
    /// Takes the locks of `keys`, waiting for them: only before the round touches a shard.
    fn lock<'a>(keys: impl Iterator<Item = &'a [u8]>) -> HeldKeys {
        let mut stripes: Vec<usize> = keys.map(stripe).collect();
        stripes.sort_unstable();
        stripes.dedup();
        let guards = stripes.iter().map(|&i| stripes_lock(i)).collect();
        HeldKeys { stripes, guards }
    }

    /// Takes the locks of `keys` that it does not hold yet if all are free now, without
    /// waiting (the round holds back queries by now); `false`, holding none of them, if not.
    fn try_lock<'a>(&mut self, keys: impl Iterator<Item = &'a [u8]>) -> bool {
        let mut new: Vec<usize> = keys
            .map(stripe)
            .filter(|i| self.stripes.binary_search(i).is_err())
            .collect();
        new.sort_unstable();
        new.dedup();
        let mut taken = Vec::with_capacity(new.len());
        for &i in &new {
            match stripes()[i].try_lock() {
                Some(guard) => taken.push(guard),
                None => return false,
            }
        }
        self.guards.extend(taken);
        self.stripes.extend(new);
        self.stripes.sort_unstable();
        true
    }
}

/// The lock of stripe `i`, waited for.
fn stripes_lock(i: usize) -> parking_lot::MutexGuard<'static, ()> {
    stripes()[i].lock()
}

/// The striped locks that make each key's commands run one at a time on this node.
fn stripes() -> &'static [Mutex<()>] {
    static LOCKS: OnceLock<Vec<Mutex<()>>> = OnceLock::new();
    LOCKS.get_or_init(|| (0..1024).map(|_| Mutex::new(())).collect())
}

/// The stripe of `key`.
fn stripe(key: &[u8]) -> usize {
    // Not the low bits: the key's partition is `crc32 % P`, which for a power of two P would
    // leave a partition's keys only 1024 / P of the stripes.
    (crc32fast::hash(key) >> 16) as usize % stripes().len()
}

/// The collection of plain hashes, created if missing (only for writes).
#[cfg(test)]
pub(crate) fn open_hashes(node: &Node) -> Result<Collection, Reply> {
    node.db.collection(HASHES).or_else(|_| {
        node.db
            .create_collection(HASHES, Schema::new())
            .or_else(|_| node.db.collection(HASHES))
            .map_err(|e| Reply::err(e.to_string()))
    })
}

/// Writes `fields` as the plain hash `key`, keeping a TTL if given.
#[cfg(test)]
pub(crate) fn store_plain_hash(
    hashes: &Collection,
    key: &str,
    fields: &[Field],
    ttl: Option<Duration>,
) -> Result<Option<u64>, Reply> {
    rations::hash::store_plain(hashes, key, fields, ttl).map_err(Reply::from)
}

pub(crate) use rations::hash::{Field, Fields};

/// The reserved collections. A write creates them on first use (on the master, so the
/// creation is replicated and acknowledged like the write itself); a read only looks, so a
/// missing collection just means "no such key" and nothing is created on any pod.
struct Store {
    /// The hashes over the indexes and the plain collection.
    core: Hashes,
    /// The strings of the suggestion dictionaries (T169).
    suggestions: Option<Collection>,
    /// One record for each suggestion dictionary: the dictionary as a key (T180).
    dicts: Option<Collection>,
    lsn: Option<u64>,
}

impl Store {
    fn open(node: &Node, create: bool) -> Result<Store, Reply> {
        let get = |name: &str, schema: Schema| -> Result<Option<Collection>, Reply> {
            match node.db.collection(name) {
                Ok(c) => Ok(Some(c)),
                Err(_) if !create => Ok(None),
                Err(_) => match node.db.create_collection(name, schema) {
                    Ok(c) => Ok(Some(c)),
                    // Created meanwhile by another command.
                    Err(_) => node
                        .db
                        .collection(name)
                        .map(Some)
                        .map_err(|e| Reply::err(e.to_string())),
                },
            }
        };
        let indexes = index::cached(node)?;
        // A command names its keys, and runs only where these are: what it finds under them is right
        // also when it is about to be handed over. And what a write did not see, it would lose.
        let all = |found: Option<Collection>| found.map(|c| c.with_leaving());
        let hashes = all(get(HASHES, Schema::new())?);
        let suggestions = get(super::suggest::SUGGESTIONS, super::suggest::schema())?;
        Ok(Store {
            core: Hashes::new(hashes, indexes),
            suggestions: all(suggestions),
            dicts: all(get(super::suggest::DICTS, Schema::new())?),
            lsn: None,
        })
    }

    fn note(&mut self, lsn: Option<u64>) {
        self.lsn = self.lsn.max(lsn);
    }

    /// Whether `key` is a suggestion dictionary (T180).
    fn has_dict(&self, key: &str) -> bool {
        self.dicts.as_ref().is_some_and(|c| c.exists(key))
    }

    /// Fails with `WRONGTYPE` if `key` holds a hash: the check of the suggestion commands
    /// (T180).
    fn not_hash(&self, key: &str) -> Result<(), Reply> {
        if self.has_hash(key) {
            return Err(wrong_type());
        }
        Ok(())
    }

    /// The indexes whose prefixes cover `key`, with their collections, by name. A hash that
    /// passes the indexes' filters (T170) has a copy in each of them (T171).
    fn covering<'a, 'k>(
        &'a self,
        key: &'k str,
    ) -> impl Iterator<Item = &'a (IndexDef, Collection)> + use<'a, 'k> {
        self.core.covering(key)
    }

    /// The plain hashes, when a hash under `key` can be in them: no index covers its key, or
    /// every index that does has a `FILTER`, which the hash may fail (T170). An index without
    /// a filter holds every hash it covers.
    fn plain_for_covered(&self, key: &str) -> Option<&Collection> {
        self.core.plain_for_covered(key)
    }

    /// Where the hash under `key` is stored, if there is one: the first index (by name) that
    /// holds it, or the plain hashes (where the hash of a key no index covers, or that fails
    /// the `FILTER` of every index that does, lives).
    fn hash_home(&self, key: &str) -> Option<&Collection> {
        self.core.home(key)
    }

    /// Every collection that holds the key: the copies of the hash (T171), which an expiry
    /// change must reach all of, or the suggestion dictionary's.
    fn holders(&self, key: &str) -> Vec<Collection> {
        if let Some(dicts) = self.dicts.as_ref().filter(|c| c.exists(key)) {
            return vec![dicts.clone()];
        }
        self.covering(key)
            .map(|(_, c)| c)
            .chain(self.plain_for_covered(key))
            .filter(|c| c.exists(key))
            .cloned()
            .collect()
    }

    fn has_hash(&self, key: &str) -> bool {
        self.hash_home(key).is_some()
    }

    fn hash(&self, key: &str) -> Result<Option<Fields>, Reply> {
        if let Some(fields) = self.core.get(key)? {
            return Ok(Some(fields));
        }
        if self.has_dict(key) {
            return Err(wrong_type());
        }
        Ok(None)
    }

    /// The collection the key lives in, if any.
    fn holder(&self, key: &str) -> Option<&Collection> {
        self.hash_home(key)
            .or_else(|| self.dicts.as_ref().filter(|c| c.exists(key)))
    }

    fn delete(&mut self, key: &str) -> bool {
        let (hash, lsn_hash) = self.delete_hash(key);
        let (dict, lsn_dict) = self.delete_dict(key);
        self.note(lsn_hash);
        self.note(lsn_dict);
        hash || dict
    }

    /// Deletes the suggestion dictionary under `key` with its strings (T180).
    fn delete_dict(&self, key: &str) -> (bool, Option<u64>) {
        super::suggest::delete(self.dicts.as_ref(), self.suggestions.as_ref(), key)
    }

    /// Deletes the hash under `key`, wherever it is stored.
    fn delete_hash(&self, key: &str) -> (bool, Option<u64>) {
        self.core.delete(key)
    }

    /// Stores a hash's fields (keeping its expiry); no fields deletes the key, as in Redis.
    fn put_hash(&mut self, key: &str, fields: &[Field]) -> Result<(), Reply> {
        let lsn = self.core.put(key, fields)?;
        self.note(lsn);
        Ok(())
    }
}

fn wrong_type() -> Reply {
    Reply::error("WRONGTYPE Operation against a key holding the wrong kind of value")
}

/// Redis's `string2ll`: optional `-`, digits, no leading zero, fits an `i64`.
pub(super) fn parse_int(arg: &[u8]) -> Option<i64> {
    let text = std::str::from_utf8(arg).ok()?;
    let digits = text.strip_prefix('-').unwrap_or(text);
    if digits.is_empty()
        || !digits.bytes().all(|b| b.is_ascii_digit())
        || (digits.len() > 1 && digits.starts_with('0'))
        || text == "-0"
    {
        return None;
    }
    text.parse().ok()
}

fn not_integer() -> Reply {
    Reply::err("value is not an integer or out of range")
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// Runs one key command on this node's database under its key's lock. Returns the reply and
/// the newest LSN it wrote, if any.
/// The keys of a key command, by its shape.
pub(crate) fn command_keys(args: &[Vec<u8>]) -> Vec<&[u8]> {
    let name = String::from_utf8_lossy(&args[0]).to_ascii_lowercase();
    match spec(&name).map(|s| s.2) {
        Some(Shape::Keys) => args[1..].iter().map(Vec::as_slice).collect(),
        Some(Shape::Entries) => many::entries(args)
            .into_iter()
            .flatten()
            .map(|(key, _)| key)
            .collect(),
        _ => args.get(1).map(Vec::as_slice).into_iter().collect(),
    }
}

/// Takes the locks of `keys`' stripes, in ascending order so that two commands never wait for
/// each other's locks.
fn lock_keys<'a>(
    keys: impl Iterator<Item = &'a [u8]>,
) -> Vec<parking_lot::MutexGuard<'static, ()>> {
    let mut held: Vec<usize> = keys.map(stripe).collect();
    held.sort_unstable();
    held.dedup();
    held.iter().map(|&i| stripes()[i].lock()).collect()
}

fn execute(node: &Node, args: &[Vec<u8>], create: bool) -> (Reply, Option<u64>) {
    let name = String::from_utf8_lossy(&args[0]).to_ascii_lowercase();
    if name == "_keys" {
        let pattern = args.get(1).map_or(&[][..], Vec::as_slice);
        return (super::scan::keys_local(node, pattern), None);
    }
    // Index management waits for the commands running and holds new ones back meanwhile.
    let _index = node.index_lock.read_recursive();
    let _guards = lock_keys(command_keys(args).into_iter());
    let mut store = match Store::open(node, create) {
        Ok(store) => store,
        Err(reply) => return (reply, None),
    };
    let reply = match command(&mut store, &name, args) {
        Ok(reply) | Err(reply) => reply,
    };
    (reply, store.lsn)
}

/// `reply` to every command of `round`, none of which ran.
fn refused_runs(round: &[Waiting], reply: &Reply) -> Vec<RunResult> {
    let runs = round.iter();
    runs.map(|run| (vec![reply.clone(); run.batch.len()], None))
        .collect()
}

/// Runs a write round's runs of commands, in order, under the locks of all their keys, taken
/// before the first shard is touched (a write session may not wait for a key lock once it
/// holds back the queries of a shard). Then the runs that came meanwhile, while the round
/// waited for the queries in progress, join it if their key locks are free:
/// they are added to `round`. The result of each run, in order.
fn execute_round(node: &Node, round: &mut Vec<Waiting>) -> Vec<RunResult> {
    let _index = match node.locked_for_write(node.index_lock.try_read(), || node.index_lock.read())
    {
        Ok(locked) => locked,
        Err(refused) => return refused_runs(round, &status_reply(&refused, true)),
    };
    let mut held = HeldKeys::lock(
        round
            .iter()
            .flat_map(|run| run.batch.iter())
            .flat_map(|args| command_keys(args)),
    );
    let mut store = match Store::open(node, true) {
        Ok(store) => store,
        Err(reply) => return refused_runs(round, &reply),
    };
    let mut results: Vec<RunResult> = round
        .iter()
        .map(|run| execute_run(&mut store, &run.batch))
        .collect();
    let size = round.iter().map(|run| run.keys).sum::<usize>();
    let late = node
        .write_rounds
        .late(MAX_ROUND.saturating_sub(size), |batch| {
            held.try_lock(batch.iter().flat_map(|args| command_keys(args)))
        });
    results.extend(late.iter().map(|run| execute_run(&mut store, &run.batch)));
    round.extend(late);
    results
}

/// Runs one connection's run of commands: their replies and the newest LSN the run wrote.
/// A command that panics fails alone, with the reply it would get alone; the others still
/// run.
fn execute_run(store: &mut Store, batch: &[Vec<Vec<u8>>]) -> RunResult {
    run_commands(store, batch, command)
}

/// [`execute_run`], each command run by `run`.
fn run_commands(
    store: &mut Store,
    batch: &[Vec<Vec<u8>>],
    run: impl Fn(&mut Store, &str, &[Vec<u8>]) -> Result<Reply, Reply>,
) -> RunResult {
    // Only this run's writes: an `ALL` run waits for the acks of its own writes, not for
    // those of the runs before it in the round.
    store.lsn = None;
    let replies = batch
        .iter()
        .map(|args| {
            let name = String::from_utf8_lossy(&args[0]).to_ascii_lowercase();
            let ran = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                match run(&mut *store, &name, args) {
                    Ok(reply) | Err(reply) => reply,
                }
            }));
            ran.unwrap_or_else(|_| Reply::err("server task failed"))
        })
        .collect();
    (replies, store.lsn)
}

fn suggest_not_utf8() -> Reply {
    Reply::error("ERR a suggestion must be valid UTF-8")
}

/// `FT.SUGADD key string score [INCR] [PAYLOAD p]` (T169): the dictionary's size after it.
fn suggest_add(store: &mut Store, key: &str, args: &[Vec<u8>]) -> Result<Reply, Reply> {
    if args.len() > 7 {
        return Err(arity_error("ft.sugadd"));
    }
    let (mut incr, mut payload) = (false, None);
    let mut i = 4;
    while i < args.len() {
        let option = String::from_utf8_lossy(&args[i]);
        if option.eq_ignore_ascii_case("INCR") {
            incr = true;
        } else if option.eq_ignore_ascii_case("PAYLOAD") {
            let Some(value) = args.get(i + 1) else {
                return Err(Reply::error(
                    "Invalid payload: Expected an argument, but none provided",
                ));
            };
            payload = Some(value.as_slice());
            i += 1;
        } else {
            return Err(Reply::error(format!("Unknown argument `{option}`")));
        }
        i += 1;
    }
    let score = std::str::from_utf8(&args[3])
        .ok()
        .and_then(|t| t.parse::<f64>().ok())
        .filter(|s| !s.is_nan())
        .ok_or_else(|| Reply::error("ERR invalid score"))?;
    let text = std::str::from_utf8(&args[2]).map_err(|_| suggest_not_utf8())?;
    store.not_hash(key)?;
    let missing = || Reply::err("the suggestion collection is missing");
    let suggestions = store.suggestions.clone().ok_or_else(missing)?;
    let dicts = store.dicts.clone().ok_or_else(missing)?;
    let addition = super::suggest::Addition {
        text,
        score: score as f32,
        incr,
        payload,
    };
    let lsn = super::suggest::add(&dicts, &suggestions, key, &addition)?;
    store.note(lsn);
    Ok(Reply::Integer(
        super::suggest::size(Some(&suggestions), key)? as i64,
    ))
}

/// `FT.SUGGET key prefix [FUZZY] [MAX n] [WITHSCORES] [TRIM] [OPTIMIZE] [WITHPAYLOADS]` (T169).
fn suggest_get(store: &mut Store, key: &str, args: &[Vec<u8>]) -> Result<Reply, Reply> {
    if args.len() > 10 {
        return Err(arity_error("ft.sugget"));
    }
    if let Some(error) = super::suggest::check_prefix(&args[2]) {
        return Err(error.into());
    }
    let options = rations::wire::parse_get_options(&args[3..])?;
    store.not_hash(key)?;
    let prefix = String::from_utf8_lossy(&args[2]).into_owned();
    let folded: String = super::suggest::fold_prefix(&prefix);
    let found = if store.has_dict(key) {
        super::suggest::candidates(
            store.suggestions.as_ref(),
            key,
            (!options.fuzzy).then_some(folded.as_str()),
        )?
    } else {
        Vec::new()
    };
    let hits = super::suggest::rank(&prefix, found, &options)
        .ok_or_else(|| Reply::error("Invalid query"))?;
    let mut out = Vec::new();
    for hit in hits {
        out.push(Reply::Bulk(hit.text.into_bytes()));
        if options.with_scores {
            out.push(super::search::double_reply(f64::from(hit.score)));
        }
        if options.with_payloads {
            out.push(hit.payload.map_or(Reply::Null, Reply::Bulk));
        }
    }
    Ok(Reply::Array(out))
}

fn str_key(arg: &[u8]) -> Result<&str, Reply> {
    std::str::from_utf8(arg).map_err(|_| not_utf8())
}

/// The hashes of one command of [`super::many`], with the locks of their keys held.
fn hash_set_many(store: &mut Store, args: &[Vec<u8>]) -> Result<Reply, Reply> {
    let mut rejected: Vec<(usize, Reply)> = Vec::new();
    let mut positions = Vec::new();
    let mut keys = Vec::new();
    let mut fields: Vec<Vec<(&str, &[u8])>> = Vec::new();
    for (position, (key, words)) in many::entries(args)
        .unwrap_or_default()
        .into_iter()
        .enumerate()
    {
        let key = str_key(key)?;
        if store.has_dict(key) && !store.has_hash(key) {
            rejected.push((position, wrong_type()));
            continue;
        }
        let pairs = words
            .chunks(2)
            .map(|pair| match pair {
                [name, value] => std::str::from_utf8(name)
                    .map(|name| (name, value.as_slice()))
                    .map_err(|_| Reply::err("field names must be valid UTF-8")),
                _ => Err(arity_error(many::NAME)),
            })
            .collect::<Result<_, _>>()?;
        positions.push(position);
        keys.push(key);
        fields.push(pairs);
    }
    let entries: Vec<RecordInput<'_>> = keys
        .into_iter()
        .zip(fields.iter().map(Vec::as_slice))
        .collect();
    let outcome = store.core.hash_set_many(&entries);
    store.note(outcome.lsn);
    rejected.extend(
        outcome
            .rejected
            .into_iter()
            .map(|(i, error)| (positions[i], Reply::from(error))),
    );
    rejected.sort_unstable_by_key(|&(position, _)| position);
    Ok(many::Outcome {
        written: outcome.written as u64,
        new_fields: outcome.new_fields as u64,
        rejected,
    }
    .into_reply())
}

/// The command itself, with the key's lock held.
fn command(store: &mut Store, name: &str, args: &[Vec<u8>]) -> Result<Reply, Reply> {
    if name == many::NAME {
        return hash_set_many(store, args);
    }
    let key = str_key(&args[1])?;
    Ok(match name {
        "hset" | "hmset" => {
            let mut fields = store.hash(key)?.unwrap_or_default();
            let mut added = 0;
            for pair in args[2..].chunks(2) {
                match fields.iter_mut().find(|(n, _)| *n == pair[0]) {
                    Some(field) => field.1 = pair[1].clone(),
                    None => {
                        fields.push((pair[0].clone(), pair[1].clone()));
                        added += 1;
                    }
                }
            }
            store.put_hash(key, &fields)?;
            if name == "hset" {
                Reply::Integer(added)
            } else {
                Reply::Simple("OK")
            }
        }
        "hsetnx" => {
            let mut fields = store.hash(key)?.unwrap_or_default();
            if fields.iter().any(|(n, _)| *n == args[2]) {
                Reply::Integer(0)
            } else {
                fields.push((args[2].clone(), args[3].clone()));
                store.put_hash(key, &fields)?;
                Reply::Integer(1)
            }
        }
        "hget" => store
            .hash(key)?
            .and_then(|f| f.into_iter().find(|(n, _)| *n == args[2]))
            .map_or(Reply::Null, |(_, v)| Reply::Bulk(v)),
        "hmget" => {
            let fields = store.hash(key)?.unwrap_or_default();
            Reply::Array(
                args[2..]
                    .iter()
                    .map(|name| {
                        fields
                            .iter()
                            .find(|(n, _)| n == name)
                            .map_or(Reply::Null, |(_, v)| Reply::Bulk(v.clone()))
                    })
                    .collect(),
            )
        }
        "hgetall" => Reply::Map(
            store
                .hash(key)?
                .unwrap_or_default()
                .into_iter()
                .map(|(n, v)| (Reply::Bulk(n), Reply::Bulk(v)))
                .collect(),
        ),
        "hkeys" => Reply::Array(
            store
                .hash(key)?
                .unwrap_or_default()
                .into_iter()
                .map(|(n, _)| Reply::Bulk(n))
                .collect(),
        ),
        "hvals" => Reply::Array(
            store
                .hash(key)?
                .unwrap_or_default()
                .into_iter()
                .map(|(_, v)| Reply::Bulk(v))
                .collect(),
        ),
        "hlen" => Reply::Integer(store.hash(key)?.map_or(0, |f| f.len() as i64)),
        "hexists" => Reply::Integer(i64::from(
            store
                .hash(key)?
                .is_some_and(|f| f.iter().any(|(n, _)| *n == args[2])),
        )),
        "hdel" => match store.hash(key)? {
            None => Reply::Integer(0),
            Some(mut fields) => {
                let before = fields.len();
                fields.retain(|(n, _)| !args[2..].contains(n));
                let removed = before - fields.len();
                if removed > 0 {
                    store.put_hash(key, &fields)?;
                }
                Reply::Integer(removed as i64)
            }
        },
        "hincrby" => {
            let by = parse_int(&args[3]).ok_or_else(not_integer)?;
            let mut fields = store.hash(key)?.unwrap_or_default();
            let index = match fields.iter().position(|(n, _)| *n == args[2]) {
                Some(i) => i,
                None => {
                    fields.push((args[2].clone(), b"0".to_vec()));
                    fields.len() - 1
                }
            };
            let current = parse_int(&fields[index].1)
                .ok_or_else(|| Reply::err("hash value is not an integer"))?;
            let next = current
                .checked_add(by)
                .ok_or_else(|| Reply::err("increment or decrement would overflow"))?;
            fields[index].1 = next.to_string().into_bytes();
            store.put_hash(key, &fields)?;
            Reply::Integer(next)
        }
        "hincrbyfloat" => {
            // Redis's order: the increment, then the key's type, then the stored value.
            let by = parse_float(&args[3]).ok_or_else(not_float)?;
            if !by.is_finite() {
                return Err(Reply::err("value is NaN or Infinity"));
            }
            let mut fields = store.hash(key)?.unwrap_or_default();
            let index = match fields.iter().position(|(n, _)| *n == args[2]) {
                Some(i) => i,
                None => {
                    fields.push((args[2].clone(), b"0".to_vec()));
                    fields.len() - 1
                }
            };
            let current = parse_float(&fields[index].1)
                .ok_or_else(|| Reply::err("hash value is not a float"))?;
            let next = current + by;
            if !next.is_finite() {
                return Err(Reply::err("increment would produce NaN or Infinity"));
            }
            // The text is also the canonical form of an indexed NUMERIC field (both are the
            // shortest f64 text), so the reply is what the field then holds.
            let text = float_text(next);
            fields[index].1 = text.clone().into_bytes();
            store.put_hash(key, &fields)?;
            Reply::Bulk(text.into_bytes())
        }
        "hstrlen" => Reply::Integer(
            store
                .hash(key)?
                .and_then(|f| f.into_iter().find(|(n, _)| *n == args[2]))
                .map_or(0, |(_, v)| v.len() as i64),
        ),
        "hrandfield" => return hrandfield(store, key, args),
        "hscan" => return hscan(store, key, args),
        "ft.sugadd" => return suggest_add(store, key, args),
        "ft.sugget" => return suggest_get(store, key, args),
        "ft.sugdel" => {
            let text = std::str::from_utf8(&args[2]).map_err(|_| suggest_not_utf8())?;
            store.not_hash(key)?;
            let (gone, lsn) = if store.has_dict(key) {
                super::suggest::remove(store.suggestions.as_ref(), key, text)
            } else {
                (false, None)
            };
            store.note(lsn);
            Reply::Integer(i64::from(gone))
        }
        "ft.suglen" => {
            store.not_hash(key)?;
            let size = if store.has_dict(key) {
                super::suggest::size(store.suggestions.as_ref(), key)?
            } else {
                0
            };
            Reply::Integer(size as i64)
        }
        "del" => {
            let mut deleted = 0;
            for k in &args[1..] {
                if store.delete(str_key(k)?) {
                    deleted += 1;
                }
            }
            Reply::Integer(deleted)
        }
        "exists" => {
            let mut found = 0;
            for k in &args[1..] {
                if store.holder(str_key(k)?).is_some() {
                    found += 1;
                }
            }
            Reply::Integer(found)
        }
        "ttl" | "pttl" => match store.holder(key).map(|c| c.ttl(key)) {
            None | Some(None) => Reply::Integer(-2),
            Some(Some(None)) => Reply::Integer(-1),
            Some(Some(Some(left))) => {
                let ms = left.as_millis() as i64;
                Reply::Integer(if name == "ttl" { (ms + 500) / 1000 } else { ms })
            }
        },
        "persist" => {
            let holders = store.holders(key);
            if holders.is_empty() {
                return Ok(Reply::Integer(0));
            }
            let mut changed = false;
            for collection in &holders {
                let (done, lsn) = collection.persist_lsn(key);
                changed |= done;
                store.note(lsn);
            }
            if changed && store.has_dict(key) {
                let lsn = super::suggest::mirror_expiry(store.suggestions.as_ref(), key, None);
                store.note(lsn);
            }
            Reply::Integer(i64::from(changed))
        }
        "expire" | "expireat" => return expire(store, name, key, args),
        _ => return Err(Reply::err(format!("unknown command '{name}'"))),
    })
}

/// A Unix time in milliseconds as a `SystemTime`, capped at the end of the year 9999,
/// which keeps the sum in range.
fn unix_time(ms: i64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(ms.clamp(0, 253_402_300_799_999) as u64)
}

/// The most fields a negative `HRANDFIELD` count may ask for (owner decision, §12).
const MAX_RANDOM_FIELDS: i64 = 1_000_000;

/// `HRANDFIELD key [count [WITHVALUES]]` (T115), in Redis 8.2.3's order: the count and its
/// range, the options, then the key. Without a count, one field (nil for a missing key); a
/// positive count gives distinct fields, at most all of them; a negative count gives exactly
/// that many, drawn independently. Every draw is uniform.
fn hrandfield(store: &mut Store, key: &str, args: &[Vec<u8>]) -> Result<Reply, Reply> {
    let mut rng = Rng::new();
    if args.len() == 2 {
        let Some(mut fields) = store.hash(key)? else {
            return Ok(Reply::Null);
        };
        if fields.is_empty() {
            return Ok(Reply::Null);
        }
        let at = rng.below(fields.len());
        return Ok(Reply::Bulk(fields.swap_remove(at).0));
    }
    let count = match parse_int(&args[2]) {
        None => return Err(not_integer()),
        Some(i64::MIN) => {
            return Err(Reply::err(
                "value is out of range, value must between -9223372036854775807 and 9223372036854775807",
            ))
        }
        Some(count) => count,
    };
    let with_values = match args.get(3) {
        None => false,
        Some(option) if args.len() == 4 && option.eq_ignore_ascii_case(b"withvalues") => true,
        Some(_) => return Err(Reply::err("syntax error")),
    };
    if with_values && !(-(i64::MAX / 2)..=i64::MAX / 2).contains(&count) {
        return Err(Reply::err("value is out of range"));
    }
    let fields = store.hash(key)?.unwrap_or_default();
    if fields.is_empty() || count == 0 {
        return Ok(Reply::Array(Vec::new()));
    }
    if count < -MAX_RANDOM_FIELDS {
        return Err(Reply::err("value is out of range"));
    }
    let picks = random_picks(&mut rng, fields.len(), count);
    Ok(if with_values {
        // RESP2 gives the pairs flat, RESP3 one array per pair, as Redis does.
        Reply::Pairs(
            picks
                .into_iter()
                .map(|i| {
                    let (name, value) = &fields[i];
                    (Reply::Bulk(name.clone()), Reply::Bulk(value.clone()))
                })
                .collect(),
        )
    } else {
        Reply::Array(
            picks
                .into_iter()
                .map(|i| Reply::Bulk(fields[i].0.clone()))
                .collect(),
        )
    })
}

/// The positions `HRANDFIELD` returns from `len` fields (`len > 0`, `count != 0`): for a
/// positive count, `min(count, len)` distinct positions, each subset equally likely (a partial
/// Fisher-Yates shuffle); for a negative count, exactly `-count` positions, each drawn
/// uniformly and independently, so they may repeat.
fn random_picks(rng: &mut Rng, len: usize, count: i64) -> Vec<usize> {
    if count < 0 {
        let n = usize::try_from(count.unsigned_abs()).unwrap_or(usize::MAX);
        return (0..n).map(|_| rng.below(len)).collect();
    }
    let n = usize::try_from(count).map_or(len, |c| c.min(len));
    if n.saturating_mul(4) < len {
        // A few from many: the same shuffle, keeping only the positions it moved, so a small
        // sample of a large hash costs its own size, not the hash's.
        let mut moved: std::collections::HashMap<usize, usize> = std::collections::HashMap::new();
        return (0..n)
            .map(|i| {
                let j = i + rng.below(len - i);
                let at_j = moved.get(&j).copied().unwrap_or(j);
                let at_i = moved.get(&i).copied().unwrap_or(i);
                moved.insert(j, at_i);
                at_j
            })
            .collect();
    }
    let mut positions: Vec<usize> = (0..len).collect();
    for i in 0..n {
        let j = i + rng.below(len - i);
        positions.swap(i, j);
    }
    positions.truncate(n);
    positions
}

/// A small random number generator (SplitMix64) seeded from the process's random state, for
/// `HRANDFIELD`'s draws; not for anything secret.
struct Rng(u64);

impl Rng {
    fn new() -> Rng {
        Rng(crate::random_id())
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A uniform number below `n` (`n > 0`), by Lemire's multiply-and-shift; its bias is below
    /// 2^-40 for any hash size Rations holds.
    fn below(&mut self, n: usize) -> usize {
        ((u128::from(self.next()) * n as u128) >> 64) as usize
    }
}

/// `HSCAN key cursor [MATCH pattern] [COUNT n] [NOVALUES]` (T115), in Redis 8.2.3's order: the
/// cursor, then the key (a missing key ends the scan whatever the options), its type, then the
/// options. One call returns every matching field with cursor `0`, whatever the cursor and
/// `COUNT`, as Redis does for a small hash.
fn hscan(store: &mut Store, key: &str, args: &[Vec<u8>]) -> Result<Reply, Reply> {
    if parse_scan_cursor(&args[2]).is_none() {
        return Err(Reply::err("invalid cursor"));
    }
    let done =
        |items: Vec<Reply>| Reply::Array(vec![Reply::Bulk(b"0".to_vec()), Reply::Array(items)]);
    let Some(fields) = store.hash(key)? else {
        return Ok(done(Vec::new()));
    };
    let mut pattern: Option<&[u8]> = None;
    let mut no_values = false;
    let mut i = 3;
    while i < args.len() {
        let option = args[i].to_ascii_lowercase();
        if option == b"novalues" {
            no_values = true;
            i += 1;
            continue;
        }
        let Some(value) = args.get(i + 1) else {
            return Err(Reply::err("syntax error"));
        };
        match option.as_slice() {
            b"count" => match parse_int(value) {
                None => return Err(not_integer()),
                Some(n) if n < 1 => return Err(Reply::err("syntax error")),
                Some(_) => {}
            },
            b"match" => pattern = Some(value),
            _ => return Err(Reply::err("syntax error")),
        }
        i += 2;
    }
    let mut items = Vec::new();
    for (name, value) in fields {
        // `*` matches everything; Redis skips the match for it too.
        if pattern.is_some_and(|p| p != b"*" && !rations::hash::number::glob(p, &name)) {
            continue;
        }
        items.push(Reply::Bulk(name));
        if !no_values {
            items.push(Reply::Bulk(value));
        }
    }
    Ok(done(items))
}

/// A scan cursor as Redis's `string2ull` reads it: a strict 64-bit integer that is not negative
/// or, failing that, what C's `strtoull` reads from the whole text (leading white space, a `+`
/// or a `-` that negates, leading zeros); `None` for anything else or a number past 2^64 - 1.
/// The text ends at its first NUL byte, as a C string does (T132), so `5\0x` reads as 5 and a
/// text that starts with NUL is empty and refused.
pub(crate) fn parse_scan_cursor(text: &[u8]) -> Option<u64> {
    let text = text.split(|&b| b == 0).next().unwrap_or_default();
    if let Some(value) = parse_int(text) {
        return u64::try_from(value).ok();
    }
    let start = text
        .iter()
        .position(|b| !matches!(b, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r'))?;
    let rest = &text[start..];
    let (negative, digits) = match rest.first() {
        Some(b'-') => (true, &rest[1..]),
        Some(b'+') => (false, &rest[1..]),
        _ => (false, rest),
    };
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let value = digits.iter().try_fold(0u64, |n, d| {
        n.checked_mul(10)?.checked_add(u64::from(d - b'0'))
    })?;
    Some(if negative {
        value.wrapping_neg()
    } else {
        value
    })
}

/// Redis's text for a value or increment that is not a float.
fn not_float() -> Reply {
    Reply::err("value is not a valid float")
}

/// A number as `INCRBYFLOAT` reads it, like Redis's `string2ld` (C's `strtold`): the whole
/// text, decimal or hexadecimal (`0x1.8p3`), with an optional sign and exponent, or `inf` /
/// `infinity` in any case; no spaces around it, no `nan`, and shorter than 5120 bytes. A number
/// that a C `long double` cannot hold (one that overflows, or a non-zero one that rounds to
/// zero) is refused, as Redis refuses it. Read as a 64-bit float,
/// so a number beyond f64's range but within long double's is infinite (or zero).
fn parse_float(text: &[u8]) -> Option<f64> {
    if text.is_empty() || text.len() >= 5120 {
        return None;
    }
    let text = std::str::from_utf8(text).ok()?;
    let (negative, unsigned) = match text.as_bytes()[0] {
        b'-' => (true, &text[1..]),
        b'+' => (false, &text[1..]),
        _ => (false, text),
    };
    if unsigned.starts_with(['+', '-']) {
        return None;
    }
    let hex = unsigned.len() > 2
        && unsigned
            .as_bytes()
            .get(..2)
            .is_some_and(|p| p.eq_ignore_ascii_case(b"0x"));
    let magnitude = if hex {
        // The two bytes checked are ASCII, so byte 2 is a character boundary.
        parse_hex_float(&unsigned[2..])?
    } else if unsigned.eq_ignore_ascii_case("inf") || unsigned.eq_ignore_ascii_case("infinity") {
        f64::INFINITY
    } else if unsigned
        .bytes()
        .all(|b| b.is_ascii_digit() || matches!(b, b'.' | b'e' | b'E' | b'+' | b'-'))
        && unsigned.bytes().any(|b| b.is_ascii_digit())
    {
        // Rust's own reader takes the same decimal forms (`5.`, `.5`, `1e+2`); the check above
        // keeps out what it reads and C does not (`nan`, `inf` was handled).
        let value = unsigned.parse::<f64>().ok()?;
        if beyond_long_double(unsigned) {
            return None;
        }
        value
    } else {
        return None;
    };
    Some(if negative { -magnitude } else { magnitude })
}

/// The significant digits of the smallest number a C `long double` (x87, 64-bit mantissa)
/// cannot hold: its largest value plus half a unit in the last place, about `1.19e4932`.
const LONG_DOUBLE_OVERFLOW: &[u8] = b"1189731495357231765053511589829488667966254005";
/// The significant digits of the largest non-zero number that rounds to zero in a C `long
/// double`: half its smallest subnormal, 2^-16446, about `1.82e-4951`.
const LONG_DOUBLE_UNDERFLOW: &[u8] = b"1822599765941237301264202966809709908199525408";

/// Whether a decimal number (digits, an optional `.`, an optional exponent; as Rust's reader
/// accepted it) is out of a C `long double`'s range: at or above [`LONG_DOUBLE_OVERFLOW`] ×
/// 10^4932, or non-zero and at or below [`LONG_DOUBLE_UNDERFLOW`] × 10^-4951. The thresholds
/// are compared to 46 significant digits.
fn beyond_long_double(text: &str) -> bool {
    let (mantissa, exponent) = match text.find(['e', 'E']) {
        Some(at) => (&text[..at], &text[at + 1..]),
        None => (text, ""),
    };
    let exponent: i64 = {
        let digits = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
        // Past a billion the exponent is beyond any range anyway.
        let value = digits
            .bytes()
            .try_fold(0i64, |n, d| {
                Some((n * 10 + i64::from(d - b'0')).min(1_000_000_000))
            })
            .unwrap_or(0);
        if exponent.starts_with('-') {
            -value
        } else {
            value
        }
    };
    let whole = mantissa.find('.').unwrap_or(mantissa.len()) as i64;
    let digits: Vec<u8> = mantissa.bytes().filter(|b| *b != b'.').collect();
    let Some(first) = digits.iter().position(|d| *d != b'0') else {
        return false; // zero
    };
    let significant = {
        let rest = &digits[first..];
        let end = rest.iter().rposition(|d| *d != b'0').map_or(0, |at| at + 1);
        &rest[..end]
    };
    // The power of ten of the first significant digit.
    let power = exponent + whole - 1 - first as i64;
    match power {
        p if p > 4932 => true,
        4932 => significant >= LONG_DOUBLE_OVERFLOW,
        p if p < -4951 => true,
        -4951 => significant <= LONG_DOUBLE_UNDERFLOW,
        _ => false,
    }
}

/// The digits after `0x` of a hexadecimal float: hex digits with an optional `.`, at least one
/// digit, then an optional binary exponent `p[+-]digits`. `None` too for a number a C `long
/// double` cannot hold (see [`parse_float`]).
fn parse_hex_float(text: &str) -> Option<f64> {
    let (digits, exponent) = match text.find(['p', 'P']) {
        Some(at) => (&text[..at], Some(&text[at + 1..])),
        None => (text, None),
    };
    let mut mantissa = 0u64;
    // Powers of two to apply: four per digit after the point, or per digit dropped once the
    // mantissa is full.
    let mut shift: i64 = 0;
    let (mut seen_point, mut any, mut dropped) = (false, false, false);
    for c in digits.chars() {
        if c == '.' {
            if seen_point {
                return None;
            }
            seen_point = true;
            continue;
        }
        let d = u64::from(c.to_digit(16)?);
        any = true;
        if mantissa >> 60 == 0 {
            mantissa = mantissa * 16 + d;
            if seen_point {
                shift -= 4;
            }
        } else {
            dropped |= d != 0;
            if !seen_point {
                shift += 4;
            }
        }
    }
    if !any {
        return None;
    }
    if let Some(exponent) = exponent {
        let digits = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let value: i64 = digits.parse().unwrap_or(i64::MAX / 4).min(1_000_000);
        shift += if exponent.starts_with('-') {
            -value
        } else {
            value
        };
    }
    if mantissa == 0 {
        return Some(0.0);
    }
    // A dropped non-zero digit is a "sticky" bit: it makes the mantissa round the right way.
    if dropped {
        mantissa |= 1;
    }
    // The power of two of the leading bit; the long double range, as in `beyond_long_double`.
    let top = i64::from(63 - mantissa.leading_zeros()) + shift;
    if !(-16446..16384).contains(&top) || (top == -16446 && mantissa.is_power_of_two()) {
        return None;
    }
    // Past these the result is infinite or zero in f64 anyway (the mantissa is below 2^64),
    // and each half-power stays a normal f64, so the two steps neither over- nor underflow
    // before the end.
    let shift = i32::try_from(shift.clamp(-1200, 1100)).unwrap_or(0);
    let half = shift / 2;
    Some(mantissa as f64 * 2f64.powi(half) * 2f64.powi(shift - half))
}

/// A float as `INCRBYFLOAT` stores and returns it: the shortest decimal text, without an
/// exponent, that reads back as the same number, and `0` for either zero (owner decision,
/// `docs/DECISIONS.md`; Redis prints a C `long double` with `%.17Lf`, trimmed).
fn float_text(value: f64) -> String {
    if value == 0.0 {
        return "0".to_owned();
    }
    // Rust's `Display` for floats is the shortest round-trip text and never uses an exponent.
    format!("{value}")
}

/// `EXPIRE | EXPIREAT key time`.
fn expire(store: &mut Store, name: &str, key: &str, args: &[Vec<u8>]) -> Result<Reply, Reply> {
    let amount = parse_int(&args[2]).ok_or_else(not_integer)?;
    let invalid = || Reply::err("invalid expire time");
    // One clock reading for the new time, the current one and what is left.
    let now = now_ms();
    let at_ms = match name {
        "expire" => amount.checked_mul(1000).and_then(|ms| ms.checked_add(now)),
        _ => amount.checked_mul(1000),
    }
    .ok_or_else(invalid)?;
    let holders = store.holders(key);
    if holders.is_empty() {
        return Ok(Reply::Integer(0));
    }
    if at_ms <= now {
        store.delete(key);
    } else {
        for collection in &holders {
            let (_, lsn) = collection.expire_at_lsn(key, unix_time(at_ms));
            store.note(lsn);
        }
        if store.has_dict(key) {
            let lsn = super::suggest::mirror_expiry(
                store.suggestions.as_ref(),
                key,
                Some(unix_time(at_ms)),
            );
            store.note(lsn);
        }
    }
    Ok(Reply::Integer(1))
}

/// A reply as the internal protobuf message.
pub(crate) fn to_proto(reply: &Reply) -> pb::ForwardReply {
    use pb::forward_reply::Kind;
    let kind = match reply {
        Reply::Simple(text) => Kind::Simple((*text).to_owned()),
        Reply::Status(text) => Kind::Simple(text.clone()),
        // Not sent between pods: the coordinator builds these. The RESP3 shape is the richer one.
        Reply::ByProto(_, three) => return to_proto(three),
        Reply::Error(text) => Kind::Error(text.clone()),
        Reply::Integer(n) => Kind::Integer(*n),
        Reply::Bulk(bytes) => Kind::Bulk(bytes.clone()),
        Reply::Null => Kind::Null(true),
        Reply::Array(items) | Reply::Set(items) => Kind::Array(pb::ForwardReplies {
            items: items.iter().map(to_proto).collect(),
        }),
        // As RESP3 has them; the coordinator rebuilds the pairs (`reshape`).
        Reply::Pairs(pairs) => Kind::Array(pb::ForwardReplies {
            items: pairs
                .iter()
                .map(|(k, v)| pb::ForwardReply {
                    kind: Some(Kind::Array(pb::ForwardReplies {
                        items: vec![to_proto(k), to_proto(v)],
                    })),
                })
                .collect(),
        }),
        Reply::Map(pairs) => Kind::Map(pb::ForwardReplies {
            items: pairs
                .iter()
                .flat_map(|(k, v)| [to_proto(k), to_proto(v)])
                .collect(),
        }),
        Reply::Double(x) => Kind::Bulk(x.to_string().into_bytes()),
    };
    pb::ForwardReply { kind: Some(kind) }
}

/// A reply as the typed calls decode it: the shape RESP2 gives it (a map is
/// a flat array, a double a bulk string, both kinds of nil a null).
pub(crate) fn to_client(reply: &Reply) -> pb::ForwardReply {
    use pb::forward_reply::Kind;
    let array = |items: Vec<pb::ForwardReply>| Kind::Array(pb::ForwardReplies { items });
    let kind = match reply {
        Reply::Simple(text) => Kind::Simple((*text).to_owned()),
        Reply::Status(text) => Kind::Simple(text.clone()),
        Reply::ByProto(two, _) => return to_client(two),
        Reply::Error(text) => Kind::Error(text.clone()),
        Reply::Integer(n) => Kind::Integer(*n),
        Reply::Bulk(bytes) => Kind::Bulk(bytes.clone()),
        Reply::Null => Kind::Null(true),
        Reply::Array(items) | Reply::Set(items) => array(items.iter().map(to_client).collect()),
        Reply::Pairs(pairs) | Reply::Map(pairs) => array(
            pairs
                .iter()
                .flat_map(|(k, v)| [to_client(k), to_client(v)])
                .collect(),
        ),
        Reply::Double(x) => Kind::Bulk(super::reply::format_double(*x).into_bytes()),
    };
    pb::ForwardReply { kind: Some(kind) }
}

/// A reply as a client gets it, in one line for a test to compare: `+text` for a status, `$text`
/// for a bulk string, `:n` for an integer, `-text` for an error, `nil`, and `[ … ]` for an array.
#[cfg(test)]
pub(crate) fn shown(reply: &Reply) -> String {
    use pb::forward_reply::Kind;
    fn show(reply: &pb::ForwardReply) -> String {
        match reply.kind.as_ref() {
            Some(Kind::Simple(text)) => format!("+{text}"),
            Some(Kind::Error(text)) => format!("-{}", String::from_utf8_lossy(text)),
            Some(Kind::Integer(n)) => format!(":{n}"),
            Some(Kind::Bulk(bytes)) => format!("${}", String::from_utf8_lossy(bytes)),
            Some(Kind::Array(list) | Kind::Map(list)) => {
                let items: Vec<String> = list.items.iter().map(show).collect();
                format!("[ {} ]", items.join(" "))
            }
            Some(Kind::Null(_)) | None => "nil".to_owned(),
        }
    }
    show(&to_client(reply))
}

/// The reply a forwarded command sent back.
pub(crate) fn from_proto(reply: pb::ForwardReply) -> Reply {
    use pb::forward_reply::Kind;
    match reply.kind {
        Some(Kind::Simple(text)) => simple(&text),
        Some(Kind::Error(text)) => Reply::Error(text),
        Some(Kind::Integer(n)) => Reply::Integer(n),
        Some(Kind::Bulk(bytes)) => Reply::Bulk(bytes),
        Some(Kind::Null(_)) | None => Reply::Null,
        Some(Kind::Array(list)) => Reply::Array(list.items.into_iter().map(from_proto).collect()),
        Some(Kind::Map(list)) => {
            let mut items = list.items.into_iter().map(from_proto);
            let mut pairs = Vec::new();
            while let (Some(k), Some(v)) = (items.next(), items.next()) {
                pairs.push((k, v));
            }
            Reply::Map(pairs)
        }
    }
}

/// A forwarded command's reply as this pod's own run of it would have given it, where the
/// gRPC form loses the shape: the pairs of `HRANDFIELD … WITHVALUES`, which come back as
/// arrays of two (`to_proto`). Any other reply is returned as it is.
pub(crate) fn reshape(args: &[Vec<u8>], reply: Reply) -> Reply {
    let pairs = args.len() == 4
        && args[0].eq_ignore_ascii_case(b"hrandfield")
        && args[3].eq_ignore_ascii_case(b"withvalues");
    match reply {
        Reply::Array(items)
            if pairs
                && items
                    .iter()
                    .all(|i| matches!(i, Reply::Array(p) if p.len() == 2)) =>
        {
            Reply::Pairs(
                items
                    .into_iter()
                    .filter_map(|item| match item {
                        Reply::Array(pair) => {
                            let mut pair = pair.into_iter();
                            Some((pair.next()?, pair.next()?))
                        }
                        _ => None,
                    })
                    .collect(),
            )
        }
        other => other,
    }
}

/// The simple strings key commands reply with (`Reply::Simple` holds `&'static str`).
fn simple(text: &str) -> Reply {
    match text {
        "OK" => Reply::Simple("OK"),
        other => Reply::err(format!(
            "unexpected simple reply '{other}' from the owning pod"
        )),
    }
}

#[cfg(test)]
mod tests {
    use rations::db::{Config, Database};

    use super::*;

    /// The field of the plain collection that holds a hash.
    const HASH: &str = "hash";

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
    fn a_status_of_another_pod_keeps_its_kind() {
        use tonic::Code;
        let code = |status: Status| {
            let Reply::Error(text) = status_reply(&status, true) else {
                panic!("not an error: {status}");
            };
            crate::typed::status_of(&text).code()
        };
        assert_eq!(
            code(Status::deadline_exceeded("late")),
            Code::DeadlineExceeded
        );
        assert_eq!(
            code(Status::cancelled("Timeout expired")),
            Code::DeadlineExceeded
        );
        let reset = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
        for broken in [
            Status::unknown("transport error"),
            Status::cancelled("operation was canceled"),
            Status::internal("h2 protocol error: error reading a body from connection"),
            Status::internal("Unexpected EOF decoding stream."),
            Status::from_error(Box::new(reset)),
        ] {
            assert_eq!(code(broken.clone()), Code::Unavailable, "{broken}");
        }
        for fault in [
            "server task failed",
            "server task failed: it panicked",
            "the stored hash is damaged",
            "the definition of index 'x' is damaged",
        ] {
            assert_eq!(code(Status::internal(fault)), Code::Internal, "{fault}");
        }
    }

    #[test]
    fn a_hash_write_that_waited_for_an_alter_asks_again_whether_it_may() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let node = Arc::new(node());
        let altering = node.index_lock.write();
        let args = ["HSET", "waited", "a", "1"].map(|s| s.as_bytes().to_vec());
        let writer = Arc::clone(&node);
        let write =
            runtime.spawn(async move { local(&writer, args.into(), Access::Add, false).await });
        // The write is admitted and queued, and waits for the lock in its round.
        let start = std::time::Instant::now();
        while node.writing.load(std::sync::atomic::Ordering::Acquire) == 0 {
            assert!(start.elapsed().as_secs() < 5);
            std::thread::sleep(Duration::from_millis(1));
        }
        std::thread::sleep(Duration::from_millis(100));
        // The lease runs out meanwhile.
        node.cluster.write().valid_until = Some(std::time::Instant::now());
        drop(altering);
        let reply = runtime.block_on(write).unwrap().unwrap();
        assert!(matches!(reply, Reply::Error(_)), "{reply:?}");
        assert_eq!(cmd(&node, "EXISTS waited"), Reply::Integer(0));
    }

    fn cmd(node: &Node, line: &str) -> Reply {
        let args: Vec<Vec<u8>> = line.split(' ').map(|s| s.as_bytes().to_vec()).collect();
        let (access, _) = classify(&args)
            .expect("a key command")
            .expect("right arity");
        execute(node, &args, access.writes()).0
    }

    #[test]
    fn integers_parse_like_string2ll() {
        assert_eq!(parse_int(b"0"), Some(0));
        assert_eq!(parse_int(b"-5"), Some(-5));
        assert_eq!(parse_int(b"9223372036854775807"), Some(i64::MAX));
        assert_eq!(parse_int(b"-9223372036854775808"), Some(i64::MIN));
        for bad in [
            "-0",
            "+1",
            "01",
            "-01",
            "",
            "-",
            "1.5",
            "9223372036854775808",
            " 1",
            "1 ",
            "1e3",
        ] {
            assert_eq!(parse_int(bad.as_bytes()), None, "{bad:?}");
        }
    }

    #[test]
    fn hashes_round_trip_in_order_with_any_bytes() {
        let fields: Fields = vec![
            (b"b".to_vec(), b"".to_vec()),
            (vec![0xff, 0, 1], b"v\r\n".to_vec()),
            (b"".to_vec(), b"empty name".to_vec()),
        ];
        assert_eq!(
            rations::hash::decode(&rations::hash::encode(&fields)),
            Some(fields.clone())
        );
        assert_eq!(rations::hash::decode(&[]), Some(Fields::new()));
        // A damaged value is refused, never read as far as it goes: only a cut between two
        // fields is a (shorter) valid hash.
        let blob = rations::hash::encode(&fields);
        let boundaries: Vec<usize> = (0..=fields.len())
            .map(|n| rations::hash::encode(&fields[..n]).len())
            .collect();
        for cut in 0..=blob.len() {
            assert_eq!(
                rations::hash::decode(&blob[..cut]).is_some(),
                boundaries.contains(&cut),
                "cut {cut}"
            );
        }
    }

    #[test]
    fn requests_are_classified_by_arity() {
        let args = |line: &str| -> Vec<Vec<u8>> {
            line.split(' ').map(|s| s.as_bytes().to_vec()).collect()
        };
        assert!(matches!(
            classify(&args("HGET k f")),
            Some(Ok((Access::Read, Shape::Single)))
        ));
        assert!(matches!(
            classify(&args("hset k f v")),
            Some(Ok((Access::Add, Shape::Single)))
        ));
        assert!(matches!(
            classify(&args("DEL a b")),
            Some(Ok((Access::Keep, Shape::Keys)))
        ));
        for wrong in [
            "HGET",
            "HGET a b c",
            "HSET k f",
            "HSET h f v g",
            "HSET h",
            "HMGET h",
            "EXPIRE k",
            "EXPIRE k 1 NX",
            "DEL",
        ] {
            assert!(matches!(classify(&args(wrong)), Some(Err(_))), "{wrong}");
        }
        assert!(classify(&args("FOO bar")).is_none());
        // The commands of the string family are gone (T211).
        for gone in [
            "GET k",
            "SET k v",
            "MSET a 1",
            "TYPE k",
            "UNLINK k",
            "PEXPIRE k 1",
        ] {
            assert!(classify(&args(gone)).is_none(), "{gone}");
        }
        let node = node();
        assert!(forwarded(&node, &args("HGET k f")).is_ok_and(|access| access == Access::Read));
        assert!(forwarded(&node, &args("HGET")).is_err());
        assert!(forwarded(&node, &args("PING")).is_err());
    }

    #[test]
    fn expire_takes_a_time_and_nothing_else() {
        let node = node();
        cmd(&node, "HSET k f v");
        assert_eq!(cmd(&node, "EXPIRE k 100"), Reply::Integer(1));
        assert_eq!(cmd(&node, "EXPIREAT k 4102444800"), Reply::Integer(1));
        assert_eq!(cmd(&node, "EXPIRE missing 100"), Reply::Integer(0));
        assert_eq!(
            cmd(&node, "EXPIRE k -0"),
            Reply::err("value is not an integer or out of range")
        );
        assert_eq!(
            cmd(&node, "EXPIRE k 9223372036854775"),
            Reply::err("invalid expire time")
        );
        assert_eq!(cmd(&node, "EXPIRE k 0"), Reply::Integer(1));
        assert_eq!(cmd(&node, "EXISTS k"), Reply::Integer(0));
    }

    #[test]
    fn a_suggestion_dictionary_is_a_key() {
        let node = node();
        assert_eq!(cmd(&node, "FT.SUGADD d hello 1"), Reply::Integer(1));
        assert_eq!(cmd(&node, "FT.SUGADD d help 2"), Reply::Integer(2));
        assert_eq!(cmd(&node, "EXISTS d"), Reply::Integer(1));
        assert_eq!(cmd(&node, "TTL d"), Reply::Integer(-1));
        // The hash commands refuse it, and the suggestion commands refuse a hash.
        for line in ["HGETALL d", "HSET d f v", "HINCRBY d f 1"] {
            assert_eq!(cmd(&node, line), wrong_type(), "{line}");
        }
        cmd(&node, "HSET h f v");
        for line in [
            "FT.SUGADD h a 1",
            "FT.SUGGET h ab",
            "FT.SUGLEN h",
            "FT.SUGDEL h a",
        ] {
            assert_eq!(cmd(&node, line), wrong_type(), "{line}");
        }
        // A key that is nothing is an empty dictionary.
        assert_eq!(cmd(&node, "FT.SUGLEN none"), Reply::Integer(0));
        assert_eq!(cmd(&node, "FT.SUGGET none he"), Reply::Array(Vec::new()));
        // DEL removes the strings with it.
        assert_eq!(cmd(&node, "DEL d h"), Reply::Integer(2));
        assert_eq!(cmd(&node, "EXISTS d"), Reply::Integer(0));
        assert_eq!(cmd(&node, "FT.SUGLEN d"), Reply::Integer(0));
        // An emptied dictionary is still a key; a new one starts empty.
        cmd(&node, "FT.SUGADD d hello 1");
        assert_eq!(cmd(&node, "FT.SUGDEL d hello"), Reply::Integer(1));
        assert_eq!(cmd(&node, "EXISTS d"), Reply::Integer(1));
        assert_eq!(cmd(&node, "FT.SUGLEN d"), Reply::Integer(0));
        cmd(&node, "FT.SUGADD d hello 1");
        assert_eq!(cmd(&node, "DEL d"), Reply::Integer(1));
        assert_eq!(cmd(&node, "FT.SUGLEN d"), Reply::Integer(0));
    }

    #[test]
    fn keys_lists_a_dictionary_once() {
        let node = node();
        cmd(&node, "FT.SUGADD d hello 1");
        cmd(&node, "FT.SUGADD d help 1");
        cmd(&node, "HSET h f v");
        let names = |reply: Reply| -> Vec<String> {
            let Reply::Array(items) = reply else {
                panic!("{reply:?}")
            };
            let mut names: Vec<String> = items
                .into_iter()
                .map(|item| match item {
                    Reply::Bulk(b) => String::from_utf8(b).unwrap(),
                    other => panic!("{other:?}"),
                })
                .collect();
            names.sort();
            names
        };
        assert_eq!(
            names(super::super::scan::keys_local(&node, b"*")),
            ["d", "h"]
        );
    }

    #[test]
    fn a_suggestion_dictionary_expires_with_its_strings() {
        let node = node();
        cmd(&node, "FT.SUGADD d hello 1");
        assert_eq!(cmd(&node, "EXPIRE d 100"), Reply::Integer(1));
        assert!(matches!(cmd(&node, "TTL d"), Reply::Integer(t) if (99..=100).contains(&t)));
        // A string added later goes when the dictionary does.
        cmd(&node, "FT.SUGADD d help 1");
        let suggestions = node
            .db
            .collection(super::super::suggest::SUGGESTIONS)
            .unwrap();
        for text in ["hello", "help"] {
            let key = format!("1:d{text}");
            assert!(suggestions.ttl(&key).flatten().is_some(), "{text}");
        }
        assert_eq!(cmd(&node, "PERSIST d"), Reply::Integer(1));
        assert_eq!(cmd(&node, "TTL d"), Reply::Integer(-1));
        for text in ["hello", "help"] {
            assert_eq!(suggestions.ttl(&format!("1:d{text}")), Some(None), "{text}");
        }
        assert_eq!(cmd(&node, "EXPIRE d 0"), Reply::Integer(1));
        assert_eq!(cmd(&node, "EXISTS d"), Reply::Integer(0));
        assert_eq!(cmd(&node, "FT.SUGLEN d"), Reply::Integer(0));
        // Nothing of the old dictionary shows in a new one.
        assert_eq!(cmd(&node, "FT.SUGADD d other 1"), Reply::Integer(1));
    }

    #[test]
    fn reads_never_create_the_reserved_collections() {
        let node = node();
        assert_eq!(cmd(&node, "HGET k f"), Reply::Null);
        assert_eq!(cmd(&node, "HGETALL h"), Reply::Map(Vec::new()));
        assert_eq!(cmd(&node, "TTL k"), Reply::Integer(-2));
        assert_eq!(cmd(&node, "EXISTS a b"), Reply::Integer(0));
        assert!(
            node.db.list_collections().is_empty(),
            "{:?}",
            node.db.list_collections()
        );
        assert_eq!(cmd(&node, "HSET k f v"), Reply::Integer(1));
        assert!(node.db.list_collections().contains(&HASHES.to_owned()));
    }

    #[tokio::test]
    async fn a_forwarded_command_must_belong_to_this_partition() {
        use crate::router::{partition_of, Router, RouterConfig};
        let peers: Vec<Vec<String>> = (1..=3).map(|i| vec![format!("127.0.0.1:{i}")]).collect();
        let router = Router::new(RouterConfig::new(0, peers)).unwrap();
        let node = Node::new(Database::new(Config::default()), "m").with_router(Arc::new(router));
        let own = (0..)
            .map(|i| format!("k{i}"))
            .find(|k| partition_of(k, 3) == 0)
            .unwrap();
        let other = (0..)
            .map(|i| format!("k{i}"))
            .find(|k| partition_of(k, 3) != 0)
            .unwrap();
        let args = |line: String| -> Vec<Vec<u8>> {
            line.split(' ').map(|s| s.as_bytes().to_vec()).collect()
        };
        assert!(forwarded(&node, &args(format!("HGET {own} f"))).is_ok());
        // Only keys count: another partition's name as a value or a field is fine.
        assert!(forwarded(&node, &args(format!("HSET {own} {other} {other}"))).is_ok());
        let refused = forwarded(&node, &args(format!("HSET {other} f v"))).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        let version = refused.metadata().get(crate::route::TABLE_VERSION);
        assert_eq!(version.unwrap(), "1");
        // Every key of a multi-key part is checked, not only the first.
        assert!(forwarded(&node, &args(format!("DEL {own} {other}"))).is_err());
        assert!(forwarded(&node, &args(format!("DEL {own} {own}"))).is_ok());
        let many = |keys: [&String; 2]| {
            let line = format!("{} {} 1 f v {} 1 f v", many::NAME, keys[0], keys[1]);
            forwarded(&node, &args(line))
        };
        assert_eq!(many([&own, &own]).unwrap(), Access::Add);
        assert!(many([&own, &other]).is_err());
    }

    #[test]
    fn a_damaged_hash_is_reported_not_truncated() {
        let node = node();
        assert_eq!(cmd(&node, "HSET h a 1 b 2"), Reply::Integer(2));
        // Cut the stored value in the middle of its second field.
        let hashes = node.db.collection(HASHES).unwrap();
        let blob = hashes
            .get("h")
            .unwrap()
            .into_iter()
            .find(|(n, _)| &**n == HASH)
            .unwrap()
            .1;
        hashes
            .set_fields("h", &[(HASH, &blob[..blob.len() - 3])])
            .unwrap();
        for line in ["HGETALL h", "HGET h a", "HLEN h", "HSET h c 3", "HDEL h a"] {
            assert_eq!(
                cmd(&node, line),
                Reply::err("the stored hash is damaged"),
                "{line}"
            );
        }
    }

    #[tokio::test]
    async fn a_replica_refuses_forwarded_reads_and_writes() {
        let replica = Arc::new(Node::replica(
            Database::new(Config::default()),
            "r",
            "127.0.0.1:1",
        ));
        let args = |line: &str| -> Vec<Vec<u8>> {
            line.split(' ').map(|s| s.as_bytes().to_vec()).collect()
        };
        let read = local(&replica, args("HGET k f"), Access::Read, false)
            .await
            .unwrap_err();
        assert_eq!(read.code(), tonic::Code::FailedPrecondition);
        let write = local(&replica, args("HSET k f v"), Access::Add, false)
            .await
            .unwrap_err();
        assert_eq!(write.code(), tonic::Code::FailedPrecondition);
        // The read is a plain error, only the write is `READONLY`.
        assert!(matches!(status_reply(&read, false), Reply::Error(t) if t.starts_with(b"ERR ")));
        assert!(
            matches!(status_reply(&write, true), Reply::Error(t) if t.starts_with(b"READONLY "))
        );
        // Nothing was created on the replica.
        assert!(replica.db.list_collections().is_empty());
    }

    #[test]
    fn replies_round_trip_through_the_forwarding_message() {
        let replies = [
            Reply::Simple("OK"),
            Reply::error("WRONGTYPE nope"),
            Reply::Integer(-4),
            Reply::Bulk(vec![0, 255, 10]),
            Reply::Null,
            Reply::Array(vec![
                Reply::Integer(1),
                Reply::Null,
                Reply::Bulk(b"x".to_vec()),
            ]),
            Reply::Map(vec![
                (Reply::text("a"), Reply::Integer(1)),
                (Reply::text("b"), Reply::Null),
            ]),
        ];
        for reply in replies {
            assert_eq!(from_proto(to_proto(&reply)), reply);
        }
        // A simple string the commands never send is an error, not a quiet OK.
        let odd = pb::ForwardReply {
            kind: Some(pb::forward_reply::Kind::Simple("QUEUED".into())),
        };
        assert!(matches!(from_proto(odd), Reply::Error(_)));
    }

    /// A run of `n` `HINCRBY`s of `key`.
    fn run_of(n: usize, key: &str) -> Vec<Vec<Vec<u8>>> {
        (0..n)
            .map(|_| {
                [&b"HINCRBY"[..], key.as_bytes(), b"f", b"1"]
                    .iter()
                    .map(|word| word.to_vec())
                    .collect()
            })
            .collect()
    }

    /// T110: the first run to wait starts the rounds; late joiners are the oldest runs, in
    /// order, within the budget, up to the first one refused; the rest go to the next round.
    #[test]
    fn write_rounds_hand_out_waiting_runs_in_order() {
        let rounds = WriteRounds::default();
        let mut answers = Vec::new();
        let mut leads = Vec::new();
        for (n, key) in [(2, "a"), (3, "b"), (4, "c"), (1, "d")] {
            let (done, answer) = tokio::sync::oneshot::channel();
            leads.push(rounds.wait(run_of(n, key), Pass::default(), done));
            answers.push(answer);
        }
        assert_eq!(leads, [true, false, false, false]);
        let sizes = |runs: &[Waiting]| runs.iter().map(|w| w.batch.len()).collect::<Vec<_>>();
        // Budget 5: the runs of 2 and 3; the run of 4 would go past it.
        assert_eq!(sizes(&rounds.late(5, |_| true)), [2, 3]);
        assert!(rounds.late(3, |_| true).is_empty());
        // A refused run stops the late joiners: the ones after it wait too.
        assert!(rounds.late(100, |batch| batch.len() != 4).is_empty());
        assert_eq!(sizes(&rounds.next_round()), [4, 1]);
        // A round in progress: a shutdown still waits for it.
        assert!(!rounds.idle());
        // None waiting: the rounds stop, and the next run to wait starts them again.
        assert!(rounds.next_round().is_empty());
        assert!(rounds.idle());
        let (done, _answer) = tokio::sync::oneshot::channel();
        assert!(rounds.wait(run_of(1, "e"), Pass::default(), done));
        assert!(!rounds.idle());
    }

    /// A write of many hashes counts for as many as it writes, so calls that come together do
    /// not make one long round.
    #[test]
    fn a_round_counts_the_keys_of_its_commands() {
        let rounds = WriteRounds::default();
        let mut answers = Vec::new();
        let half = MAX_ROUND / 2;
        for keys in [half, half, half, 1] {
            let line = format!("{}{}", many::NAME, " k 1 f v".repeat(keys));
            let (done, answer) = tokio::sync::oneshot::channel();
            rounds.wait(vec![args(&line)], Pass::default(), done);
            answers.push(answer);
        }
        let keys = |runs: &[Waiting]| runs.iter().map(|w| w.keys).collect::<Vec<_>>();
        assert!(rounds.late(half - 1, |_| true).is_empty());
        assert_eq!(keys(&rounds.next_round()), [half, half]);
        assert_eq!(keys(&rounds.next_round()), [half, 1]);
    }

    fn args(line: &str) -> Vec<Vec<u8>> {
        line.split(' ').map(|s| s.as_bytes().to_vec()).collect()
    }

    /// T110: each run of a round reports the newest LSN of its own writes, so an `ALL` run
    /// that wrote nothing waits for no acks, even after another run's writes.
    #[test]
    fn each_run_of_a_round_reports_only_its_own_writes() {
        let node = node();
        let mut round = Vec::new();
        let mut answers = Vec::new();
        for batch in [
            vec![args("HSET t110-lsn f x")],
            vec![args("HINCRBY t110-lsn f 1")],
            vec![args("HSET t110-lsn f y"), args("HINCRBY t110-lsn f 1")],
        ] {
            let (done, answer) = tokio::sync::oneshot::channel();
            round.push(Waiting::new(batch, Pass::default(), done));
            answers.push(answer);
        }
        let results = rations::lock::write_session(|| execute_round(&node, &mut round));
        let not_integer = Reply::err("hash value is not an integer");
        assert_eq!(results[0].0, [Reply::Integer(1)]);
        assert!(results[0].1.is_some());
        assert_eq!(results[1], (vec![not_integer.clone()], None));
        assert_eq!(results[2].0, [Reply::Integer(0), not_integer]);
        assert!(results[2].1 > results[0].1);
    }

    /// T110: a command that panics in a round fails alone, as it would alone; the other
    /// commands of its run still run and are answered.
    #[test]
    fn a_command_that_panics_in_a_round_fails_alone() {
        let node = node();
        let mut store = Store::open(&node, true).expect("store");
        let batch = [
            args("HSET t110-panic-a f 1"),
            args("HSET t110-boom f 2"),
            args("HSET t110-panic-b f 3"),
        ];
        let (replies, lsn) = run_commands(&mut store, &batch, |store, name, args| {
            assert!(args[1] != b"t110-boom", "a command failed");
            command(store, name, args)
        });
        let added = Reply::Integer(1);
        assert_eq!(
            replies,
            [added.clone(), Reply::err("server task failed"), added]
        );
        assert!(lsn.is_some());
        assert_eq!(
            cmd(&node, "HGET t110-panic-b f"),
            Reply::Bulk(b"3".to_vec())
        );
        assert_eq!(cmd(&node, "HGET t110-boom f"), Reply::Null);
    }

    /// T110: a round's late joiners take only key locks that are free at once, and none if
    /// one of theirs is held.
    #[test]
    fn late_joiners_take_only_free_key_locks() {
        let (mine, held, free) = (b"t110-mine", b"t110-held", b"t110-free");
        assert_ne!(stripe(held), stripe(free));
        assert_ne!(stripe(mine), stripe(held));
        // Other tests may hold a stripe for a moment.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let mut round = HeldKeys::lock([&mine[..]].into_iter());
        // Without waiting while holding `mine`: other tests take stripes in ascending order.
        let other = loop {
            if let Some(guard) = stripes()[stripe(held)].try_lock() {
                break guard;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the lock stayed taken"
            );
            std::thread::yield_now();
        };
        assert!(!round.try_lock([&free[..], &held[..]].into_iter()));
        assert!(!round.stripes.contains(&stripe(free)));
        drop(other);
        while !round.try_lock([&free[..], &held[..], &mine[..]].into_iter()) {
            assert!(
                std::time::Instant::now() < deadline,
                "the locks stayed taken"
            );
            std::thread::yield_now();
        }
        let mut taken = vec![stripe(mine), stripe(held), stripe(free)];
        taken.sort_unstable();
        taken.dedup();
        assert_eq!(round.stripes, taken);
        assert_eq!(round.guards.len(), taken.len());
    }

    #[test]
    fn floats_read_as_specified() {
        // What Redis 8.2.3's INCRBYFLOAT accepts (measured), as 64-bit floats.
        for (text, value) in [
            ("0.1", 0.1),
            ("-0", 0.0),
            ("+5", 5.0),
            ("5.", 5.0),
            (".5", 0.5),
            ("1e3", 1000.0),
            ("1E+2", 100.0),
            ("1.e2", 100.0),
            ("00012", 12.0),
            ("0x10", 16.0),
            ("0X10", 16.0),
            ("0x1p3", 8.0),
            ("0x1.8", 1.5),
            ("-0x.8", -0.5),
            ("0x1P-2", 0.25),
        ] {
            assert_eq!(parse_float(text.as_bytes()), Some(value), "{text}");
        }
        for text in ["inf", "+Inf", "INFINITY", "1e400"] {
            assert_eq!(parse_float(text.as_bytes()), Some(f64::INFINITY), "{text}");
        }
        assert_eq!(parse_float(b"-inf"), Some(f64::NEG_INFINITY));
        // And what it refuses.
        for text in [
            "", " 1", "1 ", "nan", "NaN", "abc", "1e", "--1", "+-1", "1,5", "1d", "1f", "0x",
            "0x.", "0x1p", "0x1g", "5\n", "1\0",
        ] {
            assert_eq!(parse_float(text.as_bytes()), None, "{text:?}");
        }
        // The length limit, on a number that is in range at any length.
        let long = format!("0.{}", "0".repeat(5118));
        assert_eq!(parse_float(long.as_bytes()), None);
        assert_eq!(parse_float(&long.as_bytes()[..5119]), Some(0.0));
        // Text that is not ASCII is refused, not split inside a character.
        for text in ["é1", "0é", "0xé", "-é"] {
            assert_eq!(parse_float(text.as_bytes()), None, "{text:?}");
        }
    }

    #[test]
    fn floats_beyond_a_long_double_are_refused() {
        // Redis 8.2.3 at the edges of a C long double's range (measured).
        for text in [
            "1.1897314953572318e4932",
            "1.2e4932",
            "-1e4933",
            "1e5000",
            "1.8e-4951",
            "1e-4951",
            "1e-5000",
            "0x1p16384",
            "0x1p-16446",
            "0x1p-99999",
            "0x8p16381",
        ] {
            assert_eq!(parse_float(text.as_bytes()), None, "{text}");
        }
        // Within it: infinite or zero as an f64, or exact zero whatever the exponent.
        for (text, value) in [
            ("1.18973149535723176e4932", f64::INFINITY),
            ("1e4932", f64::INFINITY),
            ("0x1p16383", f64::INFINITY),
            ("1.9e-4951", 0.0),
            ("2e-4951", 0.0),
            ("1e-4950", 0.0),
            ("0x1p-16445", 0.0),
            ("0x1.1p-16446", 0.0),
            ("0e-99999", 0.0),
            ("0e99999", 0.0),
            ("0x0p99999", 0.0),
            ("0x0p5000", 0.0),
            ("0.000e5000", 0.0),
        ] {
            assert_eq!(parse_float(text.as_bytes()), Some(value), "{text}");
        }
        // A hex mantissa longer than 64 bits still rounds to the nearest f64.
        assert_eq!(
            parse_float(b"0x1.00000000000008000001"),
            Some(1.0 + f64::EPSILON)
        );
        assert_eq!(parse_float(b"0x1.00000000000008"), Some(1.0));
    }

    #[test]
    fn floats_print_shortest_without_an_exponent() {
        for (value, text) in [
            (10.5 + 0.1, "10.6"),
            (0.0, "0"),
            (-0.0, "0"),
            (1003.0, "1003"),
            (1e20, "100000000000000000000"),
            (1e-7, "0.0000001"),
            (-100.25, "-100.25"),
            // Owner decision: 64-bit floats, so this differs from Redis's `0.3`.
            (0.1 + 0.2, "0.30000000000000004"),
        ] {
            assert_eq!(float_text(value), text);
            assert_eq!(text.parse::<f64>().ok(), Some(value + 0.0));
        }
    }

    #[test]
    fn random_fields_with_a_positive_count_never_repeat() {
        let mut rng = Rng::new();
        for len in 1..20 {
            for count in [1, 2, 5, 19, 20, 100, i64::MAX] {
                let picks = random_picks(&mut rng, len, count);
                let want = usize::try_from(count).map_or(len, |c| c.min(len));
                assert_eq!(picks.len(), want, "len {len} count {count}");
                let distinct: std::collections::HashSet<_> = picks.iter().collect();
                assert_eq!(distinct.len(), picks.len(), "a repeat: {picks:?}");
                assert!(picks.iter().all(|&p| p < len));
            }
        }
    }

    #[test]
    fn random_fields_with_a_negative_count_are_exactly_that_many() {
        let mut rng = Rng::new();
        for len in [1, 2, 7] {
            for count in [-1, -2, -7, -50, -1000] {
                let picks = random_picks(&mut rng, len, count);
                assert_eq!(picks.len() as i64, -count, "len {len} count {count}");
                assert!(picks.iter().all(|&p| p < len));
            }
        }
        // More draws than fields must repeat some.
        let picks = random_picks(&mut rng, 2, -1000);
        assert_eq!(picks.len(), 1000);
        assert!(picks.contains(&0) && picks.contains(&1));
    }

    #[test]
    fn random_draws_are_uniform() {
        // 60 000 draws over 6 positions: each count stays far within 5 standard deviations
        // (about 456) of 10 000.
        let mut rng = Rng::new();
        let mut seen = [0u32; 6];
        for p in random_picks(&mut rng, 6, -60_000) {
            seen[p] += 1;
        }
        assert!(
            seen.iter().all(|&n| (9_500..10_500).contains(&n)),
            "{seen:?}"
        );
        // A small sample of many (the sparse shuffle) is uniform too.
        let mut seen = [0u32; 40];
        for _ in 0..4_000 {
            for p in random_picks(&mut rng, 40, 3) {
                seen[p] += 1;
            }
        }
        assert!(seen.iter().all(|&n| (200..400).contains(&n)), "{seen:?}");
        for _ in 0..200 {
            let picks = random_picks(&mut rng, 1_000, 9);
            let distinct: std::collections::HashSet<_> = picks.iter().collect();
            assert_eq!(distinct.len(), 9);
        }
        // Every pair of 4 positions comes up as a positive-count sample of 2.
        let mut pairs = std::collections::HashMap::new();
        for _ in 0..6_000 {
            let mut pick = random_picks(&mut rng, 4, 2);
            pick.sort_unstable();
            *pairs.entry(pick).or_insert(0u32) += 1;
        }
        assert_eq!(pairs.len(), 6);
        assert!(
            pairs.values().all(|&n| (750..1_250).contains(&n)),
            "{pairs:?}"
        );
    }

    #[test]
    fn random_pairs_keep_their_shape_between_pods() {
        let pairs = Reply::Pairs(vec![
            (Reply::Bulk(b"a".to_vec()), Reply::Bulk(b"1".to_vec())),
            (Reply::Bulk(b"a".to_vec()), Reply::Bulk(b"1".to_vec())),
        ]);
        let command = args("HRANDFIELD h -2 WITHVALUES");
        assert_eq!(reshape(&command, from_proto(to_proto(&pairs))), pairs);
        // Only for that command.
        let other = from_proto(to_proto(&pairs));
        assert_eq!(reshape(&args("HRANDFIELD h -2"), other.clone()), other);
        // A client gets the pairs flat.
        assert_eq!(shown(&pairs), "[ $a $1 $a $1 ]");
    }

    #[test]
    fn scan_cursors_read_as_specified() {
        // Redis 8.2.3's `string2ull` (measured with HSCAN and SCAN).
        for (text, value) in [
            ("0", 0),
            ("5", 5),
            ("+5", 5),
            ("05", 5),
            (" 5", 5),
            ("-0", 0),
            (" -1", u64::MAX),
            ("18446744073709551615", u64::MAX),
            // The text ends at the first NUL byte (T132).
            ("5\0x", 5),
            ("0\0", 0),
            (" 3\0", 3),
        ] {
            assert_eq!(parse_scan_cursor(text.as_bytes()), Some(value), "{text:?}");
        }
        for text in [
            "",
            "x",
            "-1",
            "1.5",
            "5 ",
            "18446744073709551616",
            "- 1",
            " ",
            "\0",
            "\x005",
            " \0",
            "-\0",
        ] {
            assert_eq!(parse_scan_cursor(text.as_bytes()), None, "{text:?}");
        }
    }
}

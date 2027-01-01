//! `FT.AGGREGATE … WITHCURSOR` and `FT.CURSOR`: an aggregation's rows in
//! batches.
//!
//! The pod that answers the `FT.AGGREGATE` computes the whole result, as it does without a
//! cursor, keeps the rows it has not sent yet in memory ([`Cursors`]) and replies with the
//! first batch and the cursor's id. The id names that pod: its partition and its position
//! among the partition's pods ([`pod_of`]). Any pod forwards an `FT.CURSOR READ` or `DEL` for
//! the id to it (the internal `FT._CURSOR`), so a client whose pooled connections reach other
//! pods can still read its cursor; a cursor whose pod restarted or cannot be reached is not
//! found, like an unknown cursor in Redis.
//!
//! As in Redis 8.2.3: a batch holds `COUNT` rows (1000 unless given), and the id is 0 once a
//! batch holds fewer, the cursor then gone; a cursor idle for longer than its `MAXIDLE` (at
//! most and by default 300 000 ms) is gone; an index has at most 128 cursors open (on each
//! pod), and a pod may limit the memory of all its cursors; after `FT.DROPINDEX` the next read of
//! a cursor of that index fails. The totals of each batch follow Redis's ([`Left::next`]).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tonic::{Code, Request, Status};

use rations::aggregate::cursor::Options;
use rations::aggregate::cursors::{
    self as store, Batch, DEFAULT_COUNT, MAX_IDLE_MS, NO_SUCH_CURSOR,
};
use rations::aggregate::Outcome;
use rations::wire::start_cursor;

use super::aggregate;
use super::reply::Reply;
use super::{index, keys};
use crate::query_limit::QueryLimit;
use crate::router::Router;
use crate::Node;

/// How often the cursors that went idle for too long, or whose index was dropped, are freed.
const SWEEP_EVERY: Duration = Duration::from_secs(1);

/// The bits of a cursor id, from the lowest: a random number, then the position of the pod
/// that keeps the cursor among its partition's pods plus one (0: not known), then the
/// partition. Ids stay below 2^53, so a client that reads them as a double keeps them whole.
const RANDOM_BITS: u32 = 32;
const MEMBER_BITS: u32 = 8;
const PARTITION_BITS: u32 = 13;

// ------------------------------------------------------------------ ids

/// A new id for a cursor kept by pod `member` (if known) of `partition`; `None` if the
/// partition does not fit in an id.
fn new_id(partition: u32, member: Option<usize>) -> Option<i64> {
    if partition >= 1 << PARTITION_BITS {
        return None;
    }
    let code = member
        .and_then(|m| u64::try_from(m).ok())
        .filter(|m| *m < (1 << MEMBER_BITS) - 1)
        .map_or(0, |m| m + 1);
    // Odd, so never 0.
    let random = crate::random_id() & ((1 << RANDOM_BITS) - 1);
    i64::try_from(
        u64::from(partition) << (RANDOM_BITS + MEMBER_BITS) | code << RANDOM_BITS | random,
    )
    .ok()
}

/// The pod that keeps cursor `id`: its partition, and its position among the partition's pods
/// if the id names it. `None` for an id no cursor has.
fn pod_of(id: i64) -> Option<(u32, Option<usize>)> {
    let id = u64::try_from(id)
        .ok()
        .filter(|id| *id != 0 && *id >> (RANDOM_BITS + MEMBER_BITS + PARTITION_BITS) == 0)?;
    let partition = u32::try_from(id >> (RANDOM_BITS + MEMBER_BITS)).ok()?;
    let code = (id >> RANDOM_BITS) & ((1 << MEMBER_BITS) - 1);
    let member = code.checked_sub(1).and_then(|m| usize::try_from(m).ok());
    Some((partition, member))
}

/// `FT.CURSOR READ`'s error for an unknown cursor: Redis prints the id's low 32 bits as a
/// signed number.
fn not_found(id: i64) -> Reply {
    Reply::from(store::not_found(id))
}

// ------------------------------------------------------------------ the cursors of a pod

/// The cursors this pod keeps (T111): the library's store, and the task that sweeps it.
#[derive(Debug, Default)]
pub(crate) struct Cursors {
    store: store::Cursors,
    /// Whether a task frees idle cursors (it stops when none is left).
    sweeping: AtomicBool,
}

/// A batch as one pod sends it to another: `[next id (0: the last), RESP2 total, RESP3 total,
/// [warnings], [rows]]`, each row its names and values in turn.
fn wire(id: i64, batch: Batch) -> Reply {
    Reply::Array(vec![
        Reply::Integer(id),
        Reply::Integer(batch.total as i64),
        Reply::Integer(batch.total_to_last_row as i64),
        Reply::Array(batch.warnings.into_iter().map(Reply::text).collect()),
        Reply::Array(
            batch
                .rows
                .iter()
                .map(|row| {
                    Reply::Array(
                        aggregate::pairs(row)
                            .into_iter()
                            .flat_map(|(name, value)| [name, value])
                            .collect(),
                    )
                })
                .collect(),
        ),
    ])
}

/// The client's reply for a batch in [`wire`] form: Redis's results then the cursor id, in
/// RESP2 and in RESP3. Any other reply (`OK`, an error) is the client's as it is.
fn client_reply(reply: Reply) -> Reply {
    let Reply::Array(items) = reply else {
        return reply;
    };
    let Ok(
        [Reply::Integer(id), Reply::Integer(two), Reply::Integer(three), Reply::Array(warnings), Reply::Array(rows)],
    ) = <[Reply; 5]>::try_from(items)
    else {
        return Reply::err("unexpected reply from the pod that keeps the cursor");
    };
    let warnings = warnings
        .into_iter()
        .map(|warning| match warning {
            Reply::Bulk(text) => String::from_utf8_lossy(&text).into_owned(),
            _ => String::new(),
        })
        .collect();
    let rows = rows
        .into_iter()
        .map(|row| {
            let mut pairs = Vec::new();
            if let Reply::Array(items) = row {
                let mut items = items.into_iter();
                while let (Some(name), Some(value)) = (items.next(), items.next()) {
                    pairs.push((name, value));
                }
            }
            pairs
        })
        .collect();
    let total = |n: i64| u64::try_from(n).unwrap_or(0);
    let (two, three) = aggregate::shapes(total(two), total(three), rows, warnings);
    Reply::ByProto(
        Box::new(Reply::Array(vec![two, Reply::Integer(id)])),
        Box::new(Reply::Array(vec![three, Reply::Integer(id)])),
    )
}

/// A batch of the store, or its error, as a pod sends it.
fn batch_reply(result: rations::Result<(i64, Batch)>) -> Reply {
    match result {
        Ok((id, batch)) => wire(id, batch),
        Err(error) => Reply::from(error),
    }
}

impl Cursors {
    /// The cursors of a pod that keep at most `max` bytes together.
    pub(crate) fn with_max_bytes(max: usize) -> Self {
        Self {
            store: store::Cursors::with_max_bytes(max),
            sweeping: AtomicBool::new(false),
        }
    }

    /// A place for a new cursor on `index`, under the limits of the index and of the pod.
    fn reserve(&self, node: &Node, index: &str, pod: (u32, Option<usize>)) -> Result<i64, Reply> {
        let made_of: store::Made<'_> = &|name| index::made(node, name);
        let mut new_id = || {
            new_id(pod.0, pod.1).ok_or_else(|| {
                rations::Error::InvalidArgument(format!(
                    "cursors need a partition number below {}",
                    1u32 << PARTITION_BITS
                ))
            })
        };
        self.store
            .reserve(index, made_of(index), &mut new_id, made_of)
            .map_err(Reply::from)
    }

    /// Gives up the place of cursor `id` if its rows were never made.
    fn cancel(&self, id: i64) {
        self.store.cancel(id);
    }

    /// The first batch of the reserved cursor `id`, in [`wire`] form; the cursor keeps the
    /// rest, or is gone if this batch is the last or the rest does not fit in the pod's limit. Fails
    /// without an open cursor once the time limit of the call has passed.
    fn start(
        &self,
        node: &Node,
        id: i64,
        outcome: Outcome,
        count: usize,
        max_idle: Duration,
    ) -> Reply {
        let made_of: store::Made<'_> = &|name| index::made(node, name);
        let (page, deadline) = ((count, max_idle), QueryLimit::current().deadline());
        let started = start_cursor(&self.store, id, outcome, page, made_of, deadline);
        batch_reply(started)
    }

    /// `READ`: the next batch of cursor `id` through `index` (the one the alias stands for) in
    /// [`wire`] form, `count` rows (a negative count: all that are left; 0: as many as before),
    /// or Redis's error; also for a cursor opened on another index.
    fn read(&self, node: &Node, index: &str, id: i64, count: i64) -> Reply {
        batch_reply(
            self.store
                .read(index, id, count, &|name| index::made(node, name)),
        )
    }

    /// `DEL` through `index` (the one the alias stands for): `OK`, or Redis's error for an
    /// unknown cursor, or one opened on another index.
    fn delete(&self, index: &str, id: i64) -> Reply {
        match self.store.delete(index, id) {
            Ok(()) => Reply::Simple("OK"),
            Err(error) => Reply::from(error),
        }
    }

    /// Frees the cursors idle for longer than their `MAXIDLE`, and the rows of those whose
    /// index was dropped. Returns how many cursors went.
    pub(crate) fn sweep(&self, node: &Node) -> usize {
        self.store.sweep(&|name| index::made(node, name))
    }

    /// Starts the task that sweeps the cursors every [`SWEEP_EVERY`], unless it runs. It ends
    /// when no cursor is left, or the node is gone.
    fn keep_sweeping(node: &Arc<Node>) {
        if node.cursors.sweeping.swap(true, Ordering::AcqRel) {
            return;
        }
        let weak = Arc::downgrade(node);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(SWEEP_EVERY).await;
                let Some(node) = weak.upgrade() else {
                    return;
                };
                node.cursors.sweep(&node);
                if node.cursors.store.is_empty() {
                    node.cursors.sweeping.store(false, Ordering::Release);
                    return;
                }
            }
        });
    }

    /// How many rows the cursors keep, for tests.
    #[cfg(test)]
    fn rows_kept(&self) -> usize {
        self.store.rows_kept()
    }
}

// ------------------------------------------------------------------ the commands

/// `FT.AGGREGATE … WITHCURSOR` on the pod asked: holds a place under `index`'s limit, waits
/// for the aggregation's `rows`, then replies with the first batch and keeps the rest.
pub(super) async fn open(
    node: &Arc<Node>,
    index: &str,
    options: Options,
    rows: impl std::future::Future<Output = Result<Outcome, Reply>>,
) -> Reply {
    let pod = match &node.router {
        Some(router) => (router.partition(), router.member()),
        None => (node.partition, None),
    };
    let id = match node.cursors.reserve(node, index, pod) {
        Ok(id) => id,
        Err(error) => return error,
    };
    // Gives the place up if the rows fail, the client goes away or the time limit passes before the
    // cursor is open. An open one stays.
    let _place = scopeguard::guard((), |()| node.cursors.cancel(id));
    let outcome = match rows.await {
        Ok(outcome) => outcome,
        Err(error) => return error,
    };
    let count = options.count.unwrap_or(DEFAULT_COUNT) as usize;
    let max_idle = options.max_idle.unwrap_or(MAX_IDLE_MS).min(MAX_IDLE_MS);
    let reply = node.cursors.start(
        node,
        id,
        outcome,
        count,
        Duration::from_millis(u64::from(max_idle)),
    );
    if matches!(&reply, Reply::Array(items) if items.first() != Some(&Reply::Integer(0))) {
        Cursors::keep_sweeping(node);
    }
    client_reply(reply)
}

/// Runs a client's `FT.CURSOR READ|DEL|GC index id …`, with Redis's checks in Redis's order:
/// the arguments, the index, the subcommand, the id, `READ`'s `COUNT`, then the cursor.
pub(crate) async fn run(node: &Arc<Node>, args: &[Vec<u8>]) -> Reply {
    if args.len() < 4 {
        return Reply::err("wrong number of arguments for 'FT.CURSOR' command");
    }
    let asked = String::from_utf8_lossy(&args[2]).into_owned();
    // An alias is the index it stands for, as in the other index calls.
    let name = index::name_of(node, &asked).await;
    run_on(node, &name, args).await
}

/// [`run`] through the index `name`, whatever `args` names.
pub(crate) async fn run_on(node: &Arc<Node>, name: &str, args: &[Vec<u8>]) -> Reply {
    if let Err(error) = index::fetch_def(node, name).await {
        return error;
    }
    let sub = args[1].to_ascii_uppercase();
    if !matches!(sub.as_slice(), b"READ" | b"DEL" | b"GC") {
        return Reply::error("Unknown subcommand");
    }
    let Some(id) = keys::parse_int(&args[3]) else {
        return Reply::error("Bad cursor ID");
    };
    match sub.as_slice() {
        // Redis collects its idle cursors; here they go when idle for too long, so this
        // collects what the periodic sweep has not yet.
        b"GC" => Reply::Integer(node.cursors.sweep(node) as i64),
        b"DEL" => forward(node, name, id, "DEL", 0).await,
        _ => {
            // One argument more is ignored; with more, the first must be COUNT.
            let mut count = 0;
            if args.len() > 5 {
                if !args[4].eq_ignore_ascii_case(b"COUNT") {
                    return Reply::error(format!(
                        "Unknown argument `{}`",
                        String::from_utf8_lossy(&args[4])
                    ));
                }
                match keys::parse_int(&args[5]) {
                    Some(n) => count = n,
                    None => {
                        return Reply::error(format!(
                            "Bad value for COUNT: `{}`",
                            String::from_utf8_lossy(&args[5])
                        ))
                    }
                }
            }
            client_reply(forward(node, name, id, "READ", count).await)
        }
    }
}

/// Runs `FT._CURSOR op id count index` on the pod that keeps cursor `id`: here, or on the pod the id
/// names, or (an id that names only a partition) on each pod of the partition until one has
/// it. A pod that cannot be reached has no cursor ([`failed`]).
async fn forward(node: &Arc<Node>, index: &str, id: i64, op: &str, count: i64) -> Reply {
    let missing = if op == "READ" {
        not_found(id)
    } else {
        Reply::error(NO_SUCH_CURSOR)
    };
    let args = vec![
        b"FT._CURSOR".to_vec(),
        op.as_bytes().to_vec(),
        id.to_string().into_bytes(),
        count.to_string().into_bytes(),
        index.as_bytes().to_vec(),
    ];
    let Some(router) = node.router.as_ref() else {
        return internal(node, &args);
    };
    let Some((partition, member)) = pod_of(id).filter(|(p, _)| *p < router.partitions()) else {
        return missing;
    };
    let here = partition == router.partition();
    match member {
        Some(member) if here && Some(member) == router.member() => internal(node, &args),
        Some(member) => call(router, partition, member, args)
            .await
            .unwrap_or_else(|status| failed(&status, &missing)),
        None => {
            if here {
                let reply = internal(node, &args);
                if reply != missing {
                    return reply;
                }
            }
            // A pod that failed otherwise may have had the cursor: its error, if none had it.
            let mut failure = None;
            for member in 0..router.pods(partition) {
                if here && Some(member) == router.member() {
                    continue;
                }
                match call(router, partition, member, args.clone()).await {
                    Ok(reply) if reply != missing => return reply,
                    Ok(_) => {}
                    Err(status) => {
                        let reply = failed(&status, &missing);
                        if reply != missing {
                            failure.get_or_insert(reply);
                        }
                    }
                }
            }
            failure.unwrap_or(missing)
        }
    }
}

/// Starts the error of a call to the pod that keeps a cursor; `typed::status_of` reads what follows.
pub(crate) const FAILED: &str = "the pod that keeps the cursor failed: ";

/// What a failed call to a pod that may keep a cursor answers: a pod that cannot be reached,
/// or is not there, has no cursor; any other failure is an error, as
/// the pod may have kept the cursor, and a `READ` may have taken a batch from it.
fn failed(status: &Status, missing: &Reply) -> Reply {
    match status.code() {
        Code::Unavailable | Code::NotFound => missing.clone(),
        // The kind of the failure stays: a connection that broke is not the caller's fault.
        _ => {
            let text = format!("{FAILED}{}", status.message());
            keys::status_reply(&Status::new(keys::code_of(status), text), false)
        }
    }
}

/// Runs the internal `args` on pod `member` of `partition`.
async fn call(
    router: &Router,
    partition: u32,
    member: usize,
    args: Vec<Vec<u8>>,
) -> Result<Reply, Status> {
    let message = crate::pb::ForwardRequest { args };
    router
        .call_pod(partition, member, |channel| async move {
            let mut forward = Request::new(message);
            router.route().mark(&mut forward);
            crate::pb::internal_client::InternalClient::new(channel)
                .max_decoding_message_size(crate::router::MAX_INTERNAL_MESSAGE_BYTES)
                .forward(forward)
                .await
        })
        .await
        .map(|reply| keys::from_proto(reply.into_inner()))
}

/// The internal `FT._CURSOR READ|DEL id count index` on the pod that keeps the cursor: a batch in
/// [`wire`] form, `OK`, or Redis's error.
pub(crate) fn internal(node: &Node, args: &[Vec<u8>]) -> Reply {
    let Some(id) = args.get(2).and_then(|id| keys::parse_int(id)) else {
        return Reply::error("Bad cursor ID");
    };
    let count = args
        .get(3)
        .and_then(|count| keys::parse_int(count))
        .unwrap_or(0);
    let Some(index) = args.get(4).map(|index| String::from_utf8_lossy(index)) else {
        return Reply::err("the index of the cursor is missing");
    };
    match args.get(1).map(|op| op.to_ascii_uppercase()).as_deref() {
        Some(b"READ") => node.cursors.read(node, &index, id, count),
        Some(b"DEL") => node.cursors.delete(&index, id),
        _ => Reply::err("unknown cursor operation"),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use rations::aggregate::cursors::DROPPED;
    use rations::db::{Config, Database};

    use super::super::target::{self, Call, Target};
    use super::*;

    #[test]
    fn an_id_names_the_pod_that_keeps_the_cursor() {
        for (partition, member) in [(0, Some(0)), (2, Some(1)), (8191, Some(254)), (5, None)] {
            let id = new_id(partition, member).unwrap();
            assert!(id > 0 && id < 1 << 53, "{id}");
            assert_eq!(pod_of(id), Some((partition, member)));
        }
        // A position that does not fit is not named; a partition that does not fit has no id.
        assert_eq!(pod_of(new_id(1, Some(255)).unwrap()), Some((1, None)));
        assert_eq!(new_id(8192, Some(0)), None);
        for id in [0, -5, 1 << 53, i64::MAX] {
            assert_eq!(pod_of(id), None, "{id}");
        }
        // Redis prints an unknown id's low 32 bits as a signed number.
        let text = |id: i64| match not_found(id) {
            Reply::Error(text) => String::from_utf8(text).unwrap(),
            other => panic!("{other:?}"),
        };
        assert_eq!(text(5), "Cursor not found, id: 5");
        assert_eq!(text(3_000_000_000), "Cursor not found, id: -1294967296");
        assert_eq!(text(i64::MAX), "Cursor not found, id: -1");
    }

    fn node() -> Arc<Node> {
        Arc::new(Node::new(
            Database::new(Config {
                log_enabled: true,
                ..Config::default()
            }),
            "m",
        ))
    }

    fn command(line: &str) -> Vec<Vec<u8>> {
        line.split(' ').map(|s| s.as_bytes().to_vec()).collect()
    }

    /// An index `ix` over `d:0 … d:{n-1}`, with `n` the number.
    async fn indexed(n: usize) -> Arc<Node> {
        let node = node();
        create(&node, n).await;
        node
    }

    /// Creates the index `ix` of [`indexed`] on `node`.
    async fn create(node: &Arc<Node>, n: usize) {
        let created = index::run(
            node,
            &command("FT.CREATE ix ON HASH PREFIX 1 d: SCHEMA n NUMERIC SORTABLE"),
        )
        .await;
        assert_eq!(created, Some(Reply::Simple("OK")));
        let collection = node.db.collection("ix").unwrap();
        for i in 0..n {
            index::store_hash(
                &collection,
                &format!("d:{i}"),
                &[(b"n".to_vec(), i.to_string().into_bytes())],
                None,
            )
            .unwrap();
        }
    }

    async fn aggregate(node: &Arc<Node>, line: &str) -> Reply {
        let ix = Target::Index("ix".to_owned());
        match target::run(node, Call::Aggregate, &ix, &command(line), &[]).await {
            Ok((_, reply)) | Err(reply) => reply,
        }
    }

    /// The cursor id of a reply.
    fn id_of(reply: &Reply) -> i64 {
        match reply {
            Reply::ByProto(two, _) => match &**two {
                Reply::Array(items) => match items.last() {
                    Some(Reply::Integer(id)) => *id,
                    other => panic!("{other:?}"),
                },
                other => panic!("{other:?}"),
            },
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn an_idle_cursor_expires_and_its_rows_are_freed() {
        let node = indexed(10).await;
        let opened = aggregate(
            &node,
            "FT.AGGREGATE ix * LOAD 1 @n WITHCURSOR COUNT 3 MAXIDLE 100",
        )
        .await;
        let id = id_of(&opened);
        assert_ne!(id, 0);
        assert_eq!(node.cursors.rows_kept(), 7);
        // Read within MAXIDLE, it stays.
        let read = node.cursors.read(&node, "ix", id, 0);
        assert!(
            matches!(&read, Reply::Array(items) if items[0] == Reply::Integer(id)),
            "{read:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert_eq!(node.cursors.sweep(&node), 1);
        assert_eq!(node.cursors.rows_kept(), 0);
        assert_eq!(node.cursors.read(&node, "ix", id, 0), not_found(id));
        assert_eq!(node.cursors.delete("ix", id), Reply::error(NO_SUCH_CURSOR));
        // Expired but not yet swept, it is just as gone.
        let id = id_of(
            &aggregate(
                &node,
                "FT.AGGREGATE ix * LOAD 1 @n WITHCURSOR COUNT 3 MAXIDLE 50",
            )
            .await,
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(node.cursors.read(&node, "ix", id, 0), not_found(id));
        assert_eq!(node.cursors.rows_kept(), 0);
    }

    #[tokio::test]
    async fn an_index_has_at_most_128_cursors_open() {
        let node = indexed(5).await;
        let mut ids = Vec::new();
        for _ in 0..store::INDEX_CURSOR_LIMIT {
            ids.push(id_of(
                &aggregate(&node, "FT.AGGREGATE ix * LOAD 1 @n WITHCURSOR COUNT 1").await,
            ));
        }
        let limit = Reply::error("too many open cursors on one index: at most 128");
        assert_eq!(
            aggregate(&node, "FT.AGGREGATE ix * LOAD 1 @n WITHCURSOR COUNT 1").await,
            limit
        );
        // Even for a result that fits in one batch, as in Redis; without a cursor it works.
        assert_eq!(
            aggregate(&node, "FT.AGGREGATE ix * WITHCURSOR COUNT 100").await,
            limit
        );
        assert!(matches!(
            aggregate(&node, "FT.AGGREGATE ix * LOAD 1 @n").await,
            Reply::ByProto(..)
        ));
        // A cursor read to the end or deleted makes room.
        assert_eq!(node.cursors.delete("ix", ids[0]), Reply::Simple("OK"));
        assert_ne!(
            id_of(&aggregate(&node, "FT.AGGREGATE ix * LOAD 1 @n WITHCURSOR COUNT 1").await),
            0
        );
        let last = node.cursors.read(&node, "ix", ids[1], -1);
        assert!(
            matches!(&last, Reply::Array(items) if items[0] == Reply::Integer(0)),
            "{last:?}"
        );
        assert_ne!(
            id_of(&aggregate(&node, "FT.AGGREGATE ix * LOAD 1 @n WITHCURSOR COUNT 1").await),
            0
        );
        assert_eq!(
            aggregate(&node, "FT.AGGREGATE ix * LOAD 1 @n WITHCURSOR COUNT 1").await,
            limit
        );
    }

    #[tokio::test]
    async fn a_dropped_index_frees_its_cursors_rows() {
        let node = indexed(10).await;
        let line = "FT.AGGREGATE ix * LOAD 1 @n WITHCURSOR COUNT 3";
        let (a, b, c) = (
            id_of(&aggregate(&node, line).await),
            id_of(&aggregate(&node, line).await),
            id_of(&aggregate(&node, line).await),
        );
        assert_eq!(
            index::run(&node, &command("FT.DROPINDEX ix")).await,
            Some(Reply::Simple("OK"))
        );
        assert_eq!(node.cursors.sweep(&node), 0);
        assert_eq!(node.cursors.rows_kept(), 0);
        // As in Redis: the first READ says why, later ones find nothing, DEL still answers OK.
        assert_eq!(node.cursors.read(&node, "ix", a, 0), Reply::error(DROPPED));
        assert_eq!(node.cursors.read(&node, "ix", a, 0), not_found(a));
        assert_eq!(node.cursors.delete("ix", a), Reply::Simple("OK"));
        assert_eq!(node.cursors.delete("ix", a), Reply::Simple("OK"));
        assert_eq!(node.cursors.delete("ix", b), Reply::Simple("OK"));
        assert_eq!(node.cursors.delete("ix", b), Reply::error(NO_SUCH_CURSOR));
        // An index created again under the same name is another one.
        let created = index::run(
            &node,
            &command("FT.CREATE ix ON HASH PREFIX 1 d: SCHEMA n NUMERIC SORTABLE"),
        )
        .await;
        assert_eq!(created, Some(Reply::Simple("OK")));
        assert_eq!(node.cursors.read(&node, "ix", c, 0), Reply::error(DROPPED));
    }

    #[tokio::test]
    async fn a_sweep_leaves_a_cursor_opened_while_it_ran() {
        let node = indexed(10).await;
        let line = "FT.AGGREGATE ix * LOAD 1 @n WITHCURSOR COUNT 3";
        let old = id_of(&aggregate(&node, line).await);
        // The sweep notes the open cursors and finds `ix` dropped; before it frees their
        // rows, `ix` is created again and a cursor is opened on it.
        let checked = node.cursors.store.opened_on();
        assert_eq!(
            index::run(&node, &command("FT.DROPINDEX ix")).await,
            Some(Reply::Simple("OK"))
        );
        let now_made = HashMap::from([("ix".to_owned(), index::made(&node, "ix"))]);
        create(&node, 10).await;
        let new = id_of(&aggregate(&node, line).await);
        assert_ne!(new, 0);
        assert_eq!(node.cursors.store.free(checked, &now_made), 0);
        // Only the cursor it noted lost its rows.
        assert_eq!(node.cursors.rows_kept(), 7);
        assert_eq!(
            node.cursors.read(&node, "ix", old, 0),
            Reply::error(DROPPED)
        );
        match node.cursors.read(&node, "ix", new, 0) {
            Reply::Array(wire) => {
                assert_eq!(wire[0], Reply::Integer(new));
                assert!(matches!(&wire[4], Reply::Array(rows) if rows.len() == 3));
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_pod_that_fails_otherwise_than_unreachable_is_an_error() {
        let missing = not_found(5);
        for status in [Status::unavailable("down"), Status::not_found("no pod 3")] {
            assert_eq!(failed(&status, &missing), missing);
        }
        // The pod may have taken a batch: the client is told the call failed, not that the
        // cursor is gone.
        for status in [
            Status::deadline_exceeded("timed out"),
            Status::internal("bad reply"),
            Status::unknown("reset"),
        ] {
            let reply = failed(&status, &missing);
            assert_ne!(reply, missing);
            assert!(matches!(reply, Reply::Error(_)), "{reply:?}");
        }
    }
}

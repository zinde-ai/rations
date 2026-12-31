//! The write of many hashes in one call: how its words are laid out, how they are split over the
//! partitions, and how the partitions' outcomes become one.
//!
//! The words are [`NAME`], then for each entry its key, the number of its fields, and the name and
//! value of each. The reply is `[written, new fields, [[position, error], …]]`, a position being
//! the number of an entry in the command.

use std::sync::Arc;

use super::keys::{partition_of, route_to};
use super::reply::Reply;
use super::Access;
use crate::route::Route;
use crate::Node;

/// The command's name: private to the pods, so it is no name of Redis.
pub(crate) const NAME: &str = "_hash_set_many";

/// The most entries of one write round on a master. A longer call takes several rounds, so
/// the other writes and the searches of the partition get their turn between them.
const MAX_ENTRIES: usize = 1024;

/// A key and its fields: name, value, name, value, ….
type Entry<'a> = (&'a [u8], &'a [Vec<u8>]);

/// The entries of the command `args`, `None` if its words are not laid out as they should be.
pub(crate) fn entries(args: &[Vec<u8>]) -> Option<Vec<Entry<'_>>> {
    let mut rest = args.get(1..)?;
    let mut entries = Vec::new();
    while let [key, count, tail @ ..] = rest {
        let words = std::str::from_utf8(count)
            .ok()?
            .parse::<usize>()
            .ok()?
            .checked_mul(2)?;
        let (fields, tail) = tail.split_at_checked(words)?;
        entries.push((key.as_slice(), fields));
        rest = tail;
    }
    rest.is_empty().then_some(entries)
}

/// What became of the entries of a command, or of a part of it.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Outcome {
    pub(crate) written: u64,
    pub(crate) new_fields: u64,
    /// The entries that were not written: their positions, ascending, and the errors.
    pub(crate) rejected: Vec<(usize, Reply)>,
}

impl Outcome {
    pub(crate) fn into_reply(self) -> Reply {
        let integer = |n: u64| Reply::Integer(i64::try_from(n).unwrap_or(i64::MAX));
        Reply::Array(vec![
            integer(self.written),
            integer(self.new_fields),
            Reply::Array(
                self.rejected
                    .into_iter()
                    .map(|(position, error)| Reply::Array(vec![integer(position as u64), error]))
                    .collect(),
            ),
        ])
    }

    /// The outcome in a reply, or the reply back if it holds none (an error).
    fn from_reply(reply: Reply) -> Result<Outcome, Reply> {
        let parse = |reply: &Reply| {
            let count = |reply: &Reply| match reply {
                Reply::Integer(n) => u64::try_from(*n).ok(),
                _ => None,
            };
            let Reply::Array(parts) = reply else {
                return None;
            };
            let [written, new_fields, Reply::Array(rejected)] = parts.as_slice() else {
                return None;
            };
            Some(Outcome {
                written: count(written)?,
                new_fields: count(new_fields)?,
                rejected: rejected
                    .iter()
                    .map(|item| match item {
                        Reply::Array(pair) => match pair.as_slice() {
                            [position, error] => {
                                Some((usize::try_from(count(position)?).ok()?, error.clone()))
                            }
                            _ => None,
                        },
                        _ => None,
                    })
                    .collect::<Option<_>>()?,
            })
        };
        match parse(&reply) {
            Some(outcome) => Ok(outcome),
            None if matches!(reply, Reply::Error(_)) => Err(reply),
            None => Err(Reply::err("unexpected reply to a write of many hashes")),
        }
    }
}

/// Runs the command: each partition's entries on its master, the partitions side by side. The
/// first error of a partition, if any, is the reply; what the others wrote stays. Entries refused
/// because the slot table is old are placed again, once.
pub(crate) async fn route(node: &Arc<Node>, args: &[Vec<u8>]) -> Reply {
    let Some(entries) = entries(args) else {
        return Reply::err("a malformed write of many hashes");
    };
    let entries: Placed<'_> = entries.into_iter().enumerate().collect();
    run(node, entries)
        .await
        .map_or_else(|error| error, Outcome::into_reply)
}

async fn run(node: &Arc<Node>, entries: Placed<'_>) -> Result<Outcome, Reply> {
    let route = node.route();
    let mut all = Outcome::default();
    if let Some((left, error)) = run_parts(node, &route, entries, &mut all).await? {
        let next = node.newer_route(&route).await.ok_or(error)?;
        if let Some((_, error)) = run_parts(node, &next, left, &mut all).await? {
            return Err(error);
        }
    }
    all.rejected.sort_by_key(|&(position, _)| position);
    Ok(all)
}

/// Runs `entries` by `route` and adds what became of them to `all`. Returns those that were refused
/// because `route` is old, with the error.
async fn run_parts<'a>(
    node: &Arc<Node>,
    route: &Route,
    entries: Placed<'a>,
    all: &mut Outcome,
) -> Result<Option<(Placed<'a>, Reply)>, Reply> {
    let calls = split(route, entries)?
        .into_iter()
        .map(|(partition, entries)| async move {
            let part = route.part();
            let (outcome, stopped) = run_part(node, &part, partition, entries).await;
            (outcome, stopped, part)
        });
    let mut refused: Option<(Placed<'a>, Reply)> = None;
    for (outcome, stopped, part) in futures::future::join_all(calls).await {
        route.note(&part);
        all.written += outcome.written;
        all.new_fields += outcome.new_fields;
        all.rejected.extend(outcome.rejected);
        match stopped {
            None => {}
            Some((left, error)) if part.is_stale() => {
                refused.get_or_insert((Vec::new(), error)).0.extend(left);
            }
            Some((_, error)) => return Err(error),
        }
    }
    Ok(refused)
}

/// Entries with their positions in the command.
type Placed<'a> = Vec<(usize, Entry<'a>)>;

/// `entries` by partition, each partition's in their order.
fn split<'a>(route: &Route, entries: Placed<'a>) -> Result<Vec<(u32, Placed<'a>)>, Reply> {
    let mut parts = std::collections::BTreeMap::<u32, Placed<'a>>::new();
    for (position, entry) in entries {
        let partition = partition_of(route, entry.0)?;
        parts.entry(partition).or_default().push((position, entry));
    }
    Ok(parts.into_iter().collect())
}

/// Writes one partition's entries on its master, a round after another. The first error ends it: what
/// was written until then, and the entries from that round on with the error.
async fn run_part<'a>(
    node: &Arc<Node>,
    route: &Route,
    partition: u32,
    entries: Placed<'a>,
) -> (Outcome, Option<(Placed<'a>, Reply)>) {
    let mut all = Outcome::default();
    for (at, round) in entries.chunks(MAX_ENTRIES).enumerate() {
        if let Err(error) = run_round(node, route, partition, round, &mut all).await {
            let left = entries[at * MAX_ENTRIES..].to_vec();
            return (all, Some((left, error)));
        }
    }
    (all, None)
}

/// Writes one round of entries, and adds what became of them to `all`.
async fn run_round(
    node: &Arc<Node>,
    route: &Route,
    partition: u32,
    round: &[(usize, Entry<'_>)],
    all: &mut Outcome,
) -> Result<(), Reply> {
    let mut args = vec![NAME.as_bytes().to_vec()];
    for (_, (key, fields)) in round {
        args.push(key.to_vec());
        args.push((fields.len() / 2).to_string().into_bytes());
        args.extend_from_slice(fields);
    }
    let reply = route_to(node, route, partition, args, Access::Add).await;
    let outcome = Outcome::from_reply(reply)?;
    all.written += outcome.written;
    all.new_fields += outcome.new_fields;
    for (at, error) in outcome.rejected {
        let Some((position, _)) = round.get(at) else {
            return Err(Reply::err("unexpected reply to a write of many hashes"));
        };
        all.rejected.push((*position, error));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(line: &str) -> Vec<Vec<u8>> {
        line.split(' ').map(|w| w.as_bytes().to_vec()).collect()
    }

    #[test]
    fn entries_are_read_by_their_counts() {
        let args = words("_hash_set_many a 1 f v b 0 c 2 f v g w");
        let read = entries(&args).unwrap();
        let keys: Vec<&[u8]> = read.iter().map(|(key, _)| *key).collect();
        assert_eq!(keys, [b"a", b"b", b"c"]);
        let sizes: Vec<usize> = read.iter().map(|(_, fields)| fields.len()).collect();
        assert_eq!(sizes, [2, 0, 4]);
        assert_eq!(entries(&args[..1]), Some(Vec::new()));
        for bad in [
            "_hash_set_many a",
            "_hash_set_many a 1 f",
            "_hash_set_many a x f v",
            "_hash_set_many a -1",
            "_hash_set_many a 1 f v b",
            "_hash_set_many a 18446744073709551615 f v",
        ] {
            assert_eq!(entries(&words(bad)), None, "{bad}");
        }
    }

    #[test]
    fn an_outcome_round_trips_through_its_reply() {
        let outcome = || Outcome {
            written: 3,
            new_fields: 7,
            rejected: vec![(1, Reply::err("no")), (4, Reply::error("WRONGTYPE x"))],
        };
        assert_eq!(Outcome::from_reply(outcome().into_reply()), Ok(outcome()));
        let error = || Reply::error("TRYAGAIN partition 1");
        assert_eq!(Outcome::from_reply(error()), Err(error()));
        for bad in [Reply::Null, Reply::Array(vec![Reply::Integer(1)])] {
            assert!(matches!(Outcome::from_reply(bad), Err(Reply::Error(_))));
        }
    }
}

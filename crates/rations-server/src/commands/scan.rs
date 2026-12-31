//! `KEYS` across partitions, collections and shards.
//!
//! A partition's keys live in its plain hashes and its index collections (slot 0, then the
//! indexes by name).

use std::sync::Arc;

use rations::collection::Collection;
use rations::hash::number::glob;

use super::index::IndexDef;
use super::keys;
use super::reply::Reply;
use super::Access;
use crate::reply_limit::keys_error;
use crate::route::{one_table, Route};
use crate::Node;

/// The indexes of a partition with their collections, by name.
type Indexes = Arc<Vec<(IndexDef, Collection)>>;

/// Whether the record `key` of index slot `slot` is a copy of a hash that an index of an
/// earlier slot holds too (T171): `KEYS` returns the key from the first one only.
fn is_copy(indexes: &[(IndexDef, Collection)], slot: usize, key: &str) -> bool {
    slot >= 1
        && slot < 1 + indexes.len()
        && indexes
            .iter()
            .take(slot - 1)
            .any(|(def, collection)| def.covers(key) && collection.exists(key))
}

/// The collections of this partition that hold keys, by slot: plain hashes, then
/// the index collections by name (listed again, in that order), then the suggestion dictionaries
/// (T180), always the last slot. A missing one is `None`.
fn slots(node: &Node) -> Result<(Vec<Option<Collection>>, Indexes), Reply> {
    // The cached handles see more than this read may.
    let seen = |name: &str| node.db.collection(name).ok().map(|c| node.view(c));
    let mut out = vec![seen(crate::reserved::HASHES)];
    let indexes = super::index::cached(node)?;
    let mut names: Vec<&str> = indexes.iter().map(|(def, _)| def.name.as_str()).collect();
    names.sort_unstable();
    for name in names {
        out.push(seen(name));
    }
    out.push(seen(super::suggest::DICTS));
    Ok((out, indexes))
}

/// `_KEYS pattern` on a partition's master: its keys that match.
pub(crate) fn keys_local(node: &Node, pattern: &[u8]) -> Reply {
    let (slots, indexes) = match slots(node) {
        Ok(slots) => slots,
        Err(reply) => return reply,
    };
    let max = node.reply_limit();
    let mut left = max;
    let mut found = Vec::new();
    for (slot, collection) in slots.iter().enumerate() {
        let Some(collection) = collection else {
            continue;
        };
        for shard in 0..collection.shard_count() {
            let wanted = |key: &str| glob(pattern, key.as_bytes()) && !is_copy(&indexes, slot, key);
            let Ok(keys) = collection.matching_keys_within(shard, wanted, left) else {
                return keys_error(max);
            };
            left -= keys.iter().map(String::len).sum::<usize>();
            found.extend(keys.into_iter().map(|key| Reply::Bulk(key.into_bytes())));
        }
    }
    Reply::Array(found)
}

/// `KEYS pattern`: every partition's matching keys.
async fn keys_command(node: &Arc<Node>, pattern: &[u8]) -> Reply {
    one_table(
        node,
        |route| async move { keys_by(node, &route, pattern).await },
    )
    .await
}

/// `KEYS pattern` with one slot table.
async fn keys_by(node: &Arc<Node>, route: &Route, pattern: &[u8]) -> Reply {
    let parts = route.holders().iter().map(|&p| {
        keys::route_to(
            node,
            route,
            p,
            vec![b"_KEYS".to_vec(), pattern.to_vec()],
            Access::Read,
        )
    });
    let max = node.reply_limit();
    let mut left = max;
    let mut all = Vec::new();
    for reply in futures::future::join_all(parts).await {
        match reply {
            Reply::Array(items) => {
                for item in &items {
                    if let Reply::Bulk(key) = item {
                        let Some(rest) = left.checked_sub(key.len()) else {
                            return keys_error(max);
                        };
                        left = rest;
                    }
                }
                all.extend(items);
            }
            other => return other,
        }
    }
    Reply::Array(all)
}

/// Runs `KEYS`, or returns `None` for another command.
pub(crate) async fn run(node: &Arc<Node>, args: &[Vec<u8>]) -> Option<Reply> {
    let name = String::from_utf8_lossy(&args[0]).to_ascii_lowercase();
    Some(match name.as_str() {
        "keys" if args.len() != 2 => arity("keys"),
        "keys" => keys_command(node, &args[1]).await,
        _ => return None,
    })
}

fn arity(name: &str) -> Reply {
    Reply::err(format!("wrong number of arguments for '{name}' command"))
}

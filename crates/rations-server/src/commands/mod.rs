//! The private word encoding of the operations: the search, aggregation, hash, index and
//! suggestion commands, written against Redis's names and replies. The typed calls run them
//! (`typed::run`) and pods forward them to each other (`Internal.Forward`); no client sees them.
//!
//! This module has the reply type ([`reply`]), the key commands ([`keys`]), the indexes
//! ([`index`]) and the search commands ([`search`], [`aggregate`], with its cursors in
//! `cursor`). Any other command answers like an unknown command.

pub mod aggregate;
pub(crate) mod cursor;
mod documents;
pub mod index;
pub mod keys;
pub(crate) mod many;
pub mod reply;
pub(crate) mod scan;
pub mod search;
pub(crate) mod target;

// The highlighting and the suggestion dictionaries live in the library; the commands reach
// them under their old paths.
pub(crate) use rations::suggest;

use std::sync::Arc;

use tonic::Status;

use crate::Node;

/// What a command does to the data. Every command names one, so that a new one cannot be
/// forgotten by the memory guard ([`Node::check_room`]).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Access {
    /// Only reads. The master answers.
    Read,
    /// Reads, for a write of [`Access::Add`]: whether every partition would take it. Refused by
    /// a nearly full master, so that nothing is applied anywhere if one partition is full.
    CheckAdd,
    /// Writes, but adds no data: a removal, an expiry change, an alias. Always taken.
    Keep,
    /// Writes and adds data, or may. Refused by a nearly full master.
    Add,
}

impl Access {
    /// Whether it writes, so that only a master that takes writes runs it.
    pub(crate) fn writes(self) -> bool {
        matches!(self, Access::Keep | Access::Add)
    }

    /// Fails if it adds data and `node`, a master, is nearly full.
    pub(crate) fn check_room(self, node: &Node) -> Result<(), Status> {
        match self {
            Access::Add | Access::CheckAdd => node.check_room(),
            Access::Read | Access::Keep => Ok(()),
        }
    }
}

/// Whether the command is a write that may take several steps: keys or entries of several
/// partitions or rounds, or an index change on every partition.
pub(crate) fn several_steps(args: &[Vec<u8>]) -> bool {
    match keys::classify(args) {
        Some(Ok((access, shape))) => {
            access.writes()
                && match shape {
                    keys::Shape::Single => false,
                    keys::Shape::Keys => args.len() > 2,
                    keys::Shape::Entries => true,
                }
        }
        Some(Err(_)) => false,
        None => args
            .first()
            .and_then(|name| std::str::from_utf8(name).ok())
            .and_then(|name| index::access(&name.to_ascii_lowercase()))
            .is_some_and(Access::writes),
    }
}

/// Runs a hash, index, cursor or suggestion command given as its words: the reply of the command, or
/// an error reply for a command Rations does not have. The typed calls use it; searches and
/// aggregations go through [`target::run`].
pub(crate) async fn command(node: &Arc<Node>, args: &[Vec<u8>]) -> reply::Reply {
    if let Some(reply) = keys::run(node, args).await {
        return reply;
    }
    if let Some(reply) = index::run(node, args).await {
        return reply;
    }
    reply::Reply::err(format!(
        "unknown command '{}'",
        String::from_utf8_lossy(args.first().map_or(&[][..], Vec::as_slice))
    ))
}

#[cfg(test)]
mod tests {
    use super::several_steps;

    #[test]
    fn several_steps_are_writes_of_many_keys_entries_or_partitions() {
        let of = |words: &str| {
            let args: Vec<Vec<u8>> = words.split(' ').map(|w| w.as_bytes().to_vec()).collect();
            several_steps(&args)
        };
        assert!(!of("HSET k f v"));
        assert!(!of("DEL k"));
        assert!(of("DEL k l"));
        assert!(of("_hash_set_many k 1 f v"));
        assert!(of("FT.CREATE i SCHEMA f TAG"));
        assert!(!of("FT.INFO i"));
    }
}

//! What a search or an aggregation runs on: the index that the request names, or, for a key prefix,
//! the index that answers it.
//!
//! The pod asked reads the definitions from the first partition's master, picks the index with the
//! library's rules and sends its name to every partition: no partition picks one itself. The
//! fingerprint of the definition goes along, and a partition that holds another one refuses.

use std::sync::Arc;

use super::index::{self, IndexDef};
use super::reply::Reply;
use super::{aggregate, search};
use crate::Node;

/// What the request says to run on.
#[derive(Debug, PartialEq)]
pub(crate) enum Target {
    /// This index, by its name or an alias.
    Index(String),
    /// The hashes whose key starts with this.
    Prefix(String),
}

/// Which call it is.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Call {
    /// `FT.SEARCH`.
    Search,
    /// `FT.AGGREGATE`.
    Aggregate,
}

impl Call {
    /// The index of `defs` that answers the call `args` over the keys under `prefix`.
    fn choose<'a>(
        self,
        defs: &'a [IndexDef],
        prefix: &str,
        args: &[Vec<u8>],
    ) -> rations::Result<&'a IndexDef> {
        match self {
            Call::Search => rations::wire::choose_for_search(defs, prefix, args),
            Call::Aggregate => rations::wire::choose_for_aggregation(defs, prefix, args),
        }
    }

    /// Runs the call `args` with the options `cursor` on the index `def`: its name and the reply.
    /// With `same`, every partition must hold this very definition.
    async fn run(
        self,
        node: &Arc<Node>,
        def: &IndexDef,
        args: &[Vec<u8>],
        cursor: &[Vec<u8>],
        same: bool,
    ) -> Result<(String, Reply), Reply> {
        let mut args = [args, cursor].concat();
        args[1] = def.name.clone().into_bytes();
        let reply = match self {
            Call::Search => search::run_on(node, def, &args, same).await,
            Call::Aggregate => aggregate::run_on(node, def, &args, same).await,
        };
        match reply {
            Reply::Error(_) => Err(reply),
            reply => Ok((def.name.clone(), reply)),
        }
    }
}

/// Runs the words `args` of a client's `call`, followed by the words `cursor` of its cursor, on
/// `target`: the name of the index that answered and the reply, or the error reply. The index in
/// `args` is not read.
pub(crate) async fn run(
    node: &Arc<Node>,
    call: Call,
    target: &Target,
    args: &[Vec<u8>],
    cursor: &[Vec<u8>],
) -> Result<(String, Reply), Reply> {
    let prefix = match target {
        Target::Index(name) => {
            let def = search::definition(node, &index::name_of(node, name).await).await?;
            return call.run(node, &def, args, cursor, false).await;
        }
        Target::Prefix(prefix) => prefix,
    };
    let mut defs = index::fetch_defs(node).await?;
    let mut missed = None;
    loop {
        let (left, chosen) = choose(call, defs, prefix, args).await?;
        let def = match chosen {
            Ok(def) => def,
            Err(refused) => return Err(missed.unwrap_or(refused)),
        };
        match call.run(node, &def, args, cursor, true).await {
            // An index that is being created or dropped is not on every partition, and one that is
            // being altered is not the same on each. Every index that can be picked holds all the
            // hashes, so the next one answers. The rules are then applied to the indexes left: a
            // word without a field, an alias or a field with languages stands for what those read,
            // which may be fewer hash fields. A page token stays with its index: none is left.
            Err(error) if error == search::missing(&def.name) || error == search::changing() => {
                // An index that is changing may answer when the call is sent again.
                if missed.is_none() || error == search::changing() {
                    missed = Some(error);
                }
                defs = left;
                defs.retain(|other| other.name != def.name);
            }
            answer => return answer,
        }
    }
}

/// `defs`, and the one of them that answers the call `args` over the keys under `prefix`, or why
/// there is none.
async fn choose(
    call: Call,
    defs: Vec<IndexDef>,
    prefix: &str,
    args: &[Vec<u8>],
) -> Result<(Vec<IndexDef>, Result<IndexDef, Reply>), Reply> {
    let (prefix, words) = (prefix.to_owned(), args.to_vec());
    search::work(args, move || {
        let chosen = call.choose(&defs, &prefix, &words).cloned();
        let chosen = chosen.map_err(|error| {
            let none = rations::wire::no_index_over(&prefix);
            if error.to_string() == none.to_string() {
                Reply::from(none)
            } else {
                Reply::refused(error)
            }
        });
        Ok((defs, chosen))
    })
    .await
}

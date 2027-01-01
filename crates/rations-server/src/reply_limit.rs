//! The most bytes a reply to a search or a key listing may take
//! ([`Node::with_max_reply_bytes`]). It holds for the part of each partition, which stops while
//! its rows are copied, and for the merged reply.

use rations::collection::Collection;
use rations::query::parts::QueryParts;
use rations::query::Query;
use rations::Error;

use crate::commands::keys::FULL;
use crate::commands::reply::Reply;
use crate::Node;

/// The first argument with which a search asks a partition for a part within the limit. Command
/// names are matched without their case, so a pod of an earlier version reads it as the internal
/// command it knows. The other spelling has no limit: it is how an aggregation fetches its
/// documents, also through a pod of an earlier version.
pub(crate) const LIMITED_PARTS: &[u8] = b"FT._Parts";

/// The message of a search whose reply is too large.
pub(crate) fn search_message(error: &Error) -> String {
    format!("{error}: read it in pages (with_page_token) or return fewer fields")
}

/// The error reply of a search: the one of a reply that is too large says what to do.
pub(crate) fn search_error(error: Error) -> Reply {
    match error {
        Error::ReplyTooLarge(_) => Reply::error(format!("{FULL}{}", search_message(&error))),
        Error::QueryTimeout(_) => Reply::from(error),
        _ => Reply::err(error.to_string()),
    }
}

/// The error reply of a key listing above `limit` bytes.
pub(crate) fn keys_error(limit: usize) -> Reply {
    let error = Error::ReplyTooLarge(limit);
    Reply::error(format!("{FULL}{error}: use a narrower pattern"))
}

impl Node {
    /// The most bytes a reply to a search or a key listing may take; `usize::MAX` if no limit
    /// is set.
    pub(crate) fn reply_limit(&self) -> usize {
        match self.max_reply_bytes {
            0 => usize::MAX,
            max => max,
        }
    }

    /// This database's part of `query`, within the limit if one is set.
    pub(crate) fn query_parts_of(
        &self,
        collection: &Collection,
        query: &Query,
    ) -> rations::Result<QueryParts> {
        match self.max_reply_bytes {
            0 => collection.query_parts(query),
            max => collection.query_parts_within(query, max),
        }
    }
}

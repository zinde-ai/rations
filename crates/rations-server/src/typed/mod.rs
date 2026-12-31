//! The typed gRPC calls of the `Rations` service (T212 to T216): one call per command.
//!
//! A typed call builds the words of the command from its request, runs them through
//! `commands::command` (the routing and the scatter-gather), and decodes the reply into its
//! response. An error reply becomes a gRPC status ([`status_of`]).

use std::sync::Arc;

use tonic::{Code, Status};

use crate::commands::reply::REFUSED;
use crate::commands::target::{Call, Target};
use crate::{pb, Node};

pub(crate) mod aggregate;
pub(crate) mod analyzers;
pub(crate) mod hashes;
pub(crate) mod indexes;
pub(crate) mod search;
pub(crate) mod suggest;

/// What a command answered, in the message pods use between themselves.
pub(crate) type Reply = pb::ForwardReply;

/// A command's words from text.
pub(crate) fn words<I, S>(items: I) -> Vec<Vec<u8>>
where
    I: IntoIterator<Item = S>,
    S: AsRef<[u8]>,
{
    items.into_iter().map(|w| w.as_ref().to_vec()).collect()
}

/// Runs a command and gives its reply, or the status of its error reply.
pub(crate) async fn run(node: &Arc<Node>, args: Vec<Vec<u8>>) -> Result<Reply, Status> {
    if crate::commands::several_steps(&args) {
        let node = Arc::clone(node);
        let write = async move { crate::commands::command(&node, &args).await };
        return answered(&crate::call_limit::finish(write).await?);
    }
    answered(&crate::commands::command(node, &args).await)
}

/// A command's reply as the typed calls read it, or the status of an error reply.
pub(crate) fn answered(reply: &crate::commands::reply::Reply) -> Result<Reply, Status> {
    let reply = crate::commands::keys::to_client(reply);
    if let Some(pb::forward_reply::Kind::Error(text)) = &reply.kind {
        return Err(status_of(text));
    }
    Ok(reply)
}

/// What a search or an aggregation runs on: exactly one of an index and a key prefix.
pub(crate) fn target(index: &str, key_prefix: Option<&str>) -> Result<Target, Status> {
    match (index, key_prefix) {
        ("", None) => Err(Status::invalid_argument(
            "the call needs an `index` or a `key_prefix`",
        )),
        ("", Some(prefix)) => Ok(Target::Prefix(prefix.to_owned())),
        (index, None) => Ok(Target::Index(index.to_owned())),
        (_, Some(_)) => Err(Status::invalid_argument(
            "the call has both an `index` and a `key_prefix`: give one of them",
        )),
    }
}

/// Runs the words of a search or an aggregation, and those of its cursor, on `target`: the name of
/// the index that answered and the reply, or the status of its error reply.
pub(crate) async fn run_on(
    node: &Arc<Node>,
    call: Call,
    target: &Target,
    args: &[Vec<u8>],
    cursor: &[Vec<u8>],
) -> Result<(String, Reply), Status> {
    let (index, reply) = run_on_unread(node, call, target, args, cursor).await?;
    Ok((index, answered(&reply)?))
}

/// [`run_on`] with the reply as the command built it, for what the shape that the typed calls read leaves out.
pub(crate) async fn run_on_unread(
    node: &Arc<Node>,
    call: Call,
    target: &Target,
    args: &[Vec<u8>],
    cursor: &[Vec<u8>],
) -> Result<(String, crate::commands::reply::Reply), Status> {
    match crate::commands::target::run(node, call, target, args, cursor).await {
        Ok(found) => Ok(found),
        Err(error) => Err(answered(&error).map_or_else(
            |status| status,
            |reply| unexpected("a call on an index", &reply),
        )),
    }
}

/// The gRPC status of an error reply: the message is the reply's text, without the first word that
/// only says its kind between pods.
///
/// A text may repeat keys and names of the request, so only its first word and the parts of it that
/// are fixed are read, never the whole of it for a phrase.
///
/// | text | status |
/// |---|---|
/// | a request that the library refuses ([`refused`](crate::commands::reply::Reply::refused)) | `INVALID_ARGUMENT` |
/// | a partition is failing over or cannot be reached, a connection to a pod that broke, a page token or a key prefix while the definitions of the index differ, a partition of an earlier version | `UNAVAILABLE` |
/// | the call ran out of time | `DEADLINE_EXCEEDED` |
/// | a write that reached a replica, a key of another type | `FAILED_PRECONDITION` |
/// | no such index, field, alias or cursor, a cursor of a dropped index | `NOT_FOUND` |
/// | already exists | `ALREADY_EXISTS` |
/// | a partition is nearly full, too many open cursors on an index or a pod | `RESOURCE_EXHAUSTED` |
/// | a damaged definition or hash, an unexpected reply, a failed task | `INTERNAL` |
/// | anything else (a syntax error, a wrong argument, a damaged page token) | `INVALID_ARGUMENT` |
///
/// "No such index" also comes as `<name>: no such index`, where the name may start like a kind:
/// the calls on an index by its name compare the whole reply before they come here.
pub(crate) fn status_of(text: &[u8]) -> Status {
    let message = String::from_utf8_lossy(text).into_owned();
    // These kinds say it all: the rest of the text may hold names of the request.
    for (kind, code) in [
        (REFUSED, Code::InvalidArgument),
        ("TRYAGAIN", Code::Unavailable),
        ("TIMEOUT", Code::DeadlineExceeded),
    ] {
        let rest = message.strip_prefix(kind);
        if let Some(message) = rest.and_then(|rest| rest.strip_prefix(' ')) {
            return Status::new(code, message);
        }
    }
    if let Some(message) = message.strip_prefix(crate::commands::keys::FULL) {
        return Status::resource_exhausted(message);
    }
    let code = if message.starts_with("READONLY ") || message.starts_with("WRONGTYPE ") {
        Code::FailedPrecondition
    } else {
        code_of_text(message.strip_prefix("ERR ").unwrap_or(&message))
    };
    let message = message.strip_prefix("ERR ").unwrap_or(&message);
    Status::new(code, message)
}

/// The code of an error text without a word for its kind, by the fixed parts of the messages.
fn code_of_text(text: &str) -> Code {
    // The pod that keeps a cursor failed: its own text follows.
    let text = text
        .strip_prefix(crate::commands::cursor::FAILED)
        .unwrap_or(text);
    let starts = |fixed: &[&str]| fixed.iter().any(|f| text.starts_with(f));
    if starts(&[
        "No such index",
        "no such index",
        "No such field",
        "Unknown index name",
        "Alias does not exist",
        "Cursor does not exist",
        "Cursor not found",
        "The index was dropped while the cursor was idle",
    ]) || text.ends_with(": no such index")
    {
        Code::NotFound
    } else if starts(&[
        "Index already exists",
        "Alias already exists",
        "collection already exists: ",
        "a collection named '",
    ]) {
        Code::AlreadyExists
    } else if starts(&["too many open cursors"]) {
        Code::ResourceExhausted
    } else if starts(&[
        "unexpected reply",
        "server task failed",
        "the definition of index '",
        "the score statistics are damaged",
    ]) || (starts(&["the stored hash", "the index \""]) && text.ends_with("damaged"))
    {
        Code::Internal
    } else {
        Code::InvalidArgument
    }
}

/// The status of a definition or a name that the library refuses: a wrong argument. Its text may
/// hold names from the request, so it is not read as [`status_of`] reads the text of a reply.
pub(crate) fn refused(error: rations::Error) -> Status {
    Status::invalid_argument(error.to_string())
}

/// An unexpected shape of a reply: a bug, so `INTERNAL`.
pub(crate) fn unexpected(what: &str, reply: &Reply) -> Status {
    Status::internal(format!("unexpected reply to {what}: {reply:?}"))
}

/// The reply must be `OK`.
pub(crate) fn expect_ok(what: &str, reply: &Reply) -> Result<(), Status> {
    match &reply.kind {
        Some(pb::forward_reply::Kind::Simple(text)) if text == "OK" => Ok(()),
        _ => Err(unexpected(what, reply)),
    }
}

/// The items of an array reply.
pub(crate) fn items<'a>(what: &str, reply: &'a Reply) -> Result<&'a [Reply], Status> {
    match &reply.kind {
        Some(pb::forward_reply::Kind::Array(list) | pb::forward_reply::Kind::Map(list)) => {
            Ok(&list.items)
        }
        _ => Err(unexpected(what, reply)),
    }
}

/// The bytes of a bulk or simple string reply.
pub(crate) fn bytes_of(what: &str, reply: &Reply) -> Result<Vec<u8>, Status> {
    match &reply.kind {
        Some(pb::forward_reply::Kind::Bulk(bytes)) => Ok(bytes.clone()),
        Some(pb::forward_reply::Kind::Simple(text)) => Ok(text.clone().into_bytes()),
        _ => Err(unexpected(what, reply)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_texts_map_to_codes() {
        let code = |text: &str| status_of(text.as_bytes()).code();
        assert_eq!(
            code("TRYAGAIN partition 1 is failing over"),
            Code::Unavailable
        );
        let full = status_of(b"OOM partition 1 is nearly full, no such index");
        assert_eq!(full.code(), Code::ResourceExhausted);
        assert_eq!(full.message(), "partition 1 is nearly full, no such index");
        assert_eq!(
            code("TIMEOUT the acks did not arrive"),
            Code::DeadlineExceeded
        );
        assert_eq!(
            code("READONLY You can't write against a read only replica."),
            Code::FailedPrecondition
        );
        assert_eq!(
            code("WRONGTYPE Operation against a key"),
            Code::FailedPrecondition
        );
        assert_eq!(code("idx: no such index"), Code::NotFound);
        assert_eq!(code("No such index idx"), Code::NotFound);
        assert_eq!(code("Unknown index name"), Code::NotFound);
        assert_eq!(code("Cursor does not exist"), Code::NotFound);
        assert_eq!(code("Cursor not found, id: 7"), Code::NotFound);
        assert_eq!(
            code("The index was dropped while the cursor was idle"),
            Code::NotFound
        );
        assert_eq!(
            code("too many open cursors on one index: at most 128"),
            Code::ResourceExhausted
        );
        assert_eq!(
            code("too many open cursors on this pod: at most 5 bytes"),
            Code::ResourceExhausted
        );
        assert_eq!(code("Index already exists"), Code::AlreadyExists);
        assert_eq!(code("Alias already exists"), Code::AlreadyExists);
        assert_eq!(
            code("the definition of index 'x' is damaged"),
            Code::Internal
        );
        assert_eq!(code("Unknown argument `X`"), Code::InvalidArgument);
        assert_eq!(code("ERR syntax error"), Code::InvalidArgument);
        assert_eq!(code("ERR the page token is damaged"), Code::InvalidArgument);
        assert_eq!(
            status_of(b"Index already exists").message(),
            "Index already exists"
        );
        // What says which kind of reply it is between pods is not part of the message.
        for (text, code, message) in [
            (
                "ERR hash value is not an integer",
                Code::InvalidArgument,
                "hash value is not an integer",
            ),
            (
                "TRYAGAIN NOT_ENOUGH_REPLICAS: 0 of 1",
                Code::Unavailable,
                "NOT_ENOUGH_REPLICAS: 0 of 1",
            ),
            (
                "TIMEOUT the acks did not arrive",
                Code::DeadlineExceeded,
                "the acks did not arrive",
            ),
            // A name in the text does not say what kind it is.
            (
                "REFUSED unknown analyzer \"no such index\"",
                Code::InvalidArgument,
                "unknown analyzer \"no such index\"",
            ),
        ] {
            let status = status_of(text.as_bytes());
            assert_eq!((status.code(), status.message()), (code, message));
        }
    }
}

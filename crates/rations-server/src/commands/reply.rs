//! The reply a command gives, before it becomes a `ForwardReply` message.
//!
//! The commands are written against this type: it keeps the Redis shapes (a status text, a
//! pair list, a double) that `keys::to_client` flattens for the typed calls and
//! `keys::to_proto` keeps between pods.

use crate::query_limit::TIME_UP;

/// A command's reply.
#[derive(Clone, Debug, PartialEq)]
pub enum Reply {
    /// `+OK`.
    Simple(&'static str),
    /// `+text` for a status text that is not a fixed word (an index name, a flag).
    Status(String),
    /// A reply whose shape differs between the protocols: the first for RESP2, the second
    /// for RESP3 (`FT.INFO`'s attributes).
    ByProto(Box<Reply>, Box<Reply>),
    /// `-ERR …`: the whole text, its prefix (`ERR`, `WRONGTYPE`, …) included, as bytes
    /// (Redis copies client bytes into some errors unchanged).
    Error(Vec<u8>),
    /// `:42`.
    Integer(i64),
    /// `$3\r\nabc`.
    Bulk(Vec<u8>),
    /// RESP3 `_`; RESP2 the null bulk string `$-1`.
    Null,
    /// `*n` of replies.
    Array(Vec<Reply>),
    /// RESP3 `%n` of key/value pairs; RESP2 a flat array.
    Map(Vec<(Reply, Reply)>),
    /// RESP3 `~n`; RESP2 an array.
    Set(Vec<Reply>),
    /// Pairs that RESP2 sends flat (`*2n` of key, value, …) and RESP3 as an array of
    /// two-element arrays, as Redis sends `HRANDFIELD … WITHVALUES` (T115).
    Pairs(Vec<(Reply, Reply)>),
    /// RESP3 `,1.5`; RESP2 a bulk string of the same text.
    Double(f64),
}

/// A library error as a reply: the messages the parsers of `rations::wire` word as
/// RediSearch does go out as they are, that of a passed time limit as the kind it is, and the others with
/// the `ERR` prefix.
impl From<rations::Error> for Reply {
    fn from(error: rations::Error) -> Reply {
        match error {
            rations::Error::Syntax(message) => Reply::error(message),
            rations::Error::QueryTimeout(_) => Reply::error(format!("TIMEOUT {TIME_UP}")),
            other => Reply::err(other.to_string()),
        }
    }
}

/// The first word of an error that says that the request is wrong ([`Reply::refused`]). Like
/// `TRYAGAIN` and `TIMEOUT` it is for `typed::status_of`, which takes it off again.
pub(crate) const REFUSED: &str = "REFUSED";

impl Reply {
    /// The library refuses what the request asks for. The message may repeat names of the request,
    /// so the reply says itself what kind of error it is.
    pub(crate) fn refused(error: rations::Error) -> Reply {
        Reply::Error(format!("{REFUSED} {error}").into_bytes())
    }

    /// An `ERR …` error with `message`.
    pub fn err(message: impl Into<String>) -> Reply {
        Reply::Error(format!("ERR {}", message.into()).into_bytes())
    }

    /// An error with exactly this text, its prefix included.
    pub fn error(text: impl Into<String>) -> Reply {
        Reply::Error(text.into().into_bytes())
    }

    /// A bulk string from text.
    pub fn text(text: impl Into<String>) -> Reply {
        Reply::Bulk(text.into().into_bytes())
    }
}

/// How Redis writes a double: `inf`, `-inf`, `nan`, else the shortest round-trip form
/// (`%.17g` trimmed).
pub(crate) fn format_double(x: f64) -> String {
    if x.is_nan() {
        "nan".to_owned()
    } else if x.is_infinite() {
        if x > 0.0 { "inf" } else { "-inf" }.to_owned()
    } else {
        format!("{x}")
    }
}

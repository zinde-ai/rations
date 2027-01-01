//! The error of every client call.

use std::fmt;

use rations_proto::{TIME_LIMIT, TIME_LIMIT_QUERY};
use tonic::{Code, Status};

/// A call's result.
pub type Result<T> = std::result::Result<T, Error>;

/// Why a call failed: the gRPC status code and Rations's text (`docs/FEATURES.md`; the codes
/// are listed at the top of the proto file). A failure of the network (no pod reachable) is
/// [`Code::Unavailable`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Error {
    code: Code,
    message: String,
    /// Whether the server says that the `timeout_ms` of the query passed.
    query_timeout: bool,
}

impl Error {
    /// An error with this code and text.
    pub fn new(code: Code, message: impl Into<String>) -> Error {
        Error {
            code,
            message: message.into(),
            query_timeout: false,
        }
    }

    /// The gRPC status code.
    pub fn code(&self) -> Code {
        self.code
    }

    /// Rations's text, as the server worded it.
    pub fn message(&self) -> &str {
        &self.message
    }

    /// The index, field, alias or cursor does not exist.
    pub fn is_not_found(&self) -> bool {
        self.code == Code::NotFound
    }

    /// The call may be tried again later: no pod could be reached, or the partition is failing
    /// over.
    pub fn is_unavailable(&self) -> bool {
        self.code == Code::Unavailable
    }

    /// The request was refused as wrong (a syntax error, a bad argument).
    pub fn is_invalid_argument(&self) -> bool {
        self.code == Code::InvalidArgument
    }

    /// The server ended the search or the aggregation because its `timeout_ms` passed. `false` for every
    /// other [`Code::DeadlineExceeded`]: the time of the client's call passed
    /// ([`ClientConfig::timeout`](crate::ClientConfig::timeout)), or a pod did not answer in time.
    ///
    /// ```
    /// use rations_client::Error;
    /// use tonic::Code;
    ///
    /// // The server says so beside the code and the text.
    /// assert!(!Error::new(Code::DeadlineExceeded, "no answer").is_query_timeout());
    /// ```
    pub fn is_query_timeout(&self) -> bool {
        self.query_timeout
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}: {}", self.code, self.message)
    }
}

impl std::error::Error for Error {}

impl From<Status> for Error {
    fn from(status: Status) -> Error {
        let limit = status.metadata().get(TIME_LIMIT);
        Error {
            query_timeout: limit.is_some_and(|limit| limit == TIME_LIMIT_QUERY),
            ..Error::new(status.code(), status.message())
        }
    }
}

//! The error of every client call.

use std::fmt;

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
}

impl Error {
    /// An error with this code and text.
    pub fn new(code: Code, message: impl Into<String>) -> Error {
        Error {
            code,
            message: message.into(),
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
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}: {}", self.code, self.message)
    }
}

impl std::error::Error for Error {}

impl From<Status> for Error {
    fn from(status: Status) -> Error {
        Error::new(status.code(), status.message())
    }
}

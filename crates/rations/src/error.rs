//! The crate's error type and `Result` alias.

/// A specialised [`Result`](std::result::Result) whose error is the crate's [`Error`].
pub type Result<T> = std::result::Result<T, Error>;

/// Every error the crate can return.
///
/// New variants are added as features land, so the enum is `#[non_exhaustive]`.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// No collection with this name exists.
    #[error("unknown collection: {0:?}")]
    UnknownCollection(String),

    /// A collection with this name already exists.
    #[error("collection already exists: {0:?}")]
    CollectionExists(String),

    /// The field is not declared in the collection's schema.
    #[error("unknown field: {0:?}")]
    UnknownField(String),

    /// A schema declares the same field name more than once.
    #[error("duplicate field: {0:?}")]
    DuplicateField(String),

    /// The database's field-name table is full: it already holds its cap of distinct
    /// names (`Config::max_field_names`, at most the `u32` id space). Holds the first new
    /// name that did not fit.
    #[error("too many field names, cannot add {0:?}")]
    TooManyFields(String),

    /// The value is not a finite number. Holds the rejected text input (lossily
    /// decoded as UTF-8), or the rejected float's `Display` form (`NaN`, `inf`).
    #[error("invalid number: {0:?}")]
    InvalidNumber(String),

    /// The field exists but has a different type than the operation needs
    /// (for example a range filter on a `Text` field).
    #[error("wrong field type for field {0:?}")]
    WrongFieldType(String),

    /// A command or option is malformed, worded as RediSearch words its parse errors
    /// (`Unknown argument`, `Fields arguments are missing`). Holds the whole message.
    #[error("{0}")]
    Syntax(String),

    /// An argument is not acceptable (a name that is not valid UTF-8, a wrong number of
    /// arguments). Holds the whole message.
    #[error("{0}")]
    InvalidArgument(String),

    /// The command, option or field type is valid but not supported. Holds what is not
    /// supported, as in `full-text search`.
    #[error("{0} is not supported by Rations")]
    Unsupported(String),

    /// An I/O error, for example while reading or writing a snapshot.
    #[error(transparent)]
    Io(#[from] std::io::Error),

    /// A per-shard store has no free compact id. Holds the store's kind (`"text"`,
    /// `"numeric"` or `"plain"` for values, or `"records"` for record ids).
    #[error("value dictionary full: {0}")]
    DictionaryFull(String),

    /// Encoded query parts are damaged, or parts do not fit the query they are merged
    /// for. Holds what is wrong.
    #[error("invalid query parts: {0}")]
    InvalidQueryParts(String),

    /// A snapshot file is damaged or in an unknown format.
    #[error("corrupt snapshot: {0}")]
    CorruptSnapshot(String),

    /// A logged change of a record that this database does not have, while
    /// [`Database::refuse_missing`](crate::db::Database::refuse_missing) is on. Holds the key.
    #[error("the log changes a record that is missing here: {0:?}")]
    MissingRecord(String),

    /// A stored index has an analyzer that cannot run here: this build lacks it, or what it needs.
    /// The data is intact, so nothing older is to be used in its place.
    #[error("the index {index:?} cannot be used: its analyzer {analyzer:?} {why}")]
    MissingAnalyzer {
        /// The index.
        index: String,
        /// The analyzer.
        analyzer: String,
        /// What is missing, as the end of a sentence about the analyzer.
        why: String,
    },

    /// A library search or aggregation exceeded its requested time limit in milliseconds.
    #[error("query exceeded its time limit of {0} ms")]
    QueryTimeout(u64),

    /// The rows of a query's part, a merged reply or a key listing take more bytes than the limit
    /// given to the call. Holds the limit. Nothing is cut short.
    #[error("the reply is larger than {0} bytes")]
    ReplyTooLarge(usize),

    /// An encoded write-log entry is damaged or in an unknown format.
    #[error("corrupt log entry: {0}")]
    CorruptLog(String),

    /// A [`KeyPosition`](crate::collection::KeyPosition) from before the shard's
    /// [unused memory was freed](crate::db::Database::free_unused_memory): the listing cannot go on
    /// from it without missing keys.
    #[error("the shard's memory was freed since this position: begin the shard again")]
    OutdatedPosition,
}

impl Error {
    /// The error of an option called `name`, where the message alone does not say which one is meant.
    pub(crate) fn of_option(self, name: &str) -> Self {
        let named = |message: String| format!("{name}: {message}");
        match self {
            Self::Syntax(message) => Self::Syntax(named(message)),
            Self::InvalidArgument(message) => Self::InvalidArgument(named(message)),
            Self::Unsupported(what) => Self::Unsupported(named(what)),
            other => other,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages() {
        assert_eq!(
            Error::UnknownCollection("users".into()).to_string(),
            r#"unknown collection: "users""#
        );
        assert_eq!(
            Error::InvalidNumber("abc".into()).to_string(),
            r#"invalid number: "abc""#
        );
    }

    #[test]
    fn io_converts() {
        fn fail() -> Result<()> {
            Err(std::io::Error::other("disk"))?
        }
        assert!(matches!(fail(), Err(Error::Io(_))));
    }
}

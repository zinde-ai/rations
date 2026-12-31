//! The names of the collections a server keeps its own data in: plain hashes, index definitions,
//! aliases, and the mark of a copy. `Admin.ListCollections` leaves them out, and the collections of
//! suggestions too.

pub use rations::registry::{ALIASES, INDEXES};

/// The collection holding the hashes that belong to no index.
///
/// ```
/// use rations_server::reserved::{ALIASES, HASHES, INDEXES};
///
/// for name in [ALIASES, HASHES, INDEXES] {
///     assert!(name.starts_with("__rations_"));
/// }
/// ```
pub const HASHES: &str = "__rations_hashes";

/// What the names of all marks begin with, see [`copy_mark`].
pub(crate) const COPY_MARKS: &str = "__rations_copy_in_";

/// The empty collection that marks the data of `partition` as a copy of slots it does not hold yet
/// ([`copy_slots`](crate::copy_slots)). Being a collection, it goes wherever the data goes: to
/// replicas, into snapshots and to S3. A copy of a copy also has the mark of its source, which
/// says nothing about its own partition.
///
/// ```
/// use rations_server::reserved::copy_mark;
///
/// assert_eq!(copy_mark(2), "__rations_copy_in_2");
/// ```
pub fn copy_mark(partition: u32) -> String {
    format!("{COPY_MARKS}{partition}")
}

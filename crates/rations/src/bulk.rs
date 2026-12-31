//! Bulk loading of many records at once.
//!
//! [`Collection::insert_batch`](crate::collection::Collection::insert_batch) reads
//! records from any iterator in chunks of [`BatchOptions::chunk_size`], splits each
//! chunk by shard and loads the shards in parallel, taking each shard's write lock
//! once per chunk. A shard that has never held a record is built in bulk:
//! its dictionaries and bitmaps are created directly in sorted order instead of
//! record by record. The result is the same as inserting the records one by one.

use std::num::NonZeroUsize;

use crate::Error;

/// Settings for [`Collection::insert_batch`](crate::collection::Collection::insert_batch).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchOptions {
    /// How many input records are read from the iterator per round. Each round is
    /// split by shard, and every shard it touches is write-locked once. This bounds
    /// the memory a load buffers. Default: 65 536.
    pub chunk_size: NonZeroUsize,
}

impl BatchOptions {
    /// The default [`chunk_size`](Self::chunk_size).
    pub const DEFAULT_CHUNK_SIZE: NonZeroUsize = match NonZeroUsize::new(65_536) {
        Some(size) => size,
        None => NonZeroUsize::MIN,
    };
}

impl Default for BatchOptions {
    fn default() -> Self {
        Self {
            chunk_size: Self::DEFAULT_CHUNK_SIZE,
        }
    }
}

/// The outcome of a bulk load.
#[derive(Debug, Default)]
pub struct LoadReport {
    /// How many input records were written. A key repeated in the input counts each
    /// time it is written; the last accepted record wins.
    pub loaded: usize,
    /// The records that were not written, in input order, with the reason (for
    /// example [`Error::InvalidNumber`] for a bad number in a numeric field).
    pub rejected: Vec<(String, Error)>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults() {
        assert_eq!(BatchOptions::default().chunk_size.get(), 65_536);
        let report = LoadReport::default();
        assert_eq!(report.loaded, 0);
        assert!(report.rejected.is_empty());
    }
}

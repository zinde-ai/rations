//! # rations
//!
//! An embeddable, in-memory hash store with an inverted index. Records are sets of
//! `field -> value` pairs under a key, and the index lives in the same shards as the
//! records, so every write keeps the index exact: there is no garbage collector and
//! there are no stale entries.
//!
//! ## Concepts
//!
//! - A [`Database`](db::Database) holds named collections. [`Config`](db::Config)
//!   sets the shard count, the clock, the expiry tick, the snapshot directory and interval,
//!   and the cap on distinct field names.
//! - A [`Collection`](collection::Collection) is a cheap, cloneable handle to a set of
//!   records with one [`Schema`](schema::Schema). Records are split across shards by a
//!   hash of the key.
//! - The **schema** declares the *indexed* fields, each [`FieldType::Text`](schema::FieldType),
//!   [`FieldType::Numeric`](schema::FieldType) or [`FieldType::Tag`](schema::FieldType)
//!   (matched by its separated, case-folded tokens; [`TagOptions`](schema::TagOptions)). Only indexed fields can be filtered,
//!   sorted, grouped or aggregated on (other fields are an
//!   [`Error::UnknownField`]). Fields not in the schema are still stored and returned.
//! - **Exact matching.** Text values are compared byte for byte: `"big red car"` is not
//!   matched by `"red"`, `"Big red car"` or `"big red car "`. There is no tokenizing, no
//!   prefix search and no case folding.
//! - **Numeric fields** are parsed on write into finite 64-bit floats (whole numbers are
//!   exact up to about 9 x 10^15). `10`, `10.0` and `1e1` are the same value, and values
//!   come back in canonical form (`"10.50"` is returned as `"10.5"`). A value that is not
//!   a finite number fails the write with [`Error::InvalidNumber`]. Numeric fields sort
//!   by value (`9` before `10`) and support range filters.
//! - A **query** ([`Query`](query::Query)) combines a [`Filter`](query::filter::Filter)
//!   (`Eq`, `In`, `Range`, `Exists`, `Missing`, `And`, `Or`, `Not`, `All`), optional sort
//!   fields ([`Order`](query::Order)), optional grouping with
//!   [`Reducer`](query::group::Reducer)s (`count`, `sum`, `min`, `max`, `avg`), paging
//!   (`offset`, `limit`; no default limit) and a projection (`fields`, `keys_only`,
//!   `count_only`). Sort ties are broken by key, ascending, so sorted results are
//!   deterministic. Without a sort, row order is unspecified, unless the query is scored or
//!   asks for [key order](query::Query::sort_by_key).
//! - A grouped query returns [`QueryResult::groups`](query::QueryResult), not rows, and its
//!   `total` is the number of groups before paging. Records missing a group-by field form
//!   their own *missing* group (value `None`), so the `count`s of all groups add up to the
//!   number of matching records.
//!
//! ## A full example
//!
//! Create a collection, insert, filter, sort, group, expire and snapshot:
//!
//! ```
//! use std::ops::Bound::{Included, Unbounded};
//! use std::sync::Arc;
//! use std::time::{Duration, UNIX_EPOCH};
//!
//! use rations::db::{Config, Database};
//! use rations::expiry::ManualClock;
//! use rations::query::filter::Filter;
//! use rations::query::group::{Aggregate, GroupKey, Reducer};
//! use rations::query::{Order, Query};
//! use rations::schema::Schema;
//! use rations::Number;
//!
//! // A manual clock keeps this example deterministic; the default is the system clock.
//! let clock = Arc::new(ManualClock::new(UNIX_EPOCH + Duration::from_secs(1_000_000)));
//! let dir = std::env::temp_dir().join(format!("rations-doc-{}", std::process::id()));
//! let _ = std::fs::remove_dir_all(&dir); // start clean if an earlier run was interrupted
//! let config = Config {
//!     clock: clock.clone(),
//!     snapshot_dir: Some(dir.clone()),
//!     snapshot_interval: None,
//!     ..Config::default()
//! };
//! let db = Database::open(config.clone())?;
//!
//! // Create a collection and insert records.
//! let items = db.create_collection(
//!     "items",
//!     Schema::new().text("color").numeric("price"),
//! )?;
//! items.insert("lamp", &[("color", b"red"), ("price", b"12.50")])?;
//! items.insert("chair", &[("color", b"red"), ("price", b"45")])?;
//! items.insert("rug", &[("color", b"green"), ("price", b"60")])?;
//! items.insert_with_ttl("sale", &[("color", b"red"), ("price", b"1")], Duration::from_secs(60))?;
//!
//! // Filter and sort: red items from 10 up, cheapest first.
//! let query = Query::new()
//!     .filter(Filter::and([
//!         Filter::eq("color", "red"),
//!         Filter::range("price", Included(Number::new(10.0)?), Unbounded),
//!     ]))
//!     .sort_by("price", Order::Asc)
//!     .fields(["price"]);
//! let result = items.query(&query)?;
//! assert_eq!(result.total, 2);
//! assert_eq!(&*result.rows[0].key, "lamp");
//! assert_eq!(result.rows[0].fields[0].1, b"12.5"); // canonical form
//!
//! // Group: count and average price per color, most items first.
//! let grouped = items.query(
//!     &Query::new()
//!         .group_by(["color"])
//!         .reduce([Reducer::count(), Reducer::avg("price")])
//!         .sort_groups_by(GroupKey::Reducer(0), Order::Desc),
//! )?;
//! assert_eq!(grouped.groups[0].values[0].as_deref(), Some(&b"red"[..]));
//! assert_eq!(grouped.groups[0].reduced[0], Aggregate::Count(3));
//!
//! // Expiry is exact: after the clock passes the expiry time the record is gone.
//! clock.advance(Duration::from_secs(61));
//! assert!(!items.exists("sale"));
//! assert_eq!(items.len(), 3);
//!
//! // Snapshot, "restart" and recover.
//! db.snapshot()?;
//! db.close();
//! drop(db);
//! let db = Database::open(config)?;
//! assert_eq!(db.collection("items")?.len(), 3);
//! # drop(db);
//! # let _ = std::fs::remove_dir_all(&dir);
//! # Ok::<(), rations::Error>(())
//! ```
//!
//! Runnable programs live in `crates/rations/examples/`: `quickstart`, `grouping` (with
//! bulk loading) and `expiry_and_snapshots`. Run one with
//! `cargo run --example quickstart`.
//!
//! ## Bulk loading
//!
//! [`Collection::insert_batch`](collection::Collection::insert_batch) takes any iterator
//! of `(key, fields, Option<Duration>)`, spreads the records across shards in parallel
//! and locks each shard once per chunk. It returns a [`LoadReport`](bulk::LoadReport):
//! records that cannot be written (for example a bad number) are listed in
//! `rejected` with the reason, and the rest are loaded.
//!
//! ## Guarantees
//!
//! - **No garbage collection.** Every insert, update and delete removes the record's old
//!   index entries in the same operation, under the shard's write lock. A value that no
//!   record uses any more is freed at once. No background job ever scans the index.
//! - **Exact expiry.** `get`, `exists`, `len` and every query treat a record past its
//!   expiry time as missing, even if it has not been removed yet; sorting, grouping, every
//!   reducer, `total` and paging all see the same live records. Due records are removed by
//!   the normal delete path, by any write to their shard and by a small timer thread
//!   ([`Config::expiry_tick`](db::Config::expiry_tick), default 100 ms).
//! - **Shard-level locking.** Each shard has a read/write lock. A write blocks only its
//!   own shard, and writes to different shards never wait on each other. A query runs on
//!   all shards in parallel. A single-record write is atomic (a query never sees a record
//!   without its index entries), and a query sees each shard at one consistent moment, but
//!   not all shards at the same moment: there is no global snapshot across shards.
//! - **Snapshots are for recovery, not durability.** [`Database::open`](db::Database::open)
//!   loads the newest valid snapshot in `Config::snapshot_dir`. A snapshot is written on
//!   an interval (default 5 minutes), by [`Database::snapshot`](db::Database::snapshot)
//!   and on [`close`](db::Database::close) or drop. **Writes made after the last snapshot
//!   are lost if the process crashes** (the loss window is up to the snapshot interval).
//!   A snapshot is consistent per shard, not across shards, and is written to a temporary
//!   file and renamed, so a crash mid-write never damages the previous one. A failed
//!   final snapshot in `close` is silent: call `snapshot()` first if you need to know.
//!   [`Database::new`](db::Database::new) is purely in-memory and never touches the disk.
//! - **Memory.** Each distinct value is stored once per shard and shared by every record
//!   that has it; field names are stored once per database (at most
//!   [`Config::max_field_names`](db::Config::max_field_names), default 65 536, and never
//!   reclaimed).
//!
//! ## Limits
//!
//! No network server, no full-text search, no case-insensitive matching, no replication
//! and no guarantee that every write survives a crash. See `docs/SPEC.md`.

pub mod aggregate;
pub mod analyzer;
pub mod bulk;
mod choose;
pub mod collection;
pub mod db;
mod deadline;
pub mod dict;
pub mod engine;
pub mod error;
pub mod expiry;
pub mod expr;
pub mod hash;
pub mod guide {
    #![doc = include_str!("../../../docs/GUIDE.md")]
}
pub mod highlight;
pub mod index;
mod leaving;
pub mod lock;
pub mod log;
mod memory;
pub mod query;
pub mod querystring;
pub mod registry;
mod replay;
pub mod schema;
pub mod score;
mod score_tree;
pub mod search;
pub mod shard;
pub mod snapshot;
pub mod suggest;
mod synonyms;
pub mod value;
#[doc(hidden)]
pub mod wire;
mod word_counts;

pub use error::{Error, Result};
pub use value::{FieldId, Number, RecordId, ValueId};

/// Crate version, taken from `Cargo.toml`.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_is_set() {
        assert!(!VERSION.is_empty());
    }
}

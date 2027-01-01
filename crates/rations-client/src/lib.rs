//! The network client of `rations-server`, for apps that run next to the server pods (in
//! Kubernetes, say). It has the calls of the embedded library (`rations::engine::Rations`):
//! the same names, typed options and results, and query strings in the syntax of RediSearch.
//!
//! A [`Client`] finds the pods by resolving `host:port` names (a headless Service gives one
//! address for each ready pod), spreads calls over them in turn, sets a pod aside after it
//! fails and tries a failed call again on another pod, with growing waits. Any pod answers any
//! call, so the client needs no map of the partitions.
//!
//! Which calls are tried again is decided by what they do. A read, and a write that
//! gives the same result when it runs twice (`hash_set`, `hash_set_many`, `delete`, `expire`,
//! `suggest_add` without `incr`, …), is tried again when a pod is unavailable; a call that would
//! change the result (`hash_increment`, `hash_increment_float`, `hash_set_if_absent`,
//! `suggest_add` with `incr`, creating an index or a cursor) is tried again only when no
//! connection could be opened, so the request certainly never left, or when the pod says that it
//! did not start the call, because it is loading its snapshot. One deadline
//! ([`ClientConfig::timeout`]) covers the whole call: when it passes, or when the server answers
//! `DEADLINE_EXCEEDED`, the call fails with that code and nothing is tried again.
//!
//! By default a call is tried for at least 4 seconds, longer than a failover takes, so the calls that are
//! tried again only take longer while a master is replaced. The calls that would change the result can
//! still fail then. If the cluster stays down, the error comes after up to 10 seconds. An app that wants it
//! sooner sets fewer tries ([`RetryPolicy`]). The server is a cache: after an error, check what you need and reload it from your own source of truth.
//!
//! ```no_run
//! use rations_client::{Client, ClientConfig, IndexDefinition, IndexField};
//!
//! # async fn demo() -> rations_client::Result<()> {
//! let client = Client::connect(ClientConfig::new(["rations-headless.default.svc:50051"])).await?;
//! client
//!     .create_index(
//!         &IndexDefinition::new("shop")
//!             .prefix("item:")
//!             .field(IndexField::text("title"))
//!             .field(IndexField::numeric("price").sortable()),
//!     )
//!     .await?;
//! client.hash_set("item:1", &[("title", &b"red shoes"[..]), ("price", b"30")]).await?;
//!
//! // Query strings, typed options and results.
//! use rations_client::{Order, SearchOptions};
//! let options = SearchOptions::new().sort_by("price", Order::Asc).limit(0, 10);
//! let found = client.search("shop", "red", &options).await?;
//! assert_eq!(found.documents[0].key, "item:1");
//! # Ok(())
//! # }
//! ```

/// The examples of `docs/CLIENTS.md` run as doctests here, against an in-process server.
#[cfg(doctest)]
#[doc = include_str!("../../../docs/CLIENTS.md")]
mod clients_guide {}

mod aggregate;
pub mod analyzer;
mod client;
mod config;
mod error;
mod hashes;
mod indexes;
mod pool;
mod search;
mod suggest;

pub use aggregate::{AggregateOptions, AggregateResult, Cursor, CursorBatch, Reduce, Row, Value};
pub use client::{Client, PodStats};
pub use config::{ClientConfig, RetryPolicy};
pub use error::{Error, Result};
pub use hashes::{Fields, HashEntry, HashSetManyReport};
pub use indexes::{IndexDefinition, IndexField};
/// The messages of the gRPC API (the type of an index's description, for one).
pub use rations_proto::pb;
pub use search::{
    Document, Explanation, FieldFilter, Order, PageToken, SearchOptions, SearchResult, SortKey,
    TextQuery,
};
pub use suggest::{SuggestOptions, Suggestion};

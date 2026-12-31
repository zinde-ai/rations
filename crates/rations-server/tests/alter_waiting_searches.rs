//! Searches and aggregations that wait for an index change leave the blocking threads free.

#[path = "support/altering.rs"]
mod altering;
mod support;

use altering::wait_together;
use rations::query::{group::Reducer, parts::QueryParts, Query};
use rations_server::pb::forward_reply::Kind;

/// They ask for the field that the change adds: an answer from before it would not know the field.
#[test]
fn searches_and_aggregations_wait_for_an_alter_without_a_blocking_thread() {
    let query = "@size:[2 3]";
    let answers = wait_together(
        &[
            &["FT._PARTS", "goods", query],
            &["FT._STATS", "goods", query],
            &[
                "FT._APARTS",
                "goods",
                query,
                "GROUPBY",
                "1",
                "@size",
                "REDUCE",
                "COUNT",
                "0",
            ],
        ],
        4,
    );
    let grouped = Query::new().group_by(["size"]).reduce([Reducer::Count]);
    for (part, query) in [(&answers[0], Query::new()), (&answers[2], grouped)] {
        let Kind::Bulk(bytes) = part else {
            panic!("{part:?}");
        };
        let parts = QueryParts::decode(bytes).unwrap();
        let found = QueryParts::merge([parts], &query).unwrap();
        assert_eq!(found.total, 2, "the hashes with sizes 2 and 3");
    }
}

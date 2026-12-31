//! The replies of the C API: what an operation of [`call`](crate::call) gives, as bytes.
//!
//! A reply starts with a tag byte, then its payload (all integers little-endian, "bytes" is
//! a `u32` length and the data):
//!
//! | tag | payload |
//! |---|---|
//! | 0 | nothing (an operation that worked and has nothing to tell) |
//! | 1 | `i64` |
//! | 2 | bytes |
//! | 3 | nothing: nil |
//! | 4 | `u32` n, then n pairs of bytes (`hash_get_all`, `index_info`, ...) |
//! | 5 | a search result (see [`search`]) |
//! | 6 | an aggregate result (see [`aggregate`]) |
//! | 7 | `u32` n, then n bytes (`list_indexes`, `hash_field_names`, `list_keys`, ...) |
//! | 8 | `u32` n, then n items of `u8` 1 and bytes, or `u8` 0 for nil (`hash_get_many`, `suggest_get`) |
//! | 9 | a cursor batch: `i64` id (0: the last batch), then an aggregate result (see [`cursor`]) |
//! | 10 | a report: `u64` written, `u64` new fields, `u32` n, then n pairs of a key and a reason, both bytes (`hash_set_many`) |
//! | 11 | the terms of a text: `u32` n, then n times the term (bytes), its `u32` position, and the `u64` start and `u64` end of its word in the text (`analyze`) |

use rations::aggregate::Row;
use rations::analyzer::Term;
use rations::engine::{AggregateResult, CursorBatch, HashSetManyReport, IndexInfo};
use rations::expr::Val;
use rations::score::Explain;
use rations::search::{SearchResult, SortKey};

/// Reply tags, as the table above names them.
pub(crate) mod tag {
    pub const OK: u8 = 0;
    pub const INTEGER: u8 = 1;
    pub const BYTES: u8 = 2;
    pub const NIL: u8 = 3;
    pub const PAIRS: u8 = 4;
    pub const SEARCH: u8 = 5;
    pub const AGGREGATE: u8 = 6;
    pub const LIST: u8 = 7;
    pub const NULLABLE: u8 = 8;
    pub const CURSOR: u8 = 9;
    pub const REPORT: u8 = 10;
    pub const TERMS: u8 = 11;
}

pub(crate) fn put_u32(out: &mut Vec<u8>, n: usize) {
    out.extend_from_slice(&(n as u32).to_le_bytes());
}

pub(crate) fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_u32(out, bytes.len());
    out.extend_from_slice(bytes);
}

/// A search result: `u64` total, `u32` documents, then for each: key (bytes); `u8` 1 and an
/// `f64` score, or `u8` 0; explanation (`u8` 0 none, or 1 and an explanation: its text (bytes),
/// `u32` parts and each part as an explanation without the `u8`); sort key (`u8` 0 none,
/// 1 missing, 2 and an `f64`, 3 and bytes); `u32` fields and their name/value pairs (bytes).
/// After the documents the page token: `u8` 1 and bytes, or `u8` 0; then the name of the index that
/// answered (bytes).
pub fn search(result: &SearchResult, out: &mut Vec<u8>) {
    out.push(tag::SEARCH);
    out.extend_from_slice(&result.total.to_le_bytes());
    put_u32(out, result.documents.len());
    for doc in &result.documents {
        put_bytes(out, doc.key.as_bytes());
        match doc.score {
            Some(score) => {
                out.push(1);
                out.extend_from_slice(&score.to_le_bytes());
            }
            None => out.push(0),
        }
        match &doc.explanation {
            Some(explanation) => {
                out.push(1);
                explain(explanation, out);
            }
            None => out.push(0),
        }
        match &doc.sort_key {
            None => out.push(0),
            Some(SortKey::Missing) => out.push(1),
            Some(SortKey::Number(n)) => {
                out.push(2);
                out.extend_from_slice(&n.to_le_bytes());
            }
            Some(SortKey::Text(text)) => {
                out.push(3);
                put_bytes(out, text);
            }
        }
        put_u32(out, doc.fields.len());
        for (name, value) in &doc.fields {
            put_bytes(out, name);
            put_bytes(out, value);
        }
    }
    match &result.page_token {
        Some(token) => {
            out.push(1);
            put_bytes(out, token.as_bytes());
        }
        None => out.push(0),
    }
    put_bytes(out, result.index.as_bytes());
}

/// An explanation of a score: its text, the number of its parts and the parts.
fn explain(explanation: &Explain, out: &mut Vec<u8>) {
    put_bytes(out, explanation.text.as_bytes());
    put_u32(out, explanation.children.len());
    for part in &explanation.children {
        explain(part, out);
    }
}

/// An aggregate result: `u64` total, `u32` rows, then for each `u32` columns and for each
/// the name (bytes) and a value: `u8` 0 nil, 1 and an `f64`, 2 and bytes, 3 and a `u32` count
/// of bytes. After the rows the name of the index that answered (bytes), a `u32` count of
/// warnings and each warning (bytes).
pub fn aggregate(result: &AggregateResult, out: &mut Vec<u8>) {
    out.push(tag::AGGREGATE);
    aggregate_body(
        result.total,
        &result.rows,
        &result.index,
        &result.warnings,
        out,
    );
}

/// A cursor batch: the `i64` id to read the next batch by (0 for the last), then the
/// batch as an aggregate result.
pub fn cursor(batch: &CursorBatch, out: &mut Vec<u8>) {
    out.push(tag::CURSOR);
    out.extend_from_slice(&batch.id.to_le_bytes());
    aggregate_body(batch.total, &batch.rows, &batch.index, &batch.warnings, out);
}

fn aggregate_body(total: u64, rows: &[Row], index: &str, warnings: &[String], out: &mut Vec<u8>) {
    out.extend_from_slice(&total.to_le_bytes());
    put_u32(out, rows.len());
    for row in rows {
        put_u32(out, row.len());
        for (name, value) in row {
            put_bytes(out, name.as_bytes());
            match value {
                Val::Nil => out.push(0),
                Val::Num(n) => {
                    out.push(1);
                    out.extend_from_slice(&n.to_le_bytes());
                }
                Val::Text(text) => {
                    out.push(2);
                    put_bytes(out, text);
                }
                Val::List(items) => {
                    out.push(3);
                    put_u32(out, items.len());
                    for item in items {
                        put_bytes(out, item);
                    }
                }
            }
        }
    }
    put_bytes(out, index.as_bytes());
    put_u32(out, warnings.len());
    for warning in warnings {
        put_bytes(out, warning.as_bytes());
    }
}

pub(crate) fn int(n: i64, out: &mut Vec<u8>) {
    out.push(tag::INTEGER);
    out.extend_from_slice(&n.to_le_bytes());
}

pub(crate) fn bulk(value: Option<Vec<u8>>, out: &mut Vec<u8>) {
    match value {
        Some(value) => {
            out.push(tag::BYTES);
            put_bytes(out, &value);
        }
        None => out.push(tag::NIL),
    }
}

pub(crate) fn list(items: impl IntoIterator<Item = impl AsRef<[u8]>>, out: &mut Vec<u8>) {
    let items: Vec<_> = items.into_iter().collect();
    out.push(tag::LIST);
    put_u32(out, items.len());
    for item in &items {
        put_bytes(out, item.as_ref());
    }
}

pub(crate) fn pairs(fields: &[(Vec<u8>, Vec<u8>)], out: &mut Vec<u8>) {
    out.push(tag::PAIRS);
    put_u32(out, fields.len());
    for (name, value) in fields {
        put_bytes(out, name);
        put_bytes(out, value);
    }
}

/// The outcome of `hash_set_many` (reply tag 10): how many entries were written, how many of their
/// fields were new, and the key and the reason of each entry that was not written.
pub(crate) fn report(report: &HashSetManyReport, out: &mut Vec<u8>) {
    out.push(tag::REPORT);
    out.extend_from_slice(&(report.written as u64).to_le_bytes());
    out.extend_from_slice(&(report.new_fields as u64).to_le_bytes());
    put_u32(out, report.rejected.len());
    for (key, reason) in &report.rejected {
        put_bytes(out, key.as_bytes());
        put_bytes(out, reason.to_string().as_bytes());
    }
}

/// The terms an analyzer makes of a text (reply tag 11).
pub(crate) fn terms(terms: &[Term], out: &mut Vec<u8>) {
    out.push(tag::TERMS);
    put_u32(out, terms.len());
    for term in terms {
        put_bytes(out, &term.text);
        out.extend_from_slice(&term.position.to_le_bytes());
        out.extend_from_slice(&(term.start as u64).to_le_bytes());
        out.extend_from_slice(&(term.end as u64).to_le_bytes());
    }
}

/// What an index tells of itself, as name/value pairs (reply tag 4): `index_name`, `key_type`,
/// `prefixes`, `default_score`, `priority`, `filter` (when the index has one), `attributes`,
/// `data_bytes`, `index_bytes` and `num_docs`.
pub(crate) fn index_info(info: &IndexInfo, out: &mut Vec<u8>) {
    let def = &info.definition;
    let mut fields: Vec<(Vec<u8>, Vec<u8>)> = vec![
        (b"index_name".to_vec(), def.name.clone().into_bytes()),
        (b"key_type".to_vec(), b"HASH".to_vec()),
        (b"prefixes".to_vec(), def.prefixes.join(",").into_bytes()),
        (
            b"default_score".to_vec(),
            def.default_score.to_string().into_bytes(),
        ),
        (b"priority".to_vec(), def.priority.to_string().into_bytes()),
    ];
    if let Some(filter) = &def.filter {
        fields.push((b"filter".to_vec(), filter.source().as_bytes().to_vec()));
    }
    let names: Vec<&str> = def.attributes.iter().map(|a| a.alias.as_str()).collect();
    fields.push((b"attributes".to_vec(), names.join(",").into_bytes()));
    for (name, bytes) in [
        ("data_bytes", info.data_bytes),
        ("index_bytes", info.index_bytes),
    ] {
        fields.push((name.into(), bytes.to_string().into_bytes()));
    }
    fields.push((b"num_docs".to_vec(), info.num_docs.to_string().into_bytes()));
    pairs(&fields, out);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::call::{op, run};
    use rations::db::Config;
    use rations::engine::{IndexDefinition, IndexField, Rations};

    /// A string of a request, or bytes of a reply: a `u32` length and the data.
    fn s(text: &str) -> Vec<u8> {
        [&(text.len() as u32).to_le_bytes()[..], text.as_bytes()].concat()
    }

    fn n(count: u32) -> Vec<u8> {
        count.to_le_bytes().to_vec()
    }

    /// Strings one after the other.
    fn strings(items: &[&str]) -> Vec<u8> {
        items.iter().flat_map(|item| s(item)).collect()
    }

    fn integer(value: i64) -> Vec<u8> {
        [&[tag::INTEGER][..], &value.to_le_bytes()].concat()
    }

    /// `shop` over `item:`, with one hash in it.
    fn engine() -> Rations {
        let engine = Rations::new(Config::default());
        engine
            .create_index(
                &IndexDefinition::new("shop")
                    .prefix("item:")
                    .field(IndexField::text("title"))
                    .field(IndexField::numeric("price").sortable()),
            )
            .unwrap();
        let set = [s("item:1"), n(2), strings(&["title", "red", "price", "3"])].concat();
        assert_eq!(run(&engine, op::HASH_SET, &set).unwrap(), integer(2));
        engine
    }

    /// A search with no option but the one field it returns.
    fn search_request(index: &str, query: &str, returned: &str) -> Vec<u8> {
        [
            // An index, not a key prefix.
            vec![0],
            strings(&[index, query]),
            // No flags, no limit, no sort.
            vec![0, 0, 0, 0],
            n(1),
            strings(&[returned, ""]),
            // Scorer, in fields, in keys, filters and params: empty.
            [n(0), n(0), n(0), n(0), n(0)].concat(),
            // No dialect, no slop, the default language; no timeout, summaries, highlights or token.
            vec![0, 0],
            s(""),
            vec![0, 0, 0, 0],
            // No typed filters, no text and no should words.
            n(0),
            vec![0, 0],
        ]
        .concat()
    }

    #[test]
    fn hash_set_many_replies_with_a_report() {
        let engine = engine();
        let set = [
            n(3),
            s("item:2"),
            n(2),
            strings(&["title", "hat", "price", "5"]),
            s("item:3"),
            n(1),
            strings(&["price", "cheap"]),
            s("item:1"),
            n(1),
            strings(&["title", "blue"]),
        ]
        .concat();
        let reason = engine
            .hash_set("item:3", &[("price", b"cheap")])
            .unwrap_err()
            .to_string();
        assert_eq!(
            run(&engine, op::HASH_SET_MANY, &set).unwrap(),
            [
                vec![tag::REPORT],
                2u64.to_le_bytes().to_vec(),
                2u64.to_le_bytes().to_vec(),
                n(1),
                strings(&["item:3", &reason]),
            ]
            .concat()
        );
        assert_eq!(
            engine.hash_get("item:1", "title").unwrap().unwrap(),
            b"blue"
        );
        // No entries is an empty report.
        assert_eq!(
            run(&engine, op::HASH_SET_MANY, &n(0)).unwrap(),
            [vec![tag::REPORT], vec![0; 16], n(0)].concat()
        );
    }

    #[test]
    fn hash_and_key_operations_reply_with_their_tags() {
        let engine = engine();
        assert_eq!(
            run(&engine, op::HASH_GET, &strings(&["item:1", "title"])).unwrap(),
            [&[tag::BYTES][..], &3u32.to_le_bytes(), b"red"].concat()
        );
        assert_eq!(
            run(&engine, op::HASH_GET, &strings(&["item:1", "nope"])).unwrap(),
            [tag::NIL]
        );
        let by = [strings(&["item:1", "price"]), 4i64.to_le_bytes().to_vec()].concat();
        assert_eq!(run(&engine, op::HASH_INCREMENT, &by).unwrap(), integer(7));
        // No expiry and no key are both nil: `exists` tells them apart.
        assert_eq!(run(&engine, op::TTL, &s("item:1")).unwrap(), [tag::NIL]);
        assert_eq!(run(&engine, op::TTL, &s("nobody")).unwrap(), [tag::NIL]);
        assert_eq!(run(&engine, op::EXISTS, &s("item:1")).unwrap(), integer(1));
        assert_eq!(run(&engine, op::EXISTS, &s("nobody")).unwrap(), integer(0));
    }

    #[test]
    fn search_and_aggregate_replies_carry_their_rows() {
        let engine = engine();
        assert_eq!(
            run(&engine, op::SEARCH, &search_request("shop", "red", "price")).unwrap(),
            [
                vec![tag::SEARCH],
                1u64.to_le_bytes().to_vec(),
                n(1),
                s("item:1"),
                // No score, no explanation, no sort key; one field.
                vec![0, 0, 0],
                n(1),
                strings(&["price", "3"]),
                // No page token; the index.
                vec![0],
                s("shop"),
            ]
            .concat()
        );
        // One group of every document, with the sum of the prices.
        let sum = [
            vec![0],
            strings(&["shop", "*"]),
            vec![0, 0],
            n(0),
            vec![0],
            // No in-fields, and one step.
            n(0),
            n(1),
            vec![1],
            n(0),
            n(1),
            s("SUM"),
            n(1),
            strings(&["@price", "total"]),
        ]
        .concat();
        assert_eq!(
            run(&engine, op::AGGREGATE, &sum).unwrap(),
            [
                vec![tag::AGGREGATE],
                1u64.to_le_bytes().to_vec(),
                n(1),
                n(1),
                s("total"),
                vec![1],
                3f64.to_le_bytes().to_vec(),
                s("shop"),
                // No warning.
                n(0),
            ]
            .concat()
        );
    }

    #[test]
    fn a_score_explanation_is_written_as_a_tree() {
        use rations::search::Document;
        let part = |text: &str, children: Vec<Explain>| Explain {
            text: text.to_owned(),
            children,
        };
        let result = SearchResult {
            index: "i".to_owned(),
            total: 1,
            documents: vec![Document {
                key: "k".to_owned(),
                score: Some(2.0),
                explanation: Some(part("ab", vec![part("c", vec![]), part("", vec![])])),
                sort_key: None,
                fields: Vec::new(),
            }],
            page_token: None,
        };
        let mut out = Vec::new();
        search(&result, &mut out);
        let bytes = |text: &str| [&(text.len() as u32).to_le_bytes()[..], text.as_bytes()].concat();
        let expected = [
            vec![tag::SEARCH],
            1u64.to_le_bytes().to_vec(),
            1u32.to_le_bytes().to_vec(),
            bytes("k"),
            [&[1][..], &2.0f64.to_le_bytes()].concat(),
            // The explanation: 1, "ab", two parts: "c" (no parts) and "" (no parts).
            vec![1],
            bytes("ab"),
            2u32.to_le_bytes().to_vec(),
            bytes("c"),
            0u32.to_le_bytes().to_vec(),
            bytes(""),
            0u32.to_le_bytes().to_vec(),
            // No sort key, no fields; no page token; the index.
            vec![0],
            0u32.to_le_bytes().to_vec(),
            vec![0],
            bytes("i"),
        ]
        .concat();
        assert_eq!(out, expected);
    }

    #[test]
    fn more_hash_operations_reply_with_lists_and_nullable_items() {
        let engine = Rations::new(Config::default());
        let set = [s("h"), n(2), strings(&["a", "1", "b", "2"])].concat();
        assert_eq!(run(&engine, op::HASH_SET, &set).unwrap(), integer(2));
        assert_eq!(
            run(&engine, op::HASH_SET_IF_ABSENT, &strings(&["h", "a", "9"])).unwrap(),
            integer(0)
        );
        assert_eq!(
            run(
                &engine,
                op::HASH_GET_MANY,
                &[s("h"), n(2), strings(&["a", "nope"])].concat()
            )
            .unwrap(),
            [vec![tag::NULLABLE], n(2), vec![1], s("1"), vec![0]].concat()
        );
        assert_eq!(
            run(&engine, op::HASH_FIELD_NAMES, &s("h")).unwrap(),
            [vec![tag::LIST], n(2), strings(&["a", "b"])].concat()
        );
        assert_eq!(
            run(&engine, op::HASH_GET_ALL, &s("h")).unwrap(),
            [vec![tag::PAIRS], n(2), strings(&["a", "1", "b", "2"])].concat()
        );
        let three = [s("h"), vec![1], (-3i64).to_le_bytes().to_vec()].concat();
        let random = run(&engine, op::HASH_RANDOM_FIELDS, &three).unwrap();
        assert_eq!(random[0], tag::PAIRS);
        assert_eq!(&random[1..5], &3u32.to_le_bytes());
        assert_eq!(
            run(&engine, op::LIST_KEYS, &s("*")).unwrap(),
            [vec![tag::LIST], n(1), s("h")].concat()
        );
        let by = [strings(&["h", "f"]), 1.5f64.to_le_bytes().to_vec()].concat();
        assert_eq!(
            run(&engine, op::HASH_INCREMENT_FLOAT, &by).unwrap(),
            [vec![tag::BYTES], s("1.5")].concat()
        );
    }

    #[test]
    fn info_aliases_tag_values_and_suggestions_reply_with_their_tags() {
        let engine = engine();
        let info = run(&engine, op::INDEX_INFO, &s("shop")).unwrap();
        assert_eq!(info[0], tag::PAIRS);
        assert!(info.ends_with(&strings(&["num_docs", "1"])));
        let alias = strings(&["live", "shop"]);
        assert_eq!(run(&engine, op::ADD_ALIAS, &alias).unwrap(), [tag::OK]);
        let by_alias = search_request("live", "*", "price");
        assert_eq!(
            run(&engine, op::SEARCH, &by_alias).unwrap()[..9],
            [&[tag::SEARCH][..], &1u64.to_le_bytes()].concat()
        );
        assert_eq!(
            run(&engine, op::DELETE_ALIAS, &s("live")).unwrap(),
            [tag::OK]
        );
        assert!(run(&engine, op::SEARCH, &by_alias).is_err());
        // A text field has no tag values.
        assert!(run(&engine, op::TAG_VALUES, &strings(&["shop", "title"])).is_err());

        let add = [
            strings(&["d", "hello"]),
            1f64.to_le_bytes().to_vec(),
            vec![0, 0],
        ]
        .concat();
        assert_eq!(run(&engine, op::SUGGEST_ADD, &add).unwrap(), integer(1));
        // With scores: the string, then its score.
        let get = [strings(&["d", "hel"]), vec![2, 0]].concat();
        let got = run(&engine, op::SUGGEST_GET, &get).unwrap();
        assert_eq!(
            got[..15],
            [vec![tag::NULLABLE], n(2), vec![1], s("hello")].concat()
        );
        assert_eq!(got[15], 1, "a score is there");
        assert_eq!(run(&engine, op::SUGGEST_LEN, &s("d")).unwrap(), integer(1));
        assert_eq!(
            run(&engine, op::SUGGEST_DELETE, &strings(&["d", "hello"])).unwrap(),
            integer(1)
        );
    }
}

//! Paging with positions: `Query::after` continues a query with an order (a sort, a score or the
//! key) right after the last row of a page, on any number of shards and over the parts of
//! several databases.

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use proptest::prelude::*;
use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::expiry::ManualClock;
use rations::query::filter::{Filter, Pattern};
use rations::query::group::Reducer;
use rations::query::parts::QueryParts;
use rations::query::{Order, Position, Query, QueryResult, ScoreSpec};
use rations::schema::{Schema, TagOptions};
use rations::score::ScoreStats;
use rations::{Error, Number, Result};

/// A record with few distinct values per field, so that rows tie and miss fields often;
/// `wide` has many, so that a dictionary can hold more values than there are matches.
#[derive(Clone, Debug)]
struct Rec {
    name: Option<u8>,
    n: Option<i8>,
    wide: Option<u16>,
    label: Option<u8>,
    words: Vec<u8>,
}

fn rec() -> impl Strategy<Value = Rec> {
    (
        proptest::option::of(0u8..4),
        proptest::option::of(-3i8..4),
        proptest::option::of(0u16..500),
        proptest::option::of(0u8..4),
        proptest::collection::vec(0u8..3, 0..5),
    )
        .prop_map(|(name, n, wide, label, words)| Rec {
            name,
            n,
            wide,
            label,
            words,
        })
}

const NAMES: [&str; 4] = ["", "a", "ab", "b"];
const LABELS: [&str; 4] = ["Red", "red", "Blue", "RED"];
const WORDS: [&str; 3] = ["fox", "dog", "bird"];

fn collection(shards: usize) -> Result<Collection> {
    let db = Database::new(Config {
        shards_per_collection: NonZeroUsize::new(shards).expect("nonzero shard count"),
        ..Config::default()
    });
    let label = TagOptions {
        fold_sort: true,
        ..TagOptions::default()
    };
    let words = TagOptions {
        words: true,
        ..TagOptions::default()
    };
    let schema = Schema::new()
        .text("name")
        .numeric("n")
        .numeric("wide")
        .tag("label", label)
        .tag("body", words);
    db.create_collection("items", schema)
}

fn insert(items: &Collection, key: &str, rec: &Rec) -> Result<()> {
    let n = rec.n.map(|n| n.to_string());
    let wide = rec.wide.map(|n| n.to_string());
    let words: Vec<&str> = rec.words.iter().map(|&w| WORDS[usize::from(w)]).collect();
    let body = words.join(" ");
    let mut fields: Vec<(&str, &[u8])> = vec![("body", body.as_bytes())];
    if let Some(name) = rec.name {
        fields.push(("name", NAMES[usize::from(name)].as_bytes()));
    }
    if let Some(n) = &n {
        fields.push(("n", n.as_bytes()));
    }
    if let Some(wide) = &wide {
        fields.push(("wide", wide.as_bytes()));
    }
    if let Some(label) = rec.label {
        fields.push(("label", LABELS[usize::from(label)].as_bytes()));
    }
    items.insert(key, &fields)
}

fn key(i: usize) -> String {
    format!("k{i:03}")
}

fn load(items: &Collection, records: &[Rec]) -> Result<()> {
    for (i, rec) in records.iter().enumerate() {
        insert(items, &key(i), rec)?;
    }
    Ok(())
}

/// One or two sort fields, each with a direction (`true`: descending).
fn sort() -> impl Strategy<Value = Vec<(u8, bool)>> {
    proptest::collection::vec((0u8..4, any::<bool>()), 1..3)
}

fn sorted_query(sort: &[(u8, bool)], filter: u8) -> Query {
    let filter = match filter {
        0 => Filter::All,
        1 => Filter::exists("name"),
        _ => Filter::eq("name", "a"),
    };
    sort.iter()
        .fold(Query::new().filter(filter), |query, &(field, desc)| {
            let field = ["name", "n", "wide", "label"][usize::from(field)];
            query.sort_by(field, if desc { Order::Desc } else { Order::Asc })
        })
}

fn scored_query(filter: Filter) -> Query {
    Query::new()
        .filter(filter)
        .scored(ScoreSpec::new([("body", 1.0)]))
}

fn fox_or_dog() -> Filter {
    Filter::or([Filter::eq("body", "fox"), Filter::eq("body", "dog")])
}

fn keys(result: &QueryResult) -> Vec<String> {
    result.rows.iter().map(|row| row.key.to_string()).collect()
}

/// Follows the positions of `query` in pages of `limit` rows to the end, and checks that
/// the pages are exactly the rows of the query without a limit.
fn check_pages(
    query: &Query,
    limit: usize,
    run: impl Fn(&Query) -> Result<QueryResult>,
) -> Result<()> {
    let whole = run(query)?;
    let mut rows = Vec::new();
    let mut paged = query.clone().limit(limit);
    loop {
        let page = run(&paged)?;
        assert_eq!(page.total, whole.total, "the total counts every match");
        assert_eq!(page.position.is_none(), page.rows.is_empty());
        let full = page.rows.len() == limit;
        rows.extend(page.rows);
        let Some(position) = page.position else {
            break;
        };
        // Continuing without a limit gives all the rest.
        let rest = run(&query.clone().after(position.clone()))?;
        assert_eq!(rest.rows.len(), whole.rows.len() - rows.len());
        assert!(full || rest.rows.is_empty(), "a short page is the last");
        paged = paged.after(position);
    }
    assert_eq!(rows.len(), whole.rows.len());
    for (row, expected) in rows.iter().zip(&whole.rows) {
        assert_eq!((&row.key, row.score), (&expected.key, expected.score));
        assert_eq!(row.fields.len(), expected.fields.len());
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    #[test]
    fn pages_after_a_row_equal_the_whole_result(
        records in proptest::collection::vec(rec(), 0..60),
        sort in sort(),
        filter in 0u8..3,
        limit in 1usize..9,
        keys_only in any::<bool>(),
        scored in any::<bool>(),
    ) {
        let mut query = sorted_query(&sort, filter);
        if keys_only {
            query = query.keys_only();
        }
        if scored {
            query = query.scored(ScoreSpec::new([("body", 1.0)]));
        }
        for shards in [1, 7] {
            let items = collection(shards)?;
            load(&items, &records)?;
            check_pages(&query, limit, |query| items.query(query))?;
        }
    }

    #[test]
    fn scored_pages_equal_the_whole_result(
        records in proptest::collection::vec(rec(), 0..60),
        everything in any::<bool>(),
        limit in 1usize..9,
    ) {
        let filter = if everything { Filter::All } else { fox_or_dog() };
        for shards in [1, 7] {
            let items = collection(shards)?;
            load(&items, &records)?;
            check_pages(&scored_query(filter.clone()), limit, |query| items.query(query))?;
        }
    }

    #[test]
    fn writes_before_the_position_do_not_shift_the_next_page(
        records in proptest::collection::vec(rec(), 1..50),
        sort in sort(),
        order in 0u8..3,
        limit in 1usize..6,
        picks in proptest::collection::vec(any::<prop::sample::Index>(), 1..4),
    ) {
        for shards in [1, 7] {
            let items = collection(shards)?;
            load(&items, &records)?;
            let query = match order {
                0 => scored_query(fox_or_dog()),
                1 => Query::new().sort_by_key(),
                _ => sorted_query(&sort, 0),
            };
            let expected = keys(&items.query(&query)?);
            let query = query.limit(limit);
            let mut seen: Vec<String> = Vec::new();
            let mut page = items.query(&query)?;
            while let Some(position) = page.position.take() {
                seen.extend(keys(&page));
                for pick in &picks {
                    // A copy of a seen row under a smaller key comes right before that row.
                    let row: &String = pick.get(&seen);
                    let index: usize = row[1..].parse().expect("a key of `key`");
                    insert(&items, &format!("a{row}"), &records[index])?;
                    items.delete(row);
                }
                items.delete(seen.last().expect("the page has a row"));
                page = items.query(&query.clone().after(position))?;
            }
            prop_assert_eq!(&seen, &expected);
        }
    }

    /// Keys of any characters and lengths, over shards and over encoded parts: the pages are
    /// the matches in byte order of their keys, and no part holds more than one page.
    #[test]
    fn unsorted_pages_follow_the_key(
        records in proptest::collection::btree_map("[ab\0\u{e9}\u{ffff}\u{1f600}]{0,4}", rec(), 0..60),
        filter in 0u8..3,
        limit in 1usize..9,
        keys_only in any::<bool>(),
        databases in 1usize..5,
    ) {
        // `BTreeMap<String, _>` iterates in byte order; insert in another one.
        let mut shuffled: Vec<_> = records.iter().collect();
        shuffled.sort_by_key(|(key, _)| (key.len() % 3, std::cmp::Reverse(*key)));
        let mut query = sorted_query(&[], filter).sort_by_key();
        if keys_only {
            query = query.keys_only();
        }
        for shards in [1, 7] {
            let items = collection(shards)?;
            for (key, rec) in &shuffled {
                insert(&items, key, rec)?;
            }
            let matching: BTreeSet<String> =
                keys(&items.query(&sorted_query(&[], filter))?).into_iter().collect();
            let expected: Vec<String> = matching.into_iter().collect();
            prop_assert_eq!(keys(&items.query(&query)?), expected.clone());
            check_pages(&query, limit, |query| items.query(query))?;

            let split = (0..databases).map(|_| collection(shards)).collect::<Result<Vec<_>>>()?;
            for (i, (key, rec)) in shuffled.iter().enumerate() {
                insert(&split[(i * 7 + i / 3) % databases], key, rec)?;
            }
            check_pages(&query, limit, |query| {
                let mut parts = Vec::new();
                for part in &split {
                    let bytes = part.query_parts(query)?.encode();
                    // Merged alone without the limit, a part shows every row it holds.
                    let one_page = part.query_parts(&query.clone().limit(limit))?;
                    let held = QueryParts::merge([one_page], &query.clone().limit(usize::MAX))?;
                    assert!(held.rows.len() <= limit, "a part holds more than one page");
                    parts.push(QueryParts::decode(&bytes)?);
                }
                let merged = QueryParts::merge(parts, query)?;
                assert_eq!(merged.position, items.query(query)?.position);
                assert_eq!(keys(&merged), keys(&items.query(query)?));
                Ok(merged)
            })?;
        }
    }

    /// Every write changes the word statistics, and with them every score: the position carries
    /// the first page's, so the rows that stay as they are each come exactly once. Over parts
    /// only the first page is given statistics.
    #[test]
    fn writes_between_scored_pages_do_not_shift_them(
        records in proptest::collection::vec(rec(), 1..50),
        filter in 0u8..3,
        limit in 1usize..6,
        writes in proptest::collection::vec(
            (
                proptest::collection::vec(rec(), 0..6),
                0usize..40,
                proptest::option::of(any::<prop::sample::Index>()),
                any::<bool>(),
            ),
            1..12,
        ),
    ) {
        let filter = match filter {
            0 => Filter::All,
            1 => fox_or_dog(),
            _ => Filter::Pattern("body".to_owned(), Pattern::Prefix(b"d".to_vec())),
        };
        let query = scored_query(filter).limit(limit);
        // One collection asked directly, and the parts of one and of several.
        for (databases, shards, by_parts) in [(1, 1, false), (1, 7, false), (1, 2, true), (3, 2, true)] {
            let split = (0..databases).map(|_| collection(shards)).collect::<Result<Vec<_>>>()?;
            for (i, rec) in records.iter().enumerate() {
                insert(&split[i % databases], &key(i), rec)?;
            }
            let run = |query: &Query| -> Result<QueryResult> {
                if !by_parts {
                    return split[0].query(query);
                }
                let parts = split
                    .iter()
                    .map(|part| QueryParts::decode(&part.query_parts(query)?.encode()))
                    .collect::<Result<Vec<_>>>()?;
                QueryParts::merge(parts, query)
            };
            let first = if by_parts {
                let mut stats = ScoreStats::new();
                for part in &split {
                    stats.merge(&part.score_stats_for(&query)?);
                }
                query.clone().scored(ScoreSpec::new([("body", 1.0)]).stats(Arc::new(stats)))
            } else {
                query.clone()
            };
            let mut unchanged = keys(&run(&first.clone().limit(usize::MAX))?);
            let mut seen: Vec<String> = Vec::new();
            let mut writes = writes.iter().enumerate();
            let mut page = run(&first)?;
            while let Some(position) = page.position.take() {
                seen.extend(keys(&page));
                if let Some((round, (inserts, unrelated, delete, anchor))) = writes.next() {
                    for (i, rec) in inserts.iter().enumerate() {
                        // Keys on both sides of the first records'.
                        let side = ["a", "z"][i % 2];
                        insert(&split[i % databases], &format!("{side}{round}-{i}"), rec)?;
                    }
                    // Long texts without a word looked for move the average length.
                    for i in 0..*unrelated {
                        let body = "bird ".repeat(i % 9);
                        let name = format!("other{round}-{i}");
                        split[i % databases].insert(&name, &[("body", body.as_bytes())])?;
                    }
                    let mut gone: Vec<String> =
                        delete.iter().map(|at| key(at.index(records.len()))).collect();
                    if *anchor {
                        gone.extend(seen.last().cloned());
                    }
                    for name in &gone {
                        split.iter().for_each(|part| {
                            part.delete(name);
                        });
                    }
                    unchanged.retain(|name| !gone.contains(name));
                }
                page = run(&query.clone().after(position))?;
            }
            for name in &unchanged {
                let times = seen.iter().filter(|key| *key == name).count();
                prop_assert_eq!(times, 1, "{} of {:?}", name, &seen);
            }
            let kept: Vec<&String> = seen.iter().filter(|key| unchanged.contains(key)).collect();
            prop_assert_eq!(kept, unchanged.iter().collect::<Vec<_>>(), "the first order holds");
        }
    }

    /// A few matches, often tied, in two clusters far apart among many values that no match has:
    /// a page often gives up its walk between them and starts over from the records.
    #[test]
    fn pages_of_a_few_matches_among_many_values_equal_the_whole_result(
        matches in proptest::collection::vec(
            (proptest::option::weighted(0.85, 0u32..40), proptest::option::of(-2i8..3)),
            15..70,
        ),
        gap in 0u32..360,
        field in prop::sample::select(vec!["wide", "name"]),
        desc in any::<bool>(),
        then in proptest::option::of(any::<bool>()),
        limit in 1usize..12,
    ) {
        let items = collection(1)?;
        let value = |at: u32| format!("{at:04}");
        for i in 0..400 {
            let fields = [(field, value(i)), ("label", "blue".to_owned())];
            items.insert(&format!("other{i}"), &fields.each_ref().map(|(f, v)| (*f, v.as_bytes())))?;
        }
        for (i, (at, n)) in matches.iter().enumerate() {
            let mut fields = vec![("label", "red".to_owned())];
            fields.extend(at.map(|at| (field, value(if at < 20 { at } else { at + gap }))));
            fields.extend(n.map(|n| ("n", n.to_string())));
            let fields: Vec<_> = fields.iter().map(|(f, v)| (*f, v.as_bytes())).collect();
            items.insert(&key(i), &fields)?;
        }
        let order = |desc| if desc { Order::Desc } else { Order::Asc };
        let mut query = Query::new()
            .filter(Filter::eq("label", "red"))
            .sort_by(field, order(desc));
        if let Some(desc) = then {
            query = query.sort_by("n", order(desc));
        }
        check_pages(&query, limit, |query| items.query(query))?;
    }

    #[test]
    fn parts_continue_after_a_row_and_hold_one_page(
        records in proptest::collection::vec(rec(), 0..50),
        sort in sort(),
        scored in any::<bool>(),
        databases in 1usize..5,
        limit in 1usize..9,
    ) {
        let whole = collection(3)?;
        load(&whole, &records)?;
        let split = (0..databases).map(|_| collection(2)).collect::<Result<Vec<_>>>()?;
        for (i, rec) in records.iter().enumerate() {
            insert(&split[(i * 7 + i / 3) % databases], &key(i), rec)?;
        }
        let query = if scored {
            let query = scored_query(fox_or_dog());
            let mut stats = ScoreStats::new();
            for part in &split {
                stats.merge(&part.score_stats_for(&query)?);
            }
            query.scored(ScoreSpec::new([("body", 1.0)]).stats(Arc::new(stats)))
        } else {
            sorted_query(&sort, 0)
        };
        check_pages(&query, limit, |query| {
            let encoded = split
                .iter()
                .map(|part| Ok(part.query_parts(query)?.encode()))
                .collect::<Result<Vec<_>>>()?;
            let decode = |bytes: &Vec<u8>| QueryParts::decode(bytes);
            for part in &split {
                let bytes = part.query_parts(&query.clone().limit(limit))?.encode();
                // Merged alone for a query without that limit, a part shows every row it holds.
                let held = QueryParts::merge([decode(&bytes)?], &query.clone().limit(usize::MAX))?;
                assert!(held.rows.len() <= limit, "a part holds more than one page");
            }
            let parts = encoded.iter().map(decode).collect::<Result<Vec<_>>>()?;
            let merged = QueryParts::merge(parts, query)?;
            assert_eq!(merged, whole.query(query)?);
            Ok(merged)
        })?;
    }
}

/// All matches but the last few have values before the position, and thousands of values
/// that no match has follow it: the page still ends with the records missing the field.
#[test]
fn a_page_after_the_last_matching_values_reaches_the_missing_ones() -> Result<()> {
    for order in [Order::Asc, Order::Desc] {
        for field in ["wide", "name"] {
            let items = collection(1)?;
            for i in 0..3300usize {
                let at = match order {
                    Order::Asc => i,
                    Order::Desc => 3300 - i,
                };
                let value = format!("{at:04}");
                let kind = if i < 300 { "red" } else { "blue" };
                items.insert(
                    &format!("k{i:04}"),
                    &[(field, value.as_bytes()), ("label", kind.as_bytes())],
                )?;
            }
            for key in ["m1", "m2"] {
                items.insert(key, &[("label", b"red")])?;
            }
            let query = Query::new()
                .filter(Filter::eq("label", "red"))
                .sort_by(field, order)
                .keys_only();
            let position = items.query(&query.clone().limit(298))?.position;
            let position = position.expect("the page has rows");
            let page = items.query(&query.after(position).limit(3))?;
            assert_eq!(page.total, 302);
            assert_eq!(keys(&page), ["k0298", "k0299", "m1"]);
        }
    }
    Ok(())
}

#[test]
fn a_position_that_does_not_fit_is_refused() -> Result<()> {
    let items = collection(2)?;
    items.insert("a", &[("name", b"x"), ("n", b"1"), ("body", b"fox")])?;
    items.insert("b", &[("name", b"y"), ("n", b"2"), ("body", b"fox")])?;
    let position = |query: &Query| -> Result<Position> {
        Ok(items.query(query)?.position.expect("the page has rows"))
    };
    let by = |field: &str| Query::new().sort_by(field, Order::Asc);
    let scored = scored_query(Filter::eq("body", "fox"));
    let by_n = position(&by("n"))?;
    let by_name = position(&by("name"))?;
    let by_score = position(&scored)?;
    let by_key = position(&Query::new().sort_by_key())?;

    let refused = [
        ("too few values", by("n").sort_by("name", Order::Asc), &by_n),
        ("sorted on scored", scored.clone(), &by_n),
        ("scored on sorted", by("n"), &by_score),
        ("offset", by("n").offset(1), &by_n),
        ("scored offset", scored.clone().offset(1), &by_score),
        ("grouped", by("n").group_by(["name"]), &by_n),
        ("reduced", by("n").reduce([Reducer::count()]), &by_n),
        ("no order", Query::new(), &by_n),
        ("no order, scored position", Query::new(), &by_score),
        ("no order, key position", Query::new(), &by_key),
        ("key on sorted", by("n"), &by_key),
        ("key on sorted by key too", by("n").sort_by_key(), &by_key),
        ("key on scored", scored.clone(), &by_key),
        (
            "key on scored by key too",
            scored.clone().sort_by_key(),
            &by_key,
        ),
        ("sorted on key", Query::new().sort_by_key(), &by_n),
        ("scored on key", Query::new().sort_by_key(), &by_score),
        ("key offset", Query::new().sort_by_key().offset(1), &by_key),
        (
            "key grouped",
            Query::new().sort_by_key().group_by(["name"]),
            &by_key,
        ),
    ];
    for (case, query, position) in refused {
        let query = query.after(position.clone());
        let is_refused = |error: Option<Error>| matches!(error, Some(Error::InvalidArgument(_)));
        assert!(is_refused(items.query(&query).err()), "{case}");
        assert!(is_refused(items.query_parts(&query).err()), "{case}: parts");
        let merged = QueryParts::merge(Vec::new(), &query);
        assert!(is_refused(merged.err()), "{case}: merge");
    }
    // The type of a sort value is checked where the schema is known.
    for (query, position) in [(by("name"), &by_n), (by("n"), &by_name)] {
        let query = query.after(position.clone());
        for error in [items.query(&query).err(), items.query_parts(&query).err()] {
            assert!(matches!(error, Some(Error::InvalidArgument(_))));
        }
    }
    // A missing value fits a field of any type, and a sorted query may also be scored.
    items.insert("c", &[])?;
    let missing = position(&by("n"))?;
    assert!(items.query(&by("name").after(missing))?.rows.is_empty());
    let both = by("n").scored(ScoreSpec::new([("body", 1.0)]));
    let after_b = items.query(&both.after(by_n))?;
    assert_eq!(keys(&after_b), ["c"]);
    Ok(())
}

#[test]
fn a_page_without_rows_or_without_an_order_has_no_position() -> Result<()> {
    let items = collection(2)?;
    items.insert("a", &[("n", b"1")])?;
    let sorted = Query::new().sort_by("n", Order::Asc);
    for query in [
        Query::new(),
        Query::new().limit(1),
        Query::new().reduce([Reducer::count()]),
        Query::new().sort_by_key().reduce([Reducer::count()]),
        Query::new().sort_by_key().limit(0),
        Query::new().sort_by_key().count_only(),
        Query::new().sort_by_key().offset(1),
        sorted.clone().limit(0),
        sorted.clone().count_only(),
        sorted.clone().offset(1),
        sorted.filter(Filter::range(
            "n",
            std::ops::Bound::Excluded(Number::new(1.0)?),
            std::ops::Bound::Unbounded,
        )),
    ] {
        assert_eq!(items.query(&query)?.position, None);
    }
    Ok(())
}

/// Zero of either sign, extreme numbers, empty text, NUL, multi-byte text and values that start
/// with another value page like any other, in both directions.
#[test]
fn unusual_values_page_like_any_other() -> Result<()> {
    let numbers = [
        "0", "-0", "-0.0", "0.0", "-1", "-1.5", "1e300", "-1e300", "5e-324", "-5e-324",
    ];
    let names = [
        "",
        "a",
        "a\0",
        "a\0b",
        "ab",
        "\u{e9}",
        "e\u{301}",
        "\u{1f600}",
        "\u{ffff}",
        " ",
    ];
    for shards in [1, 7] {
        let items = collection(shards)?;
        for (i, (n, name)) in numbers.iter().zip(names).enumerate() {
            for copy in ["", "\u{e9}"] {
                let fields = [("n", n.as_bytes()), ("name", name.as_bytes())];
                items.insert(&format!("{}{copy}", key(i)), &fields)?;
            }
        }
        items.insert("", &[("n", b"0"), ("name", b"")])?;
        items.insert("none", &[])?;
        for field in ["n", "name"] {
            for order in [Order::Asc, Order::Desc] {
                for limit in [1, 2, 5] {
                    let query = Query::new().sort_by(field, order);
                    check_pages(&query, limit, |query| items.query(query))?;
                }
            }
        }
    }
    Ok(())
}

/// Tag fields order a record by its whole stored value, or by that value folded: with several
/// tags, case variants, non-ASCII letters and kept empty tags, with and without `fold_sort`.
#[test]
fn tag_fields_with_several_or_folded_values_page_like_the_whole() -> Result<()> {
    let values = [
        "Red,blue",
        "red,Blue",
        "RED",
        "red",
        "",
        ",",
        " red ",
        "blue,red,blue",
        "\u{c9}t\u{e9}",
        "\u{e9}t\u{e9}",
        "\u{130}",
        "i",
    ];
    for fold_sort in [false, true] {
        for keep_empty in [false, true] {
            for shards in [1, 7] {
                let db = Database::new(Config {
                    shards_per_collection: NonZeroUsize::new(shards).expect("nonzero"),
                    ..Config::default()
                });
                let options = TagOptions {
                    fold_sort,
                    keep_empty,
                    ..TagOptions::default()
                };
                let items = db.create_collection("items", Schema::new().tag("tags", options))?;
                for (i, value) in values.iter().cycle().take(30).enumerate() {
                    items.insert(&key(i), &[("tags", value.as_bytes())])?;
                }
                items.insert("none", &[])?;
                for order in [Order::Asc, Order::Desc] {
                    for filter in [Filter::All, Filter::eq("tags", "red")] {
                        for limit in [1, 4] {
                            let query = Query::new().filter(filter.clone()).sort_by("tags", order);
                            check_pages(&query, limit, |query| items.query(query))?;
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

/// The value of the position is in no dictionary any more: its only record is gone.
#[test]
fn a_position_whose_value_is_gone_still_marks_the_place() -> Result<()> {
    for (field, values) in [("n", ["-1", "0", "1", "2"]), ("name", ["", "a", "ab", "b"])] {
        for (order, rest) in [
            (Order::Asc, ["k002", "k003"]),
            (Order::Desc, ["k001", "k000"]),
        ] {
            let items = collection(1)?;
            for (i, value) in values.iter().enumerate() {
                items.insert(&key(i), &[(field, value.as_bytes())])?;
            }
            items.insert("none", &[])?;
            let query = Query::new().sort_by(field, order).keys_only();
            let page = items.query(&query.clone().limit(2))?;
            let last = page.rows.last().expect("two rows").key.to_string();
            let position = page.position.expect("the page has rows");
            assert!(items.delete(&last));
            let next = items.query(&query.after(position))?;
            let expected = [rest[0], rest[1], "none"];
            assert_eq!(keys(&next), expected, "{field} {order:?}");
            assert_eq!(next.total, 4);
        }
    }
    Ok(())
}

/// Every record has the same score, zero of either sign and negative ones included: only the
/// key tells the rows apart.
#[test]
fn records_with_one_score_page_by_key() -> Result<()> {
    for default_score in [1.0, 0.0, -0.0, -2.0, f64::MAX, f64::MIN_POSITIVE] {
        for shards in [1, 7] {
            let items = collection(shards)?;
            for i in 0..23 {
                items.insert(&key(i), &[("body", b"fox")])?;
            }
            let spec = ScoreSpec::new([("body", 1.0)]).default_score(default_score);
            for filter in [Filter::eq("body", "fox"), Filter::All] {
                let query = Query::new().filter(filter).scored(spec.clone());
                let whole = items.query(&query)?;
                assert_eq!(keys(&whole), (0..23).map(key).collect::<Vec<_>>());
                check_pages(&query, 4, |query| items.query(query))?;
            }
        }
    }
    Ok(())
}

/// With a position, a page of no rows and a count still count every match.
#[test]
fn no_rows_after_a_position_still_count_every_match() -> Result<()> {
    let items = collection(2)?;
    for i in 0..5 {
        items.insert(&key(i), &[("n", b"1"), ("body", b"fox")])?;
    }
    for query in [
        Query::new().sort_by("n", Order::Asc),
        scored_query(Filter::eq("body", "fox")),
        Query::new().sort_by_key(),
    ] {
        let position = items.query(&query.clone().limit(2))?.position;
        let after = query.after(position.expect("the page has rows"));
        for empty in [after.clone().limit(0), after.clone().count_only()] {
            for result in [
                items.query(&empty)?,
                QueryParts::merge([items.query_parts(&empty)?], &empty)?,
            ] {
                assert_eq!(result.total, 5);
                assert!(result.rows.is_empty());
                assert_eq!(result.position, None);
            }
        }
        for rest in [after.clone(), after.limit(usize::MAX)] {
            assert_eq!(keys(&items.query(&rest)?), ["k002", "k003", "k004"]);
            let merged = QueryParts::merge([items.query_parts(&rest)?], &rest)?;
            assert_eq!(keys(&merged), ["k002", "k003", "k004"]);
        }
    }
    Ok(())
}

/// One prefix over two text fields: records with other words that start with it, in one field
/// or the other, come and go between the pages, and no unchanged row repeats, goes missing or
/// changes its score.
#[test]
fn writes_do_not_shift_pages_of_a_prefix_over_two_fields() -> Result<()> {
    let words = TagOptions {
        words: true,
        ..TagOptions::default()
    };
    let texts = [
        ("fox", "fox"),
        ("fox", "dog"),
        ("dog", "fox bird dog"),
        ("bird", "fox fox"),
        ("fox dog bird", "dog"),
        ("fox bird", "fox dog fox"),
    ];
    let others = [
        ("foo", "dog"),
        ("bird", "fog"),
        ("ford", "foo"),
        ("", "fob"),
    ];
    let prefix = |field: &str| Filter::Pattern(field.into(), Pattern::Prefix(b"fo".to_vec()));
    let query = Query::new()
        .filter(Filter::or([prefix("title"), prefix("body")]))
        .scored(ScoreSpec::new([("title", 1.0), ("body", 1.0)]));
    for shards in [1, 4] {
        for limit in [1, 2, 5] {
            let db = Database::new(Config {
                shards_per_collection: NonZeroUsize::new(shards).expect("nonzero shard count"),
                ..Config::default()
            });
            let schema = Schema::new()
                .tag("title", words.clone())
                .tag("body", words.clone());
            let items = db.create_collection("items", schema)?;
            let write = |key: &str, (title, body): (&str, &str)| {
                items.insert(
                    key,
                    &[("title", title.as_bytes()), ("body", body.as_bytes())],
                )
            };
            for i in 0..24 {
                write(&key(i), texts[i % texts.len()])?;
            }
            let scores = |result: &QueryResult| -> Vec<(String, Option<f64>)> {
                let rows = result.rows.iter();
                rows.map(|row| (row.key.to_string(), row.score)).collect()
            };
            let expected = scores(&items.query(&query)?);
            assert_eq!(expected.len(), 24);
            let paged = query.clone().limit(limit);
            let mut seen = Vec::new();
            let mut page = items.query(&paged)?;
            let mut round = 0;
            while let Some(position) = page.position.take() {
                seen.extend(scores(&page));
                // Several keys, so that every shard gets and loses such words.
                for copy in 0..8 {
                    let name = |round: usize| format!("other{}-{copy}", round % others.len());
                    write(&name(round), others[round % others.len()])?;
                    items.delete(&name(round + 2));
                }
                round += 1;
                page = items.query(&paged.clone().after(position))?;
            }
            seen.retain(|(key, _)| key.starts_with('k'));
            assert_eq!(seen, expected, "{shards} shards, pages of {limit}");
        }
    }
    Ok(())
}

/// The statistics of the position win over those the query is given, asked directly and by
/// parts.
#[test]
fn a_page_after_a_position_keeps_the_statistics_of_the_position() -> Result<()> {
    let items = collection(3)?;
    for i in 0..12 {
        let body = ["fox", "dog", "fox dog", "dog dog bird"][i % 4];
        items.insert(&key(i), &[("body", body.as_bytes())])?;
    }
    let query = scored_query(fox_or_dog());
    let whole = items.query(&query)?;
    let position = items.query(&query.clone().limit(4))?.position;
    let after = query.after(position.expect("the page has rows"));
    let mut other = ScoreStats::new();
    other.add_documents(1000, 90_000);
    other.add_term(b"dog", 1);
    other.add_term(b"fox", 900);
    let given = ScoreSpec::new([("body", 1.0)]).stats(Arc::new(other));
    for query in [after.clone(), after.scored(given)] {
        let merged = QueryParts::merge([items.query_parts(&query)?], &query)?;
        for page in [items.query(&query)?, merged] {
            assert_eq!(page.rows, whole.rows[4..]);
            assert_eq!(page.position, whole.position);
        }
    }
    Ok(())
}

/// Records that expire between two pages, the anchor included, are not shown or counted, and
/// hide no other row, before the expiry thread has removed them.
#[test]
fn records_that_expire_between_pages_hide_no_other_row() -> Result<()> {
    let clock = Arc::new(ManualClock::new(UNIX_EPOCH + Duration::from_secs(1_000)));
    let db = Database::new(Config {
        shards_per_collection: NonZeroUsize::new(3).expect("nonzero"),
        clock: clock.clone(),
        expiry_tick: Duration::from_secs(3600),
        ..Config::default()
    });
    let schema = Schema::new().numeric("n").tag(
        "body",
        TagOptions {
            words: true,
            ..TagOptions::default()
        },
    );
    let ttl = Duration::from_secs(10);
    let items = db.create_collection("items", schema)?;
    for (round, query) in [
        Query::new().sort_by("n", Order::Asc),
        scored_query(Filter::eq("body", "fox")),
        Query::new().sort_by_key(),
    ]
    .into_iter()
    .enumerate()
    {
        for i in 0..9 {
            let n = (i / 3).to_string();
            let fields: [(&str, &[u8]); 2] = [("n", n.as_bytes()), ("body", b"fox")];
            // The anchor `k003`, a seen row and a row still to come.
            if [1, 3, 5].contains(&i) {
                items.insert_with_ttl(&key(i), &fields, ttl)?;
            } else {
                items.insert(&key(i), &fields)?;
            }
        }
        let page = items.query(&query.clone().limit(4))?;
        assert_eq!(keys(&page), ["k000", "k001", "k002", "k003"], "{round}");
        clock.advance(ttl);
        let rest = items.query(&query.after(page.position.expect("the page has rows")))?;
        assert_eq!(rest.total, 6);
        assert_eq!(keys(&rest), ["k004", "k006", "k007", "k008"], "{round}");
    }
    Ok(())
}

/// While another thread inserts and deletes records all over the order, every page is in order
/// and the records it leaves alone each come exactly once.
#[test]
fn a_concurrent_writer_neither_repeats_nor_hides_the_other_rows() -> Result<()> {
    for ordered in [
        Query::new().sort_by("n", Order::Asc),
        Query::new().sort_by("n", Order::Desc),
        Query::new().sort_by_key(),
    ] {
        let items = collection(4)?;
        let mut stable = Vec::new();
        for i in 0..200 {
            let n = (i % 20).to_string();
            items.insert(&key(i), &[("n", n.as_bytes())])?;
            stable.push(key(i));
        }
        let stop = AtomicBool::new(false);
        let writes = AtomicUsize::new(0);
        std::thread::scope(|scope| -> Result<()> {
            let writer = scope.spawn(|| -> Result<()> {
                for i in (0..400).cycle() {
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    let n = (i % 20).to_string();
                    let name = format!("j{:03}", i % 200);
                    if i < 200 {
                        items.insert(&name, &[("n", n.as_bytes())])?;
                    } else {
                        items.delete(&name);
                    }
                    writes.fetch_add(1, Ordering::Relaxed);
                }
                Ok(())
            });
            let walks = || -> Result<()> {
                for walk in 0..20 {
                    // Both ways of building a page: keys alone, and rows copied afterwards.
                    let mut query = ordered.clone().limit(7);
                    if walk % 2 == 0 {
                        query = query.keys_only();
                    }
                    let mut seen = Vec::new();
                    let mut page = items.query(&query)?;
                    while let Some(position) = page.position.take() {
                        seen.extend(keys(&page));
                        page = items.query(&query.clone().after(position))?;
                    }
                    seen.retain(|key| key.starts_with('k'));
                    seen.sort();
                    if seen != stable {
                        return Err(Error::InvalidArgument(format!("walk {walk}: {seen:?}")));
                    }
                }
                Ok(())
            };
            let walked = walks();
            stop.store(true, Ordering::Relaxed);
            writer.join().expect("the writer does not panic")?;
            walked
        })?;
        assert!(writes.load(Ordering::Relaxed) > 0, "nothing was written");
    }
    Ok(())
}

/// A position names a place, not a record id: it holds after a restart from a snapshot, also
/// with another number of shards.
#[test]
fn a_position_holds_after_a_restart() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("rations-paging-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let config = |shards| Config {
        shards_per_collection: NonZeroUsize::new(shards).expect("nonzero"),
        snapshot_dir: Some(dir.clone()),
        snapshot_interval: None,
        ..Config::default()
    };
    let words = TagOptions {
        words: true,
        ..TagOptions::default()
    };
    let queries = [
        Query::new().sort_by("n", Order::Desc),
        scored_query(fox_or_dog()),
        Query::new().sort_by_key(),
    ];
    let mut expected = Vec::new();
    {
        let db = Database::open(config(5))?;
        let schema = Schema::new().numeric("n").tag("body", words);
        let items = db.create_collection("items", schema)?;
        for i in 0..40 {
            let body = ["fox", "dog fox", "dog", "bird fox fox"][i % 4];
            let n = (i % 6).to_string();
            items.insert(&key(i), &[("n", n.as_bytes()), ("body", body.as_bytes())])?;
        }
        for i in (0..40).step_by(9) {
            items.delete(&key(i));
        }
        for query in &queries {
            let position = items.query(&query.clone().limit(11))?.position;
            let after = query.clone().after(position.expect("the page has rows"));
            let rest = keys(&items.query(&after)?);
            assert!(!rest.is_empty());
            expected.push((after, rest));
        }
        db.snapshot()?;
    }
    let db = Database::open(config(2))?;
    let items = db.collection("items")?;
    for (after, rest) in &expected {
        assert_eq!(&keys(&items.query(after)?), rest);
    }
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

/// Without `sort_by_key` a query keeps the order of the records in the shard, its parts stay
/// plain rows, and it neither gives nor takes a position. No order is promised for it: this
/// only shows that it does not go through a sort.
#[test]
fn a_plain_unsorted_query_is_unchanged() -> Result<()> {
    let items = collection(1)?;
    for name in ["c", "a", "d", "b"] {
        items.insert(name, &[("n", b"1")])?;
    }
    let by_key = Query::new().sort_by_key();
    let position = items.query(&by_key.clone().limit(2))?.position;
    let position = position.expect("the page has rows");
    // The byte after the four of the format's version tells the kind of the parts.
    let kind = |query: &Query| -> Result<u8> { Ok(items.query_parts(query)?.encode()[4]) };
    for (query, plain, ordered) in [
        (Query::new(), "cadb", "abcd"),
        (Query::new().limit(3), "cad", "abc"),
        (Query::new().offset(1).limit(2), "ad", "bc"),
        (Query::new().offset(1).keys_only(), "adb", "bcd"),
    ] {
        let merged = QueryParts::merge([items.query_parts(&query)?], &query)?;
        for result in [items.query(&query)?, merged] {
            assert_eq!(keys(&result).concat(), plain);
            assert_eq!((result.total, result.position), (4, None));
        }
        assert_eq!(kind(&query)?, 0);
        let query = query.sort_by_key();
        assert_eq!(keys(&items.query(&query)?).concat(), ordered);
        assert_eq!(kind(&query)?, 1);
    }
    let refused = items.query(&Query::new().after(position));
    assert!(matches!(refused, Err(Error::InvalidArgument(_))));
    // Parts of the one kind of query do not merge as the other.
    for (made_for, merged_for) in [(Query::new(), &by_key), (by_key.clone(), &Query::new())] {
        let merged = QueryParts::merge([items.query_parts(&made_for)?], merged_for);
        assert!(matches!(merged, Err(Error::InvalidQueryParts(_))));
    }
    Ok(())
}

/// With a sort, a score or groups, `sort_by_key` changes nothing, wherever it is called.
#[test]
fn an_order_by_key_yields_to_any_other_order() -> Result<()> {
    let items = collection(3)?;
    for i in 0..20 {
        let n = (i * 7 % 5).to_string();
        let body = ["fox", "dog fox", "fox bird bird"][i % 3];
        items.insert(&key(i), &[("n", n.as_bytes()), ("body", body.as_bytes())])?;
    }
    let first = Query::new().sort_by_key();
    let spec = || ScoreSpec::new([("body", 1.0)]);
    let count = [Reducer::count()];
    for (with, without) in [
        (
            first.clone().sort_by("n", Order::Desc),
            Query::new().sort_by("n", Order::Desc),
        ),
        (first.clone().scored(spec()), Query::new().scored(spec())),
        (
            first.group_by(["n"]).reduce(count.clone()),
            Query::new().group_by(["n"]).reduce(count),
        ),
    ] {
        let merged = |query: &Query| QueryParts::merge([items.query_parts(query)?], query);
        let expected = (items.query(&without)?, merged(&without)?);
        for query in [with, without.sort_by_key()] {
            assert_eq!((items.query(&query)?, merged(&query)?), expected);
        }
    }
    Ok(())
}

/// Between two pages by key the anchor is deleted and records are written on both sides of it,
/// over parts: the rows left alone each come once, and a new one after the position is seen.
#[test]
fn writes_between_pages_by_key_do_not_shift_them() -> Result<()> {
    let split = [collection(2)?, collection(3)?];
    for i in 0..12 {
        split[i % 2].insert(&key(i), &[("n", b"1")])?;
    }
    let run = |query: &Query| -> Result<QueryResult> {
        let parts = split
            .iter()
            .map(|part| QueryParts::decode(&part.query_parts(query)?.encode()))
            .collect::<Result<Vec<_>>>()?;
        QueryParts::merge(parts, query)
    };
    let query = Query::new().sort_by_key().limit(4);
    let page = run(&query)?;
    assert_eq!(keys(&page), ["k000", "k001", "k002", "k003"]);
    assert!(split[1].delete("k003"));
    assert!(split[1].delete("k005"));
    split[0].insert("a", &[("n", b"1")])?;
    split[0].insert("k0025", &[("n", b"1")])?;
    split[1].insert("k0035", &[("n", b"1")])?;
    let next = run(&query.after(page.position.expect("the page has rows")))?;
    assert_eq!(keys(&next), ["k0035", "k004", "k006", "k007"]);
    assert_eq!(next.total, 13);
    Ok(())
}

/// A query for everything scores a record by the length of its text against the average length,
/// which is 0 when every text is empty: the score is still a number.
#[test]
fn a_score_over_empty_texts_only_is_a_number() -> Result<()> {
    let items = collection(1)?;
    items.insert("a", &[("body", b"")])?;
    let result = items.query(&scored_query(Filter::All))?;
    let score = result.rows[0].score.expect("a scored row");
    assert!(score.is_finite(), "the score is {score}");
    Ok(())
}

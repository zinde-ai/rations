//! Cursors across a cluster, over the typed calls of the `Rations` service: the pod that
//! answered the aggregation keeps the cursor, and any pod reads or deletes it through that pod.

mod support;

use rations_server::partition_of;
use rations_server::pb::rations_client::RationsClient;
use rations_server::pb::{self, aggregate_step::Kind as Step, aggregate_value::Kind as Val};
use support::typed_seed::{create_index, hash_set, numeric_sortable, tag, IndexSpec};
use support::{cluster_known, typed, Pod};
use tonic::transport::Channel;
use tonic::Code;

const PARTITIONS: u32 = 3;

type Client = RationsClient<Channel>;

/// 30 hashes `d:0 … d:29` on every partition: `cat` is one of `c0 c1 c2`, `price` the number.
///
/// The cluster has one pod per partition. With `known`, each pod knows its position among its
/// partition's pods, so a cursor id names the pod; without, the id names only the partition
/// and the pods ask each pod of it.
async fn seeded(known: bool) -> Vec<Pod> {
    let pods = cluster_known(PARTITIONS, known).await;
    create_index(
        &pods[0],
        &IndexSpec {
            name: "ix",
            prefixes: &["d:"],
            fields: vec![tag("cat"), numeric_sortable("price")],
        },
    )
    .await;
    for i in 0..30 {
        hash_set(
            &pods[i % pods.len()],
            &format!("d:{i}"),
            &[("cat", &format!("c{}", i % 3)), ("price", &i.to_string())],
        )
        .await;
    }
    for p in 0..PARTITIONS {
        assert!((0..30).any(|i| partition_of(&format!("d:{i}"), PARTITIONS) == p));
    }
    pods
}

// ---- the steps of an aggregation ----

fn step(kind: Step) -> pb::AggregateStep {
    pb::AggregateStep { kind: Some(kind) }
}

fn load(names: &[&str]) -> pb::AggregateStep {
    step(Step::Load(pb::AggregateLoad {
        fields: names
            .iter()
            .map(|name| pb::ReturnField {
                name: (*name).to_owned(),
                alias: String::new(),
            })
            .collect(),
        all: false,
    }))
}

/// Groups by `field` with one reducer, shown as `alias`.
fn group_by(field: &str, function: &str, args: &[&str], alias: &str) -> pb::AggregateStep {
    step(Step::GroupBy(pb::AggregateGroupBy {
        fields: vec![field.to_owned()],
        reducers: vec![pb::AggregateReducer {
            function: function.to_owned(),
            args: args.iter().map(|a| (*a).to_owned()).collect(),
            alias: alias.to_owned(),
        }],
    }))
}

fn sort_by(field: &str, order: pb::Order, max: Option<u64>) -> pb::AggregateStep {
    step(Step::SortBy(pb::AggregateSort {
        keys: vec![pb::AggregateSortKey {
            field: field.to_owned(),
            order: order as i32,
        }],
        max,
    }))
}

fn limit(offset: u64, count: u64) -> pb::AggregateStep {
    step(Step::Limit(pb::SearchLimit { offset, count }))
}

fn aggregation(query: &str, steps: Vec<pb::AggregateStep>) -> pb::AggregateRequest {
    pb::AggregateRequest {
        index: "ix".to_owned(),
        query: query.to_owned(),
        steps,
        ..Default::default()
    }
}

// ---- the calls ----

/// Rows as text, each `name=value …`.
fn shown(rows: &[pb::AggregateRow]) -> Vec<String> {
    rows.iter()
        .map(|row| {
            row.fields
                .iter()
                .map(|f| match f.value.as_ref().and_then(|v| v.kind.as_ref()) {
                    Some(Val::Text(t)) => format!("{}={}", f.name, String::from_utf8_lossy(t)),
                    Some(Val::Null(_)) => format!("{}=nil", f.name),
                    other => panic!("the value of {}: {other:?}", f.name),
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect()
}

/// Opens a cursor of `count` rows a batch: its first rows and its id.
async fn open(
    client: &mut Client,
    aggregate: pb::AggregateRequest,
    count: u32,
) -> (Vec<String>, i64) {
    let batch = client
        .aggregate_cursor(pb::AggregateCursorRequest {
            aggregate: Some(aggregate),
            count: Some(count),
            max_idle_ms: None,
        })
        .await
        .unwrap()
        .into_inner();
    (shown(&batch.rows), batch.id)
}

/// Reads the next batch of cursor `id` of `index`: its rows and the id to go on with.
async fn read(
    client: &mut Client,
    index: &str,
    id: i64,
    count: Option<u32>,
) -> Result<(Vec<String>, i64), tonic::Status> {
    let batch = client
        .cursor_read(pb::CursorReadRequest {
            index: index.to_owned(),
            id,
            count,
        })
        .await?
        .into_inner();
    Ok((shown(&batch.rows), batch.id))
}

async fn delete(client: &mut Client, id: i64) -> Result<(), tonic::Status> {
    client
        .cursor_delete(pb::CursorRequest {
            index: "ix".to_owned(),
            id,
        })
        .await
        .map(|_| ())
}

/// A read of cursor `id` through `client` finds no cursor; the message names the id (its low
/// 32 bits).
async fn assert_gone(client: &mut Client, id: i64) {
    let gone = read(client, "ix", id, None).await.unwrap_err();
    assert_eq!(gone.code(), Code::NotFound, "{gone:?}");
    assert!(
        gone.message().ends_with(&format!(" {}", id as i32)),
        "{id}: {gone:?}"
    );
}

/// Every row of `aggregate`, read through a cursor of `count` rows a batch opened on `at` and
/// read on the pods of `through` in turn.
async fn read_all(
    at: &Pod,
    through: &[&Pod],
    aggregate: pb::AggregateRequest,
    count: u32,
) -> Vec<String> {
    let (mut all, mut id) = open(&mut typed(at).await, aggregate, count).await;
    let mut turn = 0;
    while id != 0 {
        let mut client = typed(through[turn % through.len()]).await;
        turn += 1;
        let (more, next) = read(&mut client, "ix", id, None).await.unwrap();
        all.extend(more);
        id = next;
    }
    all
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cursor_opened_on_one_pod_is_read_and_deleted_through_another() {
    for known in [true, false] {
        let pods = seeded(known).await;
        let mut first = typed(&pods[0]).await;
        // Groups: two in the first batch, the third through another pod, then the id is 0.
        let by_cat = aggregation(
            "*",
            vec![
                group_by("cat", "COUNT", &[], "n"),
                sort_by("cat", pb::Order::Asc, None),
            ],
        );
        let (rows, id) = open(&mut first, by_cat, 2).await;
        assert_eq!(rows, ["cat=c0 n=10", "cat=c1 n=10"], "known: {known}");
        assert_ne!(id, 0);
        let mut second = typed(&pods[1]).await;
        let (rows, next) = read(&mut second, "ix", id, None).await.unwrap();
        assert_eq!((rows, next), (vec!["cat=c2 n=10".to_owned()], 0));
        // Read to the end, the cursor is gone.
        assert_gone(&mut second, id).await;
        // Documents: batches of 5, a read that asks for 10 through the third pod, then a
        // delete through the second, after which no pod finds it.
        let by_price = aggregation(
            "*",
            vec![load(&["price"]), sort_by("price", pb::Order::Asc, Some(30))],
        );
        let (rows, id) = open(&mut first, by_price, 5).await;
        assert_eq!(rows.len(), 5);
        assert_eq!(rows[0], "price=0");
        let mut third = typed(&pods[2]).await;
        let (rows, next) = read(&mut third, "ix", id, Some(10)).await.unwrap();
        assert_eq!((rows.len(), rows[0].as_str(), next), (10, "price=5", id));
        delete(&mut second, id).await.unwrap();
        for pod in &pods {
            let mut client = typed(pod).await;
            assert_gone(&mut client, id).await;
            let again = delete(&mut client, id).await.unwrap_err();
            assert_eq!(again.code(), Code::NotFound, "{again:?}");
            // Nothing is left for a sweep either.
            let swept = client
                .cursor_sweep(pb::CursorSweepRequest {
                    index: "ix".to_owned(),
                })
                .await
                .unwrap()
                .into_inner();
            assert_eq!(swept.freed, 0);
        }
        // An id that names no pod, and an index that does not exist.
        assert_gone(&mut third, 12345).await;
        let missing = read(&mut third, "nosuch", 1, None).await.unwrap_err();
        assert_eq!(missing.code(), Code::NotFound, "{missing:?}");
        assert!(missing.message().contains("nosuch"), "{missing:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_rows_of_a_cursor_read_to_the_end_are_those_without_it() {
    let pods = seeded(true).await;
    let mut client = typed(&pods[1]).await;
    // Each aggregation, and whether it sorts its rows.
    let aggregations = [
        (
            aggregation(
                "*",
                vec![
                    group_by("price", "COUNT", &[], "n"),
                    sort_by("price", pb::Order::Desc, Some(30)),
                ],
            ),
            true,
        ),
        (
            aggregation("*", vec![group_by("cat", "SUM", &["@price"], "s")]),
            false,
        ),
        (aggregation("*", vec![load(&["cat", "price"])]), false),
        (
            aggregation(
                "@cat:{c1}",
                vec![
                    load(&["price"]),
                    step(Step::Apply(pb::AggregateApply {
                        expression: "@price*2".to_owned(),
                        alias: "d".to_owned(),
                    })),
                    limit(1, 7),
                ],
            ),
            false,
        ),
        (
            aggregation(
                "*",
                vec![
                    load(&["price"]),
                    sort_by("price", pb::Order::Asc, None),
                    limit(3, 20),
                ],
            ),
            true,
        ),
    ];
    for (request, sorted) in aggregations {
        let reply = client.aggregate(request.clone()).await.unwrap();
        let whole = shown(&reply.into_inner().rows);
        assert!(!whole.is_empty(), "{request:?}");
        for count in [1, 4, 100] {
            let through = [&pods[0], &pods[2], &pods[1]];
            let mut read = read_all(&pods[1], &through, request.clone(), count).await;
            let mut expected = whole.clone();
            if !sorted {
                // Without a sort the order is unspecified.
                read.sort();
                expected.sort();
            }
            assert_eq!(read, expected, "{request:?}, {count} rows a batch");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_batch_carries_the_warnings_from_any_pod() {
    let why = "Could not find the value for a parameter name, consider using exists() \
               if applicable for price";
    for known in [true, false] {
        let pods = seeded(known).await;
        // One document without a price, which the sort puts last.
        hash_set(&pods[0], "d:none", &[("cat", "c0")]).await;
        let apply = step(Step::Apply(pb::AggregateApply {
            expression: "@price * 2".to_owned(),
            alias: "double".to_owned(),
        }));
        let steps = vec![sort_by("price", pb::Order::Asc, Some(40)), apply];
        // The empty batch after a full one, then the first batch that is also the last.
        for count in [30, 100] {
            let opening = pb::AggregateCursorRequest {
                aggregate: Some(aggregation("*", steps.clone())),
                count: Some(count),
                max_idle_ms: None,
            };
            let mut client = typed(&pods[0]).await;
            let mut batch = client.aggregate_cursor(opening).await.unwrap().into_inner();
            if count == 30 {
                assert!(batch.id != 0 && batch.warnings.is_empty());
                assert_eq!(batch.rows.len(), 30);
                let read = pb::CursorReadRequest {
                    index: "ix".to_owned(),
                    id: batch.id,
                    count: None,
                };
                let mut other = typed(&pods[1]).await;
                batch = other.cursor_read(read).await.unwrap().into_inner();
                assert!(batch.rows.is_empty());
            }
            assert_eq!(batch.id, 0);
            assert_eq!(batch.warnings, [why]);
        }
    }
}

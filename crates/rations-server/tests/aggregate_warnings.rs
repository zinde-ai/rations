//! A document that lacks the field an `apply` or `filter` reads ends the rows of an aggregation. The
//! typed calls say so with a warning beside the rows, through any pod of the cluster.

mod support;

use rations_server::pb::{self, aggregate_step::Kind, aggregate_value::Kind as V};
use support::typed_seed::{create_index, hash_set, numeric_sortable, IndexSpec};
use support::{cluster_known, typed, Pod};
use tonic::Code;

const DOCUMENTS: usize = 8;
const FIELDS: [&str; DOCUMENTS] = ["f0", "f1", "f2", "f3", "f4", "f5", "f6", "f7"];

/// The text for a document without the field `name`.
fn warning(name: &str) -> String {
    format!(
        "Could not find the value for a parameter name, consider using exists() if applicable for {name}"
    )
}

/// Three partitions with the index `ix` over `d:0 … d:7`. Document `i` has its number as `n` and every
/// field `f0 … f7` but `f<i>`, so a step that reads `f<i>` ends the rows at document `i`. With `known`, a
/// cursor id names the pod that keeps it; without, only the partition.
async fn gaps(known: bool) -> Vec<Pod> {
    let pods = cluster_known(3, known).await;
    let mut fields = vec![numeric_sortable("n")];
    fields.extend(FIELDS.iter().map(|name| numeric_sortable(name)));
    create_index(
        &pods[0],
        &IndexSpec {
            name: "ix",
            prefixes: &["d:"],
            fields,
        },
    )
    .await;
    for i in 0..DOCUMENTS {
        let number = i.to_string();
        let mut pairs = vec![("n", number.as_str())];
        let others = FIELDS.iter().enumerate().filter(|(other, _)| *other != i);
        pairs.extend(others.map(|(_, name)| (*name, "10")));
        hash_set(&pods[i % 3], &format!("d:{i}"), &pairs).await;
    }
    pods
}

fn step(kind: Kind) -> pb::AggregateStep {
    pb::AggregateStep { kind: Some(kind) }
}

fn load_n() -> pb::AggregateStep {
    step(Kind::Load(pb::AggregateLoad {
        fields: vec![pb::ReturnField {
            name: "n".into(),
            alias: String::new(),
        }],
        all: false,
    }))
}

fn sort_n() -> pb::AggregateStep {
    step(Kind::SortBy(pb::AggregateSort {
        keys: vec![pb::AggregateSortKey {
            field: "n".into(),
            order: pb::Order::Asc as i32,
        }],
        max: None,
    }))
}

fn apply(expression: &str) -> pb::AggregateStep {
    step(Kind::Apply(pb::AggregateApply {
        expression: expression.into(),
        alias: "x".into(),
    }))
}

fn filter(expression: &str) -> pb::AggregateStep {
    step(Kind::Filter(expression.into()))
}

fn limit(offset: u64, count: u64) -> pb::AggregateStep {
    step(Kind::Limit(pb::SearchLimit { offset, count }))
}

fn request(steps: Vec<pb::AggregateStep>) -> pb::AggregateRequest {
    pb::AggregateRequest {
        index: "ix".into(),
        query: "*".into(),
        steps,
        ..Default::default()
    }
}

/// The value of `n` in each row.
fn numbers(rows: &[pb::AggregateRow]) -> Vec<usize> {
    rows.iter()
        .map(|row| {
            let field = row.fields.iter().find(|f| f.name == "n");
            match field.and_then(|f| f.value.as_ref()?.kind.as_ref()) {
                Some(V::Text(t)) => String::from_utf8_lossy(t).parse().unwrap(),
                other => panic!("n is {other:?}"),
            }
        })
        .collect()
}

async fn run(pod: &Pod, steps: Vec<pb::AggregateStep>) -> pb::AggregateResponse {
    let what = format!("{steps:?}");
    match typed(pod).await.aggregate(request(steps)).await {
        Ok(reply) => reply.into_inner(),
        Err(refused) => panic!("{what}: {refused:?}"),
    }
}

/// The documents in the order in which the cluster reads them when nothing sorts them.
async fn unsorted(pod: &Pod) -> Vec<usize> {
    let order = numbers(&run(pod, vec![load_n()]).await.rows);
    assert_eq!(order.len(), DOCUMENTS);
    order
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_missing_field_that_ends_the_rows_is_reported() {
    let pods = gaps(true).await;
    for pod in &pods {
        for reads in [apply("@f5 * 2"), filter("@f5 > 1")] {
            let found = run(pod, vec![sort_n(), reads]).await;
            assert_eq!(numbers(&found.rows), [0, 1, 2, 3, 4]);
            assert_eq!(found.warnings, [warning("f5")]);
            assert_eq!(found.total, DOCUMENTS as u64, "the total stays as it was");
        }
        let order = unsorted(pod).await;
        let name = FIELDS[order[3]];
        let found = run(pod, vec![load_n(), apply(&format!("@{name} * 2"))]).await;
        assert_eq!(numbers(&found.rows), order[..3]);
        assert_eq!(found.warnings, [warning(name)]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_missing_field_that_leaves_no_row_is_reported_too() {
    let pods = gaps(true).await;
    let cases = [
        (vec![sort_n(), apply("@f0 * 2")], "f0"),
        (vec![sort_n(), filter("@f0 > 1")], "f0"),
        (vec![sort_n(), filter("@f4 > 100")], "f4"),
        (vec![load_n(), filter("@f4 > 1"), limit(50, 5)], "f4"),
        (vec![load_n(), filter("@f4 > 1"), limit(0, 0)], "f4"),
    ];
    for (steps, name) in cases {
        let what = format!("{steps:?}");
        let found = run(&pods[1], steps).await;
        assert!(found.rows.is_empty(), "{what}: {:?}", found.rows);
        assert_eq!(found.warnings, [warning(name)], "{what}");
    }
    // A call by key prefix answers the same.
    let by_prefix = pb::AggregateRequest {
        index: String::new(),
        key_prefix: Some("d:".into()),
        ..request(vec![sort_n(), apply("@f0 * 2")])
    };
    let found = typed(&pods[2]).await.aggregate(by_prefix).await.unwrap();
    assert_eq!(found.into_inner().warnings, [warning("f0")]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_guarded_field_or_a_full_page_reports_nothing() {
    let pods = gaps(true).await;
    let guarded = run(&pods[1], vec![sort_n(), filter("exists(@f3) && @f3 > 1")]).await;
    assert_eq!(numbers(&guarded.rows), [0, 1, 2, 4, 5, 6, 7]);
    assert!(guarded.warnings.is_empty(), "{:?}", guarded.warnings);

    let order = unsorted(&pods[1]).await;
    let name = FIELDS[order[4]];
    let page = |count| vec![load_n(), apply(&format!("@{name} * 2")), limit(0, count)];
    let full = run(&pods[1], page(4)).await;
    assert_eq!(numbers(&full.rows), order[..4]);
    assert!(full.warnings.is_empty(), "{:?}", full.warnings);
    // One row more, and the page meets the document.
    let short = run(&pods[1], page(5)).await;
    assert_eq!(numbers(&short.rows), order[..4]);
    assert_eq!(short.warnings, [warning(name)]);
}

/// Every batch of a cursor opened on `pods[at]` and read on the other pods in turn: its rows, whether it
/// is the last, its warnings. A read after the last finds no cursor.
async fn batches(
    pods: &[Pod],
    at: usize,
    steps: Vec<pb::AggregateStep>,
    count: u32,
) -> Vec<(Vec<usize>, bool, Vec<String>)> {
    let opening = pb::AggregateCursorRequest {
        aggregate: Some(request(steps)),
        count: Some(count),
        max_idle_ms: None,
    };
    let opened = typed(&pods[at]).await.aggregate_cursor(opening).await;
    let mut batch = opened.unwrap().into_inner();
    let mut last_id = 0;
    let mut all = Vec::new();
    loop {
        let id = batch.id;
        all.push((numbers(&batch.rows), id == 0, batch.warnings));
        let read = pb::CursorReadRequest {
            index: "ix".into(),
            id: if id == 0 { last_id } else { id },
            count: None,
        };
        let through = &pods[(at + 1 + all.len() % 2) % pods.len()];
        let answer = typed(through).await.cursor_read(read).await;
        if id == 0 {
            if last_id != 0 {
                assert_eq!(answer.unwrap_err().code(), Code::NotFound);
            }
            return all;
        }
        assert!(all.len() < 20, "the cursor does not end");
        last_id = id;
        batch = answer.unwrap().into_inner();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_batch_carries_the_warnings_from_any_pod() {
    for known in [true, false] {
        let pods = gaps(known).await;
        let steps = || vec![sort_n(), apply("@f5 * 2")];
        let why = vec![warning("f5")];
        for at in 0..pods.len() {
            assert_eq!(
                batches(&pods, at, steps(), 2).await,
                [
                    (vec![0, 1], false, vec![]),
                    (vec![2, 3], false, vec![]),
                    (vec![4], true, why.clone()),
                ]
            );
            // Five rows fill the batch: the next one is empty, and says why the rows ended.
            assert_eq!(
                batches(&pods, at, steps(), 5).await,
                [
                    (vec![0, 1, 2, 3, 4], false, vec![]),
                    (vec![], true, why.clone()),
                ]
            );
        }
        // The first batch is the last, with rows and without.
        assert_eq!(
            batches(&pods, 0, steps(), 6).await,
            [(vec![0, 1, 2, 3, 4], true, why)]
        );
        assert_eq!(
            batches(&pods, 1, vec![sort_n(), filter("@f0 > 1")], 6).await,
            [(vec![], true, vec![warning("f0")])]
        );
        assert_eq!(
            batches(&pods, 2, vec![sort_n(), filter("exists(@f5)")], 4).await,
            [
                (vec![0, 1, 2, 3], false, vec![]),
                (vec![4, 6, 7], true, vec![]),
            ]
        );
    }
}

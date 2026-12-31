//! A `sort_by` or `group_by` after the `apply` or `filter` that met a document without its field needs
//! every row, so the typed calls refuse the aggregation with an error that names the field.

mod support;

use rations_server::pb::{self, aggregate_step::Kind};
use support::typed_seed::{create_index, hash_set, numeric_sortable, IndexSpec};
use support::{cluster_known, typed};
use tonic::Code;

fn step(kind: Kind) -> pb::AggregateStep {
    pb::AggregateStep { kind: Some(kind) }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sort_or_group_after_a_missing_field_is_refused() {
    let pods = cluster_known(3, true).await;
    let spec = IndexSpec {
        name: "ix",
        prefixes: &["d:"],
        fields: vec![numeric_sortable("price"), numeric_sortable("stock")],
    };
    create_index(&pods[0], &spec).await;
    for i in 0..6 {
        let price = i.to_string();
        let mut pairs = vec![("price", price.as_str())];
        if i != 3 {
            pairs.push(("stock", "10"));
        }
        hash_set(&pods[i % 3], &format!("d:{i}"), &pairs).await;
    }
    let reading = [
        step(Kind::Apply(pb::AggregateApply {
            expression: "@stock * 2".into(),
            alias: "double".into(),
        })),
        step(Kind::Filter("@stock > 1".into())),
        // No row before the document stays, which alone would not be refused.
        step(Kind::Filter("@stock > 100".into())),
    ];
    let gathering = [
        step(Kind::SortBy(pb::AggregateSort {
            keys: vec![pb::AggregateSortKey {
                field: "price".into(),
                order: pb::Order::Asc as i32,
            }],
            max: None,
        })),
        step(Kind::GroupBy(pb::AggregateGroupBy {
            fields: vec!["price".into()],
            reducers: vec![],
        })),
    ];
    let mut client = typed(&pods[1]).await;
    for read in &reading {
        for gather in &gathering {
            let request = pb::AggregateRequest {
                index: "ix".into(),
                query: "*".into(),
                steps: vec![read.clone(), gather.clone()],
                ..Default::default()
            };
            let opening = pb::AggregateCursorRequest {
                aggregate: Some(request.clone()),
                count: Some(2),
                max_idle_ms: None,
            };
            let whole = client.aggregate(request).await.map(|_| ());
            let cursor = client.aggregate_cursor(opening).await.map(|_| ());
            for (how, answer) in [("whole", whole), ("cursor", cursor)] {
                let error = answer.expect_err(&format!("{read:?}, {gather:?}, {how}"));
                assert_eq!(error.code(), Code::InvalidArgument, "{error:?}");
                assert!(
                    error
                        .message()
                        .contains("Could not find the value for a parameter name")
                        && error.message().ends_with("for stock"),
                    "{error:?}"
                );
            }
        }
    }
}

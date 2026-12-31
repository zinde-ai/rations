//! The client gives the caller the warnings of an aggregation and of a cursor's last batch.

mod support;

use rations_client::{AggregateOptions, Client, ClientConfig, IndexDefinition, IndexField, Order};
use support::cluster;

const WARNING: &str = "Could not find the value for a parameter name, consider using exists() if applicable for stock";

/// The rows by price; the fourth of the six documents has no stock.
fn sorted() -> AggregateOptions {
    AggregateOptions::new().sort_by(&[("price", Order::Asc)], None)
}

async fn seeded() -> Client {
    let pods = cluster(3).await;
    let client = Client::connect(ClientConfig::new(
        pods.iter().map(ToString::to_string).collect::<Vec<_>>(),
    ))
    .await
    .unwrap();
    let index = IndexDefinition::new("ix")
        .prefix("d:")
        .field(IndexField::numeric("price").sortable())
        .field(IndexField::numeric("stock").sortable());
    client.create_index(&index).await.unwrap();
    for i in 0..6 {
        let price = i.to_string();
        let mut pairs = vec![("price", price.as_bytes())];
        if i != 3 {
            pairs.push(("stock", b"10"));
        }
        client.hash_set(&format!("d:{i}"), &pairs).await.unwrap();
    }
    client
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_aggregation_gives_its_warnings() {
    let client = seeded().await;
    let reads = sorted().apply("@stock * 2", "double");
    let found = client.aggregate("ix", "*", &reads).await.unwrap();
    assert_eq!(
        (found.rows.len(), found.warnings),
        (3, vec![WARNING.to_owned()])
    );
    let found = client.aggregate_prefix("d:", "*", &reads).await.unwrap();
    assert_eq!(
        (found.rows.len(), found.warnings),
        (3, vec![WARNING.to_owned()])
    );
    let none = client
        .aggregate("ix", "@price:[3 3]", &reads)
        .await
        .unwrap();
    assert_eq!(
        (none.rows.len(), none.warnings),
        (0, vec![WARNING.to_owned()])
    );
    let guarded = sorted().filter("exists(@stock) && @stock > 1");
    let found = client.aggregate("ix", "*", &guarded).await.unwrap();
    assert_eq!((found.rows.len(), found.warnings), (5, vec![]));
}

/// The number of rows and the warnings of every batch.
async fn batches(
    client: &Client,
    options: &AggregateOptions,
    count: usize,
) -> Vec<(usize, Vec<String>)> {
    let mut cursor = client
        .aggregate_cursor("ix", "*", options, Some(count), None)
        .await
        .unwrap();
    let mut all = Vec::new();
    while let Some(batch) = cursor.next().await.unwrap() {
        all.push((batch.rows.len(), batch.warnings));
    }
    all
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cursor_gives_its_warnings_with_the_last_batch() {
    let client = seeded().await;
    let reads = sorted().apply("@stock * 2", "double");
    let why = vec![WARNING.to_owned()];
    assert_eq!(
        batches(&client, &reads, 2).await,
        [(2, vec![]), (1, why.clone())]
    );
    assert_eq!(
        batches(&client, &reads, 3).await,
        [(3, vec![]), (0, why.clone())]
    );
    assert_eq!(batches(&client, &reads, 10).await, [(3, why)]);
    let guarded = sorted().filter("exists(@stock)");
    assert_eq!(
        batches(&client, &guarded, 3).await,
        [(3, vec![]), (2, vec![])]
    );
}

//! A custom accent-folding analyzer through the Rust client.

mod support;

use rations_client::analyzer::{AnalyzerDef, AnalyzerRef, Filter, Tokenizer};
use rations_client::{Client, ClientConfig, IndexDefinition, IndexField, SearchOptions};
use support::cluster;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fold_accents_through_the_client() {
    let pods = cluster(3).await;
    let client = Client::connect(ClientConfig::new(pods.iter().map(ToString::to_string)))
        .await
        .unwrap();
    let definition = AnalyzerDef {
        tokenizer: Tokenizer::Standard,
        filters: vec![Filter::Lowercase, Filter::FoldAccents],
    };
    let terms = client
        .analyze(AnalyzerRef::Inline(definition.clone()), "CAFÉ".as_bytes())
        .await
        .unwrap();
    assert_eq!(terms.len(), 1);
    assert_eq!(terms[0].text, b"cafe");
    assert_eq!((terms[0].start, terms[0].end), (0, 5));

    client
        .create_index(
            &IndexDefinition::new("coffee")
                .analyzer("folded", definition)
                .field(IndexField::text("title").analyzer("folded")),
        )
        .await
        .unwrap();
    client
        .hash_set("accented", &[("title", "café".as_bytes())])
        .await
        .unwrap();
    client
        .hash_set("plain", &[("title", b"cafe")])
        .await
        .unwrap();
    for spelling in ["cafe", "café"] {
        let page = client
            .search("coffee", spelling, &SearchOptions::new())
            .await
            .unwrap();
        let mut keys: Vec<_> = page.documents.into_iter().map(|doc| doc.key).collect();
        keys.sort();
        assert_eq!(keys, ["accented", "plain"], "{spelling}");
    }
}

//! A named custom accent-folding analyzer sent to one pod and used from another.

mod support;

use rations_server::pb::{self, analyzer_tokenizer, AnalyzerFilter};
use support::typed_seed::{create_index_request, hash_set, text};
use support::{cluster, typed};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fold_accents_over_grpc() {
    let pods = cluster(3).await;
    assert_eq!(AnalyzerFilter::FoldAccents as i32, 4);
    create_index_request(
        &pods[0],
        pb::CreateIndexRequest {
            name: "coffee".to_owned(),
            fields: vec![pb::IndexField {
                analyzer: Some("folded".to_owned()),
                ..text("title")
            }],
            analyzers: vec![pb::NamedAnalyzer {
                name: "folded".to_owned(),
                definition: Some(pb::AnalyzerDefinition {
                    tokenizer: Some(pb::AnalyzerTokenizer {
                        kind: Some(analyzer_tokenizer::Kind::Standard(true)),
                    }),
                    filters: vec![AnalyzerFilter::Lowercase as i32, 4],
                }),
            }],
            ..Default::default()
        },
    )
    .await;
    hash_set(&pods[1], "accented", &[("title", "Café")]).await;
    hash_set(&pods[2], "plain", &[("title", "CAFE")]).await;
    for pod in &pods {
        let mut client = typed(pod).await;
        for spelling in ["cafe", "café"] {
            let page = client
                .search(pb::SearchRequest {
                    index: "coffee".to_owned(),
                    query: spelling.to_owned(),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_inner();
            let mut keys: Vec<_> = page.documents.into_iter().map(|doc| doc.key).collect();
            keys.sort();
            assert_eq!(keys, ["accented", "plain"], "{spelling}");
        }
    }
}

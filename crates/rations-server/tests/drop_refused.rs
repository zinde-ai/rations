//! What `DropIndex` refuses when every partition can be reached: a name that none has, and an alias.

#[path = "support/one_partition.rs"]
mod one_partition;
mod support;

use one_partition::{drop_index, holders};
use rations_server::pb;
use support::typed_seed::{create_index, tag, IndexSpec};
use support::{cluster, typed};
use tonic::Code;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_missing_index_is_not_found_and_an_alias_is_refused() {
    let pods = cluster(3).await;
    let goods = IndexSpec {
        name: "goods",
        prefixes: &["g:"],
        fields: vec![tag("brand")],
    };
    create_index(&pods[0], &goods).await;
    let shop = pb::AliasRequest {
        alias: "shop".to_owned(),
        index: "goods".to_owned(),
    };
    typed(&pods[0]).await.add_alias(shop).await.unwrap();

    for pod in &pods {
        let mut client = typed(pod).await;
        for (name, code) in [
            ("nope", Code::NotFound),
            ("Goods", Code::NotFound),
            ("shop", Code::InvalidArgument),
        ] {
            for delete_documents in [false, true] {
                let dropped = drop_index(&mut client, name, delete_documents).await;
                let error = dropped.unwrap_err();
                assert_eq!(error.code(), code, "{name}: {error}");
            }
        }
        assert_eq!(holders(&pods, "goods"), [0, 1, 2]);
    }
}

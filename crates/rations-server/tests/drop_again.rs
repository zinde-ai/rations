//! An index that only some partitions hold can be dropped: `DropIndex` sent again finishes a drop
//! that missed a partition, and clears what another failed change left.

#[path = "support/one_partition.rs"]
mod one_partition;
mod support;

use one_partition::{drop_index, holders, index_names, on_one};
use rations_server::partition_of;
use support::typed_seed::{create_index, hash_get, hash_set, tag, IndexSpec};
use support::{cluster, cluster_recorded, typed};
use tonic::Code;

fn goods() -> IndexSpec<'static> {
    IndexSpec {
        name: "goods",
        prefixes: &["g:"],
        fields: vec![tag("brand")],
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drop_that_missed_a_partition_is_finished_by_the_next_one() {
    for (delete_documents, asked_again) in [(false, 0), (false, 1), (true, 0), (true, 1)] {
        let (pods, between) = cluster_recorded(2).await;
        create_index(&pods[0], &goods()).await;
        let keys: Vec<String> = (0..20).map(|i| format!("g:{i}")).collect();
        for partition in 0..2 {
            assert!(keys.iter().any(|k| partition_of(k, 2) == partition));
        }
        for key in &keys {
            hash_set(&pods[0], key, &[("brand", "acme")]).await;
        }

        between.cut(Some("FT.DROPINDEX"));
        let dropped = drop_index(&mut typed(&pods[0]).await, "goods", delete_documents).await;
        let error = dropped.unwrap_err();
        assert_eq!(error.code(), Code::Unavailable, "{error}");
        // Partition 0 was asked itself: it did not need the network for its own part.
        assert_eq!(holders(&pods, "goods"), [1]);

        between.cut(None);
        let mut client = typed(&pods[asked_again]).await;
        drop_index(&mut client, "goods", delete_documents)
            .await
            .unwrap();
        assert_eq!(holders(&pods, "goods"), [0_usize; 0]);
        assert!(index_names(&mut client).await.is_empty());
        for key in &keys {
            let kept = hash_get(&pods[0], key, "brand").await.is_some();
            assert_eq!(kept, !delete_documents, "{key}");
        }
        create_index(&pods[asked_again], &goods()).await;
        assert_eq!(holders(&pods, "goods"), [0, 1]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_left_on_one_partition_can_be_dropped() {
    let pods = cluster(3).await;
    for left in [1, 2] {
        for asked in &pods {
            on_one(
                &pods[left],
                "FT.CREATE goods ON HASH PREFIX 1 g: SCHEMA brand TAG",
            )
            .await;
            assert_eq!(holders(&pods, "goods"), [left]);
            let mut client = typed(asked).await;
            drop_index(&mut client, "goods", false).await.unwrap();
            assert_eq!(holders(&pods, "goods"), [0_usize; 0]);

            create_index(asked, &goods()).await;
            assert_eq!(holders(&pods, "goods"), [0, 1, 2]);
            drop_index(&mut client, "goods", false).await.unwrap();
        }
    }
}

/// An alias refuses a drop only when no partition has an index of that name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_left_index_can_be_dropped_where_partition_0_has_an_alias_of_its_name() {
    let pods = cluster(2).await;
    let other = IndexSpec {
        name: "other",
        prefixes: &["o:"],
        fields: vec![tag("brand")],
    };
    create_index(&pods[0], &other).await;
    on_one(&pods[0], "FT.ALIASADD goods other").await;
    on_one(
        &pods[1],
        "FT.CREATE goods ON HASH PREFIX 1 g: SCHEMA brand TAG",
    )
    .await;
    let mut client = typed(&pods[0]).await;
    drop_index(&mut client, "goods", false).await.unwrap();
    assert_eq!(holders(&pods, "goods"), [0_usize; 0]);
    assert_eq!(holders(&pods, "other"), [0, 1]);
}

//! `AlterIndex` sent again finishes a change that only some partitions have, and is refused where
//! there is nothing to finish or where a partition has other fields of these names.

#[path = "support/one_partition.rs"]
mod one_partition;
mod support;

use one_partition::{fields_on, on_one};
use rations_server::partition_of;
use rations_server::pb::{self, rations_client::RationsClient};
use support::typed_seed::{create_index, hash_set, numeric, tag, text, IndexSpec};
use support::{cluster, cluster_recorded, typed, Pod};
use tonic::transport::Channel;
use tonic::{Code, Status};

async fn alter(
    client: &mut RationsClient<Channel>,
    add_fields: &[pb::IndexField],
) -> Result<(), Status> {
    let request = pb::AlterIndexRequest {
        name: "goods".to_owned(),
        add_fields: add_fields.to_vec(),
    };
    client.alter_index(request).await.map(|_| ())
}

async fn create_goods(pod: &Pod) {
    let goods = IndexSpec {
        name: "goods",
        prefixes: &["g:"],
        fields: vec![tag("brand")],
    };
    create_index(pod, &goods).await;
}

/// How many fields of `goods` each partition holds.
fn field_counts(pods: &[Pod]) -> Vec<usize> {
    let count = |pod| fields_on(pod, "goods").unwrap().len();
    pods.iter().map(count).collect()
}

/// The text field `title` in the languages `codes`.
fn title_in(codes: &[(&str, &str)]) -> pb::IndexField {
    let language = |&(code, analyzer): &(&str, &str)| pb::FieldLanguage {
        code: code.to_owned(),
        analyzer: analyzer.to_owned(),
    };
    pb::IndexField {
        languages: codes.iter().map(language).collect(),
        ..text("title")
    }
}

async fn red_ones(pod: &Pod) -> Vec<String> {
    let request = pb::SearchRequest {
        index: "goods".to_owned(),
        query: "@color:{red}".to_owned(),
        no_content: true,
        limit: Some(pb::SearchLimit {
            offset: 0,
            count: 100,
        }),
        ..Default::default()
    };
    let reply = typed(pod).await.search(request).await.unwrap().into_inner();
    let mut keys: Vec<String> = reply.documents.into_iter().map(|d| d.key).collect();
    keys.sort();
    keys
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn altering_again_finishes_a_half_applied_change() {
    let added = [
        pb::IndexField {
            separator: ";".to_owned(),
            sortable: true,
            ..tag("color")
        },
        title_in(&[("en", "english"), ("es", "spanish")]),
    ];
    // The partition that has the change, and the one that is asked to finish it.
    for (done, asked) in [(0, 0), (0, 1), (1, 0), (1, 1)] {
        let (pods, between) = cluster_recorded(2).await;
        create_goods(&pods[0]).await;
        let mut keys: Vec<String> = (0..20).map(|i| format!("g:{i}")).collect();
        keys.sort();
        for partition in 0..2 {
            assert!(keys.iter().any(|k| partition_of(k, 2) == partition));
        }
        for key in &keys {
            let fields = [("brand", "acme"), ("color", "blue;red")];
            hash_set(&pods[0], key, &fields).await;
        }

        between.cut(Some("FT.ALTER"));
        let altered = alter(&mut typed(&pods[done]).await, &added).await;
        let error = altered.unwrap_err();
        assert_eq!(error.code(), Code::Unavailable, "{error}");
        // `title` is two fields, one for each language.
        let mut counts = [1, 1];
        counts[done] = 4;
        assert_eq!(field_counts(&pods), counts);

        between.cut(None);
        let written = pods[done].node.database().latest_lsn();
        let mut client = typed(&pods[asked]).await;
        alter(&mut client, &added).await.unwrap();
        let fields = fields_on(&pods[0], "goods");
        assert_eq!(fields.as_ref().map(Vec::len), Some(4));
        assert_eq!(fields_on(&pods[1], "goods"), fields);
        // The partition that had the fields was not built again.
        assert_eq!(pods[done].node.database().latest_lsn(), written);
        for pod in &pods {
            assert_eq!(red_ones(pod).await, keys);
        }

        // Nothing is left to finish now.
        let error = alter(&mut client, &added).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{error}");
        for pod in &pods {
            assert_eq!(fields_on(pod, "goods"), fields);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fields_that_every_partition_has_are_refused() {
    let pods = cluster(3).await;
    create_goods(&pods[0]).await;
    let color = [tag("color")];
    alter(&mut typed(&pods[0]).await, &color).await.unwrap();
    for pod in &pods {
        let error = alter(&mut typed(pod).await, &color).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{error}");
    }
    assert_eq!(field_counts(&pods), [2, 2, 2]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn other_options_on_a_partition_are_refused_and_change_none() {
    let both = title_in(&[("en", "english"), ("es", "spanish")]);
    let sortable = pb::IndexField {
        sortable: true,
        ..tag("color")
    };
    let separated = pb::IndexField {
        separator: ";".to_owned(),
        ..tag("color")
    };
    let renamed = pb::IndexField {
        alias: "paint".to_owned(),
        ..tag("color")
    };
    let heavy = pb::IndexField {
        weight: Some(2.0),
        ..text("title")
    };
    let color = "FT.ALTER goods SCHEMA ADD color TAG";
    let title = "FT.ALTER goods SCHEMA ADD title TEXT";
    let title_en = "FT.ALTER goods SCHEMA ADD title TEXT LANGUAGEVERSIONS 1 en english";
    let title_both =
        "FT.ALTER goods SCHEMA ADD title TEXT LANGUAGEVERSIONS 2 en english es spanish";
    let title_other =
        "FT.ALTER goods SCHEMA ADD title TEXT LANGUAGEVERSIONS 2 en english es standard";
    let cases = [
        ("another type", color, vec![numeric("color")]),
        ("sortable", color, vec![sortable]),
        ("another separator", color, vec![separated]),
        ("another name in queries", color, vec![renamed]),
        ("another weight", title, vec![heavy]),
        ("languages or none", title, vec![both.clone()]),
        ("a language more", title_en, vec![both.clone()]),
        ("another analyzer", title_other, vec![both.clone()]),
        (
            "a language fewer",
            title_both,
            vec![title_in(&[("en", "english")])],
        ),
        ("one of two fields", color, vec![tag("color"), tag("size")]),
    ];
    for (what, has, asks) in cases {
        for holder in 0..2 {
            let pods = cluster(2).await;
            create_goods(&pods[0]).await;
            on_one(&pods[holder], has).await;
            let fields = || [fields_on(&pods[0], "goods"), fields_on(&pods[1], "goods")];
            let before = fields();
            assert_ne!(before[0], before[1], "{what}");
            for pod in &pods {
                let altered = alter(&mut typed(pod).await, &asks).await;
                let error = altered.expect_err(what);
                assert_eq!(error.code(), Code::InvalidArgument, "{what}: {error}");
                assert_eq!(fields(), before, "{what}");
            }
        }
    }
}

/// Without its definition it is not known whether a partition has the fields: the change says why
/// it could not be read, and not what the partition would answer to the change itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_definition_that_cannot_be_read_fails_the_change() {
    let color = [tag("color")];
    for done in 0..2 {
        let (pods, between) = cluster_recorded(2).await;
        create_goods(&pods[0]).await;
        on_one(&pods[done], "FT.ALTER goods SCHEMA ADD color TAG").await;
        let mut counts = [1, 1];
        counts[done] = 2;
        // The other pod has to ask over the network for what the partition with the field has.
        let mut client = typed(&pods[1 - done]).await;

        between.cut(Some("FT._DEF"));
        let error = alter(&mut client, &color).await.unwrap_err();
        assert_eq!(error.code(), Code::Unavailable, "{error}");
        assert_eq!(field_counts(&pods), counts);

        between.cut(None);
        alter(&mut client, &color).await.unwrap();
        assert_eq!(field_counts(&pods), [2, 2]);
    }
}

/// The partition that added the language has the older one too, as the other partition does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn altering_again_finishes_an_added_language() {
    let spanish = [title_in(&[("es", "spanish")])];
    for (done, asked) in [(0, 0), (0, 1), (1, 0), (1, 1)] {
        let (pods, between) = cluster_recorded(2).await;
        let goods = IndexSpec {
            name: "goods",
            prefixes: &["g:"],
            fields: vec![title_in(&[("en", "english")])],
        };
        create_index(&pods[0], &goods).await;

        between.cut(Some("FT.ALTER"));
        let altered = alter(&mut typed(&pods[done]).await, &spanish).await;
        let error = altered.unwrap_err();
        assert_eq!(error.code(), Code::Unavailable, "{error}");
        let mut counts = [1, 1];
        counts[done] = 2;
        assert_eq!(field_counts(&pods), counts);

        between.cut(None);
        let mut client = typed(&pods[asked]).await;
        alter(&mut client, &spanish).await.unwrap();
        let fields = fields_on(&pods[0], "goods");
        assert_eq!(fields.as_ref().map(Vec::len), Some(2));
        assert_eq!(fields_on(&pods[1], "goods"), fields);

        let error = alter(&mut client, &spanish).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{error}");
    }
}

/// Dropping the index and creating it again is the way out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_without_the_index_refuses_the_change() {
    let pods = cluster(2).await;
    create_goods(&pods[0]).await;
    on_one(&pods[1], "FT.DROPINDEX goods").await;
    for pod in &pods {
        let altered = alter(&mut typed(pod).await, &[tag("color")]).await;
        let error = altered.unwrap_err();
        assert_eq!(error.code(), Code::NotFound, "{error}");
        assert_eq!(fields_on(&pods[0], "goods").unwrap().len(), 1);
        assert_eq!(fields_on(&pods[1], "goods"), None);
    }
}

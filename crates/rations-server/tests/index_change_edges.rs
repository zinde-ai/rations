//! Finishing a half-done index change where a partition is nearly full, where the slot table changes
//! meanwhile, and with every option a field can have.

#[path = "support/one_partition.rs"]
mod one_partition;
mod support;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use one_partition::{drop_index, fields_on, holders, on_one};
use rations_server::pb;
use rations_server::{AckConfig, AckLevel, MemoryProbe, MemoryUsage};
use support::growing::Growing;
use support::typed_seed::{
    create_index, hash_set, numeric, numeric_sortable, tag, text, IndexSpec,
};
use support::{cluster, cluster_recorded, cluster_with, typed, Pod};
use tonic::{Code, Status};

async fn alter(pod: &Pod, add_fields: Vec<pb::IndexField>) -> Result<(), Status> {
    let request = pb::AlterIndexRequest {
        name: "goods".to_owned(),
        add_fields,
    };
    typed(pod).await.alter_index(request).await.map(|_| ())
}

fn goods() -> IndexSpec<'static> {
    IndexSpec {
        name: "goods",
        prefixes: &["g:"],
        fields: vec![tag("brand")],
    }
}

/// Every option is read back from the stored definition as it was asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_with_every_field_option_is_finished() {
    let added = vec![
        pb::IndexField {
            alias: "farbe ü".to_owned(),
            separator: "|".to_owned(),
            case_sensitive: true,
            with_suffix_trie: true,
            index_empty: true,
            index_missing: true,
            sortable: true,
            unf: true,
            ..tag("größe")
        },
        pb::IndexField {
            weight: Some(0.1),
            no_stem: true,
            ..text("plain")
        },
        pb::IndexField {
            analyzer: Some("spanish".to_owned()),
            sortable: true,
            ..text("título")
        },
        pb::IndexField {
            weight: Some(3.3),
            languages: vec![pb::FieldLanguage {
                code: "pt-br".to_owned(),
                analyzer: "portuguese".to_owned(),
            }],
            ..text("body")
        },
        pb::IndexField {
            no_index: true,
            ..numeric_sortable("price")
        },
        numeric("stock"),
    ];
    let (pods, between) = cluster_recorded(2).await;
    create_index(&pods[0], &goods()).await;
    between.cut(Some("FT.ALTER"));
    let error = alter(&pods[0], added.clone()).await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable, "{error}");
    between.cut(None);
    alter(&pods[1], added.clone()).await.unwrap();
    let fields = fields_on(&pods[0], "goods").unwrap();
    assert_eq!(fields.len(), 7);
    assert_eq!(fields_on(&pods[1], "goods").unwrap(), fields);
    let error = alter(&pods[1], added).await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument, "{error}");
}

/// A partition that has the fields does not hide that another has different ones, or a hash that
/// does not fit; once the hash is right, the same call finishes the change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_stops_the_other_partition_is_still_told() {
    let pods = cluster(2).await;
    create_index(&pods[0], &goods()).await;
    on_one(&pods[0], "FT.ALTER goods SCHEMA ADD size NUMERIC").await;
    let keys: Vec<String> = (0..20).map(|i| format!("g:{i}")).collect();
    let on_1 = |key: &&String| rations_server::partition_of(key, 2) == 1;
    let key = keys.iter().find(on_1).unwrap();
    hash_set(&pods[0], key, &[("size", "large")]).await;
    for pod in &pods {
        let error = alter(pod, vec![numeric("size")]).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{error}");
        assert_eq!(fields_on(&pods[1], "goods").unwrap().len(), 1);
    }
    hash_set(&pods[0], key, &[("size", "4")]).await;
    alter(&pods[0], vec![numeric("size")]).await.unwrap();
    assert_eq!(fields_on(&pods[1], "goods"), fields_on(&pods[0], "goods"));

    on_one(&pods[0], "FT.ALTER goods SCHEMA ADD color TAG").await;
    on_one(&pods[1], "FT.ALTER goods SCHEMA ADD color TEXT").await;
    let before = [fields_on(&pods[0], "goods"), fields_on(&pods[1], "goods")];
    for pod in &pods {
        let error = alter(pod, vec![tag("color")]).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{error}");
        let now = [fields_on(&pods[0], "goods"), fields_on(&pods[1], "goods")];
        assert_eq!(now, before);
    }
}

const LIMIT: u64 = 1 << 30;

/// The memory a pod says it uses.
#[derive(Clone, Debug, Default)]
struct Gauge(Arc<AtomicU64>);

impl MemoryProbe for Gauge {
    fn usage(&self) -> MemoryUsage {
        MemoryUsage {
            live_bytes: self.0.load(Ordering::SeqCst),
            process_bytes: 0,
            limit_bytes: LIMIT,
        }
    }
}

/// Two partitions with the index; `full` can be made full.
async fn with_gauge(full: usize) -> (Vec<Pod>, Gauge) {
    let gauge = Gauge::default();
    let pods = cluster_with(2, false, |partition, node| {
        if partition == full {
            node.with_memory_probe(gauge.clone()).with_memory_guard(45)
        } else {
            node
        }
    })
    .await;
    create_index(&pods[0], &goods()).await;
    (pods, gauge)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_partition_that_has_the_fields_does_not_stop_the_others() {
    for full in 0..2 {
        let (pods, gauge) = with_gauge(full).await;
        on_one(&pods[full], "FT.ALTER goods SCHEMA ADD color TAG").await;
        gauge.0.store(LIMIT, Ordering::SeqCst);
        // The partition is full: it takes no fields that it lacks.
        let error = alter(&pods[0], vec![tag("size")]).await.unwrap_err();
        assert_eq!(error.code(), Code::ResourceExhausted, "{error}");
        alter(&pods[0], vec![tag("color")]).await.unwrap();
        assert_eq!(fields_on(&pods[0], "goods"), fields_on(&pods[1], "goods"));
    }
}

/// Nothing is missing for want of room: the fields are there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fields_that_every_partition_has_are_refused_as_such_also_when_one_is_full() {
    for full in [1, 0] {
        let (pods, gauge) = with_gauge(full).await;
        alter(&pods[0], vec![tag("color")]).await.unwrap();
        gauge.0.store(LIMIT, Ordering::SeqCst);
        for pod in &pods {
            let error = alter(pod, vec![tag("color")]).await.unwrap_err();
            assert_eq!(error.code(), Code::InvalidArgument, "full: {full}, {error}");
        }
    }
}

/// The slot table gets a new version at some moment of each call, which every step has to notice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_is_finished_while_the_slot_table_changes() {
    let cluster = Growing::<support::growing::Records>::start(2, 2).await;
    let pods = &cluster.pods;
    let table_changes = |i: usize| {
        let cluster = &cluster;
        async move {
            tokio::time::sleep(Duration::from_micros(i as u64 * 100)).await;
            let mut listed = cluster.addrs.clone();
            // An address more or less for partition 0; its own stays the first.
            if i.is_multiple_of(2) {
                listed[0].push("127.0.0.1:1".to_owned());
            }
            cluster.list(listed).await;
        }
    };
    for i in 0..60 {
        let (left, asked) = (i % 2, &pods[i / 2 % 2]);
        create_index(&pods[0], &goods()).await;
        on_one(&pods[left], "FT.ALTER goods SCHEMA ADD color TAG").await;
        let (altered, ()) = tokio::join!(alter(asked, vec![tag("color")]), table_changes(i));
        altered.unwrap_or_else(|error| panic!("alter {i}: {error}"));
        let fields = fields_on(&pods[0], "goods").unwrap();
        assert_eq!(fields.len(), 2);
        assert_eq!(fields_on(&pods[1], "goods").unwrap(), fields);

        on_one(&pods[left], "FT.DROPINDEX goods").await;
        let mut client = typed(asked).await;
        let (dropped, ()) = tokio::join!(
            drop_index(&mut client, "goods", false),
            table_changes(i + 1)
        );
        dropped.unwrap_or_else(|error| panic!("drop {i}: {error}"));
        assert_eq!(holders(pods, "goods"), [0_usize; 0]);
    }
}

/// Adding the same language to both would leave them with different definitions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partitions_with_other_languages_of_a_field_refuse_an_added_one() {
    let title = "SCHEMA ADD title TEXT LANGUAGEVERSIONS";
    let spanish = pb::IndexField {
        languages: vec![pb::FieldLanguage {
            code: "es".to_owned(),
            analyzer: "spanish".to_owned(),
        }],
        ..text("title")
    };
    for done in 0..2 {
        let pods = cluster(2).await;
        create_index(&pods[0], &goods()).await;
        let has = format!("FT.ALTER goods {title} 2 en english es spanish");
        on_one(&pods[done], &has).await;
        on_one(
            &pods[1 - done],
            &format!("FT.ALTER goods {title} 1 de german"),
        )
        .await;
        let fields = || [fields_on(&pods[0], "goods"), fields_on(&pods[1], "goods")];
        let before = fields();
        for pod in &pods {
            let error = alter(pod, vec![spanish.clone()]).await.unwrap_err();
            assert_eq!(error.code(), Code::InvalidArgument, "{error}");
            assert_eq!(fields(), before);
        }
    }
}

/// As `docs/OPERATIONS.md` says: a partition that has the fields does not wait for its replicas.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_that_has_the_fields_needs_no_replicas() {
    let pods = cluster_with(2, false, |partition, node| match partition {
        1 => node.with_ack_config(AckConfig {
            default_acks: AckLevel::All,
            min_insync_replicas: 1,
            ..AckConfig::default()
        }),
        _ => node,
    })
    .await;
    on_one(
        &pods[0],
        "FT.CREATE goods ON HASH PREFIX 1 g: SCHEMA brand TAG",
    )
    .await;
    // Partition 1 has no replica, so it takes no change by a call: it has the index from before.
    let words = "FT.CREATE goods ON HASH PREFIX 1 g: SCHEMA brand TAG color TAG";
    let words: Vec<Vec<u8>> = words.split(' ').map(|w| w.as_bytes().to_vec()).collect();
    let def = rations::wire::parse_create(&words).unwrap();
    let db = pods[1].node.database();
    let hashes = rations_server::reserved::HASHES;
    rations::registry::create(db, &def, hashes, &|_| false).unwrap();

    let error = alter(&pods[0], vec![tag("size")]).await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable, "{error}");
    on_one(&pods[0], "FT.DROPINDEX goods").await;
    on_one(
        &pods[0],
        "FT.CREATE goods ON HASH PREFIX 1 g: SCHEMA brand TAG",
    )
    .await;
    alter(&pods[0], vec![tag("color")]).await.unwrap();
    assert_eq!(fields_on(&pods[0], "goods"), fields_on(&pods[1], "goods"));
}

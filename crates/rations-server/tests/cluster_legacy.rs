//! An index written before the word index keeps matching its `TEXT` fields as it did: its
//! definition and its collection are built here the way they were stored then, loaded through a
//! snapshot, and queried through the typed calls of the `Rations` service.

use std::num::NonZeroUsize;
use std::sync::Arc;

use rations::db::{Config, Database};
use rations::schema::{Schema, TagOptions};
use rations_server::pb::{
    self, aggregate_step::Kind as Step, aggregate_value::Kind as Val, IndexFieldType as Type,
};
use rations_server::{serve as serve_pod, Node};
use tokio::net::TcpListener;
use tonic::Code;

mod support;

use support::typed_seed::{create_index, hash_set, index_field, numeric_sortable, IndexSpec};
use support::{typed, Pod};

/// One part of a stored definition: its length (4 bytes, little endian) and its text.
fn part(text: &str) -> Vec<u8> {
    let mut out = (text.len() as u32).to_le_bytes().to_vec();
    out.extend_from_slice(text.as_bytes());
    out
}

/// The definition `FT.CREATE old ON HASH PREFIX 1 o: SCHEMA title TEXT SORTABLE note TEXT
/// cat TAG n NUMERIC SORTABLE` was stored as before T161: no default score, no options, and
/// no bit 7 in the flags of a field.
fn old_definition() -> Vec<u8> {
    let comma = 44 << 8;
    let mut blob = Vec::new();
    for text in ["1", "o:", "4"] {
        blob.extend(part(text));
    }
    // Bit 0 `SORTABLE`, bit 1 `UNF`, bit 4 stored as a tag (T082, T107), bits 8 to 15 the separator.
    for (name, kind, flags) in [
        ("title", "TEXT", 1 | 16 | comma),
        ("note", "TEXT", 0),
        ("cat", "TAG", 16 | comma),
        ("n", "NUMERIC", 1 | 2),
    ] {
        for text in [name, name, kind, &flags.to_string()] {
            blob.extend(part(text));
        }
    }
    blob
}

/// The collection of that index as T107 built it: a sortable `TEXT` is a whole-value tag that
/// sorts folded, the other `TEXT` plain text.
fn old_schema() -> Schema {
    Schema::new()
        .tag(
            "title",
            TagOptions {
                case_sensitive: true,
                fold_sort: true,
                whole: true,
                ..TagOptions::default()
            },
        )
        .text("note")
        .tag("cat", TagOptions::default())
        .numeric("n")
}

fn config(dir: &std::path::Path) -> Config {
    Config {
        shards_per_collection: NonZeroUsize::new(2).expect("nonzero"),
        snapshot_dir: Some(dir.to_path_buf()),
        snapshot_interval: None,
        log_enabled: true,
        ..Config::default()
    }
}

fn write_old_index(db: &Database) {
    let defs = db
        .create_collection("__rations_indexes", Schema::new())
        .unwrap();
    defs.insert("old", &[("def", &old_definition()[..]), ("made", b"")])
        .unwrap();
    let old = db.create_collection("old", old_schema()).unwrap();
    for (key, title, note, cat, n) in [
        ("o:1", "Red Fox", "Red Fox", "a,b", "1"),
        ("o:2", "red fox", "quick red fox", "b", "2"),
        ("o:3", "Blue", "blue", "a", "3"),
    ] {
        old.insert(
            key,
            &[
                ("title", title.as_bytes()),
                ("note", note.as_bytes()),
                ("cat", cat.as_bytes()),
                ("n", n.as_bytes()),
            ],
        )
        .unwrap();
    }
}

async fn serve(db: Database) -> Pod {
    let node = Arc::new(Node::new(db, "m"));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc = listener.local_addr().unwrap();
    tokio::spawn(serve_pod(
        Arc::clone(&node),
        listener,
        std::future::pending(),
    ));
    Pod { node, grpc }
}

/// A search of the index `old` for `query` that answers the keys only.
fn request(query: &str) -> pb::SearchRequest {
    pb::SearchRequest {
        index: "old".to_owned(),
        query: query.to_owned(),
        no_content: true,
        dialect: Some(2),
        ..Default::default()
    }
}

fn ascending(field: &str) -> Option<pb::SortField> {
    Some(pb::SortField {
        field: field.to_owned(),
        order: pb::Order::Asc as i32,
    })
}

/// The number of matches of a search and the keys of its page, in order.
async fn search(pod: &Pod, request: pb::SearchRequest) -> (u64, Vec<String>) {
    let found = typed(pod).await.search(request).await.unwrap().into_inner();
    let keys = found.documents.into_iter().map(|d| d.key).collect();
    (found.total, keys)
}

/// The keys `query` finds, by `n`.
async fn keys(pod: &Pod, query: &str) -> Vec<String> {
    let sorted = pb::SearchRequest {
        sort_by: ascending("n"),
        ..request(query)
    };
    search(pod, sorted).await.1
}

/// The rows of an aggregation as `name=value` words.
fn shown(rows: &[pb::AggregateRow]) -> Vec<Vec<String>> {
    let word = |f: &pb::AggregateField| match f.value.as_ref().and_then(|v| v.kind.as_ref()) {
        Some(Val::Text(t)) => format!("{}={}", f.name, String::from_utf8_lossy(t)),
        other => panic!("{} is not text: {other:?}", f.name),
    };
    rows.iter()
        .map(|row| row.fields.iter().map(word).collect())
        .collect()
}

/// What an index from before the word index answers, which must not change.
async fn answers_as_before(pod: &Pod) {
    let mut client = typed(pod).await;
    // `TEXT` matches the whole value, and a sortable one case-sensitively as a tag.
    assert_eq!(keys(pod, "@title:{Red Fox}").await, ["o:1"]);
    assert_eq!(keys(pod, "@title:{red fox}").await, ["o:2"]);
    assert_eq!(keys(pod, "@title:{Red}").await, Vec::<String>::new());
    assert_eq!(keys(pod, "@note:{Red Fox}").await, ["o:1"]);
    assert_eq!(keys(pod, "@cat:{b}").await, ["o:1", "o:2"]);
    // A word is full-text search, which an index without a word field refuses.
    for query in ["fox", "@title:fox", "fo*", "@note:(red fox)"] {
        let error = client.search(request(query)).await.expect_err(query);
        assert_eq!(error.code(), Code::InvalidArgument, "{query}: {error}");
        assert!(
            error
                .message()
                .contains("full-text search is not supported by Rations"),
            "{query}: {error}"
        );
    }
    // Sorting, grouping and counting a sortable `TEXT` read its lower-cased value.
    let sorted = pb::SearchRequest {
        sort_by: ascending("title"),
        dialect: None,
        ..request("*")
    };
    let (total, page) = search(pod, sorted).await;
    assert_eq!(total, 3);
    assert_eq!(page, ["o:3", "o:1", "o:2"]);
    let step = |kind| pb::AggregateStep { kind: Some(kind) };
    let grouped = client
        .aggregate(pb::AggregateRequest {
            index: "old".to_owned(),
            query: "*".to_owned(),
            steps: vec![
                step(Step::GroupBy(pb::AggregateGroupBy {
                    fields: vec!["title".to_owned()],
                    reducers: vec![pb::AggregateReducer {
                        function: "COUNT".to_owned(),
                        args: Vec::new(),
                        alias: "c".to_owned(),
                    }],
                })),
                step(Step::SortBy(pb::AggregateSort {
                    keys: vec![pb::AggregateSortKey {
                        field: "title".to_owned(),
                        order: pb::Order::Asc as i32,
                    }],
                    max: None,
                })),
            ],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        shown(&grouped.rows),
        [["title=blue", "c=1"], ["title=red fox", "c=2"]]
    );
    // The description and the tag values read the definition as stored.
    let info = client
        .get_index(pb::GetIndexRequest {
            name: "old".to_owned(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(info.name, "old");
    // An empty alias: the field is queried under its own name.
    let fields: Vec<(&str, &str, Type)> = info
        .fields
        .iter()
        .map(|f| (f.name.as_str(), f.alias.as_str(), f.r#type()))
        .collect();
    assert_eq!(
        fields,
        [
            ("title", "", Type::Text),
            ("note", "", Type::Text),
            ("cat", "", Type::Tag),
            ("n", "", Type::Numeric),
        ]
    );
    let tags_of = |field: &str| pb::TagValuesRequest {
        index: "old".to_owned(),
        field: field.to_owned(),
    };
    let tags = client.tag_values(tags_of("cat")).await.unwrap();
    assert_eq!(tags.into_inner().values, [b"a", b"b"]);
    let refused = client.tag_values(tags_of("title")).await.unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument, "{refused}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_from_before_words_answers_as_before_and_after_a_restart() {
    let dir = std::env::temp_dir().join(format!("rations-t162-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Database::open(config(&dir)).unwrap();
    write_old_index(&db);
    let pod = serve(db).await;
    answers_as_before(&pod).await;
    // A hash written now is indexed the old way too.
    hash_set(
        &pod,
        "o:4",
        &[
            ("title", "Red Fox"),
            ("note", "x"),
            ("cat", "c"),
            ("n", "4"),
        ],
    )
    .await;
    assert_eq!(keys(&pod, "@title:{Red Fox}").await, ["o:1", "o:4"]);
    let deleted = typed(&pod)
        .await
        .delete_keys(pb::KeysRequest {
            keys: vec!["o:4".to_owned()],
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(deleted.count, 1);
    // A restart reads the same definition and the same collection.
    pod.node.database().snapshot().unwrap();
    drop(pod);
    let pod = serve(Database::open(config(&dir)).unwrap()).await;
    answers_as_before(&pod).await;
    // Dropping the index and creating it again gives the words.
    typed(&pod)
        .await
        .drop_index(pb::DropIndexRequest {
            name: "old".to_owned(),
            delete_documents: false,
        })
        .await
        .unwrap();
    create_index(
        &pod,
        &IndexSpec {
            name: "old",
            prefixes: &["o:"],
            fields: vec![
                index_field("title", Type::Text, true),
                numeric_sortable("n"),
            ],
        },
    )
    .await;
    assert_eq!(keys(&pod, "fox").await, ["o:1", "o:2"]);
    assert_eq!(keys(&pod, "@title:blu*").await, ["o:3"]);
    assert_eq!(keys(&pod, "@title:{Red}").await, ["o:1", "o:2"]);
    let _ = std::fs::remove_dir_all(&dir);
}

// ---- source scan below ----

/// This file builds no command: it has no word-command connection, no line or word entry point,
/// and no string that holds a command or option word.
#[test]
fn uses_no_command_words() {
    const SOURCE: &str = include_str!("cluster_legacy.rs");
    const MARK: &str = "// ---- source scan below ----";
    let (code, _) = SOURCE.split_once(MARK).unwrap();

    // Names and calls: the connection type and the two entry points that take words.
    let connection = ["C", "on"].concat();
    for token in code.split(|c: char| !(c.is_alphanumeric() || c == '_')) {
        assert_ne!(token, connection, "the word-command connection is used");
    }
    for needle in [[".li", "ne("].concat(), [".ru", "n("].concat()] {
        assert!(!code.contains(&needle), "{needle} is called");
    }

    // Strings: no token of a string literal is a command or option word. The type names
    // (`TEXT`, `TAG`, `NUMERIC`) are not in the list: they are bytes of the stored definition
    // this file builds. `COUNT` is a reducer name, a typed value.
    const WORDS: [&str; 19] = [
        "ON",
        "HASH",
        "PREFIX",
        "SCHEMA",
        "SORTABLE",
        "UNF",
        "NOCONTENT",
        "LIMIT",
        "SORTBY",
        "RETURN",
        "AS",
        "ASC",
        "DIALECT",
        "GROUPBY",
        "REDUCE",
        "LOAD",
        "HSET",
        "HGET",
        "DEL",
    ];
    let mut literals = 0;
    for line in code.lines() {
        let line = line.split("//").next().unwrap_or("");
        for literal in line.split('"').skip(1).step_by(2) {
            literals += 1;
            for token in literal.split_whitespace() {
                assert!(
                    !WORDS.contains(&token) && !token.starts_with("FT."),
                    "`{token}` is a command word, in {line}"
                );
            }
        }
    }
    assert!(literals > 0, "no string was scanned");
}

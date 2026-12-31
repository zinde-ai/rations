//! The analyzers `japanese` and `korean`, whose dictionaries are files, over several pods: searches and
//! aggregations of three partitions, an index altered under writes, and pods whose dictionary is missing or
//! another one than their peers have.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use object_store::memory::InMemory;
use object_store::ObjectStoreExt;
use rations::db::{Config, Database};
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
use rations::query::{filter::Filter, Query};
use rations_server::pb::{
    self, aggregate_step::Kind as Step, aggregate_value::Kind as Val, analyzer_ref::Kind as Ref,
};
use rations_server::sink::{Layout, SinkConfig};
use rations_server::{follow_master, restore_database, serve, History, Node, Router, RouterConfig};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

mod support;
#[path = "support/dictionaries.rs"]
mod words;

use support::typed_seed::{hash_get, hash_set, tag, text};
use support::{typed, Pod};

const FOLDERS: [&str; 2] = ["lindera-ipadic", "lindera-ko-dic"];

async fn dictionaries() -> PathBuf {
    tokio::task::spawn_blocking(words::dictionaries)
        .await
        .unwrap()
}

fn config(dictionary_dir: Option<&Path>) -> Config {
    Config {
        log_enabled: true,
        dictionary_dir: dictionary_dir.map(Path::to_owned),
        ..Config::default()
    }
}

/// A cluster of one pod per partition; each finds its dictionaries in its own directory.
async fn cluster(dirs: &[Option<&Path>]) -> Vec<Pod> {
    let mut listeners = Vec::new();
    for _ in dirs {
        listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let peers: Vec<Vec<String>> = listeners
        .iter()
        .map(|l| vec![l.local_addr().unwrap().to_string()])
        .collect();
    let mut pods = Vec::new();
    for (n, (listener, dir)) in listeners.into_iter().zip(dirs).enumerate() {
        let router = Router::new(RouterConfig::new(n as u32, peers.clone())).unwrap();
        let db = Database::new(config(*dir));
        let node = Node::new(db, format!("p{n}")).with_router(Arc::new(router));
        let node = Arc::new(node);
        let grpc = listener.local_addr().unwrap();
        tokio::spawn(serve(Arc::clone(&node), listener, std::future::pending()));
        pods.push(Pod { node, grpc });
    }
    pods
}

fn analyzed(name: &str, analyzer: &str) -> pb::IndexField {
    pb::IndexField {
        analyzer: Some(analyzer.to_owned()),
        ..text(name)
    }
}

fn index(name: &str, fields: Vec<pb::IndexField>) -> pb::CreateIndexRequest {
    pb::CreateIndexRequest {
        name: name.to_owned(),
        prefixes: vec![format!("{name}:")],
        fields,
        ..Default::default()
    }
}

fn search(index: &str, query: &str) -> pb::SearchRequest {
    pb::SearchRequest {
        index: index.to_owned(),
        query: query.to_owned(),
        limit: Some(pb::SearchLimit {
            offset: 0,
            count: 1000,
        }),
        ..Default::default()
    }
}

/// The documents of a page: each key with the value of its field `t`.
fn documents(page: &pb::SearchResponse) -> BTreeMap<String, String> {
    let shown = |document: &pb::SearchDocument| {
        let field = document.fields.iter().find(|f| f.name == "t");
        let value = field.map(|f| String::from_utf8(f.value.clone()).unwrap());
        (document.key.clone(), value.unwrap_or_default())
    };
    page.documents.iter().map(shown).collect()
}

const TEXTS: [&str; 7] = [
    "東京都に住んでいます。",
    "昨日は京都で寿司を食べました",
    "東京の大学😀図書館でiPhoneを買った",
    "大学、３階、図書館",
    "학교에서 친구를 만났습니다",
    "친구는 학교 도서관에서 책을 읽었다",
    "東京と학교 ＡＢＣ",
];

const CATS: [&str; 2] = ["a", "b"];

/// Every pod answers a search over three partitions as one engine with all the documents does, its
/// highlights too, and an aggregation counts the same documents.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_partitions_answer_as_one_engine() {
    let there = dictionaries().await;
    let pods = cluster(&[Some(there.as_path()); 3]).await;
    let one = Rations::new(config(Some(&there)));
    for analyzer in ["japanese", "korean"] {
        let mut client = typed(&pods[1]).await;
        let fields = vec![analyzed("t", analyzer), tag("cat")];
        client.create_index(index(analyzer, fields)).await.unwrap();
        let definition = IndexDefinition::new(analyzer)
            .prefix(&format!("{analyzer}:"))
            .field(IndexField::text("t").analyzer(analyzer))
            .field(IndexField::tag("cat"));
        one.create_index(&definition).unwrap();
        for n in 0..42 {
            let key = format!("{analyzer}:{n}");
            let pairs = [("t", TEXTS[n % 7]), ("cat", CATS[n % 2])];
            hash_set(&pods[n % 3], &key, &pairs).await;
            let pairs = pairs.map(|(name, value)| (name, value.as_bytes()));
            one.hash_set(&key, &pairs).unwrap();
        }
        for pod in &pods {
            let held = pod.node.database().collection(analyzer).unwrap().len();
            assert!(held > 0, "a partition has no document");
        }
        let queries = [
            ("東京", "japanese", 18),
            ("住む", "japanese", 6),
            ("食べる", "japanese", 6),
            ("東京 -大学", "japanese", 12),
            ("\"大学 図書館\"", "japanese", 6),
            ("図書*", "japanese", 12),
            ("%図書室%", "japanese", 12),
            ("iphone は", "japanese", 6),
            ("학교", "korean", 18),
            ("만나다", "korean", 6),
            ("\"학교 도서관\"", "korean", 6),
            ("친구 -책", "korean", 6),
        ];
        for (query, of, total) in queries.into_iter().filter(|q| q.1 == analyzer) {
            let options = SearchOptions::new().highlight().limit(0, 1000);
            let page = one.search(of, query, &options).unwrap();
            let expected: BTreeMap<String, String> = page
                .documents
                .iter()
                .map(|d| {
                    let field = d
                        .fields
                        .iter()
                        .find(|(name, _)| name.as_slice() == b"t")
                        .unwrap();
                    (d.key.clone(), String::from_utf8(field.1.clone()).unwrap())
                })
                .collect();
            assert_eq!(expected.len(), total, "{query}");
            for pod in &pods {
                let mut client = typed(pod).await;
                let request = pb::SearchRequest {
                    highlight: Some(pb::Highlight::default()),
                    ..search(of, query)
                };
                let page = client.search(request).await.unwrap().into_inner();
                assert_eq!(page.total, total as u64, "{query}");
                assert_eq!(documents(&page), expected, "{query}");

                let steps = vec![pb::AggregateStep {
                    kind: Some(Step::GroupBy(pb::AggregateGroupBy {
                        fields: vec!["cat".to_owned()],
                        reducers: vec![pb::AggregateReducer {
                            function: "COUNT".to_owned(),
                            alias: "n".to_owned(),
                            ..Default::default()
                        }],
                    })),
                }];
                let request = pb::AggregateRequest {
                    index: of.to_owned(),
                    query: query.to_owned(),
                    steps,
                    ..Default::default()
                };
                let rows = client.aggregate(request).await.unwrap().into_inner().rows;
                let counted: usize = rows
                    .iter()
                    .flat_map(|row| row.fields.iter().filter(|f| f.name == "n"))
                    .map(|f| match f.value.as_ref().and_then(|v| v.kind.as_ref()) {
                        Some(Val::Text(n)) => std::str::from_utf8(n).unwrap().parse().unwrap(),
                        _ => 0,
                    })
                    .sum();
                assert_eq!(counted, total, "{query}");
            }
        }
        // A text, read with the analyzer of the field or with one that the call names.
        let (words, total) = match analyzer {
            "japanese" => ("寿司を食べない", 6),
            _ => ("친구를 만나고", 6),
        };
        for named in [None, Some(Ref::Builtin(analyzer.to_owned()))] {
            let request = pb::SearchRequest {
                text: Some(pb::TextQuery {
                    words: words.to_owned(),
                    analyzer: named.map(|kind| pb::AnalyzerRef { kind: Some(kind) }),
                    ..Default::default()
                }),
                ..search(analyzer, "")
            };
            for pod in &pods {
                let page = typed(pod).await.search(request.clone()).await.unwrap();
                assert_eq!(page.into_inner().total, total, "{words}");
            }
        }
    }
}

/// One partition lacks the dictionary: an index that needs it is refused through every pod, named, and is
/// left on no partition; so is an alter, and the index keeps its fields and records.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_without_the_dictionary_refuses_for_all() {
    let there = dictionaries().await;
    let missing = Path::new("/no/dictionaries");
    let pods = cluster(&[Some(&there), Some(missing), Some(&there)]).await;
    let mut client = typed(&pods[0]).await;
    client
        .create_index(index("good", vec![text("x")]))
        .await
        .unwrap();
    for n in 0..30 {
        let pairs = [("t", TEXTS[n % 7]), ("x", "word")];
        hash_set(&pods[n % 3], &format!("good:{n}"), &pairs).await;
    }
    for pod in &pods {
        let mut client = typed(pod).await;
        for (n, analyzer) in ["japanese", "korean"].into_iter().enumerate() {
            let field = analyzed("t", analyzer);
            let create = client.create_index(index("shop", vec![field.clone()]));
            let created = create.await.unwrap_err();
            let alter = client.alter_index(pb::AlterIndexRequest {
                name: "good".to_owned(),
                add_fields: vec![field],
            });
            let altered = alter.await.unwrap_err();
            for error in [created, altered] {
                let path = missing.join(FOLDERS[n]);
                let message = error.message();
                assert!(message.contains(&path.display().to_string()), "{message}");
                assert!(message.contains(analyzer), "{message}");
            }
        }
        for pod in &pods {
            let db = pod.node.database();
            assert!(db.collection("shop").is_err());
        }
        let found = client.search(search("good", "word")).await.unwrap();
        assert_eq!(found.into_inner().total, 30);
        // The field was not added on any partition.
        let found = client.search(search("good", "東京")).await.unwrap();
        assert_eq!(found.into_inner().total, 0);
    }
}

/// An index of three partitions gets a Japanese field while hashes are written through every pod: each write
/// that was answered is there and is found by its words.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_alter_of_three_partitions_loses_no_write_in_flight() {
    let there = dictionaries().await;
    let pods = Arc::new(cluster(&[Some(there.as_path()); 3]).await);
    let mut client = typed(&pods[0]).await;
    client
        .create_index(index("shop", vec![text("x")]))
        .await
        .unwrap();
    for n in 0..200 {
        let pairs = [("t", "東京に住む"), ("x", "word")];
        hash_set(&pods[n % 3], &format!("shop:old{n}"), &pairs).await;
    }
    let done = Arc::new(AtomicBool::new(false));
    let writers: Vec<JoinHandle<Vec<String>>> = (0..6)
        .map(|writer| {
            let (pods, done) = (Arc::clone(&pods), Arc::clone(&done));
            tokio::spawn(async move {
                let mut client = typed(&pods[writer % 3]).await;
                let mut answered = Vec::new();
                let mut n = 0;
                while !done.load(Ordering::Relaxed) || n < 60 {
                    let key = format!("shop:{writer}-{n}");
                    let field = |name: &str, value: &str| pb::Field {
                        name: name.to_owned(),
                        value: value.as_bytes().to_vec(),
                    };
                    let request = pb::HashSetRequest {
                        key: key.clone(),
                        fields: vec![field("t", "本を読んだ"), field("x", "word")],
                    };
                    client.hash_set(request).await.unwrap();
                    answered.push(key);
                    n += 1;
                }
                answered
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(30)).await;
    let altered = client
        .alter_index(pb::AlterIndexRequest {
            name: "shop".to_owned(),
            add_fields: vec![analyzed("t", "japanese")],
        })
        .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    done.store(true, Ordering::Relaxed);
    altered.unwrap();
    let mut answered = BTreeSet::new();
    for writer in writers {
        answered.extend(writer.await.unwrap());
    }
    for pod in pods.iter() {
        let total = async |query: &str| {
            let request = pb::SearchRequest {
                no_content: true,
                ..search("shop", query)
            };
            let page = typed(pod).await.search(request).await.unwrap();
            page.into_inner().total
        };
        assert_eq!(total("読む").await, answered.len() as u64);
        assert_eq!(total("住む").await, 200);
        assert_eq!(total("word").await, 200 + answered.len() as u64);
    }
    for key in answered.iter().step_by(17) {
        let value = hash_get(&pods[0], key, "t").await;
        assert_eq!(value.unwrap(), "本を読んだ".as_bytes(), "{key}");
    }
}

// ---- a replica, and a restore ----

/// A pod without partitions; its tasks end with it.
struct Lone {
    pod: Pod,
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for Lone {
    fn drop(&mut self) {
        self.tasks.iter().for_each(JoinHandle::abort);
    }
}

impl Lone {
    async fn start(node: Node) -> Lone {
        let node = Arc::new(node);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let grpc = listener.local_addr().unwrap();
        let serving = Arc::clone(&node);
        let mut tasks = vec![tokio::spawn(async move {
            let _ = serve(serving, listener, std::future::pending()).await;
        })];
        if node.is_replica() {
            tasks.push(tokio::spawn(follow_master(Arc::clone(&node))));
        }
        let pod = Pod { node, grpc };
        Lone { pod, tasks }
    }

    async fn master(dir: &Path, log_buffer_bytes: usize) -> Lone {
        let db = Database::new(Config {
            log_buffer_bytes,
            ..config(Some(dir))
        });
        Lone::start(Node::new(db, "master")).await
    }

    /// A replica with its dictionaries in `dir` that keeps its snapshots in `snapshots`.
    async fn replica(master: &Lone, dir: Option<&Path>, snapshots: &Path) -> Lone {
        let history = History::default();
        let db = Database::open(Config {
            snapshot_dir: Some(snapshots.to_owned()),
            snapshot_interval: None,
            snapshot_tag: Some(history.tag()),
            keep_due: true,
            ..config(dir)
        });
        let node = Node::replica(db.unwrap(), "replica", master.pod.grpc.to_string());
        Lone::start(node.with_history(history)).await
    }

    /// Ends it, with its database: that writes a snapshot, which is there when this returns.
    async fn stop(mut self) {
        for task in std::mem::take(&mut self.tasks) {
            task.abort();
            let _ = task.await;
        }
        let mut node = Some(Arc::clone(&self.pod.node));
        drop(self);
        // Whoever has the node last drops the database, and that has to be this task.
        wait_until("the end of the pod", || {
            match node.take().map(Arc::try_unwrap) {
                Some(Err(shared)) => node = Some(shared),
                Some(Ok(last)) => drop(last),
                None => {}
            }
            node.is_none()
        })
        .await;
    }

    fn db(&self) -> &Database {
        self.pod.node.database()
    }

    /// How many records of `shop` have the term `term` in the index of this pod.
    fn with_term(&self, term: &str) -> u64 {
        let query = Query::new().filter(Filter::eq("t", term));
        self.db()
            .collection("shop")
            .unwrap()
            .query(&query)
            .unwrap()
            .total
    }

    /// The fields of every record of `shop`.
    fn records(&self) -> BTreeMap<String, BTreeMap<String, Vec<u8>>> {
        let shop = self.db().collection("shop").unwrap();
        let query = Query::new().filter(Filter::All).limit(100_000);
        let rows = shop.query(&query).unwrap().rows;
        rows.into_iter()
            .map(|row| {
                let fields = row.fields.into_iter().map(|(n, v)| (n.to_string(), v));
                (row.key.to_string(), fields.collect())
            })
            .collect()
    }
}

async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_caught_up(master: &Lone, replica: &Lone) {
    wait_until("the replica to catch up", || {
        let node = &replica.pod.node;
        node.applied_lsn() == master.db().latest_lsn() && node.is_synced()
    })
    .await;
}

async fn put(pod: &Lone, range: std::ops::Range<usize>) {
    for n in range {
        let pairs = [("t", TEXTS[n % 7]), ("x", "word")];
        hash_set(&pod.pod, &format!("shop:{n}"), &pairs).await;
    }
}

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rations-dicts-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A directory with a Japanese dictionary that has the words of the real one at other costs, as another
/// version does, so that it cuts in other places.
fn another_version(there: &Path, name: &str) -> PathBuf {
    let dir = scratch(name);
    let folder = dir.join(FOLDERS[0]);
    std::fs::create_dir_all(&folder).unwrap();
    for entry in std::fs::read_dir(there.join(FOLDERS[0])).unwrap() {
        let entry = entry.unwrap();
        let mut bytes = std::fs::read(entry.path()).unwrap();
        if entry.file_name() == "dict.vals" {
            // The number of the word, its cost, and two ids.
            for word in bytes.chunks_mut(10) {
                let cost = i16::from_le_bytes([word[4], word[5]]);
                word[4..6].copy_from_slice(&cost.saturating_neg().to_le_bytes());
            }
        }
        std::fs::write(folder.join(entry.file_name()), bytes).unwrap();
    }
    dir
}

/// The terms of `text` with the analyzer `japanese` over the dictionaries in `dir`.
fn cut(dir: &Path, text: &str) -> BTreeSet<String> {
    let named = rations::analyzer::AnalyzerRef::Builtin("japanese".to_owned());
    let terms = Rations::new(config(Some(dir))).analyze(named, text.as_bytes());
    let written = |t: rations::analyzer::Term| String::from_utf8(t.text).unwrap();
    terms.unwrap().into_iter().map(written).collect()
}

/// What an index over `records` has to hold with the dictionaries in `dir`: each term of
/// [`TEXTS`], and in how many records it is.
fn expected(dir: &Path, records: usize) -> BTreeMap<String, u64> {
    let mut counts = BTreeMap::new();
    for (n, text) in TEXTS.iter().enumerate() {
        let have = (0..records).filter(|r| r % 7 == n).count() as u64;
        for term in cut(dir, text) {
            *counts.entry(term).or_default() += have;
        }
    }
    counts
}

/// A replica whose dictionary is another version takes a copy and then the log: it has every record of its
/// master, and an index of its own words. So does a restore from S3 on such a pod.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pod_with_another_dictionary_has_every_record() {
    let there = dictionaries().await;
    let other = another_version(&there, "other");
    assert_ne!(expected(&there, 7), expected(&other, 7), "both cut alike");
    let snapshots = scratch("other-snapshots");
    // The buffer rolls over, so the replica is sent a copy.
    let master = Lone::master(&there, 4096).await;
    let mut client = typed(&master.pod).await;
    let fields = vec![analyzed("t", "japanese")];
    client.create_index(index("shop", fields)).await.unwrap();
    put(&master, 0..100).await;
    assert!(master.db().log_from(1).is_none());
    let replica = Lone::replica(&master, Some(&other), &snapshots).await;
    wait_caught_up(&master, &replica).await;
    assert_eq!(replica.pod.node.full_syncs(), 1);
    put(&master, 100..140).await;
    wait_caught_up(&master, &replica).await;
    assert_eq!(replica.records(), master.records());
    assert_eq!(replica.records().len(), 140);
    for (pod, dir) in [(&master, &there), (&replica, &other)] {
        for (term, count) in expected(dir, 140) {
            assert_eq!(pod.with_term(&term), count, "{term} in {}", dir.display());
        }
    }

    let store = InMemory::new();
    let layout = Layout::new(&SinkConfig {
        cluster: "c".into(),
        ..SinkConfig::default()
    });
    let mut bytes = Vec::new();
    master.db().snapshot_to(&mut bytes).unwrap();
    let path = layout.snapshot(master.db().latest_lsn());
    store.put(&path, bytes.into()).await.unwrap();
    let node = Arc::new(Node::new(Database::new(config(Some(&other))), "restored"));
    restore_database(&node, &store, &layout).await.unwrap();
    let grpc = master.pod.grpc;
    let restored = Lone {
        pod: Pod { node, grpc },
        tasks: Vec::new(),
    };
    assert_eq!(restored.records(), master.records());
    for (term, count) in expected(&other, 140) {
        assert_eq!(restored.with_term(&term), count, "{term}");
    }
    replica.stop().await;
    for dir in [other, snapshots] {
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// A replica without the dictionary stops at the alter that needs it, also when writes go on, and says
/// which folder is missing. It answers no search. Started again with the
/// dictionary, it goes on in the log and has every record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_stopped_for_its_dictionary_goes_on_with_it() {
    let there = dictionaries().await;
    let snapshots = scratch("stopped");
    let master = Lone::master(&there, 64 << 20).await;
    let mut client = typed(&master.pod).await;
    let create = index("shop", vec![text("x")]);
    client.create_index(create).await.unwrap();
    put(&master, 0..50).await;
    let missing = Path::new("/no/dictionaries");
    let without = Lone::replica(&master, Some(missing), &snapshots).await;
    wait_caught_up(&master, &without).await;

    let alter = pb::AlterIndexRequest {
        name: "shop".to_owned(),
        add_fields: vec![analyzed("t", "japanese")],
    };
    let (altered, ()) = tokio::join!(client.alter_index(alter), put(&master, 50..120));
    altered.unwrap();
    wait_until("the refusal", || {
        !without.pod.node.replication_note().is_empty()
    })
    .await;
    let note = without.pod.node.replication_note();
    assert!(note.contains("/no/dictionaries/lindera-ipadic"), "{note}");
    let held = without.db().collection("shop").unwrap().len();
    assert!((50..=120).contains(&held), "{held} records");

    // It cannot cut the words of a query, and does not pretend that there are none.
    assert!(master.with_term("東京") > 0);
    let mut client = typed(&without.pod).await;
    let refused = client.search(search("shop", "東京")).await.unwrap_err();
    assert!(refused.message().contains("replica"), "{refused}");

    without.db().snapshot().unwrap();
    without.stop().await;
    let with = Lone::replica(&master, Some(&there), &snapshots).await;
    wait_caught_up(&master, &with).await;
    assert_eq!(with.pod.node.full_syncs(), 0);
    assert_eq!(with.records(), master.records());
    assert_eq!(with.records().len(), 120);
    for (term, count) in expected(&there, 120) {
        assert_eq!(with.with_term(&term), count, "{term}");
    }
    with.stop().await;
    std::fs::remove_dir_all(snapshots).unwrap();
}

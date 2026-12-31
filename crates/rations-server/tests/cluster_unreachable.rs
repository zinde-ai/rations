//! What the typed index calls and `Search` answer when a partition cannot be reached: partition 0,
//! which every such call asks for the definition, or another one.

mod support;

use std::sync::Arc;
use std::time::Duration;

use rations::db::{Config, Database};
use rations_server::pb::rations_client::RationsClient;
use rations_server::pb::{self, analyzer_ref::Kind as Ref};
use rations_server::{serve, AckConfig, AckLevel, Node, Router, RouterConfig};
use support::typed_seed::{create_index, tag, text, IndexSpec};
use support::{typed, Pod};
use tokio::net::{TcpListener, TcpSocket};
use tokio::sync::oneshot;
use tonic::transport::Channel;
use tonic::{Code, Response, Status};

const PARTITIONS: u32 = 3;

/// The partition whose pod the client talks to; it stays up.
const ASKED: usize = 1;

/// A cluster with the index `goods`, its alias `shop` and one of its partitions gone.
struct Broken {
    pods: Vec<Pod>,
    /// The other pods serve until these are dropped.
    _stops: Vec<oneshot::Sender<()>>,
    /// Holds the address of the pod that is gone, without listening: a call to it is refused, and
    /// no other test gets the port.
    _gone: TcpSocket,
}

async fn without(gone: usize) -> Broken {
    let mut listeners = Vec::new();
    for _ in 0..PARTITIONS {
        listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let addresses: Vec<_> = listeners.iter().map(|l| l.local_addr().unwrap()).collect();
    let peers: Vec<_> = addresses.iter().map(|a| vec![a.to_string()]).collect();
    let mut pods = Vec::new();
    let mut stops = Vec::new();
    for ((partition, listener), grpc) in (0..).zip(listeners).zip(&addresses) {
        let config = RouterConfig {
            retry_delay: Duration::from_millis(20),
            ..RouterConfig::new(partition, peers.clone())
        };
        let db = Database::new(Config {
            log_enabled: true,
            ..Config::default()
        });
        let node = Node::new(db, format!("p{partition}"))
            .with_router(Arc::new(Router::new(config).unwrap()));
        let node = Arc::new(node);
        let (stop, stopped) = oneshot::channel::<()>();
        let shutdown = async {
            let _ = stopped.await;
        };
        let served = tokio::spawn(serve(Arc::clone(&node), listener, shutdown));
        stops.push((stop, served));
        pods.push(Pod { node, grpc: *grpc });
    }
    let goods = IndexSpec {
        name: "goods",
        prefixes: &["g:"],
        fields: vec![tag("brand"), text("title")],
    };
    create_index(&pods[ASKED], &goods).await;
    let mut client = typed(&pods[ASKED]).await;
    client.add_alias(alias("shop")).await.unwrap();

    let (stop, served) = stops.swap_remove(gone);
    stop.send(()).unwrap();
    served.await.unwrap().unwrap();
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_reuseaddr(true).unwrap();
    socket.bind(addresses[gone]).unwrap();
    Broken {
        pods,
        _stops: stops.into_iter().map(|(stop, _)| stop).collect(),
        _gone: socket,
    }
}

fn alias(name: &str) -> pb::AliasRequest {
    pb::AliasRequest {
        alias: name.to_owned(),
        index: "goods".to_owned(),
    }
}

fn search(text: Option<pb::TextQuery>) -> pb::SearchRequest {
    pb::SearchRequest {
        index: "goods".to_owned(),
        text,
        ..Default::default()
    }
}

/// `result` is `UNAVAILABLE`, and its message is for people: no word that pods use.
fn unavailable<T>(what: &str, result: Result<Response<T>, Status>) {
    let Err(error) = result else {
        panic!("{what} works without a partition");
    };
    assert_eq!(error.code(), Code::Unavailable, "{what}: {error}");
    assert!(!error.message().contains("TRYAGAIN"), "{what}: {error}");
    assert!(!error.message().is_empty(), "{what}");
}

/// The calls that need every partition, or partition 0 and the others after it.
async fn all_but_list(client: &mut RationsClient<Channel>) {
    let new = IndexSpec {
        name: "new",
        prefixes: &["n:"],
        fields: vec![tag("a")],
    };
    unavailable("create", client.create_index(new.request()).await);
    let change = pb::AlterIndexRequest {
        name: "goods".to_owned(),
        add_fields: vec![tag("color")],
    };
    unavailable("alter", client.alter_index(change).await);
    let name = |name: &str| pb::GetIndexRequest {
        name: name.to_owned(),
    };
    unavailable("get", client.get_index(name("goods")).await);
    unavailable("get by alias", client.get_index(name("shop")).await);
    unavailable("add alias", client.add_alias(alias("store")).await);
    unavailable("move alias", client.update_alias(alias("shop")).await);
    unavailable("delete alias", client.delete_alias(alias("shop")).await);

    let words = pb::TextQuery {
        words: "red".to_owned(),
        ..Default::default()
    };
    let read_by = pb::TextQuery {
        analyzer: Some(pb::AnalyzerRef {
            kind: Some(Ref::Index(pb::IndexAnalyzer {
                index: "goods".to_owned(),
                name: "english".to_owned(),
            })),
        }),
        ..words.clone()
    };
    let goods = pb::DropIndexRequest {
        name: "goods".to_owned(),
        ..Default::default()
    };
    unavailable("drop", client.drop_index(goods).await);
    for (what, text) in [
        ("search", None),
        ("search a text", Some(words)),
        ("search with an analyzer of an index", Some(read_by)),
    ] {
        unavailable(what, client.search(search(text)).await);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_without_a_partition_is_unavailable() {
    let broken = without(2).await;
    let mut client = typed(&broken.pods[ASKED]).await;
    unavailable("search", client.search(search(None)).await);
    let aggregate = pb::AggregateRequest {
        index: "goods".to_owned(),
        ..Default::default()
    };
    unavailable("aggregate", client.aggregate(aggregate).await);
    let get = pb::GetIndexRequest {
        name: "goods".to_owned(),
    };
    unavailable("get", client.get_index(get).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_partition_0_nothing_is_known_of_an_index() {
    let broken = without(0).await;
    let mut client = typed(&broken.pods[ASKED]).await;
    all_but_list(&mut client).await;
    unavailable("list", client.list_indexes(pb::ListIndexesRequest {}).await);
    // A drop asks every partition first, so nothing was dropped anywhere.
    for pod in &broken.pods[1..] {
        assert!(pod.node.database().collection("goods").is_ok());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_another_partition_only_the_names_are_listed() {
    let broken = without(2).await;
    let mut client = typed(&broken.pods[ASKED]).await;
    all_but_list(&mut client).await;
    // The changes are checked on every partition first: none was made on the ones that are there,
    // and none of those lost the index to the drop.
    let names = client.list_indexes(pb::ListIndexesRequest {}).await;
    assert_eq!(names.unwrap().into_inner().names, ["goods"]);
    for pod in &broken.pods[..2] {
        assert!(pod.node.database().collection("new").is_err());
        assert!(pod.node.database().collection("goods").is_ok());
    }
}

/// The message starts as `docs/OPERATIONS.md` says, for an index change as for a hash.
#[tokio::test]
async fn too_few_replicas_are_named_first() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc = listener.local_addr().unwrap();
    let node = Node::new(Database::new(Config::default()), "alone").with_ack_config(AckConfig {
        default_acks: AckLevel::All,
        min_insync_replicas: 1,
        ..AckConfig::default()
    });
    let node = Arc::new(node);
    tokio::spawn(serve(Arc::clone(&node), listener, std::future::pending()));
    let mut client = typed(&Pod { node, grpc }).await;
    let index = IndexSpec {
        name: "goods",
        prefixes: &["g:"],
        fields: vec![tag("brand")],
    };
    let created = client.create_index(index.request()).await.unwrap_err();
    let set = pb::HashSetRequest {
        key: "h".to_owned(),
        fields: vec![pb::Field {
            name: "a".to_owned(),
            value: b"b".to_vec(),
        }],
    };
    let written = client.hash_set(set).await.unwrap_err();
    for error in [created, written] {
        assert_eq!(error.code(), Code::Unavailable, "{error}");
        assert!(
            error.message().starts_with("NOT_ENOUGH_REPLICAS"),
            "{error}"
        );
    }
}

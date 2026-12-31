//! A pod that loads its snapshot answers its probes, refuses everything else, and then serves on
//! the same port.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::time::Duration;

use rations::db::{Config, Database};
use rations::schema::Schema;
use rations_server::pb;
use rations_server::pb::admin_client::AdminClient;
use rations_server::pb::data_client::DataClient;
use rations_server::pb::rations_client::RationsClient;
use rations_server::{load, serve, Node};
use tokio::net::{TcpListener, TcpStream};
use tonic::transport::Channel;
use tonic::Code;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::HealthCheckRequest;

const LONG: Duration = Duration::from_secs(20);

/// A server whose load waits until something is sent to the second value, or that is dropped.
async fn start() -> (String, mpsc::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (let_go, held) = mpsc::channel::<()>();
    tokio::spawn(async move {
        let slow = move || {
            let _ = held.recv();
            let db = Database::new(Config::default());
            let items = db.create_collection("items", Schema::new()).unwrap();
            items.insert("k", &[("f", b"1".as_slice())]).unwrap();
            db
        };
        let db = load(&listener, slow).await.unwrap();
        let node = Arc::new(Node::new(db, "a"));
        serve(node, listener, std::future::pending()).await.unwrap();
    });
    (address, let_go)
}

async fn connect(address: &str) -> Channel {
    let channel = Channel::from_shared(format!("http://{address}")).unwrap();
    channel.connect().await.unwrap()
}

fn of(service: &str) -> HealthCheckRequest {
    HealthCheckRequest {
        service: service.to_owned(),
    }
}

async fn health(channel: &Channel, service: &str) -> ServingStatus {
    let reply = HealthClient::new(channel.clone()).check(of(service)).await;
    reply.unwrap().into_inner().status()
}

fn key() -> pb::ExistsRequest {
    pb::ExistsRequest {
        collection: "items".to_owned(),
        key: "k".to_owned(),
        ..Default::default()
    }
}

/// Asks on new connections until the loaded data is there.
async fn wait_for_the_data(address: &str) {
    let served = async {
        loop {
            let mut data = DataClient::new(connect(address).await);
            match data.exists(key()).await {
                Ok(reply) => return assert!(reply.into_inner().exists),
                // Still loading, or the connection was taken just before the load ended.
                Err(_) => tokio::time::sleep(Duration::from_millis(5)).await,
            }
        }
    };
    let served = tokio::time::timeout(LONG, served).await;
    served.expect("the server does not serve");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_load_keeps_the_port_open() {
    let (address, let_go) = start().await;
    let channel = connect(&address).await;
    assert_eq!(
        health(&channel, "rations.v1.Replication").await,
        ServingStatus::Serving
    );
    let client_services = ["rations.v1.Data", "rations.v1.Admin", "rations.v1.Rations"];
    for service in [""].into_iter().chain(client_services) {
        let status = health(&channel, service).await;
        assert_eq!(status, ServingStatus::NotServing, "`{service}`");
    }
    let search = RationsClient::new(channel.clone())
        .search(pb::SearchRequest::default())
        .await
        .unwrap_err();
    let status = AdminClient::new(channel.clone())
        .cluster_status(pb::ClusterStatusRequest::default())
        .await
        .unwrap_err();
    for refused in [search, status] {
        assert_eq!(refused.code(), Code::Unavailable);
        assert_eq!(refused.message(), "this pod is loading its snapshot; retry");
        let key = rations_proto::NOT_STARTED;
        assert!(refused.metadata().contains_key(key), "{refused:?}");
    }

    let over = Arc::new(AtomicBool::new(false));
    let opened = Arc::new(AtomicUsize::new(0));
    let (stop, count, to) = (Arc::clone(&over), Arc::clone(&opened), address.clone());
    let knocking = tokio::spawn(async move {
        while !stop.load(Ordering::SeqCst) {
            drop(TcpStream::connect(&to).await?);
            count.fetch_add(1, Ordering::SeqCst);
        }
        Ok::<(), std::io::Error>(())
    });
    while opened.load(Ordering::SeqCst) < 10 {
        assert!(!knocking.is_finished(), "a connection was refused");
        tokio::task::yield_now().await;
    }
    let_go.send(()).unwrap();
    wait_for_the_data(&address).await;
    over.store(true, Ordering::SeqCst);
    knocking.await.unwrap().expect("a connection was refused");
    let channel = connect(&address).await;
    assert_eq!(health(&channel, "").await, ServingStatus::Serving);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_health_watch_does_not_hold_the_start_up() {
    let (address, let_go) = start().await;
    let mut client = HealthClient::new(connect(&address).await);
    let mut watch = client.watch(of("")).await.unwrap().into_inner();
    let first = watch.message().await.unwrap().unwrap();
    assert_eq!(first.status(), ServingStatus::NotServing);
    let_go.send(()).unwrap();
    wait_for_the_data(&address).await;
    // It ends, so that the client watches the pod anew, and does not take it for one that loads.
    let ended = async { while let Ok(Some(_)) = watch.message().await {} };
    let ended = tokio::time::timeout(LONG, ended).await;
    ended.expect("the watch of the load goes on");
}

/// The server of the load accepts it, but the client's first byte arrives long after. That server
/// must not answer it for ever: the client would never see the data.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_connection_that_was_silent_during_the_load_gets_to_the_data() {
    let (address, let_go) = start().await;
    // Connects at once, and passes bytes on only when told.
    let between = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let slow = between.local_addr().unwrap().to_string();
    let (pass, passing) = tokio::sync::watch::channel(false);
    let to = address.clone();
    tokio::spawn(async move {
        while let Ok((mut client, _)) = between.accept().await {
            let mut server = TcpStream::connect(&to).await.unwrap();
            let mut passing = passing.clone();
            tokio::spawn(async move {
                passing.wait_for(|on| *on).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
            });
        }
    });
    let channel = connect(&slow).await;
    // The server of the load has taken the connection before this one.
    let direct = connect(&address).await;
    health(&direct, "").await;
    let_go.send(()).unwrap();
    wait_for_the_data(&address).await;
    pass.send(true).unwrap();
    let mut data = DataClient::new(channel);
    let mut last = None;
    let served = async {
        while let Err(e) = data.exists(key()).await {
            last = Some(e);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let served = tokio::time::timeout(LONG, served).await.is_ok();
    assert!(
        served,
        "the client stays with the server of the load: {last:?}"
    );
}

/// One client, as a peer pod has it, with a `Watch` and an endless upload open across the hand-over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_with_open_streams_gets_to_the_data_without_a_new_channel() {
    let (address, let_go) = start().await;
    let channel = connect(&address).await;
    let mut watch = HealthClient::new(channel.clone())
        .watch(of(""))
        .await
        .unwrap()
        .into_inner();
    watch.message().await.unwrap().unwrap();
    // Refused at once, although its records never end.
    let mut data = DataClient::new(channel.clone());
    let endless = data.write_batch(tokio_stream::pending::<pb::WriteBatchRequest>());
    let refused = tokio::time::timeout(LONG, endless).await;
    let refused = refused.expect("an upload hangs").unwrap_err();
    assert_eq!(refused.code(), Code::Unavailable);

    let_go.send(()).unwrap();
    let served = async {
        while data.exists(key()).await.is_err() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let served = tokio::time::timeout(LONG, served).await;
    served.expect("the client stays with the server of the load");
    assert_eq!(health(&channel, "").await, ServingStatus::Serving);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_load_that_panics_is_an_error_in_spite_of_a_watch() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (let_go, held) = mpsc::channel::<()>();
    let loading = tokio::spawn(async move {
        let broken = move || {
            let _ = held.recv();
            panic!("a broken load");
        };
        load::<()>(&listener, broken).await.is_err()
    });
    let mut client = HealthClient::new(connect(&address).await);
    let mut watch = client.watch(of("")).await.unwrap().into_inner();
    watch.message().await.unwrap().unwrap();
    let_go.send(()).unwrap();
    let failed = tokio::time::timeout(LONG, loading).await;
    assert!(failed.expect("the start hangs").unwrap());
}

/// A pod of another partition forwards a write: it passes the pod that loads and finds the master.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forwarded_write_passes_a_pod_that_loads() {
    use rations_server::{Router, RouterConfig};
    let (loads, _let_go) = start().await;
    let mut listeners = Vec::new();
    for _ in 0..2 {
        listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let at = |n: usize| listeners[n].local_addr().unwrap().to_string();
    let (first, second) = (at(0), at(1));
    let peers = vec![vec![first.clone()], vec![loads, second]];
    for (partition, listener) in (0..).zip(listeners) {
        let db = Database::new(Config {
            log_enabled: true,
            ..Config::default()
        });
        db.create_collection("items", Schema::new()).unwrap();
        let router = Router::new(RouterConfig::new(partition, peers.clone())).unwrap();
        let node = Node::new(db, format!("p{partition}")).with_router(Arc::new(router));
        tokio::spawn(serve(Arc::new(node), listener, std::future::pending()));
    }
    let mut data = DataClient::new(connect(&first).await);
    for i in 0..20 {
        let write = pb::InsertRequest {
            collection: "items".to_owned(),
            key: format!("k{i}"),
            ..Default::default()
        };
        data.insert(write).await.unwrap();
    }
}

//! A master without elections restarts from a snapshot that was written under writes. Its own log
//! follows that snapshot, and a replica gets all it holds.

use std::sync::Arc;
use std::time::{Duration, Instant};

use rations::db::{Config, Database};
use rations::schema::Schema;
use rations_server::{follow_master, serve, History, Node};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

fn records(db: &Database) -> Vec<String> {
    let items = db.collection("items").unwrap();
    let mut records = Vec::new();
    for shard in 0..items.shard_count() {
        let (keys, _) = items
            .scan_keys(shard, Default::default(), usize::MAX)
            .unwrap();
        for key in keys {
            records.push(format!("{key} {:?}", items.get(&key).unwrap()));
        }
    }
    records.sort();
    records
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fixed_master_from_a_snapshot_written_under_writes_syncs_a_replica() {
    let dir = std::env::temp_dir().join(format!("rations-fixed-master-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let history = History::default();
    let config = Config {
        log_enabled: true,
        snapshot_dir: Some(dir.clone()),
        snapshot_interval: None,
        snapshot_tag: Some(history.tag()),
        keep_due: true,
        ..Config::default()
    };

    // The snapshot of the master before the crash: written while records arrived.
    let before = Database::open(config.clone()).unwrap();
    let items = before.create_collection("items", Schema::new()).unwrap();
    items.insert("early", &[("color", b"early")]).unwrap();
    let mut bytes = Vec::new();
    let mut written = 0;
    before
        .snapshot_between_shards(&mut bytes, |_, _| {
            written += 1;
            items
                .insert(&format!("during{written}"), &[("color", b"during")])
                .unwrap();
            Ok(())
        })
        .unwrap();
    std::mem::forget(before);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("snapshot-00000000000000000001.rsnap"), bytes).unwrap();

    let db = Database::open(config).unwrap();
    let base = db.recovered().unwrap().base_lsn;
    let master = Arc::new(Node::new(db, "a").with_history(history));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let (_stop, stopped) = oneshot::channel::<()>();
    let serving = Arc::clone(&master);
    tokio::spawn(async move {
        serve(serving, listener, async {
            let _ = stopped.await;
        })
        .await
        .unwrap();
    });
    let items = master.database().collection("items").unwrap();
    items.insert("own", &[("color", b"own")]).unwrap();
    assert_eq!(master.database().latest_lsn(), base + 1);

    let empty = Database::new(Config {
        log_enabled: true,
        keep_due: true,
        ..Config::default()
    });
    let replica = Arc::new(Node::replica(empty, "b", addr));
    let following = tokio::spawn(follow_master(Arc::clone(&replica)));
    let deadline = Instant::now() + Duration::from_secs(20);
    while !(replica.is_synced() && replica.applied_lsn() == master.database().latest_lsn()) {
        assert!(Instant::now() < deadline, "the replica never synced");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(records(replica.database()), records(master.database()));
    following.abort();
    std::fs::remove_dir_all(dir).unwrap();
}

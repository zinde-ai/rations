//! `Database::open` returns also when every thread of rayon's global pool waits in it: the threads that
//! load must not need the pool.

use std::num::NonZeroUsize;
use std::process::Command;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use rations::db::{Config, Database};
use rations::schema::Schema;

#[test]
fn a_snapshot_with_another_number_of_shards_opens_in_every_thread_of_the_pool_at_once() {
    let dir = std::env::temp_dir().join(format!("rations-in-pool-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let config = |shards| Config {
        shards_per_collection: NonZeroUsize::new(shards).unwrap(),
        snapshot_dir: Some(dir.clone()),
        snapshot_interval: None,
        ..Config::default()
    };
    let source = Database::new(config(8));
    let items = source
        .create_collection("items", Schema::new().numeric("n"))
        .unwrap();
    for i in 0..1000 {
        let n = i.to_string();
        items
            .insert(&format!("k{i}"), &[("n", n.as_bytes())])
            .unwrap();
    }
    let file = std::fs::File::create(dir.join("snapshot-00000000000000000001.rsnap")).unwrap();
    source.snapshot_to(file).unwrap();

    let (done, opened) = mpsc::channel();
    let config = config(3);
    thread::spawn(move || {
        let all = rayon::broadcast(|_| {
            let db = Database::open(config.clone()).unwrap();
            let items = db.collection("items").unwrap();
            let opened = (items.len(), items.shard_count());
            std::mem::forget(db); // no final snapshot
            opened
        });
        done.send(all).unwrap();
    });
    let opened = opened.recv_timeout(Duration::from_secs(30));
    let all = vec![(1000, 3); rayon::current_num_threads()];
    assert_eq!(opened, Ok(all), "open hangs or fails");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Runs the other test in processes whose pool has one thread, and two.
#[test]
fn it_also_opens_in_a_small_pool() {
    for threads in ["1", "2"] {
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--skip", "it_also_opens_in_a_small_pool"])
            .env("RAYON_NUM_THREADS", threads)
            .status()
            .unwrap();
        assert!(status.success(), "with {threads} threads: {status}");
    }
}

//! Records are read, overwritten and deleted while an alter is checked. Neither waits for the other
//! for ever, and the check misses no record that is there all the time.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use rations::db::Config;
use rations::engine::{IndexDefinition, IndexField, Rations};
use rations::registry;

const SHARDS: usize = 8;

/// Runs `work` on a thread of its own and fails if it takes more than `limit`.
fn within(limit: Duration, work: impl FnOnce() + Send + 'static) {
    let (done, finished) = mpsc::channel();
    let worker = thread::spawn(move || {
        work();
        let _ = done.send(());
    });
    if finished.recv_timeout(limit) == Err(mpsc::RecvTimeoutError::Timeout) {
        panic!("not done after {limit:?}: a deadlock");
    }
    worker.join().unwrap();
}

#[test]
fn a_check_beside_writes_ends_and_sees_every_record_that_stays() {
    within(Duration::from_secs(120), || {
        let engine = Rations::new(Config {
            shards_per_collection: NonZeroUsize::new(SHARDS).unwrap(),
            ..Config::default()
        });
        let index = |name: &str| IndexDefinition::new(name).prefix(&format!("{name}:"));
        let a = || IndexField::tag("a");
        engine.create_index(&index("i").field(a())).unwrap();
        // The definition of an empty index gives the field to add in the form the registry takes.
        let wide = index("wide").field(a()).field(IndexField::numeric("n"));
        engine.create_index(&wide).unwrap();
        let added = engine.definition("wide").unwrap().attributes.split_off(1);
        let stays: Vec<String> = (0..1000).map(|n| format!("i:stays:{n}")).collect();
        let changes: Vec<String> = (0..1000).map(|n| format!("i:changes:{n}")).collect();
        for key in stays.iter().chain(&changes) {
            engine.hash_set(key, &[("a", b"1"), ("n", b"1")]).unwrap();
        }
        let collection = engine.db().collection("i").unwrap();
        let one_of_each: Vec<String> = (0..SHARDS)
            .map(|shard| {
                let staying = |key: &str| key.starts_with("i:stays:");
                collection.matching_keys(shard, staying).pop().unwrap()
            })
            .collect();

        let done = AtomicBool::new(false);
        thread::scope(|scope| {
            scope.spawn(|| {
                for key in changes.iter().cycle() {
                    if done.load(Ordering::Acquire) {
                        break;
                    }
                    assert!(engine.hash_get(key, "a").unwrap().is_some());
                    engine.hash_set(key, &[("a", b"2")]).unwrap();
                    assert!(engine.delete(key));
                    engine.hash_set(key, &[("a", b"3"), ("n", b"3")]).unwrap();
                }
            });
            // Set also when an assertion fails, so that the writer ends.
            let _stop = SetOnDrop(&done);
            for _ in 0..10 {
                registry::check_alter(engine.db(), "i", &added).unwrap();
                for key in &one_of_each {
                    engine.hash_set(key, &[("n", b"many")]).unwrap();
                    let error = registry::check_alter(engine.db(), "i", &added).unwrap_err();
                    assert!(error.to_string().contains(&format!("'{key}'")), "{error}");
                    engine.hash_set(key, &[("n", b"1")]).unwrap();
                }
            }
        });
    });
}

struct SetOnDrop<'a>(&'a AtomicBool);

impl Drop for SetOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

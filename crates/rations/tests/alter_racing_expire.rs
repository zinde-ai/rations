//! A time to live that is given while the index is altered stays, and the hash is not missed.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use rations::db::Config;
use rations::engine::{IndexDefinition, IndexField, Rations};

#[test]
fn an_expire_that_runs_beside_an_alter_is_not_lost() {
    let engine = Rations::new(Config::default());
    let index = IndexDefinition::new("i").field(IndexField::tag("a"));
    engine.create_index(&index).unwrap();
    let keys: Vec<String> = (0..2000).map(|n| format!("k{n}")).collect();
    for key in &keys {
        engine.hash_set(key, &[("a", b"1")]).unwrap();
    }
    let done = AtomicBool::new(false);
    let (mut missed, mut lost) = (0, 0);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for n in 0..30 {
                let field = IndexField::numeric(&format!("n{n}"));
                engine.alter_index("i", &[field]).unwrap();
            }
            done.store(true, Ordering::Release);
        });
        let mut given = Vec::new();
        for key in keys.iter().cycle() {
            if done.load(Ordering::Acquire) {
                break;
            }
            // Every key is there all the time.
            if engine.expire(key, Duration::from_secs(3600)) {
                given.push(key);
            } else {
                missed += 1;
            }
            // Not too fast, so that the key comes round only after a few alters.
            std::thread::sleep(Duration::from_micros(20));
        }
        given.sort();
        given.dedup();
        lost = given.iter().filter(|key| engine.ttl(key).is_none()).count();
    });
    assert_eq!(
        (missed, lost),
        (0, 0),
        "(calls that did not find the hash, confirmed times to live that are gone)"
    );
}

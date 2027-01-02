//! Several Prometheus servers that scrape one pod at the same time.

use std::sync::Barrier;

mod scraping;

use scraping::{command, free_address, hash, scrape, wait_for, Server, MIB};

const SET: &str = "rations.v1.Rations/HashSet";
const SCRAPERS: usize = 8;
/// Together more scrapes than the port holds connections, so each has to give its place back.
const ROUNDS: usize = 20;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn several_prometheus_servers_scrape_at_once() {
    let address = free_address();
    let mut command = command(1024 * MIB);
    command.args(["--metrics-listen", &address.to_string()]);
    let mut server = Server::spawn(command);
    let mut client = server.client().await;
    client.hash_set(hash("k", true)).await.unwrap();
    // The first look at the memory may come later, and a call is measured after its reply.
    let full = wait_for("all metrics", || {
        let found = scrape(address);
        let looked = found.types.contains_key("rations_partition_nearly_full");
        (looked && found.calls(SET, "OK") == 1.0).then_some(found)
    });

    let together = Barrier::new(SCRAPERS);
    std::thread::scope(|scope| {
        let scraper = || {
            let mut answers = Vec::new();
            for _ in 0..ROUNDS {
                together.wait();
                // A panic here would leave the others waiting at the barrier.
                answers.push(std::panic::catch_unwind(|| scrape(address)));
            }
            answers
        };
        let scrapers: Vec<_> = (0..SCRAPERS).map(|_| scope.spawn(scraper)).collect();
        for scraper in scrapers {
            for (round, answer) in scraper.join().unwrap().into_iter().enumerate() {
                let found = answer.unwrap_or_else(|_| panic!("no metrics in round {round}"));
                for (name, kind) in &full.types {
                    assert_eq!(found.types.get(name), Some(kind), "{name}, round {round}");
                }
                assert_eq!(found.calls(SET, "OK"), 1.0, "round {round}");
            }
        }
    });
}

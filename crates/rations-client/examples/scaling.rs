//! One client of the scaling measurement, which `deploy/scaling/run.sh` starts on each client machine:
//!
//! `scaling SERVERS CALLS RECORDS FIRST` keeps `CALLS` calls under way at once to `SERVERS`, the `host:port` of each
//! partition, separated by commas. There are `RECORDS` records, and its writes start with the record `FIRST`. It
//! prints `ready` once it is connected to every server, and then follows the lines on its input:
//!
//! * `load` creates the index and stores the records, then prints `loaded`;
//! * `run CALL SECS` makes one kind of call (`set`, `search` or `aggregate`) without a pause. The window in which
//!   they count opens after [`WARM_UP`] and lasts `SECS` seconds. It prints `done` when the window closes, and goes
//!   on calling, so that the other clients, whose windows may close a moment later, are not alone with the server;
//! * `stop` ends the calls of `run`. It prints `counted N BUSY`: the calls that ended in the window, and how busy the
//!   CPUs of this machine were in it, in thousandths, rounded up.
//!
//! When its input ends, it ends at once. A call that fails or has a wrong answer ends it with an error.

use std::error::Error;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Duration;

use rations_client::{
    AggregateOptions, Client, ClientConfig, IndexDefinition, IndexField, Order, Reduce,
    RetryPolicy, SearchOptions,
};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};
use tokio::task::JoinSet;
use tokio::time::{sleep, sleep_until, Instant};

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

const INDEX: &str = "shop";
const CATEGORIES: [&str; 8] = [
    "shoes", "hats", "coats", "bags", "belts", "socks", "scarves", "gloves",
];
const WORDS: [&str; 10] = [
    "red", "blue", "green", "fast", "slow", "light", "heavy", "soft", "warm", "cool",
];
/// How long the calls run before they count: longer than the clients may get `run` apart.
const WARM_UP: Duration = Duration::from_millis(500);
/// Calls at once on one connection. A server takes 200; with fewer, no connection is the limit.
const CALLS_PER_CONNECTION: usize = 8;
/// How long the servers may take to start.
const START_LIMIT: Duration = Duration::from_secs(30);
/// How long one call may take. With many records and calls at once an aggregation waits for long.
const CALL_LIMIT: Duration = Duration::from_secs(60);

#[derive(Clone, Copy)]
enum Call {
    Set,
    Search,
    Aggregate,
}

impl Call {
    /// Makes the call, for the record `i` if it is a write. The shapes are those of `make bench-grpc`.
    async fn make(self, client: &Client, i: u64, records: u64) -> Result<()> {
        let kinds = CATEGORIES.len() as u64;
        let (found, expected) = match self {
            Call::Set => return set(client, i % records).await,
            Call::Search => {
                let page = SearchOptions::new().limit(0, 10);
                let found = client.search(INDEX, "@cat:{shoes}", &page).await?;
                (found.total, records.div_ceil(kinds))
            }
            Call::Aggregate => {
                let sum = Reduce::new("SUM", &["@price"]).alias("total");
                let options = AggregateOptions::new()
                    .group_by(&["cat"], &[Reduce::count().alias("n"), sum])
                    .sort_by(&[("total", Order::Desc)], None);
                let groups = client.aggregate(INDEX, "*", &options).await?;
                (groups.rows.len() as u64, records.min(kinds))
            }
        };
        if found != expected {
            return Err(format!("an answer has {found} results, not {expected}").into());
        }
        Ok(())
    }
}

/// Sets the hash `item:{i}`.
async fn set(client: &Client, i: u64) -> Result<()> {
    let title = format!(
        "{} {} item {i}",
        WORDS[(i % 10) as usize],
        WORDS[((i / 10) % 10) as usize]
    );
    let price = ((i * 7) % 1000).to_string();
    let fields = [
        ("title", title.as_bytes()),
        ("cat", CATEGORIES[(i % 8) as usize].as_bytes()),
        ("price", price.as_bytes()),
    ];
    client.hash_set(&format!("item:{i}"), &fields).await?;
    Ok(())
}

/// A client that tries nothing again, so that no failure stays hidden.
async fn client(servers: &[String]) -> Result<Client> {
    let config = ClientConfig::new(servers)
        .timeout(CALL_LIMIT)
        .retry(RetryPolicy {
            max_attempts: 1,
            ..RetryPolicy::default()
        });
    Ok(Client::connect(config).await?)
}

/// Waits until every server answers, then opens the connections: one to each server for each
/// [`CALLS_PER_CONNECTION`] calls.
async fn connect(servers: &[String], calls: usize) -> Result<Vec<Client>> {
    let limit = Instant::now() + START_LIMIT;
    for server in servers {
        let one = client(std::slice::from_ref(server)).await?;
        while let Err(why) = one.list_indexes().await {
            if Instant::now() > limit {
                return Err(format!("{server} does not answer: {why}").into());
            }
            sleep(Duration::from_millis(50)).await;
        }
    }
    let mut clients = Vec::new();
    for n in 0..calls.div_ceil(CALLS_PER_CONNECTION).max(1) {
        // A client asks its servers in turn, so each starts with another one.
        let mut servers = servers.to_vec();
        let first = n % servers.len();
        servers.rotate_left(first);
        let client = client(&servers).await?;
        for _ in &servers {
            client.list_indexes().await?;
        }
        clients.push(client);
    }
    Ok(clients)
}

async fn load(clients: &[Client], calls: usize, records: u64) -> Result<()> {
    let index = IndexDefinition::new(INDEX)
        .prefix("item:")
        .field(IndexField::text("title"))
        .field(IndexField::tag("cat"))
        .field(IndexField::numeric("price").sortable());
    clients[0].create_index(&index).await?;
    let next = Arc::new(AtomicU64::new(0));
    let mut tasks = JoinSet::new();
    for n in 0..calls.max(1) {
        let (client, next) = (clients[n % clients.len()].clone(), Arc::clone(&next));
        tasks.spawn(async move {
            loop {
                let i = next.fetch_add(1, Relaxed);
                if i >= records {
                    return Ok(());
                }
                set(&client, i).await?;
            }
        });
    }
    while let Some(done) = tasks.join_next().await {
        let done: Result<()> = done?;
        done?;
    }
    Ok(())
}

/// What the CPUs of this machine did since it started: the time they were busy, and all of it.
fn cpu_times() -> Result<(u64, u64)> {
    let stat = std::fs::read_to_string("/proc/stat")?;
    // user, nice, system, idle, iowait, irq, softirq, steal. The guests after them are in user and nice too.
    let line = stat.lines().next().unwrap_or_default();
    let times = line.split_whitespace().skip(1).take(8).map(str::parse);
    let times: Vec<u64> = times.collect::<std::result::Result<_, _>>()?;
    let [_, _, _, idle, waiting, ..] = times[..] else {
        return Err(format!("/proc/stat starts with {line:?}").into());
    };
    let all: u64 = times.iter().sum();
    Ok((all - idle - waiting, all))
}

/// Returns when a call has failed, and never otherwise.
async fn failure(tasks: &mut JoinSet<Result<u64>>) -> Box<dyn Error + Send + Sync> {
    while let Some(ended) = tasks.join_next().await {
        match ended {
            Ok(Ok(_)) => {}
            Ok(Err(why)) => return why,
            Err(why) => return why.into(),
        }
    }
    std::future::pending().await
}

async fn run(
    clients: &[Client],
    call: Call,
    calls: usize,
    records: u64,
    next: &Arc<AtomicU64>,
    secs: u64,
    input: &mut UnboundedReceiver<String>,
) -> Result<()> {
    let opens = Instant::now() + WARM_UP;
    let closes = opens + Duration::from_secs(secs);
    let stop = Arc::new(AtomicBool::new(false));
    let mut tasks = JoinSet::new();
    for n in 0..calls {
        let client = clients[n % clients.len()].clone();
        let (next, stop) = (Arc::clone(next), Arc::clone(&stop));
        tasks.spawn(async move {
            let mut counted = 0;
            while !stop.load(Relaxed) {
                let i = next.fetch_add(1, Relaxed);
                call.make(&client, i, records).await?;
                counted += u64::from((opens..closes).contains(&Instant::now()));
            }
            Ok(counted)
        });
    }
    let window = async {
        sleep_until(opens).await;
        let before = cpu_times()?;
        sleep_until(closes).await;
        let after = cpu_times()?;
        println!("done");
        match input.recv().await.as_deref() {
            Some("stop") => {}
            other => return Err(format!("{other:?} instead of stop").into()),
        }
        // The kernel may count the time of waiting for disks a little back.
        let busy = after.0.saturating_sub(before.0);
        let all = after.1.saturating_sub(before.1);
        Result::Ok((busy * 1000).div_ceil(all.max(1)))
    };
    let busy = tokio::select! {
        busy = window => busy?,
        why = failure(&mut tasks) => return Err(why),
    };
    stop.store(true, Relaxed);
    let mut counted = 0;
    while let Some(ended) = tasks.join_next().await {
        counted += ended??;
    }
    println!("counted {counted} {busy}");
    Ok(())
}

async fn follow() -> Result<()> {
    let (lines, mut input) = unbounded_channel();
    std::thread::spawn(move || {
        for line in std::io::stdin().lines().map_while(std::io::Result::ok) {
            let _ = lines.send(line);
        }
        // Whoever started this is gone or done, also if a call still waits.
        std::process::exit(0);
    });

    let args: Vec<String> = std::env::args().skip(1).collect();
    let [servers, calls, records, first] = &args[..] else {
        return Err("usage: scaling SERVERS CALLS RECORDS FIRST".into());
    };
    let servers: Vec<String> = servers.split(',').map(str::to_owned).collect();
    let (calls, records): (usize, u64) = (calls.parse()?, records.parse()?);
    let next = Arc::new(AtomicU64::new(first.parse()?));
    let clients = connect(&servers, calls).await?;
    println!("ready");

    while let Some(line) = input.recv().await {
        match line.split(' ').collect::<Vec<_>>()[..] {
            ["load"] => {
                load(&clients, calls, records).await?;
                println!("loaded");
            }
            ["run", call, secs] => {
                let call = match call {
                    "set" => Call::Set,
                    "search" => Call::Search,
                    "aggregate" => Call::Aggregate,
                    _ => return Err(format!("no call {call:?}").into()),
                };
                let secs = secs.parse()?;
                run(&clients, call, calls, records, &next, secs, &mut input).await?;
            }
            _ => return Err(format!("unknown line {line:?}").into()),
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() {
    if let Err(why) = follow().await {
        eprintln!("{why}");
        std::process::exit(1);
    }
}

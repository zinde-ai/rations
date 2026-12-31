//! Records to test a cluster with, which `deploy/helm/test.sh` and `deploy/helm/grow.sh` use:
//!
//! * `records load URL N` stores the records 0 to `N - 1` through the pod at `URL`;
//! * `records check URL N` fails unless a count finds `N` records, and each has its value;
//! * `records held URL` prints how many of them the partition of that pod holds;
//! * `records write URLS` reads from its input how many records to store per second, a line for each
//!   change, until that ends. It then checks that each write that was acknowledged is there, that none is
//!   that was refused, and that a count finds each record once. `URLS` are pods, separated by commas: when a
//!   call fails, the next one is asked. Each second it prints Unix milliseconds and what became of the
//!   records so far;
//! * `records watch URLS` prints a line for each partition, four times a second: Unix milliseconds,
//!   partition, data and guard in bytes, slots, the partition that it gives slots to or `-`, the step of
//!   that or `-`, whether it has memory to free (0 or 1), master, replicas in sync.
//!
//! A value has 500 bytes, or as many as the environment variable `BYTES` says.

use std::error::Error;
use std::future::Future;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant, SystemTime};

use rations_client::pb::{
    self, admin_client::AdminClient, data_client::DataClient, ReadPreference,
};
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Request, Status};

const COLLECTION: &str = "records";
/// How many calls are under way at once.
const AT_ONCE: usize = 32;
/// The same for `write`, which has to fill partitions faster than they are split.
const WRITES_AT_ONCE: usize = 256;
/// The size of the values; the environment variable `BYTES` changes it.
static VALUE_BYTES: LazyLock<usize> = LazyLock::new(|| match std::env::var("BYTES") {
    Ok(bytes) => bytes.parse().expect("BYTES is a number"),
    Err(_) => 500,
});
/// How long a record may take, with all its tries, while pods die.
const PATIENCE: Duration = Duration::from_secs(120);
/// How often `watch` asks.
const EVERY: Duration = Duration::from_millis(250);

fn key(i: usize) -> String {
    format!("r{i}")
}

fn value(i: usize) -> Vec<u8> {
    format!("{i:0width$}", width = *VALUE_BYTES).into_bytes()
}

fn insert(i: usize, acks: pb::Acks) -> pb::InsertRequest {
    pb::InsertRequest {
        collection: COLLECTION.into(),
        key: key(i),
        fields: vec![pb::Field {
            name: "v".into(),
            value: value(i),
        }],
        acks: acks.into(),
        ..Default::default()
    }
}

async fn load(channel: Channel, records: usize) -> Result<(), Box<dyn Error>> {
    let collection = pb::CreateCollectionRequest {
        name: COLLECTION.into(),
        ..Default::default()
    };
    let mut admin = AdminClient::new(channel.clone());
    admin.create_collection(collection).await?;
    each(channel, records, |mut data, i| async move {
        data.insert(insert(i, pb::Acks::Unspecified))
            .await
            .map(drop)
            .map_err(|e| e.to_string())
    })
    .await
}

/// Runs `call` for each record, some at once.
async fn each<F>(
    channel: Channel,
    records: usize,
    call: impl Fn(DataClient<Channel>, usize) -> F + Copy + Send + 'static,
) -> Result<(), Box<dyn Error>>
where
    F: Future<Output = Result<(), String>> + Send,
{
    let mut workers = tokio::task::JoinSet::new();
    for first in 0..AT_ONCE {
        let data = DataClient::new(channel.clone());
        workers.spawn(async move {
            for i in (first..records).step_by(AT_ONCE) {
                call(data.clone(), i)
                    .await
                    .map_err(|e| format!("{}: {e}", key(i)))?;
            }
            Ok::<_, String>(())
        });
    }
    while let Some(done) = workers.join_next().await {
        done??;
    }
    Ok(())
}

async fn count(channel: Channel, here: bool) -> Result<u64, Box<dyn Error>> {
    let mut request = Request::new(pb::CountRequest {
        collection: COLLECTION.into(),
        read_preference: ReadPreference::ReplicaOk.into(),
        ..Default::default()
    });
    if here {
        // The pod answers for its own partition only.
        let metadata = request.metadata_mut();
        metadata.insert("x-rations-forwarded", MetadataValue::from_static("1"));
    }
    let reply = DataClient::new(channel).count(request).await?;
    Ok(reply.into_inner().count)
}

async fn check(channel: Channel, records: usize) -> Result<(), Box<dyn Error>> {
    let counted = count(channel.clone(), false).await?;
    if counted != records as u64 {
        return Err(format!("{counted} records are counted, not {records}").into());
    }
    each(channel, records, |mut data, i| async move {
        let request = pb::GetRequest {
            collection: COLLECTION.into(),
            key: key(i),
            ..Default::default()
        };
        let found = data.get(request).await.map_err(|e| e.to_string())?;
        match found.into_inner().fields.first() {
            Some(field) if field.value == value(i) => Ok(()),
            _ => Err("lost or wrong".to_owned()),
        }
    })
    .await
}

/// What became of a record that `write` was to store.
#[derive(Clone, Copy, PartialEq)]
enum Fate {
    /// Not known: on its way, or some try may have been applied.
    Open,
    Acknowledged,
    /// The partition was full, and no try can have been applied.
    Refused,
}

/// The pods, of which one is asked until a call to it fails.
struct Pods {
    channels: Vec<Channel>,
    asked: AtomicUsize,
}

impl Pods {
    /// Calls until there is an answer: the record, or that there is none. `call` says with an error of
    /// another kind that it wants to be called again.
    async fn ask<T, F>(&self, call: impl Fn(Channel) -> F) -> Result<T, Status>
    where
        F: Future<Output = Result<T, Status>>,
    {
        let began = Instant::now();
        loop {
            let pod = self.asked.load(Relaxed);
            match call(self.channels[pod % self.channels.len()].clone()).await {
                Ok(reply) => return Ok(reply),
                Err(status) if is_final(status.code()) || began.elapsed() > PATIENCE => {
                    return Err(status)
                }
                Err(_) => {
                    // Not again if another call has done so.
                    let _ = self.asked.compare_exchange(pod, pod + 1, Relaxed, Relaxed);
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }

    /// Whether the record is there. Another value than its own is an error.
    async fn has(&self, i: usize) -> Result<bool, String> {
        let get = |channel| async move {
            let request = pb::GetRequest {
                collection: COLLECTION.into(),
                key: key(i),
                ..Default::default()
            };
            DataClient::new(channel).get(request).await
        };
        match self.ask(get).await {
            Ok(reply) => match reply.into_inner().fields.first() {
                None => Ok(false),
                Some(field) if field.value == value(i) => Ok(true),
                Some(_) => Err(format!("{} has a wrong value", key(i))),
            },
            Err(status) if status.code() == Code::NotFound => Ok(false),
            Err(status) => Err(format!("{}: {status}", key(i))),
        }
    }
}

/// Whether another try would not change the answer.
fn is_final(code: Code) -> bool {
    matches!(
        code,
        Code::NotFound | Code::ResourceExhausted | Code::InvalidArgument
    )
}

/// The records of `write`.
struct Written {
    pods: Pods,
    fates: Mutex<Vec<Fate>>,
    /// Calls that were made again, and the longest time until a record was acknowledged or refused.
    again: AtomicU32,
    longest_ms: AtomicU32,
}

impl Written {
    fn count(&self, fate: Fate) -> usize {
        let fates = self.fates.lock().unwrap();
        fates.iter().filter(|f| **f == fate).count()
    }

    fn says(&self) -> String {
        format!(
            "{} acknowledged, {} refused, {} not known, {} calls made again, at most {} ms until the answer",
            self.count(Fate::Acknowledged),
            self.count(Fate::Refused),
            self.count(Fate::Open),
            self.again.load(Relaxed),
            self.longest_ms.load(Relaxed)
        )
    }

    /// Stores one more record, and looks for one that was acknowledged before.
    async fn one(&self) -> Result<(), String> {
        let i = {
            let mut fates = self.fates.lock().unwrap();
            fates.push(Fate::Open);
            fates.len() - 1
        };
        let (began, tries) = (Instant::now(), &AtomicU32::new(0));
        let store = |channel| async move {
            tries.fetch_add(1, Relaxed);
            // With less a master that dies loses what no replica has yet.
            let mut data = DataClient::new(channel);
            data.insert(insert(i, pb::Acks::All)).await
        };
        let answer = self.pods.ask(store).await;
        let tries = tries.load(Relaxed);
        self.again.fetch_add(tries - 1, Relaxed);
        let fate = match answer {
            Ok(_) => Fate::Acknowledged,
            Err(status) if status.code() != Code::ResourceExhausted => {
                return Err(format!("{} is not stored: {status}", key(i)))
            }
            Err(_) if tries == 1 => Fate::Refused,
            Err(_) => Fate::Open,
        };
        let took = u32::try_from(began.elapsed().as_millis()).unwrap_or(u32::MAX);
        self.longest_ms.fetch_max(took, Relaxed);
        let earlier = {
            let mut fates = self.fates.lock().unwrap();
            fates[i] = fate;
            let earlier = i.wrapping_mul(7919) % (i + 1);
            (fates[earlier] == Fate::Acknowledged).then_some(earlier)
        };
        match earlier {
            Some(earlier) if !self.pods.has(earlier).await? => Err(format!(
                "{} was acknowledged and is not there",
                key(earlier)
            )),
            _ => Ok(()),
        }
    }

    /// Checks all records once nothing is written any more.
    async fn check(self: Arc<Self>) -> Result<(), Box<dyn Error>> {
        let fates = self.fates.lock().unwrap().clone();
        let mut workers = tokio::task::JoinSet::new();
        for first in 0..AT_ONCE {
            let (this, fates) = (Arc::clone(&self), fates.clone());
            workers.spawn(async move {
                let mut found = 0;
                for i in (first..fates.len()).step_by(AT_ONCE) {
                    let there = this.pods.has(i).await?;
                    match fates[i] {
                        Fate::Acknowledged if !there => {
                            return Err(format!("{} was acknowledged and is lost", key(i)))
                        }
                        Fate::Refused if there => {
                            return Err(format!("{} was refused and is there", key(i)))
                        }
                        _ => found += u64::from(there),
                    }
                }
                Ok::<_, String>(found)
            });
        }
        let mut found = 0;
        while let Some(done) = workers.join_next().await {
            found += done??;
        }
        let count = |channel| async move {
            let request = pb::CountRequest {
                collection: COLLECTION.into(),
                ..Default::default()
            };
            DataClient::new(channel).count(request).await
        };
        let counted = self.pods.ask(count).await?.into_inner().count;
        if counted != found {
            return Err(format!("{found} records are there, but {counted} are counted").into());
        }
        println!(
            "checked: {found} records are there and counted once, no acknowledged one is lost"
        );
        Ok(())
    }
}

async fn write(channels: Vec<Channel>) -> Result<(), Box<dyn Error>> {
    let pods = Pods {
        channels,
        asked: AtomicUsize::new(0),
    };
    pods.ask(|channel| async move {
        let collection = pb::CreateCollectionRequest {
            name: COLLECTION.into(),
            ..Default::default()
        };
        AdminClient::new(channel)
            .create_collection(collection)
            .await
    })
    .await?;
    let written = Arc::new(Written {
        pods,
        fates: Mutex::default(),
        again: AtomicU32::new(0),
        longest_ms: AtomicU32::new(0),
    });
    // Changed by the input; `None`: it has ended.
    let (sender, rate) = tokio::sync::watch::channel(Some(0_usize));
    std::thread::spawn(move || {
        for line in std::io::stdin().lines() {
            let Some(rate) = line.ok().and_then(|line| line.trim().parse().ok()) else {
                break;
            };
            sender.send_replace(Some(rate));
        }
        sender.send_replace(None);
    });
    let mut workers = tokio::task::JoinSet::new();
    let mut tick = tokio::time::interval(Duration::from_millis(10));
    let (mut due, mut said) = (0, Instant::now());
    loop {
        tick.tick().await;
        let Some(rate) = *rate.borrow() else { break };
        // Hundredths of a record. What the cluster does not take in time is not made up for.
        due += rate;
        while let Some(done) = workers.try_join_next() {
            done??;
        }
        while due >= 100 {
            due -= 100;
            if workers.len() < WRITES_AT_ONCE {
                let written = Arc::clone(&written);
                workers.spawn(async move { written.one().await });
            }
        }
        if said.elapsed() >= Duration::from_secs(1) {
            said = Instant::now();
            println!("{} {}", unix_ms(), written.says());
        }
    }
    while let Some(done) = workers.join_next().await {
        done??;
    }
    println!("written: {}", written.says());
    written.check().await
}

fn unix_ms() -> u128 {
    let since = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    since.unwrap_or_default().as_millis()
}

async fn watch(channels: Vec<Channel>) {
    let mut asked = 0;
    let mut tick = tokio::time::interval(EVERY);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let mut admin = AdminClient::new(channels[asked % channels.len()].clone());
        let mut request = Request::new(pb::ClusterStatusRequest::default());
        // The next pod may know a master that answers.
        request.set_timeout(Duration::from_secs(2));
        let Ok(reply) = admin.cluster_status(request).await else {
            asked += 1;
            continue;
        };
        let now = unix_ms();
        for p in reply.into_inner().partitions {
            let (to, step) = p.split.as_ref().map_or(("-".into(), "-"), |split| {
                (split.to.to_string(), split.step().as_str_name())
            });
            println!(
                "{now} {} {} {} {} {to} {step} {} {} {}",
                p.partition,
                p.memory_used_bytes.saturating_sub(p.memory_log_bytes),
                p.memory_guard_bytes,
                p.slots,
                u8::from(p.cleaning),
                if p.master.is_empty() { "-" } else { &p.master },
                p.replicas.iter().filter(|r| r.in_sync).count()
            );
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let connect = |url: &str| -> Result<Channel, Box<dyn Error>> {
        let endpoint = Endpoint::from_shared(url.to_owned())?;
        Ok(endpoint.timeout(Duration::from_secs(10)).connect_lazy())
    };
    let all = |urls: &str| urls.split(',').map(connect).collect::<Result<Vec<_>, _>>();
    match args[..] {
        ["load", url, records] => load(connect(url)?, records.parse()?).await,
        ["check", url, records] => check(connect(url)?, records.parse()?).await,
        ["held", url] => {
            println!("{}", count(connect(url)?, true).await?);
            Ok(())
        }
        ["write", urls] => write(all(urls)?).await,
        ["watch", urls] => {
            watch(all(urls)?).await;
            Ok(())
        }
        _ => Err(
            "usage: records load URL N | check URL N | held URL | write URLS | watch URLS".into(),
        ),
    }
}

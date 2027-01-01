//! A time limit between pods: a partition that ends at it is no broken one, and pods of different
//! versions work together.

mod support;

#[path = "support/altering.rs"]
mod altering;
#[path = "support/front.rs"]
mod front;
#[path = "support/query_limits.rs"]
mod query_limits;

use std::time::{Duration, Instant};

use altering::Altering;
use front::{fronted, Asked, Fronted, Way};
use query_limits::{
    aggregation, assert_query_limit, early, runtime, search, seed, slow_query, until_idle, Answer,
    Ask, Client, TIME_LEFT,
};
use rations_server::partition_of;
use rations_server::pb::{self, forward_reply::Kind, internal_client::InternalClient};
use support::typed_seed::{create_index, hash_set, tag, IndexSpec};
use support::{raw, typed, Pod};
use tonic::{Code, Status};

const THREADS: usize = 4;
/// Far more than the limits here, and less than the 35 s after which a pod gives another one up.
const SOON: Duration = Duration::from_secs(20);

/// Makes `ask` with a limit that passes, and checks the error and that it comes soon.
async fn passes(client: &mut Client, ask: &Ask, limit: Duration) {
    let ask = ask.limited(Some(u64::try_from(limit.as_millis()).unwrap()));
    let start = Instant::now();
    let run = tokio::time::timeout(SOON, ask.run(client, None)).await;
    let status = run.expect("the call was held past its limit").unwrap_err();
    assert_query_limit(&status);
    assert!(start.elapsed() >= limit);
}

/// The index `goods` over `g:`, which an [`Altering`] can change, with 20 hashes. Gives the key of one
/// on partition 1.
async fn goods(pods: &[Pod]) -> String {
    let goods = IndexSpec {
        name: "goods",
        prefixes: &["g:"],
        fields: vec![tag("brand")],
    };
    create_index(&pods[0], &goods).await;
    let mut there = None;
    for i in 0..20 {
        let key = format!("g:{i}");
        hash_set(&pods[0], &key, &[("brand", "acme"), ("size", "1")]).await;
        if partition_of(&key, 2) == 1 {
            there = Some(key);
        }
    }
    there.expect("partition 1 holds a hash")
}

fn asks_of_goods() -> [Ask; 3] {
    let search = pb::SearchRequest {
        index: "goods".to_owned(),
        ..search("*", None)
    };
    let group = pb::AggregateGroupBy {
        fields: vec!["brand".to_owned()],
        reducers: vec![pb::AggregateReducer {
            function: "COUNT".to_owned(),
            args: Vec::new(),
            alias: "n".to_owned(),
        }],
    };
    let groups = pb::AggregateRequest {
        index: "goods".to_owned(),
        steps: vec![pb::AggregateStep {
            kind: Some(pb::aggregate_step::Kind::GroupBy(group)),
        }],
        ..aggregation("*", None)
    };
    [
        Ask::Search(search),
        Ask::Aggregate(groups.clone()),
        Ask::Cursor(groups),
    ]
}

/// `answer` with its documents by key: an index change may give equal ones another order.
fn by_key(mut answer: Answer) -> Answer {
    if let Answer::Search(found) = &mut answer {
        found.documents.sort_by(|a, b| a.key.cmp(&b.key));
    }
    answer
}

#[test]
fn a_time_limit_is_not_an_unreachable_partition() {
    runtime(THREADS).block_on(async {
        let Fronted {
            pods,
            master,
            replica,
        } = fronted().await;
        let key = goods(&pods).await;
        let mut client = typed(&pods[0]).await;
        let mut whole = Vec::new();
        for ask in asks_of_goods() {
            whole.push(by_key(ask.run(&mut client, None).await.unwrap()));
        }
        master.take();
        replica.take();
        master.take_looks();
        let limit = Duration::from_millis(300);

        // The partition is there, and waits for an index change: it ends at the limit by itself.
        let channel = raw::channel(pods[1].grpc).await;
        let change = Altering::start_reading(&pods[1], &channel, &key).await;
        for ask in asks_of_goods() {
            passes(&mut client, &ask, limit).await;
            assert!(!master.take().is_empty(), "partition 1 was not asked");
        }
        assert!(change.runs());
        change.finish().await;
        // The partition says nothing at all: the pod asked ends the call.
        master.set(Way::Silent);
        for ask in asks_of_goods() {
            passes(&mut client, &ask, limit).await;
            assert!(!master.take().is_empty(), "partition 1 was not asked");
        }
        master.set(Way::Pass);
        for (ask, whole) in asks_of_goods().iter().zip(&whole) {
            let answer = ask.limited(Some(60_000)).run(&mut client, None).await;
            assert!(&by_key(answer.unwrap()) == whole, "another answer: {ask:?}");
            assert!(!master.take().is_empty(), "partition 1 was not asked");
        }
        let others = replica.take();
        assert!(others.is_empty(), "another pod was asked: {others:?}");
        let looks = master.take_looks() + replica.take_looks();
        assert_eq!(looks, 0, "the pod was held for broken");
    });
}

/// What the pod answers when another one asks it for `args`, with the time left if given.
async fn part(pod: &Pod, args: &[Vec<u8>], left: Option<Duration>) -> Result<Kind, Status> {
    let client = InternalClient::new(raw::channel(pod.grpc).await);
    let mut request = tonic::Request::new(pb::ForwardRequest {
        args: args.to_vec(),
    });
    if let Some(left) = left {
        let left = left.as_micros().to_string().parse().unwrap();
        request.metadata_mut().insert(TIME_LEFT, left);
    }
    let reply = client
        .max_decoding_message_size(256 << 20)
        .forward(request)
        .await?;
    Ok(reply.into_inner().kind.unwrap())
}

/// The last call for `name` among `asked`.
fn last<'a>(asked: &'a [Asked], name: &str) -> &'a Asked {
    let found = asked.iter().rev().find(|asked| asked.name() == name);
    found.unwrap_or_else(|| panic!("nobody asked for {name}"))
}

#[test]
fn query_limits_are_compatible_across_versions() {
    runtime(THREADS).block_on(async {
        let Fronted { pods, master, .. } = fronted().await;
        seed(&pods[0]).await;
        let mut client = typed(&pods[0]).await;
        let asks = [
            (Ask::Search(search(&slow_query(40), None)), "FT._PARTS"),
            (Ask::Aggregate(aggregation("*", None)), "FT._APARTS"),
        ];
        for (ask, command) in &asks {
            let (answer, whole) = ask.whole(&mut client).await;

            // A pod that gets no time left answers the whole query, whatever its words say.
            master.take();
            let limited = ask.limited(Some(600_000));
            limited.run(&mut client, None).await.unwrap();
            let asked = master.take();
            let mut args = last(&asked, command).args.clone();
            let word = args.iter().position(|word| word == b"TIMEOUT");
            let word = word.expect("the words of a query stay as they are");
            assert_eq!(args[word + 1], b"600000");
            let start = Instant::now();
            let full = part(&pods[1], &args, None).await.unwrap();
            let alone = start.elapsed();
            assert!(matches!(full, Kind::Bulk(_)), "{command}: {full:?}");
            args[word + 1] = b"1".to_vec();
            let same = part(&pods[1], &args, None).await.unwrap();
            assert!(same == full, "{command}: it obeyed the word of the query");

            // One that gets it stops by it, and only by it.
            let same = part(&pods[1], &args, Some(Duration::from_secs(600))).await;
            assert!(
                same.unwrap() == full,
                "{command}: it obeyed the word of the query"
            );
            let start = Instant::now();
            match part(&pods[1], &args, Some(alone / 8)).await {
                Ok(Kind::Error(text)) => {
                    let text = String::from_utf8_lossy(&text);
                    assert!(text.starts_with("TIMEOUT "), "{command}: {text}");
                }
                Ok(_) => panic!("{command}: a part, though its time had passed"),
                Err(status) => assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}"),
            }
            until_idle(THREADS).await;
            let took = start.elapsed();
            assert!(took < alone * 2 / 3, "{command}: {took:?} of {alone:?}");

            // An earlier pod ignores the time left: the call still ends, and a generous limit is kept.
            master.set(Way::Earlier);
            let same = ask.limited(Some(600_000)).run(&mut client, None).await;
            assert!(same.unwrap() == answer, "{command}: another answer");
            let start = Instant::now();
            passes(&mut client, ask, early(whole)).await;
            let took = start.elapsed();
            assert!(took < whole / 2, "{command}: {took:?} of {whole:?}");
            until_idle(THREADS).await;
            master.set(Way::Pass);
        }
    });
}

/// Each call to another pod carries the time that is left then, and none without a limit.
#[test]
fn the_time_left_is_worked_out_before_each_send() {
    runtime(THREADS).block_on(async {
        let Fronted { pods, master, .. } = fronted().await;
        seed(&pods[0]).await;
        let mut client = typed(&pods[0]).await;
        let ask = Ask::Search(search("common", None));
        master.take();
        ask.run(&mut client, None).await.unwrap();
        for asked in master.take() {
            assert_eq!(asked.left, None, "{}", asked.name());
        }
        let pause = Duration::from_millis(200);
        master.set(Way::Late(pause));
        for (own, client_deadline) in [
            (Some(60_000), None),
            (None, Some(Duration::from_secs(60))),
            (Some(600_000), Some(Duration::from_secs(60))),
        ] {
            let limited = ask.limited(own);
            limited.run(&mut client, client_deadline).await.unwrap();
            let asked = master.take();
            let left = |name| last(&asked, name).micros().expect("no time left was sent");
            let (statistics, parts) = (left("FT._STATS"), left("FT._PARTS"));
            assert!(statistics <= 60_000_000, "{statistics}");
            let pause = u64::try_from(pause.as_micros()).unwrap();
            assert!(parts + pause <= statistics, "{parts} after {statistics}");
            assert!(parts > 20_000_000, "{parts}");
        }
    });
}

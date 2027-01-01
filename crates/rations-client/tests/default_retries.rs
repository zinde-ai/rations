//! How often, and for how long, the client tries a call again, seen by a server that counts the requests.

use std::convert::Infallible;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rations_client::{Client, ClientConfig, Error, RetryPolicy};
use rations_proto::NOT_STARTED;
use tonic::body::Body;
use tonic::codegen::{http, BoxFuture, Context, Poll, Service};
use tonic::server::NamedService;
use tonic::transport::server::TcpIncoming;
use tonic::{Code, Status};

const WHY: &str = "partition 7 has no master right now";

/// What the server does with a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answer {
    /// `UNAVAILABLE` at once.
    Unavailable,
    /// `UNAVAILABLE` at once, and the pod says that it did not start the call.
    NotStarted,
    /// `UNAVAILABLE` at once for so many requests, and then no answer at all.
    SilentAfter(u32),
}

/// A server that fails every call and counts the requests.
#[derive(Clone)]
struct Failing {
    requests: Arc<AtomicU32>,
    answer: Answer,
}

impl NamedService for Failing {
    const NAME: &'static str = "rations.v1.Rations";
}

impl Service<http::Request<Body>> for Failing {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Infallible>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _: http::Request<Body>) -> Self::Future {
        let before = self.requests.fetch_add(1, Ordering::SeqCst);
        let answer = self.answer;
        Box::pin(async move {
            let mut status = Status::unavailable(WHY);
            match answer {
                Answer::SilentAfter(count) if before >= count => std::future::pending().await,
                Answer::NotStarted => {
                    let yes = "true".parse().unwrap();
                    status.metadata_mut().insert(NOT_STARTED, yes);
                }
                _ => {}
            }
            Ok(status.into_http())
        })
    }
}

/// The calls that the tests make.
#[derive(Clone, Copy, Debug)]
enum Call {
    Read,
    Write,
    Increment,
    SuggestIncrement,
}

/// How a call ended.
struct Ended {
    error: Error,
    took: Duration,
    requests: u32,
}

/// Makes `call` on a server of its own, with the default settings that `set` changes.
async fn fail(call: Call, answer: Answer, set: fn(ClientConfig) -> ClientConfig) -> Ended {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let requests = Arc::new(AtomicU32::new(0));
    let server = Failing {
        requests: Arc::clone(&requests),
        answer,
    };
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(server)
            .serve_with_incoming(TcpIncoming::from(listener)),
    );
    let config = set(ClientConfig::new([addr]));
    let client = Client::connect(config).await.unwrap();
    let start = Instant::now();
    let result = match call {
        Call::Read => client.hash_get("k", "f").await.map(drop),
        Call::Write => client.hash_set("k", &[("f", b"v")]).await.map(drop),
        Call::Increment => client.hash_increment("k", "n", 1).await.map(drop),
        Call::SuggestIncrement => client
            .suggest_add("d", "shoes", 1.0, true, None)
            .await
            .map(drop),
    };
    Ended {
        error: result.unwrap_err(),
        took: start.elapsed(),
        requests: requests.load(Ordering::SeqCst),
    }
}

/// Checks a call that used up the default tries.
fn outlasted_a_failover(call: Call, ended: &Ended) {
    let Ended {
        error,
        took,
        requests,
    } = ended;
    assert_eq!(error.code(), Code::Unavailable, "{call:?}: {error}");
    assert!(error.message().contains(WHY), "{call:?}: {error}");
    assert_eq!(*requests, 20, "{call:?} in {took:?}");
    assert!(*took >= Duration::from_secs(4), "{call:?} took {took:?}");
    assert!(*took < Duration::from_secs(10), "{call:?} took {took:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_default_retries_outlast_a_failover() {
    let (read, write) = tokio::join!(
        fail(Call::Read, Answer::Unavailable, |c| c),
        fail(Call::Write, Answer::Unavailable, |c| c),
    );
    outlasted_a_failover(Call::Read, &read);
    outlasted_a_failover(Call::Write, &write);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn by_default_a_call_that_counts_is_repeated_only_if_it_was_not_started() {
    for call in [Call::Increment, Call::SuggestIncrement] {
        let ended = fail(call, Answer::Unavailable, |c| c).await;
        assert_eq!(ended.error.code(), Code::Unavailable, "{call:?}");
        assert_eq!(ended.requests, 1, "{call:?}");
    }
    let (increment, suggest) = tokio::join!(
        fail(Call::Increment, Answer::NotStarted, |c| c),
        fail(Call::SuggestIncrement, Answer::NotStarted, |c| c),
    );
    outlasted_a_failover(Call::Increment, &increment);
    outlasted_a_failover(Call::SuggestIncrement, &suggest);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_out_of_time_says_why_its_last_try_failed() {
    // The limit passes in a wait between two tries, or during a try that gets no answer.
    for answer in [Answer::Unavailable, Answer::SilentAfter(3)] {
        for call in [Call::Read, Call::Write] {
            let limit = |c: ClientConfig| c.timeout(Duration::from_millis(500));
            let Ended { error, took, .. } = fail(call, answer, limit).await;
            let what = format!("{call:?}, {answer:?}: {error} after {took:?}");
            assert_eq!(error.code(), Code::DeadlineExceeded, "{what}");
            assert!(error.message().contains(WHY), "{what}");
            assert!(took >= Duration::from_millis(450), "{what}");
            assert!(took < Duration::from_millis(1500), "{what}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_app_chooses_the_number_of_tries() {
    for call in [Call::Read, Call::Write] {
        let once = fail(call, Answer::Unavailable, |c| {
            c.retry(RetryPolicy {
                max_attempts: 1,
                ..RetryPolicy::default()
            })
        });
        let once = once.await;
        assert_eq!(once.error.code(), Code::Unavailable, "{call:?}");
        assert_eq!(once.requests, 1, "{call:?}");
        assert!(once.took < Duration::from_secs(1), "{call:?}");
        let four = fail(call, Answer::Unavailable, |c| {
            c.retry(RetryPolicy {
                max_attempts: 4,
                ..RetryPolicy::default()
            })
        });
        let four = four.await;
        assert_eq!(four.error.code(), Code::Unavailable, "{call:?}");
        assert_eq!(four.requests, 4, "{call:?}");
    }
}

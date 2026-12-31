//! Holds back the answers of a pod that writes its final snapshot: a service around the gRPC
//! services of [`serve`](crate::serve).
//!
//! Connections outlive the server when a stop cuts them off, and their calls run on until the
//! process ends. What such a call writes may be missing in the final snapshot. So from
//! [`Node::close`] on no call succeeds any more: its client gets no answer, and then a broken
//! connection, as from a pod that was killed. A refusal is still sent.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::task::{Context, Poll};

use tonic::body::Body;
use tonic::codegen::{http, BoxFuture, Service};
use tonic::Code;

use crate::call_times::code_in;
use crate::Node;

/// Passes the calls to `S` on, and their answers back until the node is closed.
#[derive(Clone, Debug)]
pub(crate) struct UntilClosed<S> {
    inner: S,
    node: Arc<Node>,
}

impl<S> UntilClosed<S> {
    pub(crate) fn new(inner: S, node: Arc<Node>) -> Self {
        Self { inner, node }
    }
}

impl<S> Service<http::Request<Body>> for UntilClosed<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>>,
    S::Future: Send + 'static,
    S::Error: 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = BoxFuture<S::Response, S::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let node = Arc::clone(&self.node);
        let reply = self.inner.call(request);
        Box::pin(async move {
            let reply = reply.await?;
            // Asked after the call has written: if the node is not closed yet, the final snapshot
            // begins later and has it. A call that failed has its status in the headers.
            let failed = code_in(reply.headers()).is_some_and(|code| code != Code::Ok);
            if !failed && node.closed.load(Ordering::SeqCst) {
                drop(reply);
                return std::future::pending().await;
            }
            Ok(reply)
        })
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rations::db::{Config, Database};
    use tonic::Status;

    use super::*;

    /// Refuses `/refused` and answers everything else.
    struct Answers;

    impl Service<http::Request<Body>> for Answers {
        type Response = http::Response<Body>;
        type Error = std::convert::Infallible;
        type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: http::Request<Body>) -> Self::Future {
            std::future::ready(Ok(match request.uri().path() {
                "/refused" => Status::unavailable("no").into_http(),
                _ => http::Response::new(Body::empty()),
            }))
        }
    }

    #[tokio::test]
    async fn once_closed_a_call_can_fail_but_not_succeed() {
        let node = Arc::new(Node::new(Database::new(Config::default()), "a"));
        let mut service = UntilClosed::new(Answers, Arc::clone(&node));
        let mut ask = |path: &str| {
            let request = http::Request::builder().uri(path).body(Body::empty());
            let reply = service.call(request.unwrap());
            tokio::time::timeout(Duration::from_millis(100), reply)
        };
        assert!(ask("/ok").await.is_ok());
        // Under way when the node closes.
        let late = ask("/ok");
        node.close();
        assert!(late.await.is_err(), "a success was sent");
        let refused = ask("/refused").await.expect("no answer").unwrap();
        assert_eq!(code_in(refused.headers()), Some(Code::Unavailable));
    }
}

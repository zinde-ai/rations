//! Refuses calls of clients while too many are running on this pod: a service around the gRPC services
//! of [`serve`](crate::serve).
//!
//! Each call that runs takes memory, and the number of connections has no limit. A call counts from its
//! headers until the body of its reply has ended or was dropped, and until the work that it handed to
//! the blocking pool has ended ([`Place`]): that work runs on when the client gives up, as does a
//! write of several steps ([`finish`]). A large reply is handed over in
//! pieces as the client reads it, so a client that stops reading keeps its place. A call above the
//! limit is refused before its body is read, so nothing was done. Only the services that apps call
//! count, on the pod that the client asked: a refusal of a call that a pod passes on would fail one
//! that was let in already, and `Admin`, health and replication must work on a busy pod.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use futures::future::Either;
use http_body::{Frame, SizeHint};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::body::Body;
use tonic::codegen::{http, BoxFuture, Bytes, Service};
use tonic::Status;

use crate::call_times::code_in;
use crate::router::FORWARDED;

/// The services whose calls count, as their paths begin.
const COUNTED: [&str; 2] = ["/rations.v1.Data/", "/rations.v1.Rations/"];

/// The most bytes of a reply that are handed over at once. The connection takes a frame of any size
/// as soon as the client has room for one byte, and asks for the end of the reply right after it.
const PIECE: usize = 64 << 10;

tokio::task_local! {
    /// The place of the call whose future is being polled.
    static PLACE: Place;
}

/// A call's place under the limit, free when the last clone is dropped. Whatever runs on for the
/// call after its future is dropped keeps one. Empty for what does not count.
#[derive(Clone, Debug, Default)]
pub(crate) struct Place {
    _permit: Option<Arc<OwnedSemaphorePermit>>,
}

impl Place {
    /// The place of the call that this is run for; empty outside a counted call.
    pub(crate) fn current() -> Self {
        PLACE.try_with(Self::clone).unwrap_or_default()
    }
}

/// `work` for a task of its own that keeps the place of the call it is for until it ends.
pub(crate) fn in_place<F: Future>(work: F) -> impl Future<Output = F::Output> {
    PLACE.scope(Place::current(), work)
}

/// Runs a write of several steps to its end, also when the call that asked for it is given up: a
/// future that is dropped with its call would take the steps that are left with it. Keeps the call's
/// place until then.
pub(crate) async fn finish<F>(write: F) -> Result<F::Output, Status>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    tokio::spawn(in_place(write))
        .await
        .map_err(|e| Status::internal(format!("server task failed: {e}")))
}

/// Passes at most so many counted calls at once on to `S`; without a limit all of them.
#[derive(Clone, Debug)]
pub(crate) struct CallLimit<S> {
    inner: S,
    limit: Option<Limit>,
}

#[derive(Clone, Debug)]
struct Limit {
    places: Arc<Semaphore>,
    max: u32,
}

impl<S> CallLimit<S> {
    /// At most `max` calls at once; 0: no limit.
    pub(crate) fn new(inner: S, max: u32) -> Self {
        let limit = (max > 0).then(|| Limit {
            places: Arc::new(Semaphore::new(max as usize)),
            max,
        });
        Self { inner, limit }
    }
}

/// Whether the call is one that a client made, of a service that counts.
fn counts(request: &http::Request<Body>) -> bool {
    let path = request.uri().path();
    COUNTED.iter().any(|service| path.starts_with(service))
        && !request.headers().contains_key(FORWARDED)
}

impl<S> Service<http::Request<Body>> for CallLimit<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>>,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Either<S::Future, BoxFuture<S::Response, S::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let Some(limit) = self.limit.as_ref().filter(|_| counts(&request)) else {
            return Either::Left(self.inner.call(request));
        };
        let Ok(permit) = Arc::clone(&limit.places).try_acquire_owned() else {
            let refusal = Status::resource_exhausted(format!(
                "too many calls at once on this pod (at most {}); nothing was done, retry later",
                limit.max
            ));
            return Either::Right(Box::pin(async move { Ok(refusal.into_http()) }));
        };
        let place = Place {
            _permit: Some(Arc::new(permit)),
        };
        let reply = PLACE.scope(place.clone(), self.inner.call(request));
        Either::Right(Box::pin(async move {
            let reply = reply.await?;
            // The status is in the headers: nothing more is sent.
            if code_in(reply.headers()).is_some() {
                return Ok(reply);
            }
            Ok(reply.map(|body| {
                Body::new(Held {
                    body,
                    rest: Bytes::new(),
                    place: Some(place),
                })
            }))
        }))
    }
}

/// The body of a reply, which holds its call's place until it ends or is dropped. A data frame
/// larger than [`PIECE`] is passed on in pieces, without a copy.
#[derive(Debug)]
struct Held {
    body: Body,
    /// What is left of the frame that is passed on in pieces.
    rest: Bytes,
    place: Option<Place>,
}

impl http_body::Body for Held {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        if self.rest.is_empty() {
            let frame = match ready!(Pin::new(&mut self.body).poll_frame(cx)) {
                Some(Ok(frame)) => frame.into_data(),
                end => {
                    self.place = None;
                    return Poll::Ready(end);
                }
            };
            match frame {
                Ok(data) if data.len() > PIECE => self.rest = data,
                Ok(data) => return Poll::Ready(Some(Ok(Frame::data(data)))),
                Err(trailers) => {
                    // Before the client hears of the end, so that its next call finds the place free.
                    self.place = None;
                    return Poll::Ready(Some(Ok(trailers)));
                }
            }
        }
        let piece = self.rest.len().min(PIECE);
        let piece = self.rest.split_to(piece);
        Poll::Ready(Some(Ok(Frame::data(piece))))
    }

    fn is_end_stream(&self) -> bool {
        self.rest.is_empty() && self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        let (body, rest) = (self.body.size_hint(), self.rest.len() as u64);
        let mut hint = SizeHint::new();
        hint.set_lower(body.lower().saturating_add(rest));
        if let Some(upper) = body.upper() {
            hint.set_upper(upper.saturating_add(rest));
        }
        hint
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::convert::Infallible;
    use std::future::{poll_fn, ready, Ready};

    use http_body::Body as _;

    use super::*;

    type Frames = VecDeque<Result<Frame<Bytes>, Status>>;

    /// A body of these frames.
    struct Reply(Frames);

    impl http_body::Body for Reply {
        type Data = Bytes;
        type Error = Status;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
            Poll::Ready(self.0.pop_front())
        }

        fn is_end_stream(&self) -> bool {
            self.0.is_empty()
        }

        fn size_hint(&self) -> SizeHint {
            let data = self.0.iter().flatten().filter_map(Frame::data_ref);
            SizeHint::with_exact(data.map(|data| data.len() as u64).sum())
        }
    }

    /// Answers every call with a [`Reply`] of the frames that it makes.
    struct Replies(fn() -> Frames);

    impl Service<http::Request<Body>> for Replies {
        type Response = http::Response<Body>;
        type Error = Infallible;
        type Future = Ready<Result<Self::Response, Infallible>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _: http::Request<Body>) -> Self::Future {
            ready(Ok(http::Response::new(Body::new(Reply(self.0())))))
        }
    }

    async fn call(service: &mut CallLimit<Replies>) -> http::Response<Body> {
        let request = http::Request::builder().uri("/rations.v1.Data/Get");
        let reply = service.call(request.body(Body::empty()).unwrap());
        reply.await.unwrap()
    }

    async fn next(body: &mut Body) -> Option<Result<Frame<Bytes>, Status>> {
        poll_fn(|cx| Pin::new(&mut *body).poll_frame(cx)).await
    }

    async fn assert_taken(service: &mut CallLimit<Replies>) {
        assert_eq!(code_in(call(service).await.headers()), None);
    }

    async fn assert_refused(service: &mut CallLimit<Replies>) {
        let refusal = call(service).await;
        assert_eq!(
            code_in(refusal.headers()),
            Some(tonic::Code::ResourceExhausted)
        );
    }

    #[tokio::test]
    async fn a_call_has_its_place_until_its_reply_ends() {
        let mut service = CallLimit::new(
            Replies(|| {
                let data = || Ok(Frame::data(Bytes::from_static(b"row")));
                let trailers = Frame::trailers(http::HeaderMap::new());
                [data(), data(), Ok(trailers)].into()
            }),
            1,
        );
        let mut body = call(&mut service).await.into_body();
        assert_refused(&mut service).await;
        for _ in 0..2 {
            assert!(next(&mut body).await.unwrap().unwrap().is_data());
            assert_refused(&mut service).await;
        }
        assert!(next(&mut body).await.unwrap().unwrap().is_trailers());
        // Its body is still there, but over.
        assert_taken(&mut service).await;

        // Dropped half way.
        let mut half = call(&mut service).await.into_body();
        assert!(next(&mut half).await.unwrap().unwrap().is_data());
        assert_refused(&mut service).await;
        drop(half);
        assert_taken(&mut service).await;

        // It fails half way.
        let mut service = CallLimit::new(
            Replies(|| {
                let data = Frame::data(Bytes::from_static(b"row"));
                [Ok(data), Err(Status::internal("broken"))].into()
            }),
            1,
        );
        let mut fails = call(&mut service).await.into_body();
        assert!(next(&mut fails).await.unwrap().unwrap().is_data());
        assert_refused(&mut service).await;
        assert_eq!(
            next(&mut fails).await.unwrap().unwrap_err().message(),
            "broken"
        );
        assert_taken(&mut service).await;
    }

    #[tokio::test]
    async fn a_large_frame_is_handed_over_in_pieces() {
        static LARGE: [u8; 2 * PIECE + 5] = [7; 2 * PIECE + 5];
        // The body ends with its data: without trailers.
        let mut service = CallLimit::new(
            Replies(|| {
                let frames = [&LARGE[..PIECE], &LARGE[..]];
                let frames = frames.map(|data| Ok(Frame::data(Bytes::from_static(data))));
                frames.into()
            }),
            1,
        );
        let mut body = call(&mut service).await.into_body();
        let mut left = (LARGE.len() + PIECE) as u64;
        // The first frame is small enough. No piece is a copy.
        for (from, len) in [(0, PIECE), (0, PIECE), (PIECE, PIECE), (2 * PIECE, 5)] {
            assert!(!body.is_end_stream());
            assert_eq!(body.size_hint().exact(), Some(left));
            assert_refused(&mut service).await;
            let piece = next(&mut body).await.unwrap().unwrap().into_data().unwrap();
            assert_eq!((piece.as_ptr(), piece.len()), (LARGE[from..].as_ptr(), len));
            left -= len as u64;
        }
        assert!(body.is_end_stream());
        assert_eq!(body.size_hint().exact(), Some(0));
        assert!(next(&mut body).await.is_none());
        assert_taken(&mut service).await;
    }

    #[test]
    fn only_what_clients_ask_of_data_and_rations_counts() {
        let counted = |path: &str, forwarded: bool| {
            let mut request = http::Request::builder().uri(path);
            if forwarded {
                request = request.header(FORWARDED, "1");
            }
            counts(&request.body(Body::empty()).unwrap())
        };
        assert!(counted("/rations.v1.Data/Get", false));
        assert!(counted("/rations.v1.Rations/Search", false));
        assert!(!counted("/rations.v1.Data/Get", true));
        for path in [
            "/rations.v1.Admin/ClusterStatus",
            "/rations.v1.Internal/Forward",
            "/rations.v1.Replication/Stream",
            "/rations.v1.DataX/Get",
            "/grpc.health.v1.Health/Check",
        ] {
            assert!(!counted(path, false), "{path}");
        }
    }
}

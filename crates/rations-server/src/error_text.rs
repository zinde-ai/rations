//! Keeps the text of an error short enough for its header: a service around the gRPC services of
//! [`serve`](crate::serve) that cuts the `grpc-message` of a reply.
//!
//! An error text repeats names of the request, which may have any length. A client refuses a reply
//! whose headers are larger than its limit, 16 KiB in the Rust client, and then the caller gets
//! neither the code nor the text. The cut is made on the finished reply, so every call has it and
//! no code is chosen from a text that is cut already. Only a call that streams its reply has its
//! error in the trailers instead; those run between pods and are left alone.

use std::task::{Context, Poll};

use futures::future::MapOk;
use futures::TryFutureExt;
use tonic::body::Body;
use tonic::codegen::{http, Service};
use tonic::Status;

/// The most bytes of an error text in its header, where a byte that is not plain ASCII takes three
/// (`%C3`). Clients limit all headers of a reply together, some to 8 KiB.
const MAX_ENCODED: usize = 4096;

/// What stands where the text was cut, as the header holds it: ` [... cut ...] `.
const MARK: &[u8] = b"%20[...%20cut%20...]%20";

/// Cuts the error texts of the replies of `S`.
#[derive(Clone, Debug)]
pub(crate) struct ShortErrors<S> {
    inner: S,
}

impl<S> ShortErrors<S> {
    pub(crate) fn new(inner: S) -> Self {
        Self { inner }
    }
}

impl<S> Service<http::Request<Body>> for ShortErrors<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = MapOk<S::Future, fn(S::Response) -> S::Response>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        self.inner.call(request).map_ok(shorten)
    }
}

/// The reply with its error text, if it has one, cut to [`MAX_ENCODED`] bytes.
fn shorten(mut reply: http::Response<Body>) -> http::Response<Body> {
    if let Some(text) = reply.headers_mut().get_mut(Status::GRPC_MESSAGE) {
        let short = cut(text.as_bytes()).map(|short| http::HeaderValue::from_bytes(&short));
        if let Some(Ok(short)) = short {
            *text = short;
        }
    }
    reply
}

/// A percent-encoded text without its middle, or `None` if it is short enough. Both ends stay,
/// because what is wrong stands before the name in some texts and after it in others.
fn cut(encoded: &[u8]) -> Option<Vec<u8>> {
    if encoded.len() <= MAX_ENCODED {
        return None;
    }
    let keep = (MAX_ENCODED - MARK.len()) / 2;
    let mut head = keep;
    while !starts_character(encoded, head) {
        head -= 1;
    }
    let mut tail = encoded.len() - keep;
    while !starts_character(encoded, tail) {
        tail += 1;
    }
    Some([&encoded[..head], MARK, &encoded[tail..]].concat())
}

/// Whether a character of the encoded text starts at `at`, or the text begins or ends there: not
/// inside an encoded byte (`%C3`), and not at one that continues a UTF-8 character (`%80` to `%BF`).
fn starts_character(encoded: &[u8], at: usize) -> bool {
    if at == 0 || at >= encoded.len() {
        return true;
    }
    let inside = encoded[at.saturating_sub(2)..at].contains(&b'%');
    let continues = encoded[at] == b'%'
        && matches!(
            encoded.get(at + 1),
            Some(b'8' | b'9' | b'A' | b'B' | b'a' | b'b')
        );
    !inside && !continues
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::Code;

    /// The status a client reads from the reply for `text`, and the length of its header.
    fn received(text: &str) -> (Status, usize) {
        let mut sent = Status::not_found(text);
        sent.metadata_mut().insert("kept", "yes".parse().unwrap());
        let reply = shorten(sent.into_http());
        let length = reply.headers()[Status::GRPC_MESSAGE].len();
        (Status::from_header_map(reply.headers()).unwrap(), length)
    }

    #[test]
    fn a_text_that_fits_is_not_cut() {
        for text in [
            "No such index ix".to_owned(),
            "n".repeat(MAX_ENCODED),
            "é".repeat(MAX_ENCODED / 6),
        ] {
            assert_eq!(received(&text).0.message(), text);
        }
        assert_ne!(
            received(&"n".repeat(MAX_ENCODED + 1)).0.message().len(),
            MAX_ENCODED + 1
        );
    }

    /// Characters of one to four bytes, those that are encoded and those that are not, at every
    /// offset from the cut.
    #[test]
    fn a_long_text_keeps_its_ends_and_whole_characters() {
        for name in ["n", "%", " ", "é", "字", "🙂", "a字", "é🙂%"] {
            for shift in 0..12 {
                let start = format!("No such index {}", "x".repeat(shift));
                let text = format!("{start}{}: gone", name.repeat(30_000));
                let (status, length) = received(&text);
                assert_eq!(status.code(), Code::NotFound);
                assert_eq!(status.metadata().get("kept").unwrap(), "yes");
                assert!(length <= MAX_ENCODED, "{name} {shift}: {length}");
                assert!(length > MAX_ENCODED - 32, "{name} {shift}: {length}");
                let (head, tail) = status.message().split_once(" [... cut ...] ").unwrap();
                assert!(head.starts_with(&start) && text.starts_with(head), "{head}");
                assert!(tail.ends_with(": gone") && text.ends_with(tail), "{tail}");
            }
        }
    }
}

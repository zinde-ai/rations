//! The gRPC API of rations, version 1: the messages and services of
//! `proto/rations/v1/rations.proto`, generated at build time with a vendored `protoc`.
//!
//! The server (`rations-server`) implements the services and the clients (`rations-client`)
//! call them. Read the proto file for the status codes and the guarantees of each call.

/// The size of `message` on the wire in bytes, to compare with a limit on the size of a message.
///
/// ```
/// use rations_proto::{encoded_len, pb};
///
/// let request = pb::ListKeysRequest { pattern: "item:*".to_owned() };
/// // One byte for the field, one for the length, six for the text.
/// assert_eq!(encoded_len(&request), 8);
/// ```
pub fn encoded_len(message: &impl prost::Message) -> usize {
    message.encoded_len()
}

/// The metadata key of an `UNAVAILABLE` whose call was certainly not started: any call may be sent
/// to another pod then, also one that must not run twice. Only a pod that is loading its snapshot
/// sends it. The value has no meaning.
///
/// ```
/// let mut status = tonic::Status::unavailable("loading");
/// status.metadata_mut().insert(rations_proto::NOT_STARTED, "true".parse().unwrap());
/// assert!(status.metadata().contains_key(rations_proto::NOT_STARTED));
/// ```
pub const NOT_STARTED: &str = "rations-not-started";

/// The metadata key of a `DEADLINE_EXCEEDED` with which the server ended a query at its time limit. The
/// value says which limit passed: [`TIME_LIMIT_QUERY`] or [`TIME_LIMIT_CLIENT`]. Without the key, a pod
/// did not answer in time.
pub const TIME_LIMIT: &str = "rations-time-limit";
/// The value of [`TIME_LIMIT`] for the `timeout_ms` of the query.
pub const TIME_LIMIT_QUERY: &str = "timeout_ms";
/// The value of [`TIME_LIMIT`] for the deadline of the client's call.
pub const TIME_LIMIT_CLIENT: &str = "client_deadline";

/// Generated protobuf messages and gRPC services of `rations.v1`.
// Generated code does not carry doc comments for every item and is not ours to lint.
#[allow(missing_docs, clippy::all)]
pub mod pb {
    tonic::include_proto!("rations.v1");
}

#[cfg(test)]
mod tests {
    /// The Go client has the key as a constant of its own.
    #[test]
    fn the_proto_file_and_the_go_client_name_the_same_keys() {
        let key = super::NOT_STARTED;
        assert!(include_str!("../proto/rations/v1/rations.proto").contains(key));
        let go = concat!(env!("CARGO_MANIFEST_DIR"), "/../../go/client/config.go");
        let go = std::fs::read_to_string(go).unwrap();
        assert!(go.contains(&format!("notStartedKey = \"{key}\"")));
        let (limit, query) = (super::TIME_LIMIT, super::TIME_LIMIT_QUERY);
        for text in [limit, query, super::TIME_LIMIT_CLIENT] {
            assert!(include_str!("../proto/rations/v1/rations.proto").contains(text));
        }
        assert!(go.contains(&format!("timeLimitKey = \"{limit}\"")));
        assert!(go.contains(&format!("timeLimitQuery = \"{query}\"")));
    }
}

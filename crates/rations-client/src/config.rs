//! How a client finds the pods and how it retries.

use std::time::Duration;

/// How often a failed call is tried again, and how long it waits between tries.
///
/// The default is 20 tries, with a first wait of 50 ms that doubles up to 500 ms. Each wait is shortened by
/// up to half at random, so they add up to 4 to 8 seconds, longer than a failover takes. The
/// [timeout](ClientConfig::timeout) of the call still covers all of it. Set fewer tries for a quick error:
///
/// ```
/// use rations_client::{ClientConfig, RetryPolicy};
///
/// // At most 0.35 seconds of waiting between the tries.
/// let retry = RetryPolicy { max_attempts: 4, ..RetryPolicy::default() };
/// let config = ClientConfig::new(["rations-headless.default.svc:50051"]).retry(retry);
/// assert_eq!(config.retry.max_attempts, 4);
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetryPolicy {
    /// The most tries of one call, the first included (1 means no retry).
    pub max_attempts: u32,
    /// The wait before the second try; it doubles for each later one.
    pub base_delay: Duration,
    /// The longest wait between two tries.
    pub max_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> RetryPolicy {
        RetryPolicy {
            max_attempts: 20,
            base_delay: Duration::from_millis(50),
            max_delay: Duration::from_millis(500),
        }
    }
}

/// What a [`Client`](crate::Client) needs to find the server pods and talk to them.
///
/// ```
/// use std::time::Duration;
/// use rations_client::ClientConfig;
///
/// // A headless Service: its name resolves to the address of every ready pod.
/// let config = ClientConfig::new(["rations-headless.default.svc:50051"])
///     .timeout(Duration::from_secs(5));
/// assert_eq!(config.endpoints, ["rations-headless.default.svc:50051"]);
/// ```
#[derive(Clone, Debug)]
pub struct ClientConfig {
    /// `host:port` names or addresses; each name is resolved to every address it has, and
    /// every address is a pod. A headless Service gives one address for each ready pod; a
    /// Service with a cluster IP gives one address (any pod answers any call).
    pub endpoints: Vec<String>,
    /// How long one call may take, retries included; then it fails with `DEADLINE_EXCEEDED`.
    /// `hash_set_many` may send several requests, and each of them may take that long.
    pub timeout: Duration,
    /// How long opening a connection may take.
    pub connect_timeout: Duration,
    /// Retries of a failed call.
    pub retry: RetryPolicy,
    /// How often the endpoint names are resolved again, so pods that came and went are found.
    pub refresh_interval: Duration,
    /// For how long a pod that failed is set aside while others are available.
    pub down_for: Duration,
    /// The largest reply accepted, in bytes (gRPC's own limit is 4 MiB).
    pub max_message_bytes: usize,
}

impl ClientConfig {
    /// A configuration with the defaults for these endpoints.
    pub fn new<I, S>(endpoints: I) -> ClientConfig
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        ClientConfig {
            endpoints: endpoints.into_iter().map(Into::into).collect(),
            timeout: Duration::from_secs(10),
            connect_timeout: Duration::from_secs(3),
            retry: RetryPolicy::default(),
            refresh_interval: Duration::from_secs(30),
            down_for: Duration::from_secs(2),
            max_message_bytes: 256 << 20,
        }
    }

    /// Sets how long one call may take, retries included.
    #[must_use]
    pub fn timeout(mut self, timeout: Duration) -> ClientConfig {
        self.timeout = timeout;
        self
    }

    /// Sets the retry policy.
    #[must_use]
    pub fn retry(mut self, retry: RetryPolicy) -> ClientConfig {
        self.retry = retry;
        self
    }

    /// Sets how often the endpoint names are resolved again.
    #[must_use]
    pub fn refresh_interval(mut self, every: Duration) -> ClientConfig {
        self.refresh_interval = every;
        self
    }

    /// Sets for how long a failed pod is set aside.
    #[must_use]
    pub fn down_for(mut self, down_for: Duration) -> ClientConfig {
        self.down_for = down_for;
        self
    }
}

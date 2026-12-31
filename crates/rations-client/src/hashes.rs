//! Hashes, keys and expiry: `hash_set`, `hash_get`, … `delete`, `list_keys`, `expire`, `ttl`.
//! They have the names and arguments of the methods of the embedded library
//! (`rations::engine::Rations`), and are `async`.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rations_proto::pb;

use crate::client::{Client, Kind};
use crate::error::{Error, Result};

/// The fields of a hash: names and values.
pub type Fields = Vec<(String, Vec<u8>)>;

/// A hash to write with [`Client::hash_set_many`]: its key and the fields to set.
pub type HashEntry<'a> = (&'a str, &'a [(&'a str, &'a [u8])]);

/// The outcome of [`Client::hash_set_many`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HashSetManyReport {
    /// How many entries were written. A key repeated in the call counts each time.
    pub written: usize,
    /// How many fields were new, over all the entries written. A call that was tried again
    /// after a failure does not count the fields its first try had set.
    pub new_fields: usize,
    /// The entries that were not written, in input order, each with its key and the reason.
    pub rejected: Vec<(String, String)>,
}

/// The most bytes of hashes that [`Client::hash_set_many`] puts in one request, well under the
/// server's limit of 4 MiB for a message.
const MANY_BYTES: usize = 3 << 20;

/// The size of an entry in a request, or a little more: a part of a message takes its bytes, its
/// length (up to 5 bytes) and a tag.
fn entry_bytes((key, pairs): &HashEntry<'_>) -> usize {
    const PART: usize = 6;
    pairs
        .iter()
        .map(|(name, value)| name.len() + value.len() + 3 * PART)
        .sum::<usize>()
        + key.len()
        + 2 * PART
}

/// How many of the first `entries` go into one request of at most `limit` bytes: at least one.
fn request_len(entries: &[HashEntry<'_>], limit: usize) -> usize {
    let mut size = 0usize;
    entries
        .iter()
        .take_while(|entry| {
            let first = size == 0;
            size = size.saturating_add(entry_bytes(entry));
            first || size <= limit
        })
        .count()
}

fn proto_fields(pairs: &[(&str, &[u8])]) -> Vec<pb::Field> {
    pairs
        .iter()
        .map(|(name, value)| pb::Field {
            name: (*name).to_owned(),
            value: value.to_vec(),
        })
        .collect()
}

fn fields(from: Vec<pb::Field>) -> Fields {
    from.into_iter().map(|f| (f.name, f.value)).collect()
}

/// Whole seconds, rounded up, for a call that takes seconds.
fn seconds(duration: Duration) -> Result<i64> {
    let whole = duration.as_secs() + u64::from(duration.subsec_nanos() > 0);
    i64::try_from(whole)
        .map_err(|_| Error::new(tonic::Code::InvalidArgument, "the time to live is too long"))
}

impl Client {
    /// Sets fields of a hash and returns how many were new.
    pub async fn hash_set(&self, key: &str, pairs: &[(&str, &[u8])]) -> Result<usize> {
        let message = pb::HashSetRequest {
            key: key.to_owned(),
            fields: proto_fields(pairs),
        };
        self.call(Kind::Idempotent, |mut c| {
            let request = message.clone();
            async move { c.hash_set(request).await }
        })
        .await
        .map(|r| r.added as usize)
    }

    /// Sets the fields of many hashes, each entry a key and its fields, with one request to the
    /// server instead of one for each hash. The result is that of [`hash_set`](Self::hash_set) for
    /// each entry in order, so the last value of a repeated key wins, and the hashes are searchable
    /// when it returns.
    ///
    /// An entry that `hash_set` would refuse (for example a value that is not a number for a
    /// numeric field of an index) is left out and listed in
    /// [`rejected`](HashSetManyReport::rejected); the others are written.
    ///
    /// More than about 3 MiB is sent in several requests, one after another. The call is not
    /// atomic: when it fails, some of the entries may have been written. If requests were done
    /// before the one that failed, the error's message says how many entries they had. The call can
    /// be made again, as it sets the same values. A single entry of more than 4 MiB fails with
    /// `OUT_OF_RANGE`.
    ///
    /// ```no_run
    /// # async fn demo(client: rations_client::Client) -> rations_client::Result<()> {
    /// let report = client
    ///     .hash_set_many(&[
    ///         ("item:1", &[("title", b"red shoes"), ("price", b"30")]),
    ///         ("item:2", &[("title", b"blue shoes"), ("price", b"20")]),
    ///     ])
    ///     .await?;
    /// assert_eq!(report.written, 2);
    /// for (key, reason) in &report.rejected {
    ///     eprintln!("{key}: {reason}");
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn hash_set_many(&self, entries: &[HashEntry<'_>]) -> Result<HashSetManyReport> {
        let mut report = HashSetManyReport::default();
        let mut done = 0;
        while done < entries.len() {
            let rest = &entries[done..];
            let part = &rest[..request_len(rest, MANY_BYTES)];
            let message = pb::HashSetManyRequest {
                entries: part
                    .iter()
                    .map(|(key, pairs)| pb::HashEntry {
                        key: (*key).to_owned(),
                        fields: proto_fields(pairs),
                    })
                    .collect(),
            };
            let reply = self
                .call(Kind::Idempotent, |mut c| {
                    let request = message.clone();
                    async move { c.hash_set_many(request).await }
                })
                .await
                .map_err(|error| match done {
                    0 => error,
                    _ => Error::new(
                        error.code(),
                        format!(
                            "{} (the first {done} of {} entries are done, {} of them written)",
                            error.message(),
                            entries.len(),
                            report.written
                        ),
                    ),
                })?;
            report.written += reply.written as usize;
            report.new_fields += reply.new_fields as usize;
            report
                .rejected
                .extend(reply.rejected.into_iter().map(|r| (r.key, r.message)));
            done += part.len();
        }
        Ok(report)
    }

    /// A field's value, `None` if the hash or the field is missing.
    pub async fn hash_get(&self, key: &str, field: &str) -> Result<Option<Vec<u8>>> {
        let message = pb::HashGetRequest {
            key: key.to_owned(),
            field: field.to_owned(),
        };
        self.call(Kind::Read, |mut c| {
            let request = message.clone();
            async move { c.hash_get(request).await }
        })
        .await
        .map(|r| r.found.then_some(r.value))
    }

    /// The values of fields, `None` for each that is missing.
    pub async fn hash_get_many(&self, key: &str, names: &[&str]) -> Result<Vec<Option<Vec<u8>>>> {
        let message = pb::HashGetManyRequest {
            key: key.to_owned(),
            fields: names.iter().map(|n| (*n).to_owned()).collect(),
        };
        self.call(Kind::Read, |mut c| {
            let request = message.clone();
            async move { c.hash_get_many(request).await }
        })
        .await
        .map(|r| {
            r.values
                .into_iter()
                .map(|v| v.found.then_some(v.value))
                .collect()
        })
    }

    /// Every field and value (an unspecified order for an indexed hash).
    pub async fn hash_get_all(&self, key: &str) -> Result<Fields> {
        let message = pb::HashKeyRequest {
            key: key.to_owned(),
        };
        self.call(Kind::Read, |mut c| {
            let request = message.clone();
            async move { c.hash_get_all(request).await }
        })
        .await
        .map(|r| fields(r.fields))
    }

    /// Removes fields and returns how many were there. Removing the last one deletes
    /// the hash.
    pub async fn hash_remove(&self, key: &str, names: &[&str]) -> Result<usize> {
        let message = pb::HashRemoveRequest {
            key: key.to_owned(),
            fields: names.iter().map(|n| (*n).to_owned()).collect(),
        };
        self.call(Kind::Idempotent, |mut c| {
            let request = message.clone();
            async move { c.hash_remove(request).await }
        })
        .await
        .map(|r| r.removed as usize)
    }

    /// Sets a field only if it is missing; whether it was set.
    pub async fn hash_set_if_absent(&self, key: &str, field: &str, value: &[u8]) -> Result<bool> {
        let message = pb::HashFieldValueRequest {
            key: key.to_owned(),
            field: field.to_owned(),
            value: value.to_vec(),
        };
        self.call(Kind::Once, |mut c| {
            let request = message.clone();
            async move { c.hash_set_if_absent(request).await }
        })
        .await
        .map(|r| r.set)
    }

    /// Whether the hash has the field.
    pub async fn hash_has(&self, key: &str, field: &str) -> Result<bool> {
        let message = pb::HashFieldRequest {
            key: key.to_owned(),
            field: field.to_owned(),
        };
        self.call(Kind::Read, |mut c| {
            let request = message.clone();
            async move { c.hash_has(request).await }
        })
        .await
        .map(|r| r.exists)
    }

    /// How many fields the hash has.
    pub async fn hash_len(&self, key: &str) -> Result<usize> {
        let message = pb::HashKeyRequest {
            key: key.to_owned(),
        };
        self.call(Kind::Read, |mut c| {
            let request = message.clone();
            async move { c.hash_len(request).await }
        })
        .await
        .map(|r| r.len as usize)
    }

    /// The field names.
    pub async fn hash_field_names(&self, key: &str) -> Result<Vec<String>> {
        let message = pb::HashKeyRequest {
            key: key.to_owned(),
        };
        self.call(Kind::Read, |mut c| {
            let request = message.clone();
            async move { c.hash_field_names(request).await }
        })
        .await
        .map(|r| r.names)
    }

    /// The field values.
    pub async fn hash_field_values(&self, key: &str) -> Result<Vec<Vec<u8>>> {
        let message = pb::HashKeyRequest {
            key: key.to_owned(),
        };
        self.call(Kind::Read, |mut c| {
            let request = message.clone();
            async move { c.hash_field_values(request).await }
        })
        .await
        .map(|r| r.values)
    }

    /// The length of a field's value in bytes, 0 if it is missing.
    pub async fn hash_field_len(&self, key: &str, field: &str) -> Result<usize> {
        let message = pb::HashFieldRequest {
            key: key.to_owned(),
            field: field.to_owned(),
        };
        self.call(Kind::Read, |mut c| {
            let request = message.clone();
            async move { c.hash_field_len(request).await }
        })
        .await
        .map(|r| r.len as usize)
    }

    /// Adds to an integer field (a missing one counts as 0) and returns the result.
    /// It is not tried again after the request was sent: a lost reply would add twice.
    pub async fn hash_increment(&self, key: &str, field: &str, by: i64) -> Result<i64> {
        let message = pb::HashIncrementRequest {
            key: key.to_owned(),
            field: field.to_owned(),
            by,
        };
        self.call(Kind::Once, |mut c| {
            let request = message.clone();
            async move { c.hash_increment(request).await }
        })
        .await
        .map(|r| r.value)
    }

    /// Adds to a float field and returns the result as the shortest decimal text that reads back
    /// as the result. Not tried again after the request was sent, like
    /// [`hash_increment`](Self::hash_increment).
    pub async fn hash_increment_float(&self, key: &str, field: &str, by: f64) -> Result<String> {
        let message = pb::HashIncrementFloatRequest {
            key: key.to_owned(),
            field: field.to_owned(),
            by,
        };
        self.call(Kind::Once, |mut c| {
            let request = message.clone();
            async move { c.hash_increment_float(request).await }
        })
        .await
        .map(|r| r.value)
    }

    /// Random fields with their values. Without `count` one field (or none); a
    /// positive count gives distinct fields, a negative one may repeat them.
    pub async fn hash_random_fields(&self, key: &str, count: Option<i64>) -> Result<Fields> {
        let message = pb::HashRandomFieldsRequest {
            key: key.to_owned(),
            count,
            with_values: count.is_some(),
        };
        self.call(Kind::Read, |mut c| {
            let request = message.clone();
            async move { c.hash_random_fields(request).await }
        })
        .await
        .map(|r| fields(r.fields))
    }

    /// The fields whose name matches the glob (all without one), always whole.
    pub async fn hash_fields_matching(&self, key: &str, pattern: Option<&str>) -> Result<Fields> {
        let message = pb::HashFieldsMatchingRequest {
            key: key.to_owned(),
            pattern: pattern.unwrap_or_default().to_owned(),
            no_values: false,
        };
        self.call(Kind::Read, |mut c| {
            let request = message.clone();
            async move { c.hash_fields_matching(request).await }
        })
        .await
        .map(|r| fields(r.fields))
    }

    /// Deletes one key: whether it existed.
    pub async fn delete(&self, key: &str) -> Result<bool> {
        Ok(self.delete_many(&[key]).await? > 0)
    }

    /// Deletes keys and returns how many existed.
    pub async fn delete_many(&self, keys: &[&str]) -> Result<u64> {
        let message = pb::KeysRequest {
            keys: keys.iter().map(|k| (*k).to_owned()).collect(),
        };
        self.call(Kind::Idempotent, |mut c| {
            let request = message.clone();
            async move { c.delete_keys(request).await }
        })
        .await
        .map(|r| r.count)
    }

    /// Whether one key exists.
    pub async fn exists(&self, key: &str) -> Result<bool> {
        Ok(self.exists_many(&[key]).await? > 0)
    }

    /// How many of the keys exist.
    pub async fn exists_many(&self, keys: &[&str]) -> Result<u64> {
        let message = pb::KeysRequest {
            keys: keys.iter().map(|k| (*k).to_owned()).collect(),
        };
        self.call(Kind::Read, |mut c| {
            let request = message.clone();
            async move { c.key_exists(request).await }
        })
        .await
        .map(|r| r.count)
    }

    /// The keys that match the glob, sorted.
    pub async fn list_keys(&self, pattern: &str) -> Result<Vec<String>> {
        let message = pb::ListKeysRequest {
            pattern: pattern.to_owned(),
        };
        self.call(Kind::Read, |mut c| {
            let request = message.clone();
            async move { c.list_keys(request).await }
        })
        .await
        .map(|r| r.keys)
    }

    /// The key expires after `ttl` (rounded up to whole seconds; zero deletes it).
    /// Whether the key existed.
    pub async fn expire(&self, key: &str, ttl: Duration) -> Result<bool> {
        let message = pb::ExpireKeyRequest {
            key: key.to_owned(),
            seconds: seconds(ttl)?,
        };
        self.call(Kind::Idempotent, |mut c| {
            let request = message.clone();
            async move { c.expire_key(request).await }
        })
        .await
        .map(|r| r.applied)
    }

    /// The key expires at a time (whole seconds). Whether the key existed.
    pub async fn expire_at(&self, key: &str, at: SystemTime) -> Result<bool> {
        let since = at
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Error::new(tonic::Code::InvalidArgument, "the time is before 1970"))?;
        let message = pb::ExpireKeyRequest {
            key: key.to_owned(),
            seconds: seconds(since)?,
        };
        self.call(Kind::Idempotent, |mut c| {
            let request = message.clone();
            async move { c.expire_key_at(request).await }
        })
        .await
        .map(|r| r.applied)
    }

    /// What is left of the key's life; `None` if the key does not exist or never
    /// expires.
    pub async fn ttl(&self, key: &str) -> Result<Option<Duration>> {
        let message = pb::HashKeyRequest {
            key: key.to_owned(),
        };
        self.call(Kind::Read, |mut c| {
            let request = message.clone();
            async move { c.key_ttl(request).await }
        })
        .await
        .map(|r| (r.found && r.has_expiry).then(|| Duration::from_millis(r.remaining_ms)))
    }

    /// Removes the key's expiry; whether there was one.
    pub async fn persist(&self, key: &str) -> Result<bool> {
        let message = pb::HashKeyRequest {
            key: key.to_owned(),
        };
        self.call(Kind::Idempotent, |mut c| {
            let request = message.clone();
            async move { c.persist_key(request).await }
        })
        .await
        .map(|r| r.applied)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_takes_entries_up_to_the_limit_and_at_least_one() {
        let big = [b'x'; 1000];
        let field: &[(&str, &[u8])] = &[("f", &big)];
        let entries = vec![("key", field); 10];
        let size = entry_bytes(&entries[0]);
        assert!(size > 1004 && size < 1040, "{size}");
        assert_eq!(request_len(&entries, 3 * size), 3);
        assert_eq!(request_len(&entries, 3 * size - 1), 2);
        assert_eq!(request_len(&entries, 10), 1);
        assert_eq!(request_len(&entries, usize::MAX), 10);
        assert_eq!(request_len(&[], 10), 0);
    }
}

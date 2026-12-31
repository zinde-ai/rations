//! The typed hash and key calls: `HashSet`, `HashGet`, … `ExpireKey`, `KeyTtl`.

use std::sync::Arc;

use tonic::Status;

use super::{bytes_of, items, run, status_of, unexpected, words, Reply};
use crate::commands::many;
use crate::{pb, Node};

/// The words of a command: its name and its arguments.
fn command(name: &str, args: impl IntoIterator<Item = Vec<u8>>) -> Vec<Vec<u8>> {
    let mut out = vec![name.as_bytes().to_vec()];
    out.extend(args);
    out
}

/// Refuses a call that takes one field or more and has none.
fn some_fields(count: usize) -> Result<(), Status> {
    if count == 0 {
        return Err(Status::invalid_argument("at least one field is needed"));
    }
    Ok(())
}

fn text(s: &str) -> Vec<u8> {
    s.as_bytes().to_vec()
}

fn int(what: &str, reply: &Reply) -> Result<i64, Status> {
    match &reply.kind {
        Some(pb::forward_reply::Kind::Integer(n)) => Ok(*n),
        _ => Err(unexpected(what, reply)),
    }
}

fn count(what: &str, reply: &Reply) -> Result<u64, Status> {
    Ok(u64::try_from(int(what, reply)?).unwrap_or(0))
}

fn name(what: &str, bytes: Vec<u8>) -> Result<String, Status> {
    String::from_utf8(bytes)
        .map_err(|_| Status::internal(format!("{what} answered a name that is not UTF-8")))
}

fn is_null(reply: &Reply) -> bool {
    matches!(reply.kind, Some(pb::forward_reply::Kind::Null(_)) | None)
}

/// A flat array of names and values as fields (`values` false: the names alone).
fn fields(what: &str, reply: &Reply, values: bool) -> Result<Vec<pb::Field>, Status> {
    let step = if values { 2 } else { 1 };
    let mut out = Vec::new();
    for chunk in items(what, reply)?.chunks(step) {
        out.push(pb::Field {
            name: name(what, bytes_of(what, &chunk[0])?)?,
            value: match chunk.get(1) {
                Some(value) => bytes_of(what, value)?,
                None => Vec::new(),
            },
        });
    }
    Ok(out)
}

pub(crate) async fn hash_set(
    node: &Arc<Node>,
    r: pb::HashSetRequest,
) -> Result<pb::HashSetResponse, Status> {
    some_fields(r.fields.len())?;
    let mut args = vec![text(&r.key)];
    for field in r.fields {
        args.push(text(&field.name));
        args.push(field.value);
    }
    let reply = run(node, command("HSET", args)).await?;
    Ok(pb::HashSetResponse {
        added: count("hash_set", &reply)?,
    })
}

pub(crate) async fn hash_set_many(
    node: &Arc<Node>,
    r: pb::HashSetManyRequest,
) -> Result<pb::HashSetManyResponse, Status> {
    // An entry without fields is refused here, as `hash_set` refuses it; the positions of the
    // others are kept, to answer in the order of the request.
    let mut rejected: Vec<(usize, String)> = Vec::new();
    let mut sent = Vec::new();
    let mut args = Vec::new();
    let mut keys = Vec::with_capacity(r.entries.len());
    for (position, entry) in r.entries.into_iter().enumerate() {
        if let Err(status) = some_fields(entry.fields.len()) {
            rejected.push((position, status.message().to_owned()));
        } else {
            sent.push(position);
            args.push(text(&entry.key));
            args.push(entry.fields.len().to_string().into_bytes());
            for field in entry.fields {
                args.push(field.name.into_bytes());
                args.push(field.value);
            }
        }
        keys.push(entry.key);
    }
    let reply = run(node, command(many::NAME, args)).await?;
    let what = "hash_set_many";
    let [written, new_fields, refused] = items(what, &reply)? else {
        return Err(unexpected(what, &reply));
    };
    for item in items(what, refused)? {
        let [at, error] = items(what, item)? else {
            return Err(unexpected(what, item));
        };
        let position = usize::try_from(int(what, at)?)
            .ok()
            .and_then(|at| sent.get(at));
        let (Some(&position), Some(pb::forward_reply::Kind::Error(text))) = (position, &error.kind)
        else {
            return Err(unexpected(what, item));
        };
        rejected.push((position, status_of(text).message().to_owned()));
    }
    rejected.sort_by_key(|&(position, _)| position);
    Ok(pb::HashSetManyResponse {
        written: count(what, written)?,
        new_fields: count(what, new_fields)?,
        rejected: rejected
            .into_iter()
            .map(|(position, message)| pb::RejectedHash {
                key: std::mem::take(&mut keys[position]),
                message,
            })
            .collect(),
    })
}

pub(crate) async fn hash_get(
    node: &Arc<Node>,
    r: pb::HashGetRequest,
) -> Result<pb::HashGetResponse, Status> {
    let reply = run(node, words(["HGET", &r.key, &r.field])).await?;
    Ok(if is_null(&reply) {
        pb::HashGetResponse::default()
    } else {
        pb::HashGetResponse {
            found: true,
            value: bytes_of("hash_get", &reply)?,
        }
    })
}

pub(crate) async fn hash_get_many(
    node: &Arc<Node>,
    r: pb::HashGetManyRequest,
) -> Result<pb::HashGetManyResponse, Status> {
    some_fields(r.fields.len())?;
    let mut args = vec![text(&r.key)];
    args.extend(r.fields.iter().map(|f| text(f)));
    let reply = run(node, command("HMGET", args)).await?;
    let mut values = Vec::new();
    for item in items("hash_get_many", &reply)? {
        values.push(if is_null(item) {
            pb::OptionalValue::default()
        } else {
            pb::OptionalValue {
                found: true,
                value: bytes_of("hash_get_many", item)?,
            }
        });
    }
    Ok(pb::HashGetManyResponse { values })
}

pub(crate) async fn hash_get_all(
    node: &Arc<Node>,
    r: pb::HashKeyRequest,
) -> Result<pb::HashGetAllResponse, Status> {
    let reply = run(node, words(["HGETALL", &r.key])).await?;
    Ok(pb::HashGetAllResponse {
        fields: fields("hash_get_all", &reply, true)?,
    })
}

pub(crate) async fn hash_remove(
    node: &Arc<Node>,
    r: pb::HashRemoveRequest,
) -> Result<pb::HashRemoveResponse, Status> {
    some_fields(r.fields.len())?;
    let mut args = vec![text(&r.key)];
    args.extend(r.fields.iter().map(|f| text(f)));
    let reply = run(node, command("HDEL", args)).await?;
    Ok(pb::HashRemoveResponse {
        removed: count("hash_remove", &reply)?,
    })
}

pub(crate) async fn hash_set_if_absent(
    node: &Arc<Node>,
    r: pb::HashFieldValueRequest,
) -> Result<pb::HashSetIfAbsentResponse, Status> {
    let args = vec![text(&r.key), text(&r.field), r.value];
    let reply = run(node, command("HSETNX", args)).await?;
    Ok(pb::HashSetIfAbsentResponse {
        set: int("hash_set_if_absent", &reply)? == 1,
    })
}

pub(crate) async fn hash_has(
    node: &Arc<Node>,
    r: pb::HashFieldRequest,
) -> Result<pb::HashHasResponse, Status> {
    let reply = run(node, words(["HEXISTS", &r.key, &r.field])).await?;
    Ok(pb::HashHasResponse {
        exists: int("hash_has", &reply)? == 1,
    })
}

pub(crate) async fn hash_len(
    node: &Arc<Node>,
    r: pb::HashKeyRequest,
) -> Result<pb::HashLenResponse, Status> {
    let reply = run(node, words(["HLEN", &r.key])).await?;
    Ok(pb::HashLenResponse {
        len: count("hash_len", &reply)?,
    })
}

pub(crate) async fn hash_field_len(
    node: &Arc<Node>,
    r: pb::HashFieldRequest,
) -> Result<pb::HashLenResponse, Status> {
    let reply = run(node, words(["HSTRLEN", &r.key, &r.field])).await?;
    Ok(pb::HashLenResponse {
        len: count("hash_field_len", &reply)?,
    })
}

pub(crate) async fn hash_field_names(
    node: &Arc<Node>,
    r: pb::HashKeyRequest,
) -> Result<pb::HashFieldNamesResponse, Status> {
    let reply = run(node, words(["HKEYS", &r.key])).await?;
    let mut names = Vec::new();
    for item in items("hash_field_names", &reply)? {
        names.push(name(
            "hash_field_names",
            bytes_of("hash_field_names", item)?,
        )?);
    }
    Ok(pb::HashFieldNamesResponse { names })
}

pub(crate) async fn hash_field_values(
    node: &Arc<Node>,
    r: pb::HashKeyRequest,
) -> Result<pb::HashFieldValuesResponse, Status> {
    let reply = run(node, words(["HVALS", &r.key])).await?;
    let mut values = Vec::new();
    for item in items("hash_field_values", &reply)? {
        values.push(bytes_of("hash_field_values", item)?);
    }
    Ok(pb::HashFieldValuesResponse { values })
}

pub(crate) async fn hash_increment(
    node: &Arc<Node>,
    r: pb::HashIncrementRequest,
) -> Result<pb::HashIncrementResponse, Status> {
    let by = r.by.to_string();
    let reply = run(node, words(["HINCRBY", &r.key, &r.field, &by])).await?;
    Ok(pb::HashIncrementResponse {
        value: int("hash_increment", &reply)?,
    })
}

pub(crate) async fn hash_increment_float(
    node: &Arc<Node>,
    r: pb::HashIncrementFloatRequest,
) -> Result<pb::HashIncrementFloatResponse, Status> {
    if !r.by.is_finite() {
        return Err(Status::invalid_argument("value is NaN or Infinity"));
    }
    let by = r.by.to_string();
    let reply = run(node, words(["HINCRBYFLOAT", &r.key, &r.field, &by])).await?;
    Ok(pb::HashIncrementFloatResponse {
        value: name(
            "hash_increment_float",
            bytes_of("hash_increment_float", &reply)?,
        )?,
    })
}

pub(crate) async fn hash_random_fields(
    node: &Arc<Node>,
    r: pb::HashRandomFieldsRequest,
) -> Result<pb::HashFieldsResponse, Status> {
    let mut args = vec![text(&r.key)];
    match (r.count, r.with_values) {
        (Some(count), with_values) => {
            args.push(text(&count.to_string()));
            if with_values {
                args.push(text("WITHVALUES"));
            }
        }
        (None, true) => return Err(Status::invalid_argument("with_values needs a count")),
        (None, false) => {}
    }
    let reply = run(node, command("HRANDFIELD", args)).await?;
    if r.count.is_none() {
        return Ok(pb::HashFieldsResponse {
            fields: if is_null(&reply) {
                Vec::new()
            } else {
                vec![pb::Field {
                    name: name(
                        "hash_random_fields",
                        bytes_of("hash_random_fields", &reply)?,
                    )?,
                    value: Vec::new(),
                }]
            },
        });
    }
    Ok(pb::HashFieldsResponse {
        fields: fields("hash_random_fields", &reply, r.with_values)?,
    })
}

pub(crate) async fn hash_fields_matching(
    node: &Arc<Node>,
    r: pb::HashFieldsMatchingRequest,
) -> Result<pb::HashFieldsResponse, Status> {
    let mut args = vec![text(&r.key), text("0")];
    if !r.pattern.is_empty() {
        args.push(text("MATCH"));
        args.push(text(&r.pattern));
    }
    if r.no_values {
        args.push(text("NOVALUES"));
    }
    let reply = run(node, command("HSCAN", args)).await?;
    // `[cursor, [name, value, …]]`; the cursor is always 0.
    let parts = items("hash_fields_matching", &reply)?;
    let [_, found] = parts else {
        return Err(unexpected("hash_fields_matching", &reply));
    };
    Ok(pb::HashFieldsResponse {
        fields: fields("hash_fields_matching", found, !r.no_values)?,
    })
}

pub(crate) async fn del(
    node: &Arc<Node>,
    r: pb::KeysRequest,
) -> Result<pb::KeyCountResponse, Status> {
    keys_command(node, "DEL", r).await
}

pub(crate) async fn exists(
    node: &Arc<Node>,
    r: pb::KeysRequest,
) -> Result<pb::KeyCountResponse, Status> {
    keys_command(node, "EXISTS", r).await
}

async fn keys_command(
    node: &Arc<Node>,
    name: &str,
    r: pb::KeysRequest,
) -> Result<pb::KeyCountResponse, Status> {
    if r.keys.is_empty() {
        return Err(Status::invalid_argument("at least one key is needed"));
    }
    let reply = run(node, command(name, r.keys.iter().map(|k| text(k)))).await?;
    Ok(pb::KeyCountResponse {
        count: count("a call with several keys", &reply)?,
    })
}

pub(crate) async fn list_keys(
    node: &Arc<Node>,
    r: pb::ListKeysRequest,
) -> Result<pb::ListKeysResponse, Status> {
    let reply = run(node, words(["KEYS", &r.pattern])).await?;
    let mut keys = Vec::new();
    for item in items("list_keys", &reply)? {
        keys.push(name("list_keys", bytes_of("list_keys", item)?)?);
    }
    keys.sort();
    Ok(pb::ListKeysResponse { keys })
}

pub(crate) async fn expire(
    node: &Arc<Node>,
    at: bool,
    r: pb::ExpireKeyRequest,
) -> Result<pb::AppliedResponse, Status> {
    let name = if at { "EXPIREAT" } else { "EXPIRE" };
    let seconds = r.seconds.to_string();
    let reply = run(node, words([name, &r.key, &seconds])).await?;
    Ok(pb::AppliedResponse {
        applied: int("the expiry of a key", &reply)? == 1,
    })
}

pub(crate) async fn ttl(
    node: &Arc<Node>,
    r: pb::HashKeyRequest,
) -> Result<pb::KeyTtlResponse, Status> {
    let reply = run(node, words(["PTTL", &r.key])).await?;
    Ok(match int("key_ttl", &reply)? {
        -2 => pb::KeyTtlResponse::default(),
        n if n < 0 => pb::KeyTtlResponse {
            found: true,
            ..Default::default()
        },
        n => pb::KeyTtlResponse {
            found: true,
            has_expiry: true,
            remaining_ms: n as u64,
        },
    })
}

pub(crate) async fn persist(
    node: &Arc<Node>,
    r: pb::HashKeyRequest,
) -> Result<pb::AppliedResponse, Status> {
    let reply = run(node, words(["PERSIST", &r.key])).await?;
    Ok(pb::AppliedResponse {
        applied: int("persist_key", &reply)? == 1,
    })
}

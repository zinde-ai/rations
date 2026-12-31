//! The typed suggestion calls (T216): `SuggestAdd`, `SuggestGet`, `SuggestDelete`,
//! `SuggestLen`.

use std::sync::Arc;

use tonic::Status;

use super::{bytes_of, items, run, unexpected, Reply};
use crate::{pb, Node};

fn size(what: &str, reply: &Reply) -> Result<u64, Status> {
    match reply.kind {
        Some(pb::forward_reply::Kind::Integer(n)) => Ok(u64::try_from(n).unwrap_or(0)),
        _ => Err(unexpected(what, reply)),
    }
}

pub(crate) async fn add(
    node: &Arc<Node>,
    r: pb::SuggestAddRequest,
) -> Result<pb::SuggestAddResponse, Status> {
    if r.score.is_nan() {
        return Err(Status::invalid_argument("invalid score"));
    }
    let mut w: Vec<Vec<u8>> = vec![
        b"FT.SUGADD".to_vec(),
        r.dict.into_bytes(),
        r.text.into_bytes(),
        r.score.to_string().into_bytes(),
    ];
    if r.incr {
        w.push(b"INCR".to_vec());
    }
    if let Some(payload) = r.payload {
        w.push(b"PAYLOAD".to_vec());
        w.push(payload);
    }
    let reply = run(node, w).await?;
    Ok(pb::SuggestAddResponse {
        size: size("suggest_add", &reply)?,
    })
}

pub(crate) async fn get(
    node: &Arc<Node>,
    r: pb::SuggestGetRequest,
) -> Result<pb::SuggestGetResponse, Status> {
    let mut w: Vec<Vec<u8>> = vec![
        b"FT.SUGGET".to_vec(),
        r.dict.into_bytes(),
        r.prefix.into_bytes(),
    ];
    if r.fuzzy {
        w.push(b"FUZZY".to_vec());
    }
    if let Some(max) = r.max {
        w.extend([b"MAX".to_vec(), max.to_string().into_bytes()]);
    }
    for (on, word) in [
        (r.with_scores, "WITHSCORES"),
        (r.trim, "TRIM"),
        (r.with_payloads, "WITHPAYLOADS"),
    ] {
        if on {
            w.push(word.as_bytes().to_vec());
        }
    }
    let reply = run(node, w).await?;
    let step = 1 + usize::from(r.with_scores) + usize::from(r.with_payloads);
    let mut suggestions = Vec::new();
    for hit in items("suggest_get", &reply)?.chunks(step) {
        let mut parts = hit.iter();
        let mut next = || {
            parts
                .next()
                .ok_or_else(|| unexpected("suggest_get", &reply))
        };
        let text = String::from_utf8_lossy(&bytes_of("suggest_get", next()?)?).into_owned();
        let score = if r.with_scores {
            let text = bytes_of("suggest_get", next()?)?;
            Some(
                String::from_utf8_lossy(&text)
                    .parse::<f64>()
                    .map_err(|_| unexpected("suggest_get", &reply))?,
            )
        } else {
            None
        };
        let payload = if r.with_payloads {
            let item = next()?;
            match &item.kind {
                Some(pb::forward_reply::Kind::Null(_)) | None => None,
                Some(_) => Some(bytes_of("suggest_get", item)?),
            }
        } else {
            None
        };
        suggestions.push(pb::Suggestion {
            text,
            score,
            payload,
        });
    }
    Ok(pb::SuggestGetResponse { suggestions })
}

pub(crate) async fn delete(
    node: &Arc<Node>,
    r: pb::SuggestDeleteRequest,
) -> Result<pb::SuggestDeleteResponse, Status> {
    let reply = run(node, super::words(["FT.SUGDEL", &r.dict, &r.text])).await?;
    Ok(pb::SuggestDeleteResponse {
        deleted: size("suggest_delete", &reply)? == 1,
    })
}

pub(crate) async fn len(
    node: &Arc<Node>,
    r: pb::SuggestLenRequest,
) -> Result<pb::SuggestLenResponse, Status> {
    let reply = run(node, super::words(["FT.SUGLEN", &r.dict])).await?;
    Ok(pb::SuggestLenResponse {
        len: size("suggest_len", &reply)?,
    })
}

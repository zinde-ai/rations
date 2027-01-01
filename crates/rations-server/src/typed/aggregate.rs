//! The typed aggregation and cursor calls (T215): `Aggregate`, `AggregateCursor`,
//! `CursorRead`, `CursorDelete` and `CursorSweep`.

use std::sync::Arc;

use tonic::Status;

use super::indexes::{answered_on_index, run_on_index};
use super::{
    answered, bytes_of, expect_ok, items, run_on_unread, target, unexpected, words, Reply,
};
use crate::commands::reply::Reply as CommandReply;
use crate::commands::target::Call;
use crate::commands::{cursor, index};
use crate::query_limit::QueryLimit;
use crate::{pb, Node};

/// `@name` for a field written with or without its `@`.
fn property(name: &str) -> String {
    if name.starts_with('@') {
        name.to_owned()
    } else {
        format!("@{name}")
    }
}

/// A field of the request, with its alias if it has one: the words and their number.
fn named(field: &pb::ReturnField, out: &mut Vec<String>) {
    out.push(property(&field.name));
    if !field.alias.is_empty() {
        out.push("AS".to_owned());
        out.push(field.alias.clone());
    }
}

fn step_words(step: &pb::AggregateStep, out: &mut Vec<String>) -> Result<(), Status> {
    use pb::aggregate_step::Kind;
    let Some(kind) = &step.kind else {
        return Err(Status::invalid_argument("a step has no kind"));
    };
    match kind {
        Kind::Load(load) => {
            out.push("LOAD".to_owned());
            if load.all {
                out.push("*".to_owned());
            } else {
                let mut tokens = Vec::new();
                load.fields.iter().for_each(|f| named(f, &mut tokens));
                out.push(tokens.len().to_string());
                out.extend(tokens);
            }
        }
        Kind::GroupBy(group) => {
            out.push("GROUPBY".to_owned());
            out.push(group.fields.len().to_string());
            out.extend(group.fields.iter().map(|f| property(f)));
            for reducer in &group.reducers {
                out.push("REDUCE".to_owned());
                out.push(reducer.function.clone());
                out.push(reducer.args.len().to_string());
                out.extend(reducer.args.iter().cloned());
                if !reducer.alias.is_empty() {
                    out.push("AS".to_owned());
                    out.push(reducer.alias.clone());
                }
            }
        }
        Kind::Apply(apply) => {
            out.extend(["APPLY".to_owned(), apply.expression.clone()]);
            if !apply.alias.is_empty() {
                out.extend(["AS".to_owned(), apply.alias.clone()]);
            }
        }
        Kind::Filter(expression) => out.extend(["FILTER".to_owned(), expression.clone()]),
        Kind::SortBy(sort) => {
            out.extend(["SORTBY".to_owned(), (sort.keys.len() * 2).to_string()]);
            for key in &sort.keys {
                out.push(property(&key.field));
                let desc = key.order == pb::Order::Desc as i32;
                out.push(if desc { "DESC" } else { "ASC" }.to_owned());
            }
            if let Some(max) = sort.max {
                out.extend(["MAX".to_owned(), max.to_string()]);
            }
        }
        Kind::Limit(limit) => out.extend([
            "LIMIT".to_owned(),
            limit.offset.to_string(),
            limit.count.to_string(),
        ]),
    }
    Ok(())
}

/// The words of an aggregation for a request.
fn aggregate_words(r: &pb::AggregateRequest) -> Result<Vec<Vec<u8>>, Status> {
    let mut text = vec!["FT.AGGREGATE".to_owned(), r.index.clone(), r.query.clone()];
    if r.verbatim {
        text.push("VERBATIM".to_owned());
    }
    if !r.in_fields.is_empty() {
        text.extend(["INFIELDS".to_owned(), r.in_fields.len().to_string()]);
        text.extend(r.in_fields.iter().cloned());
    }
    if r.add_scores {
        text.push("ADDSCORES".to_owned());
    }
    if let Some(ms) = r.timeout_ms {
        text.extend(["TIMEOUT".to_owned(), ms.to_string()]);
    }
    if let Some(dialect) = r.dialect {
        text.extend(["DIALECT".to_owned(), dialect.to_string()]);
    }
    for step in &r.steps {
        step_words(step, &mut text)?;
    }
    let mut w: Vec<Vec<u8>> = text.into_iter().map(String::into_bytes).collect();
    if !r.params.is_empty() {
        let mut names: Vec<&String> = r.params.keys().collect();
        names.sort();
        w.push(b"PARAMS".to_vec());
        w.push((names.len() * 2).to_string().into_bytes());
        for name in names {
            w.push(name.as_bytes().to_vec());
            w.push(r.params[name].clone());
        }
    }
    Ok(w)
}

/// The words that open a cursor on an aggregation, after its own.
fn cursor_words(r: &pb::AggregateCursorRequest) -> Vec<Vec<u8>> {
    let mut text = vec!["WITHCURSOR".to_owned()];
    if let Some(count) = r.count {
        text.extend(["COUNT".to_owned(), count.to_string()]);
    }
    if let Some(ms) = r.max_idle_ms {
        text.extend(["MAXIDLE".to_owned(), ms.to_string()]);
    }
    words(text)
}

fn value(reply: &Reply) -> Result<pb::AggregateValue, Status> {
    use pb::aggregate_value::Kind;
    use pb::forward_reply::Kind as R;
    let kind = match &reply.kind {
        Some(R::Null(_)) | None => Kind::Null(true),
        Some(R::Array(list)) => Kind::List(pb::AggregateList {
            items: list
                .items
                .iter()
                .map(|i| bytes_of("aggregate", i))
                .collect::<Result<_, _>>()?,
        }),
        _ => Kind::Text(bytes_of("aggregate", reply)?),
    };
    Ok(pb::AggregateValue { kind: Some(kind) })
}

/// The rows after the total: each a flat array of names and values.
fn rows(reply: &[Reply]) -> Result<Vec<pb::AggregateRow>, Status> {
    let mut out = Vec::new();
    for row in reply {
        let mut fields = Vec::new();
        for pair in items("aggregate", row)?.chunks(2) {
            let [name, val] = pair else {
                return Err(unexpected("aggregate", row));
            };
            fields.push(pb::AggregateField {
                name: String::from_utf8_lossy(&bytes_of("aggregate", name)?).into_owned(),
                value: Some(value(val)?),
            });
        }
        out.push(pb::AggregateRow { fields });
    }
    Ok(out)
}

fn total(reply: &Reply) -> Result<u64, Status> {
    match reply.kind {
        Some(pb::forward_reply::Kind::Integer(n)) => Ok(u64::try_from(n).unwrap_or(0)),
        _ => Err(unexpected("aggregate", reply)),
    }
}

/// The warnings of an aggregation's reply, or of a cursor's batch (`[results, id]`). Only the shape
/// with named entries has them; the rows and the totals are read from the flat one.
fn warnings(reply: &CommandReply) -> Vec<String> {
    let CommandReply::ByProto(_, three) = reply else {
        return Vec::new();
    };
    let results = match &**three {
        CommandReply::Array(batch) => batch.first(),
        results => Some(results),
    };
    let Some(CommandReply::Map(entries)) = results else {
        return Vec::new();
    };
    let listed = entries
        .iter()
        .find(|(name, _)| matches!(name, CommandReply::Status(name) if name == "warning"));
    let Some((_, CommandReply::Array(texts))) = listed else {
        return Vec::new();
    };
    texts
        .iter()
        .filter_map(|text| match text {
            CommandReply::Bulk(text) => Some(String::from_utf8_lossy(text).into_owned()),
            _ => None,
        })
        .collect()
}

pub(crate) async fn aggregate(
    node: &Arc<Node>,
    r: pb::AggregateRequest,
) -> Result<pb::AggregateResponse, Status> {
    let target = target(&r.index, r.key_prefix.as_deref())?;
    let words = aggregate_words(&r)?;
    let (index, unread) = run_on_unread(node, Call::Aggregate, &target, &words, &[]).await?;
    let reply = answered(&unread)?;
    let list = items("aggregate", &reply)?;
    let Some((first, rest)) = list.split_first() else {
        return Err(unexpected("aggregate", &reply));
    };
    // Many rows take a while to shape, before and after this.
    QueryLimit::current().check()?;
    let response = pb::AggregateResponse {
        total: total(first)?,
        rows: rows(rest)?,
        index,
        warnings: warnings(&unread),
    };
    QueryLimit::current().check()?;
    Ok(response)
}

/// A batch of a cursor of `index`: `[[total, rows…], id]`, with its `warnings`.
fn batch(
    index: String,
    reply: &Reply,
    warnings: Vec<String>,
) -> Result<pb::CursorBatchResponse, Status> {
    let [rows_reply, id] = items("cursor_read", reply)? else {
        return Err(unexpected("cursor_read", reply));
    };
    let list = items("cursor_read", rows_reply)?;
    let Some((first, rest)) = list.split_first() else {
        return Err(unexpected("cursor_read", reply));
    };
    let id = match id.kind {
        Some(pb::forward_reply::Kind::Integer(n)) => n,
        _ => return Err(unexpected("cursor_read", reply)),
    };
    Ok(pb::CursorBatchResponse {
        id,
        total: total(first)?,
        rows: rows(rest)?,
        index,
        warnings,
    })
}

pub(crate) async fn aggregate_cursor(
    node: &Arc<Node>,
    r: pb::AggregateCursorRequest,
) -> Result<pb::CursorBatchResponse, Status> {
    let Some(aggregate) = &r.aggregate else {
        return Err(Status::invalid_argument("the aggregation is missing"));
    };
    let target = target(&aggregate.index, aggregate.key_prefix.as_deref())?;
    let words = aggregate_words(aggregate)?;
    let cursor = cursor_words(&r);
    let (index, unread) = run_on_unread(node, Call::Aggregate, &target, &words, &cursor).await?;
    // The cursor is open now: the time limit may not end the call any more.
    batch(index, &answered(&unread)?, warnings(&unread))
}

pub(crate) async fn cursor_read(
    node: &Arc<Node>,
    r: pb::CursorReadRequest,
) -> Result<pb::CursorBatchResponse, Status> {
    let index = index::name_of(node, &r.index).await;
    let mut args = vec![
        "FT.CURSOR".to_owned(),
        "READ".to_owned(),
        index.clone(),
        r.id.to_string(),
    ];
    if let Some(count) = r.count {
        args.extend(["COUNT".to_owned(), count.to_string()]);
    }
    let unread = cursor::run_on(node, &index, &words(args)).await;
    let reply = answered_on_index(&unread, &index)?;
    batch(index, &reply, warnings(&unread))
}

pub(crate) async fn cursor_delete(
    node: &Arc<Node>,
    r: pb::CursorRequest,
) -> Result<pb::CursorDeleteResponse, Status> {
    let args = words(["FT.CURSOR", "DEL", &r.index, &r.id.to_string()]);
    let reply = run_on_index(node, args, &r.index).await?;
    expect_ok("cursor_delete", &reply)?;
    Ok(pb::CursorDeleteResponse {})
}

pub(crate) async fn cursor_sweep(
    node: &Arc<Node>,
    r: pb::CursorSweepRequest,
) -> Result<pb::CursorSweepResponse, Status> {
    let args = words(["FT.CURSOR", "GC", &r.index, "0"]);
    let reply = run_on_index(node, args, &r.index).await?;
    Ok(pb::CursorSweepResponse {
        freed: total(&reply)?,
    })
}

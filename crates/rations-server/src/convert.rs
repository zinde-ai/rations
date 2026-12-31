//! Conversions between protobuf messages and library types, and the error mapping.

use std::ops::Bound;
use std::time::Duration;

use rations::query::filter::Filter;
use rations::query::group::{Aggregate, GroupKey, Reducer};
use rations::query::{Order, Query, QueryResult};
use rations::schema::FieldType;
use rations::{Error, Number};
use tonic::Status;

use crate::pb;

/// Maps a library error to its gRPC status (documented in the proto file).
pub(crate) fn status_from(err: &Error) -> Status {
    let message = err.to_string();
    match err {
        Error::UnknownCollection(_) => Status::not_found(message),
        Error::CollectionExists(_) => Status::already_exists(message),
        Error::UnknownField(_)
        | Error::WrongFieldType(_)
        | Error::DuplicateField(_)
        | Error::InvalidNumber(_) => Status::invalid_argument(message),
        Error::TooManyFields(_) | Error::DictionaryFull(_) => Status::resource_exhausted(message),
        Error::ReplyTooLarge(_) => {
            Status::resource_exhausted(crate::reply_limit::search_message(err))
        }
        // Io, damaged data, and any error added to the library later.
        _ => Status::internal(message),
    }
}

/// Parses a read preference: `true` for `REPLICA_OK`, `false` for `MASTER` (also the
/// unspecified default). Whether this node can serve it is [`Node::check_read`].
pub(crate) fn read_preference(preference: i32) -> Result<bool, Status> {
    match pb::ReadPreference::try_from(preference) {
        Ok(pb::ReadPreference::Unspecified | pb::ReadPreference::Master) => Ok(false),
        Ok(pb::ReadPreference::ReplicaOk) => Ok(true),
        Err(_) => Err(Status::invalid_argument(format!(
            "unknown read preference {preference}"
        ))),
    }
}

/// Borrows protobuf fields as the `(name, value)` pairs the library takes.
pub(crate) fn field_refs(fields: &[pb::Field]) -> Vec<(&str, &[u8])> {
    fields
        .iter()
        .map(|f| (f.name.as_str(), f.value.as_slice()))
        .collect()
}

/// Converts library fields to protobuf fields.
pub(crate) fn fields_to_pb(fields: Vec<(std::sync::Arc<str>, Vec<u8>)>) -> Vec<pb::Field> {
    fields
        .into_iter()
        .map(|(name, value)| pb::Field {
            name: name.to_string(),
            value,
        })
        .collect()
}

/// Milliseconds as a duration.
pub(crate) fn ttl(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// Converts a schema definition; field types must be set.
pub(crate) fn schema_fields(defs: &[pb::FieldDef]) -> Result<Vec<(String, FieldType)>, Status> {
    defs.iter()
        .map(|def| match pb::FieldType::try_from(def.r#type) {
            Ok(pb::FieldType::Text) => Ok((def.name.clone(), FieldType::Text)),
            Ok(pb::FieldType::Numeric) => Ok((def.name.clone(), FieldType::Numeric)),
            Ok(pb::FieldType::Tag) => Ok((def.name.clone(), FieldType::Tag(Default::default()))),
            _ => Err(Status::invalid_argument(format!(
                "field {:?} needs a type (TEXT, NUMERIC or TAG)",
                def.name
            ))),
        })
        .collect()
}

fn order(value: i32) -> Result<Order, Status> {
    match pb::Order::try_from(value) {
        Ok(pb::Order::Unspecified | pb::Order::Asc) => Ok(Order::Asc),
        Ok(pb::Order::Desc) => Ok(Order::Desc),
        Err(_) => Err(Status::invalid_argument(format!("unknown order {value}"))),
    }
}

fn number(value: f64) -> Result<Number, Status> {
    Number::new(value).map_err(|e| status_from(&e))
}

fn bound(bound: Option<&pb::Bound>) -> Result<Bound<Number>, Status> {
    match bound.and_then(|b| b.kind.as_ref()) {
        None => Ok(Bound::Unbounded),
        Some(pb::bound::Kind::Inclusive(v)) => Ok(Bound::Included(number(*v)?)),
        Some(pb::bound::Kind::Exclusive(v)) => Ok(Bound::Excluded(number(*v)?)),
    }
}

/// Converts a protobuf filter; an absent filter matches every record.
pub(crate) fn filter(filter: Option<&pb::Filter>) -> Result<Filter, Status> {
    let Some(filter) = filter else {
        return Ok(Filter::All);
    };
    let list = |list: &pb::FilterList| -> Result<Vec<Filter>, Status> {
        list.filters.iter().map(|f| self::filter(Some(f))).collect()
    };
    match filter.kind.as_ref() {
        None => Err(Status::invalid_argument(
            "a filter needs one of its kinds set",
        )),
        Some(pb::filter::Kind::Eq(f)) => Ok(Filter::Eq(f.field.clone(), f.value.clone())),
        Some(pb::filter::Kind::OneOf(f)) => Ok(Filter::In(f.field.clone(), f.values.clone())),
        Some(pb::filter::Kind::Range(r)) => Ok(Filter::Range {
            field: r.field.clone(),
            min: bound(r.min.as_ref())?,
            max: bound(r.max.as_ref())?,
        }),
        Some(pb::filter::Kind::Exists(f)) => Ok(Filter::Exists(f.clone())),
        Some(pb::filter::Kind::Missing(f)) => Ok(Filter::Missing(f.clone())),
        Some(pb::filter::Kind::AllOf(l)) => Ok(Filter::And(list(l)?)),
        Some(pb::filter::Kind::AnyOf(l)) => Ok(Filter::Or(list(l)?)),
        Some(pb::filter::Kind::Negated(f)) => Ok(Filter::Not(Box::new(self::filter(Some(f))?))),
        Some(pb::filter::Kind::MatchAll(_)) => Ok(Filter::All),
    }
}

fn reducer(r: &pb::Reducer) -> Result<Reducer, Status> {
    use pb::reducer::Kind;
    let kind = Kind::try_from(r.kind)
        .map_err(|_| Status::invalid_argument(format!("unknown reducer kind {}", r.kind)))?;
    let field = || r.field.clone();
    match kind {
        Kind::Unspecified => Err(Status::invalid_argument("a reducer needs a kind")),
        Kind::Count => Ok(Reducer::Count),
        Kind::Sum => Ok(Reducer::Sum(field())),
        Kind::Min => Ok(Reducer::Min(field())),
        Kind::Max => Ok(Reducer::Max(field())),
        Kind::Avg => Ok(Reducer::Avg(field())),
    }
}

/// Builds the library query for a protobuf query request.
pub(crate) fn query(req: &pb::QueryRequest) -> Result<Query, Status> {
    let mut query = Query::new().filter(filter(req.filter.as_ref())?);
    for sort in &req.sort {
        query = query.sort_by(&sort.field, order(sort.order)?);
    }
    if !req.group_by.is_empty() || !req.reducers.is_empty() {
        let reducers = req
            .reducers
            .iter()
            .map(reducer)
            .collect::<Result<Vec<_>, _>>()?;
        query = query.group_by(&req.group_by).reduce(reducers);
    }
    for sort in &req.group_sort {
        let key = match &sort.key {
            Some(pb::group_sort::Key::Field(name)) => GroupKey::Field(name.clone()),
            Some(pb::group_sort::Key::Reducer(i)) => GroupKey::Reducer(*i as usize),
            None => {
                return Err(Status::invalid_argument(
                    "a group sort needs a field or reducer",
                ))
            }
        };
        query = query.sort_groups_by(key, order(sort.order)?);
    }
    query = query.offset(usize::try_from(req.offset).unwrap_or(usize::MAX));
    if let Some(limit) = req.limit {
        query = query.limit(usize::try_from(limit).unwrap_or(usize::MAX));
    }
    match req.projection.as_ref().and_then(|p| p.kind.as_ref()) {
        None | Some(pb::projection::Kind::AllFields(_)) => {}
        Some(pb::projection::Kind::Fields(list)) => query = query.fields(&list.names),
        Some(pb::projection::Kind::KeysOnly(_)) => query = query.keys_only(),
        Some(pb::projection::Kind::CountOnly(_)) => query = query.count_only(),
    }
    Ok(query)
}

/// Converts a library query result to its response.
pub(crate) fn query_response(
    result: QueryResult,
    generations: Vec<pb::PartitionGeneration>,
) -> pb::QueryResponse {
    pb::QueryResponse {
        total: result.total,
        rows: result
            .rows
            .into_iter()
            .map(|row| pb::Row {
                key: row.key.to_string(),
                fields: fields_to_pb(row.fields),
            })
            .collect(),
        groups: result
            .groups
            .into_iter()
            .map(|group| pb::Group {
                values: group
                    .values
                    .into_iter()
                    .map(|value| pb::GroupValue {
                        present: value.is_some(),
                        value: value.unwrap_or_default(),
                    })
                    .collect(),
                reduced: group
                    .reduced
                    .into_iter()
                    .map(|aggregate| pb::Aggregate {
                        kind: Some(match aggregate {
                            Aggregate::Count(n) => pb::aggregate::Kind::Count(n),
                            Aggregate::Number(v) => pb::aggregate::Kind::Number(v),
                            // gRPC requests only COUNT, SUM, MIN, MAX and AVG, which never
                            // return a byte value or a list.
                            Aggregate::Null | Aggregate::Value(_) | Aggregate::List(_) => {
                                pb::aggregate::Kind::NoInput(true)
                            }
                        }),
                    })
                    .collect(),
            })
            .collect(),
        generations,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_mapping() {
        let code = |e: Error| status_from(&e).code();
        assert_eq!(
            code(Error::UnknownCollection("a".into())),
            tonic::Code::NotFound
        );
        assert_eq!(
            code(Error::CollectionExists("a".into())),
            tonic::Code::AlreadyExists
        );
        assert_eq!(
            code(Error::InvalidNumber("x".into())),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            code(Error::UnknownField("x".into())),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            code(Error::TooManyFields("x".into())),
            tonic::Code::ResourceExhausted
        );
        assert_eq!(code(Error::CorruptLog("x".into())), tonic::Code::Internal);
    }

    #[test]
    fn read_preference_values() {
        assert!(!read_preference(0).unwrap());
        assert!(!read_preference(pb::ReadPreference::Master as i32).unwrap());
        assert!(read_preference(pb::ReadPreference::ReplicaOk as i32).unwrap());
        assert_eq!(
            read_preference(99).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }

    #[test]
    fn empty_filter_is_rejected_and_absent_matches_all() {
        assert_eq!(filter(None).unwrap(), Filter::All);
        let empty = pb::Filter { kind: None };
        assert_eq!(
            filter(Some(&empty)).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
}

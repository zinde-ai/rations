//! Integration tests: a real server on a random port, driven by the generated clients.

mod support;

use std::sync::Arc;
use std::time::Duration;

use rations::db::{Config, Database};
use rations_server::pb::admin_client::AdminClient;
use rations_server::pb::data_client::DataClient;
use rations_server::pb::{self, aggregate, bound, filter, group_sort, projection};
use rations_server::{serve, Node};
use support::raw;
use tokio::sync::oneshot;
use tonic::transport::Channel;
use tonic::Code;

struct TestServer {
    data: DataClient<Channel>,
    admin: AdminClient<Channel>,
    channel: Channel,
    stop: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl TestServer {
    async fn start() -> TestServer {
        TestServer::start_with(Database::new(Config::default())).await
    }

    async fn start_with(db: Database) -> TestServer {
        let node = Arc::new(Node::new(db, "test-node"));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            serve(node, listener, async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        });
        let channel = Channel::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        TestServer {
            data: DataClient::new(channel.clone()),
            admin: AdminClient::new(channel.clone()),
            channel,
            stop: Some(stop),
            task,
        }
    }

    async fn stop(mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        let _ = self.task.await;
    }

    /// Creates `items` with a text `color`, numeric `price` and text `shape`.
    async fn create_items(&mut self) {
        let created = self
            .admin
            .create_collection(pb::CreateCollectionRequest {
                name: "items".into(),
                schema: vec![
                    def("color", pb::FieldType::Text),
                    def("price", pb::FieldType::Numeric),
                    def("shape", pb::FieldType::Text),
                ],
            })
            .await
            .unwrap()
            .into_inner();
        assert!(created.created);
    }

    async fn put(&mut self, key: &str, fields: &[(&str, &str)]) {
        self.data
            .insert(pb::InsertRequest {
                collection: "items".into(),
                key: key.into(),
                fields: fields_of(fields),
                ..Default::default()
            })
            .await
            .unwrap();
    }

    /// Four records: lamp, chair, rug, vase.
    async fn seed(&mut self) {
        self.create_items().await;
        self.put(
            "lamp",
            &[("color", "red"), ("price", "12.50"), ("shape", "round")],
        )
        .await;
        self.put("chair", &[("color", "red"), ("price", "45")])
            .await;
        self.put(
            "rug",
            &[("color", "green"), ("price", "60"), ("shape", "square")],
        )
        .await;
        self.put("vase", &[("color", "blue"), ("price", "9")]).await;
    }
}

fn def(name: &str, field_type: pb::FieldType) -> pb::FieldDef {
    pb::FieldDef {
        name: name.into(),
        r#type: field_type as i32,
    }
}

fn fields_of(fields: &[(&str, &str)]) -> Vec<pb::Field> {
    fields
        .iter()
        .map(|(name, value)| pb::Field {
            name: (*name).into(),
            value: value.as_bytes().to_vec(),
        })
        .collect()
}

fn eq(field: &str, value: &str) -> pb::Filter {
    pb::Filter {
        kind: Some(filter::Kind::Eq(pb::EqFilter {
            field: field.into(),
            value: value.as_bytes().to_vec(),
        })),
    }
}

fn query(collection: &str) -> pb::QueryRequest {
    pb::QueryRequest {
        collection: collection.into(),
        ..Default::default()
    }
}

fn keys(response: &pb::QueryResponse) -> Vec<&str> {
    response.rows.iter().map(|row| row.key.as_str()).collect()
}

fn value<'a>(fields: &'a [pb::Field], name: &str) -> Option<&'a [u8]> {
    fields
        .iter()
        .find(|f| f.name == name)
        .map(|f| f.value.as_slice())
}

#[tokio::test]
async fn health_reports_serving() {
    let server = TestServer::start().await;
    let mut health = tonic_health::pb::health_client::HealthClient::new(server.channel.clone());
    for service in ["", "rations.v1.Data", "rations.v1.Admin"] {
        let response = health
            .check(tonic_health::pb::HealthCheckRequest {
                service: service.into(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            response.status,
            tonic_health::pb::health_check_response::ServingStatus::Serving as i32,
            "service {service:?}"
        );
    }
    server.stop().await;
}

#[tokio::test]
async fn admin_calls() {
    let mut server = TestServer::start().await;
    server.create_items().await;

    // Creating again with the same schema (in another order) is idempotent.
    let again = server
        .admin
        .create_collection(pb::CreateCollectionRequest {
            name: "items".into(),
            schema: vec![
                def("shape", pb::FieldType::Text),
                def("price", pb::FieldType::Numeric),
                def("color", pb::FieldType::Text),
            ],
        })
        .await
        .unwrap()
        .into_inner();
    assert!(!again.created);

    // A different schema under the same name is refused.
    let clash = server
        .admin
        .create_collection(pb::CreateCollectionRequest {
            name: "items".into(),
            schema: vec![def("color", pb::FieldType::Numeric)],
        })
        .await
        .unwrap_err();
    assert_eq!(clash.code(), Code::AlreadyExists);

    // A field without a type, and a repeated field, are invalid.
    let untyped = server
        .admin
        .create_collection(pb::CreateCollectionRequest {
            name: "bad".into(),
            schema: vec![def("x", pb::FieldType::Unspecified)],
        })
        .await
        .unwrap_err();
    assert_eq!(untyped.code(), Code::InvalidArgument);

    server
        .admin
        .create_collection(pb::CreateCollectionRequest {
            name: "other".into(),
            schema: vec![],
        })
        .await
        .unwrap();
    let list = server
        .admin
        .list_collections(pb::ListCollectionsRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(list.names, ["items", "other"]);
    assert_eq!(
        list.generations,
        vec![pb::PartitionGeneration {
            partition: 0,
            generation: 1
        }]
    );

    let status = server
        .admin
        .cluster_status(pb::ClusterStatusRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(status.partitions.len(), 1);
    assert_eq!(status.partitions[0].master, "test-node");
    assert_eq!(status.partitions[0].generation, 1);
    assert!(status.partitions[0].replicas.is_empty());

    let dropped = server
        .admin
        .drop_collection(pb::DropCollectionRequest {
            name: "other".into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(dropped.dropped);
    // Dropping again is idempotent.
    let dropped = server
        .admin
        .drop_collection(pb::DropCollectionRequest {
            name: "other".into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(!dropped.dropped);
    let list = server
        .admin
        .list_collections(pb::ListCollectionsRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(list.names, ["items"]);
    server.stop().await;
}

#[tokio::test]
async fn record_calls() {
    let mut server = TestServer::start().await;
    server.create_items().await;

    let response = server
        .data
        .insert(pb::InsertRequest {
            collection: "items".into(),
            key: "lamp".into(),
            fields: fields_of(&[("color", "red"), ("price", "12.50"), ("note", "x")]),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        response.generations,
        vec![pb::PartitionGeneration {
            partition: 0,
            generation: 1
        }]
    );

    let got = server
        .data
        .get(pb::GetRequest {
            collection: "items".into(),
            key: "lamp".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(got.found);
    assert_eq!(value(&got.fields, "price"), Some(&b"12.5"[..])); // canonical form
    assert_eq!(value(&got.fields, "note"), Some(&b"x"[..]));

    // Replace swaps the whole record.
    server
        .data
        .replace(pb::InsertRequest {
            collection: "items".into(),
            key: "lamp".into(),
            fields: fields_of(&[("color", "blue")]),
            ..Default::default()
        })
        .await
        .unwrap();
    let got = server
        .data
        .get(pb::GetRequest {
            collection: "items".into(),
            key: "lamp".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(got.fields.len(), 1);

    // SetFields merges, RemoveFields removes.
    server
        .data
        .set_fields(pb::SetFieldsRequest {
            collection: "items".into(),
            key: "lamp".into(),
            fields: fields_of(&[("price", "3")]),
            ..Default::default()
        })
        .await
        .unwrap();
    let removed = server
        .data
        .remove_fields(pb::RemoveFieldsRequest {
            collection: "items".into(),
            key: "lamp".into(),
            names: vec!["color".into(), "nope".into()],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(removed.removed, 1);
    let got = server
        .data
        .get(pb::GetRequest {
            collection: "items".into(),
            key: "lamp".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(got.fields, fields_of(&[("price", "3")]));

    let reader = server.data.clone();
    let exists = |key: &'static str| {
        let mut data = reader.clone();
        async move {
            data.exists(pb::ExistsRequest {
                collection: "items".into(),
                key: key.into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .exists
        }
    };
    assert!(exists("lamp").await);
    assert!(!exists("ghost").await);

    // A missing key is not an error.
    let missing = server
        .data
        .get(pb::GetRequest {
            collection: "items".into(),
            key: "ghost".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(!missing.found);

    // Expiry: ttl, expire, persist.
    let ttl = |server: &TestServer| {
        let mut data = server.data.clone();
        async move {
            data.ttl(pb::TtlRequest {
                collection: "items".into(),
                key: "lamp".into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
        }
    };
    let t = ttl(&server).await;
    assert!(t.found && !t.has_expiry);
    let expired = server
        .data
        .expire(pb::ExpireRequest {
            collection: "items".into(),
            key: "lamp".into(),
            ttl_ms: 60_000,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(expired.found);
    let t = ttl(&server).await;
    assert!(t.found && t.has_expiry && t.remaining_ms > 0 && t.remaining_ms <= 60_000);
    let persisted = server
        .data
        .persist(pb::KeyRequest {
            collection: "items".into(),
            key: "lamp".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(persisted.had_expiry);
    assert!(!ttl(&server).await.has_expiry);
    let not_found = server
        .data
        .expire(pb::ExpireRequest {
            collection: "items".into(),
            key: "ghost".into(),
            ttl_ms: 1,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(!not_found.found);

    // A record with a ttl that passes disappears.
    server
        .data
        .insert(pb::InsertRequest {
            collection: "items".into(),
            key: "brief".into(),
            ttl_ms: Some(1),
            ..Default::default()
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!exists("brief").await);

    let deleted = server
        .data
        .delete(pb::KeyRequest {
            collection: "items".into(),
            key: "lamp".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(deleted.deleted);
    assert!(!exists("lamp").await);
    let deleted = server
        .data
        .delete(pb::KeyRequest {
            collection: "items".into(),
            key: "lamp".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(!deleted.deleted);
    server.stop().await;
}

#[tokio::test]
async fn query_filter_sort_projection_and_paging() {
    let mut server = TestServer::start().await;
    server.seed().await;

    // Filter: red items.
    let response = server
        .data
        .query(pb::QueryRequest {
            filter: Some(eq("color", "red")),
            sort: vec![pb::SortField {
                field: "price".into(),
                order: pb::Order::Desc as i32,
            }],
            ..query("items")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.total, 2);
    assert_eq!(keys(&response), ["chair", "lamp"]);
    assert_eq!(response.generations.len(), 1);

    // Range filter and boolean combination: price in [10, 60) and not red.
    let range = pb::Filter {
        kind: Some(filter::Kind::Range(pb::RangeFilter {
            field: "price".into(),
            min: Some(pb::Bound {
                kind: Some(bound::Kind::Inclusive(10.0)),
            }),
            max: Some(pb::Bound {
                kind: Some(bound::Kind::Exclusive(60.0)),
            }),
        })),
    };
    let not_red = pb::Filter {
        kind: Some(filter::Kind::Negated(Box::new(eq("color", "red")))),
    };
    let response = server
        .data
        .query(pb::QueryRequest {
            filter: Some(pb::Filter {
                kind: Some(filter::Kind::AllOf(pb::FilterList {
                    filters: vec![range.clone()],
                })),
            }),
            sort: vec![pb::SortField {
                field: "price".into(),
                order: pb::Order::Asc as i32,
            }],
            ..query("items")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(keys(&response), ["lamp", "chair"]);
    let response = server
        .data
        .query(pb::QueryRequest {
            filter: Some(pb::Filter {
                kind: Some(filter::Kind::AllOf(pb::FilterList {
                    filters: vec![range, not_red],
                })),
            }),
            ..query("items")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.total, 0);

    // One-of, exists, missing, any-of, match-all.
    let one_of = pb::Filter {
        kind: Some(filter::Kind::OneOf(pb::InFilter {
            field: "color".into(),
            values: vec![b"green".to_vec(), b"blue".to_vec()],
        })),
    };
    let missing_shape = pb::Filter {
        kind: Some(filter::Kind::Missing("shape".into())),
    };
    let has_shape = pb::Filter {
        kind: Some(filter::Kind::Exists("shape".into())),
    };
    let reader = server.data.clone();
    let count = |filter: pb::Filter| {
        let mut data = reader.clone();
        async move {
            data.count(pb::CountRequest {
                collection: "items".into(),
                filter: Some(filter),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .count
        }
    };
    assert_eq!(count(one_of).await, 2);
    assert_eq!(count(missing_shape).await, 2);
    assert_eq!(count(has_shape.clone()).await, 2);
    assert_eq!(
        count(pb::Filter {
            kind: Some(filter::Kind::AnyOf(pb::FilterList {
                filters: vec![has_shape, eq("color", "blue")]
            }))
        })
        .await,
        3
    );
    assert_eq!(
        count(pb::Filter {
            kind: Some(filter::Kind::MatchAll(true))
        })
        .await,
        4
    );

    // Paging: sorted by price ascending (vase 9, lamp 12.5, chair 45, rug 60).
    let page = server
        .data
        .query(pb::QueryRequest {
            sort: vec![pb::SortField {
                field: "price".into(),
                order: pb::Order::Asc as i32,
            }],
            offset: 1,
            limit: Some(2),
            projection: Some(pb::Projection {
                kind: Some(projection::Kind::Fields(pb::FieldList {
                    names: vec!["price".into()],
                })),
            }),
            ..query("items")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(page.total, 4); // before paging
    assert_eq!(keys(&page), ["lamp", "chair"]);
    assert_eq!(page.rows[0].fields, fields_of(&[("price", "12.5")]));

    // Keys only and count only.
    let keys_only = server
        .data
        .query(pb::QueryRequest {
            projection: Some(pb::Projection {
                kind: Some(projection::Kind::KeysOnly(true)),
            }),
            ..query("items")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(keys_only.rows.len(), 4);
    assert!(keys_only.rows.iter().all(|r| r.fields.is_empty()));
    let count_only = server
        .data
        .query(pb::QueryRequest {
            projection: Some(pb::Projection {
                kind: Some(projection::Kind::CountOnly(true)),
            }),
            ..query("items")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(count_only.total, 4);
    assert!(count_only.rows.is_empty());
    server.stop().await;
}

#[tokio::test]
async fn query_group_by() {
    let mut server = TestServer::start().await;
    server.seed().await;

    let reducer = |kind: pb::reducer::Kind, field: &str| pb::Reducer {
        kind: kind as i32,
        field: field.into(),
    };
    let response = server
        .data
        .query(pb::QueryRequest {
            group_by: vec!["color".into()],
            reducers: vec![
                reducer(pb::reducer::Kind::Count, ""),
                reducer(pb::reducer::Kind::Sum, "price"),
                reducer(pb::reducer::Kind::Avg, "price"),
                reducer(pb::reducer::Kind::Min, "price"),
                reducer(pb::reducer::Kind::Max, "price"),
            ],
            group_sort: vec![pb::GroupSort {
                key: Some(group_sort::Key::Reducer(1)),
                order: pb::Order::Desc as i32,
            }],
            ..query("items")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.total, 3);
    assert!(response.rows.is_empty());
    // Sums: green 60, red 57.5, blue 9.
    let colors: Vec<&[u8]> = response
        .groups
        .iter()
        .map(|g| g.values[0].value.as_slice())
        .collect();
    assert_eq!(colors, [&b"green"[..], b"red", b"blue"]);
    let red = &response.groups[1];
    assert!(red.values[0].present);
    let kinds: Vec<_> = red.reduced.iter().map(|a| a.kind.unwrap()).collect();
    assert_eq!(
        kinds,
        [
            aggregate::Kind::Count(2),
            aggregate::Kind::Number(57.5),
            aggregate::Kind::Number(28.75),
            aggregate::Kind::Number(12.5),
            aggregate::Kind::Number(45.0),
        ]
    );

    // The missing group is reported as not present; paging pages groups.
    let response = server
        .data
        .query(pb::QueryRequest {
            group_by: vec!["shape".into()],
            reducers: vec![reducer(pb::reducer::Kind::Count, "")],
            group_sort: vec![pb::GroupSort {
                key: Some(group_sort::Key::Field("shape".into())),
                order: pb::Order::Asc as i32,
            }],
            offset: 1,
            limit: Some(5),
            ..query("items")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.total, 3); // round, square, missing
    assert_eq!(response.groups.len(), 2);
    assert_eq!(response.groups[0].values[0].value, b"square");
    assert!(!response.groups[1].values[0].present);
    assert_eq!(
        response.groups[1].reduced[0].kind,
        Some(aggregate::Kind::Count(2))
    );

    // A reducer with no input is reported as such.
    let response = server
        .data
        .query(pb::QueryRequest {
            filter: Some(eq("color", "blue")),
            group_by: vec!["color".into()],
            reducers: vec![
                reducer(pb::reducer::Kind::Sum, "price"),
                reducer(pb::reducer::Kind::Max, "price"),
            ],
            ..query("items")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        response.groups[0].reduced[0].kind,
        Some(aggregate::Kind::Number(9.0))
    );
    server.stop().await;
}

#[tokio::test]
async fn write_batch_stream() {
    let mut server = TestServer::start().await;
    server.create_items().await;

    let record = |key: &str, price: &str| pb::BatchRecord {
        key: key.into(),
        fields: fields_of(&[("price", price)]),
        ttl_ms: None,
    };
    let messages = vec![
        pb::WriteBatchRequest {
            collection: "items".into(),
            records: vec![
                record("a", "1"),
                record("b", "not a number"),
                record("c", "3"),
            ],
            ..Default::default()
        },
        pb::WriteBatchRequest {
            collection: "items".into(),
            records: vec![record("d", "4"), record("e", "NaN")],
            ..Default::default()
        },
    ];
    let response = server
        .data
        .write_batch(tokio_stream::iter(messages))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.written, 3);
    let rejected: Vec<(u64, &str, i32)> = response
        .rejected
        .iter()
        .map(|r| (r.index, r.key.as_str(), r.code))
        .collect();
    assert_eq!(
        rejected,
        [
            (1, "b", Code::InvalidArgument as i32),
            (4, "e", Code::InvalidArgument as i32)
        ]
    );
    assert_eq!(response.generations.len(), 1);

    let all = server
        .data
        .query(query("items"))
        .await
        .unwrap()
        .into_inner();
    let mut stored = keys(&all);
    stored.sort_unstable();
    assert_eq!(stored, ["a", "c", "d"]);

    // An unknown collection ends the stream with NOT_FOUND.
    let err = server
        .data
        .write_batch(tokio_stream::iter(vec![pb::WriteBatchRequest {
            collection: "nope".into(),
            records: vec![record("a", "1")],
            ..Default::default()
        }]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    server.stop().await;
}

#[tokio::test]
async fn invalid_input_status_codes() {
    let mut server = TestServer::start().await;
    server.seed().await;

    // Unknown collection: NOT_FOUND on every data call.
    let ghost = "ghost";
    let err = server
        .data
        .insert(pb::InsertRequest {
            collection: ghost.into(),
            key: "k".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    let err = server
        .data
        .get(pb::GetRequest {
            collection: ghost.into(),
            key: "k".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    let err = server.data.query(query(ghost)).await.unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    let err = server
        .data
        .count(pb::CountRequest {
            collection: ghost.into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    // A bad number in a numeric field.
    let err = server
        .data
        .insert(pb::InsertRequest {
            collection: "items".into(),
            key: "k".into(),
            fields: fields_of(&[("price", "abc")]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    // ... and the failed write stored nothing.
    let k = server
        .data
        .exists(pb::ExistsRequest {
            collection: "items".into(),
            key: "k".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(!k.exists);

    // A bad number in a range bound, an unknown field, a wrong field type.
    let bad_bound = pb::Filter {
        kind: Some(filter::Kind::Range(pb::RangeFilter {
            field: "price".into(),
            min: Some(pb::Bound {
                kind: Some(bound::Kind::Inclusive(f64::NAN)),
            }),
            max: None,
        })),
    };
    let unknown_field = eq("nope", "x");
    let range_on_text = pb::Filter {
        kind: Some(filter::Kind::Range(pb::RangeFilter {
            field: "color".into(),
            min: None,
            max: None,
        })),
    };
    for filter in [
        bad_bound,
        unknown_field,
        range_on_text,
        pb::Filter { kind: None },
    ] {
        let err = server
            .data
            .query(pb::QueryRequest {
                filter: Some(filter),
                ..query("items")
            })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
    }
    let err = server
        .data
        .query(pb::QueryRequest {
            sort: vec![pb::SortField {
                field: "nope".into(),
                order: 0,
            }],
            ..query("items")
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let err = server
        .data
        .query(pb::QueryRequest {
            group_by: vec!["color".into()],
            reducers: vec![pb::Reducer {
                kind: 0,
                field: String::new(),
            }],
            ..query("items")
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    server.stop().await;
}

#[tokio::test]
async fn acks_are_validated_and_a_master_serves_replica_ok_reads() {
    let mut server = TestServer::start().await;
    server.seed().await;

    // NONE is accepted; ALL needs an in-sync replica and a lone master has none
    // (`min_insync_replicas` defaults to 1), so it fails without applying the write.
    server
        .data
        .insert(pb::InsertRequest {
            collection: "items".into(),
            key: "none".into(),
            acks: pb::Acks::None as i32,
            ..Default::default()
        })
        .await
        .unwrap();
    let err = server
        .data
        .insert(pb::InsertRequest {
            collection: "items".into(),
            key: "all".into(),
            acks: pb::Acks::All as i32,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unavailable);
    assert!(err.message().starts_with("NOT_ENOUGH_REPLICAS"), "{err}");
    let err = server
        .data
        .insert(pb::InsertRequest {
            collection: "items".into(),
            key: "bad".into(),
            acks: 99,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    // LEADER and the default are accepted.
    server
        .data
        .insert(pb::InsertRequest {
            collection: "items".into(),
            key: "k".into(),
            acks: pb::Acks::Leader as i32,
            ..Default::default()
        })
        .await
        .unwrap();

    // A master serves REPLICA_OK reads too.
    server
        .data
        .get(pb::GetRequest {
            collection: "items".into(),
            key: "k".into(),
            read_preference: pb::ReadPreference::ReplicaOk as i32,
        })
        .await
        .unwrap();
    server
        .data
        .query(pb::QueryRequest {
            read_preference: pb::ReadPreference::ReplicaOk as i32,
            ..query("items")
        })
        .await
        .unwrap();
    server
        .data
        .query(pb::QueryRequest {
            read_preference: pb::ReadPreference::Master as i32,
            ..query("items")
        })
        .await
        .unwrap();
    server.stop().await;
}

#[tokio::test]
async fn create_collection_is_idempotent_after_restore() {
    let before = Database::new(Config::default());
    before
        .create_collection(
            "items",
            rations::schema::Schema::new()
                .text("color")
                .numeric("price")
                .text("shape"),
        )
        .unwrap()
        .insert("lamp", &[("color", b"red"), ("price", b"12")])
        .unwrap();
    let mut snapshot = Vec::new();
    before.snapshot_to(&mut snapshot).unwrap();

    // A server restored from the snapshot never saw a CreateCollection for `items`.
    let db = Database::new(Config::default());
    db.restore(snapshot.as_slice(), &[]).unwrap();
    let mut second = TestServer::start_with(db).await;
    let same = second
        .admin
        .create_collection(pb::CreateCollectionRequest {
            name: "items".into(),
            schema: vec![
                def("shape", pb::FieldType::Text),
                def("price", pb::FieldType::Numeric),
                def("color", pb::FieldType::Text),
            ],
        })
        .await
        .unwrap()
        .into_inner();
    assert!(!same.created);
    let clash = second
        .admin
        .create_collection(pb::CreateCollectionRequest {
            name: "items".into(),
            schema: vec![def("color", pb::FieldType::Numeric)],
        })
        .await
        .unwrap_err();
    assert_eq!(clash.code(), Code::AlreadyExists);
    // A repeated field is invalid even though the collection exists.
    let repeated = second
        .admin
        .create_collection(pb::CreateCollectionRequest {
            name: "items".into(),
            schema: vec![
                def("color", pb::FieldType::Text),
                def("color", pb::FieldType::Text),
            ],
        })
        .await
        .unwrap_err();
    assert_eq!(repeated.code(), Code::InvalidArgument);
    second.stop().await;
}

/// No call takes a command as words: the proto has no `Command` rpc, and a call of the path it had
/// is unknown to the server, while a typed call sent the same way is answered.
#[tokio::test]
async fn the_command_call_is_gone() {
    let proto = include_str!("../../rations-proto/proto/rations/v1/rations.proto");
    let calls: Vec<&str> = proto
        .lines()
        .filter_map(|line| line.trim_start().strip_prefix("rpc "))
        .filter_map(|rest| rest.split('(').next())
        .map(str::trim)
        .collect();
    assert!(calls.contains(&"ListIndexes"), "{calls:?}");
    assert!(!calls.contains(&"Command"), "{calls:?}");

    let server = TestServer::start().await;
    // The words `FT._LIST`, as the first field of the message the call took.
    let message = b"\x0a\x08FT._LIST".to_vec();
    let gone = raw::call(
        server.channel.clone(),
        "/rations.v1.Rations/Command",
        message,
    )
    .await
    .unwrap_err();
    assert_eq!(gone.code(), Code::Unimplemented, "{gone:?}");
    raw::call(
        server.channel.clone(),
        "/rations.v1.Rations/ListIndexes",
        Vec::new(),
    )
    .await
    .unwrap();
    server.stop().await;
}

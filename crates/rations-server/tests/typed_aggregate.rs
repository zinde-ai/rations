//! The typed aggregation and cursor calls over a three-partition cluster (T215): every step
//! and reducer through any pod, and a cursor read in batches through different pods.

mod support;

use rations_server::pb::{self, aggregate_step::Kind, aggregate_value::Kind as V};
use support::error_words::Refused;
use support::typed_seed::{create_index, hash_set, numeric_sortable, tag, text, IndexSpec};
use support::{cluster_known, cluster_with, typed, Pod};
use tonic::Code;

async fn seeded() -> Vec<Pod> {
    seed(cluster_known(3, true).await).await
}

/// Creates the index `ix` with its 30 hashes on `pods`.
async fn seed(pods: Vec<Pod>) -> Vec<Pod> {
    create_index(
        &pods[0],
        &IndexSpec {
            name: "ix",
            prefixes: &["d:"],
            fields: vec![tag("cat"), numeric_sortable("price"), text("title")],
        },
    )
    .await;
    for i in 0..30 {
        let cat = format!("c{}", i % 3);
        let title = format!("red shoe t{i:02}");
        let price = i.to_string();
        let mut pairs = vec![("cat", cat.as_str()), ("title", title.as_str())];
        if i % 5 != 0 {
            pairs.push(("price", price.as_str()));
        }
        hash_set(&pods[i % 3], &format!("d:{i}"), &pairs).await;
    }
    pods
}

fn step(kind: Kind) -> pb::AggregateStep {
    pb::AggregateStep { kind: Some(kind) }
}

fn load(names: &[&str]) -> pb::AggregateStep {
    step(Kind::Load(pb::AggregateLoad {
        fields: names
            .iter()
            .map(|n| pb::ReturnField {
                name: (*n).into(),
                alias: String::new(),
            })
            .collect(),
        all: false,
    }))
}

fn reducer(function: &str, args: &[&str], alias: &str) -> pb::AggregateReducer {
    pb::AggregateReducer {
        function: function.into(),
        args: args.iter().map(|a| (*a).into()).collect(),
        alias: alias.into(),
    }
}

fn group_by(fields: &[&str], reducers: Vec<pb::AggregateReducer>) -> pb::AggregateStep {
    step(Kind::GroupBy(pb::AggregateGroupBy {
        fields: fields.iter().map(|f| (*f).into()).collect(),
        reducers,
    }))
}

/// An aggregation over the documents that have a price.
fn priced(steps: Vec<pb::AggregateStep>) -> pb::AggregateRequest {
    pb::AggregateRequest {
        query: "@price:[-inf +inf]".into(),
        ..request(steps)
    }
}

fn request(steps: Vec<pb::AggregateStep>) -> pb::AggregateRequest {
    pb::AggregateRequest {
        index: "ix".into(),
        query: "*".into(),
        steps,
        ..Default::default()
    }
}

/// A row as `name=value` words: a list as `[a,b]`, null as `nil`.
fn shown(row: &pb::AggregateRow) -> Vec<String> {
    row.fields
        .iter()
        .map(|f| {
            let value = match f.value.as_ref().and_then(|v| v.kind.as_ref()) {
                Some(V::Text(t)) => String::from_utf8_lossy(t).into_owned(),
                Some(V::List(l)) => format!(
                    "[{}]",
                    l.items
                        .iter()
                        .map(|i| String::from_utf8_lossy(i).into_owned())
                        .collect::<Vec<_>>()
                        .join(",")
                ),
                _ => "nil".to_owned(),
            };
            format!("{}={value}", f.name)
        })
        .collect()
}

fn desc(field: &str) -> pb::AggregateSortKey {
    pb::AggregateSortKey {
        field: field.into(),
        order: pb::Order::Desc as i32,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn groups_reducers_sort_and_limit() {
    let pods = seeded().await;
    let mut c = typed(&pods[1]).await;
    let r = c
        .aggregate(request(vec![
            group_by(
                &["cat"],
                vec![
                    reducer("COUNT", &[], "n"),
                    reducer("SUM", &["@price"], "total"),
                    reducer("MIN", &["@price"], "lo"),
                    reducer("MAX", &["@price"], "hi"),
                    reducer("AVG", &["@price"], "mean"),
                    reducer("COUNT_DISTINCT", &["@price"], "kinds"),
                ],
            ),
            step(Kind::SortBy(pb::AggregateSort {
                keys: vec![desc("total")],
                max: None,
            })),
        ]))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(r.total, 3);
    let rows: Vec<Vec<String>> = r.rows.iter().map(shown).collect();
    assert_eq!(
        rows[0],
        [
            "cat=c2",
            "n=10",
            "total=130",
            "lo=2",
            "hi=29",
            "mean=16.25",
            "kinds=8"
        ]
    );
    assert_eq!(rows[1][..3], ["cat=c0", "n=10", "total=120"]);
    assert_eq!(rows[2][..3], ["cat=c1", "n=10", "total=110"]);
    // TOLIST gives a list value, and LIMIT pages the rows.
    let r = c
        .aggregate(request(vec![
            group_by(&["cat"], vec![reducer("TOLIST", &["@cat"], "all")]),
            step(Kind::SortBy(pb::AggregateSort {
                keys: vec![pb::AggregateSortKey {
                    field: "cat".into(),
                    order: pb::Order::Asc as i32,
                }],
                max: Some(2),
            })),
            step(Kind::Limit(pb::SearchLimit {
                offset: 1,
                count: 1,
            })),
        ]))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(r.rows.len(), 1);
    assert_eq!(shown(&r.rows[0])[0], "cat=c1");
    assert!(
        shown(&r.rows[0])[1].starts_with("all=[c1"),
        "{:?}",
        shown(&r.rows[0])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn load_apply_filter_params_and_scores() {
    let pods = seeded().await;
    let mut c = typed(&pods[2]).await;
    let r = c
        .aggregate(priced(vec![
            load(&["price"]),
            step(Kind::Filter("@price > 25".into())),
            step(Kind::Apply(pb::AggregateApply {
                expression: "@price * 2".into(),
                alias: "dbl".into(),
            })),
            step(Kind::SortBy(pb::AggregateSort {
                keys: vec![desc("price")],
                max: None,
            })),
        ]))
        .await
        .unwrap()
        .into_inner();
    let rows: Vec<Vec<String>> = r.rows.iter().map(shown).collect();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0], ["price=29", "dbl=58"]);
    assert_eq!(rows[3], ["price=26", "dbl=52"]);
    // LOAD * and an alias.
    let aliased = step(Kind::Load(pb::AggregateLoad {
        fields: vec![pb::ReturnField {
            name: "cat".into(),
            alias: "category".into(),
        }],
        all: false,
    }));
    let r = c
        .aggregate(pb::AggregateRequest {
            query: "@cat:{c1} @price:[22 22]".into(),
            ..request(vec![aliased])
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(shown(&r.rows[0]), ["category=c1"]);
    let all = step(Kind::Load(pb::AggregateLoad {
        fields: vec![],
        all: true,
    }));
    let r = c
        .aggregate(pb::AggregateRequest {
            query: "@price:[22 22]".into(),
            ..request(vec![all])
        })
        .await
        .unwrap()
        .into_inner();
    let row = shown(&r.rows[0]);
    assert!(
        row.contains(&"cat=c1".to_owned()) && row.contains(&"price=22".to_owned()),
        "{row:?}"
    );
    // PARAMS, DIALECT, VERBATIM and a score in each row.
    let r = c
        .aggregate(pb::AggregateRequest {
            query: "@cat:{$c} red".into(),
            params: [("c".to_owned(), b"c2".to_vec())].into(),
            dialect: Some(2),
            verbatim: true,
            add_scores: true,
            timeout_ms: Some(1000),
            ..request(vec![
                load(&["cat"]),
                step(Kind::Limit(pb::SearchLimit {
                    offset: 0,
                    count: 1,
                })),
            ])
        })
        .await
        .unwrap()
        .into_inner();
    let row = shown(&r.rows[0]);
    assert!(
        row.iter().any(|f| f.starts_with("__score=")) && row.contains(&"cat=c2".to_owned()),
        "{row:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_fields_restricts_the_words_on_every_partition() {
    let pods = seeded().await;
    let mut c = typed(&pods[1]).await;
    let count = step(Kind::GroupBy(pb::AggregateGroupBy {
        fields: vec!["cat".into()],
        reducers: vec![],
    }));
    // Every title has "red"; `cat` is a tag and holds no words.
    for (fields, documents, groups) in [(&["title"][..], 30, 3), (&["cat"], 0, 0), (&[], 30, 3)] {
        for (steps, rows) in [
            (vec![load(&["cat"])], documents),
            (vec![count.clone()], groups),
        ] {
            let r = c
                .aggregate(pb::AggregateRequest {
                    query: "red".into(),
                    in_fields: fields.iter().map(|f| (*f).to_owned()).collect(),
                    ..request(steps)
                })
                .await
                .unwrap()
                .into_inner();
            assert_eq!(r.rows.len(), rows, "{fields:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cursor_is_read_in_batches_through_different_pods() {
    let pods = seeded().await;
    let mut first = typed(&pods[0]).await;
    let mut second = typed(&pods[1]).await;
    let mut third = typed(&pods[2]).await;
    let batch = first
        .aggregate_cursor(pb::AggregateCursorRequest {
            aggregate: Some(request(vec![load(&["cat"])])),
            count: Some(12),
            max_idle_ms: Some(60_000),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!((batch.rows.len(), batch.id != 0), (12, true));
    let read = |id| pb::CursorReadRequest {
        index: "ix".into(),
        id,
        count: None,
    };
    let mid = second
        .cursor_read(read(batch.id))
        .await
        .unwrap()
        .into_inner();
    assert_eq!((mid.rows.len(), mid.id), (12, batch.id));
    let last = third
        .cursor_read(read(batch.id))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        (last.rows.len(), last.id),
        (6, 0),
        "the short batch ends the cursor"
    );
    let gone = second.cursor_read(read(batch.id)).await.unwrap_err();
    assert_eq!(gone.code(), Code::NotFound, "{gone:?}");

    // Delete and GC; a read with its own count.
    let open = first
        .aggregate_cursor(pb::AggregateCursorRequest {
            aggregate: Some(request(vec![load(&["cat"])])),
            count: Some(5),
            max_idle_ms: None,
        })
        .await
        .unwrap()
        .into_inner();
    let part = third
        .cursor_read(pb::CursorReadRequest {
            index: "ix".into(),
            id: open.id,
            count: Some(7),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(part.rows.len(), 7);
    second
        .cursor_delete(pb::CursorRequest {
            index: "ix".into(),
            id: open.id,
        })
        .await
        .unwrap();
    let gone = first.cursor_read(read(open.id)).await.unwrap_err();
    assert_eq!(gone.code(), Code::NotFound);
    let swept = first
        .cursor_sweep(pb::CursorSweepRequest { index: "ix".into() })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(swept.freed, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cursor_over_sorted_rows_gives_them_all_in_order_through_another_pod() {
    let pods = seeded().await;
    let mut first = typed(&pods[0]).await;
    let mut other = typed(&pods[1]).await;
    let sorted = request(vec![
        load(&["title"]),
        step(Kind::SortBy(pb::AggregateSort {
            keys: vec![pb::AggregateSortKey {
                field: "title".into(),
                order: pb::Order::Asc as i32,
            }],
            max: None,
        })),
        step(Kind::Limit(pb::SearchLimit {
            offset: 0,
            count: 100,
        })),
    ]);
    let mut batch = first
        .aggregate_cursor(pb::AggregateCursorRequest {
            aggregate: Some(sorted),
            count: Some(12),
            max_idle_ms: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert_ne!(batch.id, 0, "30 rows do not fit the first batch");
    let mut rows: Vec<Vec<String>> = batch.rows.iter().map(shown).collect();
    while batch.id != 0 {
        batch = other
            .cursor_read(pb::CursorReadRequest {
                index: "ix".into(),
                id: batch.id,
                count: Some(12),
            })
            .await
            .unwrap()
            .into_inner();
        rows.extend(batch.rows.iter().map(shown));
    }
    let expected: Vec<Vec<String>> = (0..30)
        .map(|i| vec![format!("title=red shoe t{i:02}")])
        .collect();
    assert_eq!(rows, expected);
}

/// A cursor of `ix` with 30 rows, 5 to a batch, opened through pod 0 as `index`.
async fn open_cursor(pod: &Pod, index: &str) -> pb::CursorBatchResponse {
    typed(pod)
        .await
        .aggregate_cursor(pb::AggregateCursorRequest {
            aggregate: Some(pb::AggregateRequest {
                index: index.into(),
                ..request(vec![load(&["cat"])])
            }),
            count: Some(5),
            max_idle_ms: Some(60_000),
        })
        .await
        .unwrap()
        .into_inner()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cursor_above_the_bytes_is_refused_and_open_ones_go_on() {
    let limited = |_, node: rations_server::Node| node.with_max_cursor_bytes(10_000);
    let pods = seed(cluster_with(3, true, limited).await).await;
    let mut client = typed(&pods[0]).await;
    let open = |count| pb::AggregateCursorRequest {
        aggregate: Some(request(vec![load(&["cat"])])),
        count: Some(count),
        max_idle_ms: Some(60_000),
    };
    let mut ids = Vec::new();
    let refused = loop {
        match client.aggregate_cursor(open(5)).await {
            Ok(batch) => ids.push(batch.into_inner().id),
            Err(status) => break status,
        }
        assert!(ids.len() < 100, "nothing is refused");
    };
    assert_eq!(refused.code(), Code::ResourceExhausted, "{refused}");
    let text = "too many open cursors on this pod: the rows they keep may take at most 10000 bytes";
    assert!(refused.message().starts_with(text), "{refused}");
    assert!(!ids.is_empty());
    // A result of one batch is not kept, and another pod has room of its own.
    let whole = client
        .aggregate_cursor(open(31))
        .await
        .unwrap()
        .into_inner();
    assert_eq!((whole.rows.len(), whole.id), (30, 0));
    assert_ne!(open_cursor(&pods[1], "ix").await.id, 0);

    // The open ones give all their rows, also through another pod.
    for id in ids {
        let read = pb::CursorReadRequest {
            index: "ix".into(),
            id,
            count: Some(100),
        };
        let mut through = typed(&pods[2]).await;
        let rest = through.cursor_read(read).await.unwrap().into_inner();
        assert_eq!((rest.rows.len(), rest.id), (25, 0));
    }
    assert_ne!(open_cursor(&pods[0], "ix").await.id, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zero_cursor_bytes_is_no_limit() {
    let unlimited = |_, node: rations_server::Node| node.with_max_cursor_bytes(0);
    let pods = seed(cluster_with(3, true, unlimited).await).await;
    let open = open_cursor(&pods[0], "ix").await;
    assert_ne!(open.id, 0);
    let read = pb::CursorReadRequest {
        index: "ix".into(),
        id: open.id,
        count: Some(100),
    };
    let rest = typed(&pods[0]).await.cursor_read(read).await;
    let rest = rest.unwrap().into_inner();
    assert_eq!((open.rows.len(), rest.rows.len(), rest.id), (5, 25, 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cursor_is_used_only_through_its_own_index_or_an_alias_of_it() {
    let pods = seeded().await;
    let mut first = typed(&pods[0]).await;
    let mut second = typed(&pods[1]).await;
    first
        .create_index(pb::CreateIndexRequest {
            name: "other".into(),
            prefixes: vec!["o:".into()],
            fields: vec![pb::IndexField {
                name: "cat".into(),
                r#type: pb::IndexFieldType::Tag as i32,
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .unwrap();
    first
        .add_alias(pb::AliasRequest {
            alias: "ix_alias".into(),
            index: "ix".into(),
        })
        .await
        .unwrap();
    let read = |index: &str, id, count| pb::CursorReadRequest {
        index: index.into(),
        id,
        count,
    };
    let delete = |index: &str, id| pb::CursorRequest {
        index: index.into(),
        id,
    };

    // Rule 1: a read through another index is refused, naming the cursor's own index, and
    // takes none of its rows. Through any pod.
    let open = open_cursor(&pods[0], "ix").await;
    for client in [&mut first, &mut second] {
        let refused = client
            .cursor_read(read("other", open.id, Some(3)))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::NotFound, "{refused:?}");
        assert!(refused.message().contains("'ix'"), "{refused:?}");
    }
    let mut rows = open.rows.len();
    let mut id = open.id;
    while id != 0 {
        let batch = second
            .cursor_read(read("ix", id, None))
            .await
            .unwrap()
            .into_inner();
        rows += batch.rows.len();
        id = batch.id;
    }
    assert_eq!(rows, 30, "the refused reads used up no row");

    // Rule 2: a delete through another index is refused and frees nothing; an index that
    // does not exist is NotFound as before.
    let open = open_cursor(&pods[0], "ix").await;
    for client in [&mut first, &mut second] {
        let refused = client
            .cursor_delete(delete("other", open.id))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::NotFound, "{refused:?}");
        assert!(refused.message().contains("'ix'"), "{refused:?}");
    }
    let missing = first
        .cursor_delete(delete("nope", open.id))
        .await
        .unwrap_err();
    assert_eq!(missing.code(), Code::NotFound, "{missing:?}");
    let all = second.cursor_read(read("ix", open.id, Some(100))).await;
    assert!(all.is_ok(), "the cursor is still there: {all:?}");

    // Rule 3: an alias of the index reaches the cursor for a read and a delete, and the
    // cursor has one position whichever name reads it. It also opens a cursor.
    let open = open_cursor(&pods[0], "ix_alias").await;
    let by_alias = second
        .cursor_read(read("ix_alias", open.id, Some(2)))
        .await
        .unwrap()
        .into_inner();
    let by_name = first
        .cursor_read(read("ix", open.id, Some(2)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!((by_alias.rows.len(), by_name.rows.len()), (2, 2));
    assert_ne!(by_alias.rows, by_name.rows);
    second
        .cursor_delete(delete("ix_alias", open.id))
        .await
        .unwrap();
    let gone = first
        .cursor_read(read("ix", open.id, None))
        .await
        .unwrap_err();
    assert_eq!(gone.code(), Code::NotFound, "{gone:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_alias_named_like_a_cursor_call_changes_nothing() {
    let pods = seeded().await;
    let mut first = typed(&pods[0]).await;
    let mut second = typed(&pods[1]).await;
    for alias in ["DEL", "GC", "READ"] {
        first
            .add_alias(pb::AliasRequest {
                alias: alias.into(),
                index: "ix".into(),
            })
            .await
            .unwrap();
    }
    // By the index's name, and by an alias that is also the name of the call.
    for index in ["ix", "DEL"] {
        let open = open_cursor(&pods[0], index).await;
        let read = pb::CursorReadRequest {
            index: index.into(),
            id: open.id,
            count: None,
        };
        let batch = second.cursor_read(read.clone()).await.unwrap().into_inner();
        assert_eq!((batch.rows.len(), batch.id), (5, open.id), "{index}");
        second
            .cursor_delete(pb::CursorRequest {
                index: index.into(),
                id: open.id,
            })
            .await
            .unwrap();
        let gone = first.cursor_read(read).await.unwrap_err();
        assert_eq!(gone.code(), Code::NotFound, "{index}: {gone:?}");
    }
    for index in ["ix", "GC"] {
        let swept = first
            .cursor_sweep(pb::CursorSweepRequest {
                index: index.into(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(swept.freed, 0, "{index}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wrong_request_has_a_status_code() {
    let pods = seeded().await;
    let mut c = typed(&pods[0]).await;
    let code = |e: tonic::Status| e.code();
    let nope = pb::AggregateRequest {
        index: "nope".into(),
        ..request(vec![])
    };
    assert_eq!(code(c.aggregate(nope).await.unwrap_err()), Code::NotFound);
    // A step with no kind, a bad expression, an unknown reducer.
    assert_eq!(
        code(
            c.aggregate(request(vec![pb::AggregateStep { kind: None }]))
                .await
                .unwrap_err()
        ),
        Code::InvalidArgument
    );
    assert_eq!(
        code(
            c.aggregate(request(vec![step(Kind::Filter("@price >".into()))]))
                .await
                .unwrap_err()
        ),
        Code::InvalidArgument
    );
    let bad = group_by(&["cat"], vec![reducer("NOPE", &[], "x")]);
    assert_eq!(
        code(c.aggregate(request(vec![bad])).await.unwrap_err()),
        Code::InvalidArgument
    );
    // A cursor request without its aggregation; a cursor that does not exist; an unknown index.
    assert_eq!(
        code(
            c.aggregate_cursor(pb::AggregateCursorRequest::default())
                .await
                .unwrap_err()
        ),
        Code::InvalidArgument
    );
    let read = pb::CursorReadRequest {
        index: "ix".into(),
        id: 12345,
        count: None,
    };
    assert_eq!(code(c.cursor_read(read).await.unwrap_err()), Code::NotFound);
    let read = pb::CursorReadRequest {
        index: "nope".into(),
        id: 1,
        count: None,
    };
    assert_eq!(code(c.cursor_read(read).await.unwrap_err()), Code::NotFound);
}

/// A refused aggregation repeats names of the request, whatever they read like.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn names_that_read_like_another_failure_are_wrong_arguments() {
    let pods = seeded().await;
    let mut c = typed(&pods[0]).await;
    for name in [
        "no such index",
        "no such field",
        "already exists",
        "too many open cursors",
        "server task failed",
    ] {
        let sort = step(Kind::SortBy(pb::AggregateSort {
            keys: vec![desc(name)],
            ..Default::default()
        }));
        let refused = c.aggregate(request(vec![sort])).await.unwrap_err();
        assert_eq!(refused.code(), Code::InvalidArgument, "{name}: {refused}");
        assert!(refused.message().contains(name), "{refused}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_reducer_is_reachable_from_the_typed_message() {
    let pods = seeded().await;
    let mut c = typed(&pods[0]).await;
    let r = c
        .aggregate(pb::AggregateRequest {
            query: "@price:[-inf +inf]".into(),
            ..request(vec![group_by(
                &["cat"],
                vec![
                    reducer("STDDEV", &["@price"], "sd"),
                    reducer("FIRST_VALUE", &["@title"], "first"),
                    reducer("RANDOM_SAMPLE", &["@title", "2"], "sample"),
                    reducer("COUNT_DISTINCTISH", &["@price"], "approx"),
                    reducer("QUANTILE", &["@price", "0.5"], "median"),
                    reducer("TOLIST", &["@price"], "prices"),
                ],
            )])
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(r.rows.len(), 3);
    let names: Vec<&str> = r.rows[0].fields.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(
        names,
        ["cat", "sd", "first", "sample", "approx", "median", "prices"]
    );
}

/// Every call goes to each pod, so an error comes from the pod asked and from the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn error_texts_name_no_command_words() {
    const BAD: Code = Code::InvalidArgument;
    let pods = seeded().await;
    create_index(
        &pods[0],
        &IndexSpec {
            name: "other",
            prefixes: &["o:"],
            fields: vec![pb::IndexField {
                no_index: true,
                ..tag("cat")
            }],
        },
    )
    .await;
    let by = |function: &str, args: &[&str]| group_by(&["cat"], vec![reducer(function, args, "")]);
    let sorted = |field: &str, max: Option<u64>| {
        step(Kind::SortBy(pb::AggregateSort {
            keys: vec![desc(field)],
            max,
        }))
    };
    let apply = |expression: &str| {
        step(Kind::Apply(pb::AggregateApply {
            expression: expression.into(),
            alias: "x".into(),
        }))
    };
    let steps: Vec<(&str, Vec<pb::AggregateStep>)> = vec![
        (
            "a step without a kind",
            vec![pb::AggregateStep { kind: None }],
        ),
        ("an unknown group field", vec![group_by(&["none"], vec![])]),
        (
            "a group field twice",
            vec![group_by(&["cat", "cat"], vec![])],
        ),
        (
            "load after group_by",
            vec![by("COUNT", &[]), load(&["price"])],
        ),
        (
            "sort_by twice",
            vec![sorted("price", None), sorted("cat", None)],
        ),
        ("an unknown sort field", vec![sorted("none", None)]),
        ("a max past 2^63", vec![sorted("price", Some(u64::MAX))]),
        (
            "a limit past 2^63",
            vec![step(Kind::Limit(pb::SearchLimit {
                offset: u64::MAX,
                count: 1,
            }))],
        ),
        ("an unknown reducer", vec![by("nope", &[])]),
        ("a reducer of nothing", vec![by("FIRST_VALUE", &[])]),
        ("a reducer of an unknown field", vec![by("SUM", &["@none"])]),
        (
            "a quantile without a number",
            vec![by("QUANTILE", &["@price"])],
        ),
        ("an expression", vec![apply("1 +")]),
        ("an unknown function", vec![apply("nope(1)")]),
        ("an unknown field", vec![apply("@none + 1")]),
        ("a filter", vec![step(Kind::Filter("@price >".into()))]),
        (
            "a field a row does not have",
            vec![load(&["none"]), apply("@none + 1"), sorted("x", None)],
        ),
    ];
    let requests: Vec<(&str, Code, pb::AggregateRequest)> = vec![
        (
            "no index",
            Code::NotFound,
            pb::AggregateRequest {
                index: "none".into(),
                ..request(vec![])
            },
        ),
        (
            "a query",
            BAD,
            pb::AggregateRequest {
                query: "(".into(),
                ..request(vec![])
            },
        ),
        (
            "dialect 0",
            BAD,
            pb::AggregateRequest {
                dialect: Some(0),
                ..request(vec![])
            },
        ),
        (
            "a timeout past 2^63",
            BAD,
            pb::AggregateRequest {
                timeout_ms: Some(u64::MAX),
                ..request(vec![])
            },
        ),
        (
            "a field that is not indexed",
            BAD,
            pb::AggregateRequest {
                index: "other".into(),
                ..request(vec![by("COUNT", &[])])
            },
        ),
    ];
    let cursor = |aggregate, count, max_idle_ms| pb::AggregateCursorRequest {
        aggregate,
        count,
        max_idle_ms,
    };
    let open = || Some(request(vec![load(&["price"])]));
    // One cursor on each pod, read and deleted through the wrong index on every pod.
    let mut ids = Vec::new();
    for pod in &pods {
        ids.push(open_cursor(pod, "ix").await.id);
    }
    let read = |index: &str, id| pb::CursorReadRequest {
        index: index.into(),
        id,
        count: None,
    };
    let delete = |index: &str, id| pb::CursorRequest {
        index: index.into(),
        id,
    };
    let mut refused = Refused::default();
    for pod in &pods {
        let mut c = typed(pod).await;
        for (what, steps) in &steps {
            refused.add(what, BAD, c.aggregate(request(steps.clone())).await);
        }
        for (what, code, request) in &requests {
            refused.add(what, *code, c.aggregate(request.clone()).await);
        }
        for (what, code, request) in [
            ("a cursor of nothing", BAD, cursor(None, None, None)),
            (
                "a cursor on no index",
                Code::NotFound,
                cursor(Some(requests[0].2.clone()), None, None),
            ),
            ("a batch of 0 rows", BAD, cursor(open(), Some(0), None)),
            ("an idle time of 0", BAD, cursor(open(), None, Some(0))),
        ] {
            refused.add(what, code, c.aggregate_cursor(request).await);
        }
        refused.add(
            "read no cursor",
            Code::NotFound,
            c.cursor_read(read("ix", 4)).await,
        );
        refused.add(
            "read on no index",
            Code::NotFound,
            c.cursor_read(read("none", 4)).await,
        );
        refused.add(
            "delete no cursor",
            Code::NotFound,
            c.cursor_delete(delete("ix", 4)).await,
        );
        for id in &ids {
            refused.add(
                "read by another index",
                Code::NotFound,
                c.cursor_read(read("other", *id)).await,
            );
            refused.add(
                "delete by another index",
                Code::NotFound,
                c.cursor_delete(delete("other", *id)).await,
            );
        }
        let sweep = pb::CursorSweepRequest {
            index: "none".into(),
        };
        refused.add(
            "sweep on no index",
            Code::NotFound,
            c.cursor_sweep(sweep).await,
        );
    }
    // The limit of open cursors: one is open on this pod.
    let mut c = typed(&pods[0]).await;
    let one = || cursor(open(), Some(1), None);
    for _ in 1..128 {
        c.aggregate_cursor(one()).await.unwrap();
    }
    refused.add(
        "too many cursors",
        Code::ResourceExhausted,
        c.aggregate_cursor(one()).await,
    );
    refused.check();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_aggregation_by_prefix_names_its_index() {
    let pods = seeded().await;
    let cats = IndexSpec {
        name: "cats",
        prefixes: &["d:"],
        fields: vec![tag("cat")],
    };
    create_index(&pods[0], &cats).await;
    let mut client = typed(&pods[1]).await;
    client
        .add_alias(pb::AliasRequest {
            alias: "other".into(),
            index: "ix".into(),
        })
        .await
        .unwrap();
    let count = group_by(&["cat"], vec![reducer("COUNT", &[], "n")]);
    let sum = group_by(&["cat"], vec![reducer("SUM", &["@price"], "sum")]);
    let by_cat = |step| {
        let order = Kind::SortBy(pb::AggregateSort {
            keys: vec![desc("cat")],
            max: None,
        });
        vec![step, self::step(order)]
    };
    // The fields that the steps read choose the index.
    for (steps, index) in [(by_cat(count), "cats"), (by_cat(sum), "ix")] {
        let named = pb::AggregateRequest {
            index: index.into(),
            ..request(steps)
        };
        let picked = pb::AggregateRequest {
            index: String::new(),
            key_prefix: Some("d:".into()),
            ..named.clone()
        };
        let named = client.aggregate(named).await.unwrap().into_inner();
        let answer = client.aggregate(picked.clone()).await.unwrap().into_inner();
        assert_eq!((answer.index.as_str(), answer.rows.len()), (index, 3));
        assert_eq!(answer, named);

        // The cursor gives the same rows, read through the index that each batch names.
        let open = pb::AggregateCursorRequest {
            aggregate: Some(picked),
            count: Some(2),
            max_idle_ms: Some(60_000),
        };
        let first = client.aggregate_cursor(open).await.unwrap().into_inner();
        assert_eq!((first.index.as_str(), first.rows.len()), (index, 2));
        let read = pb::CursorReadRequest {
            index: first.index,
            id: first.id,
            count: None,
        };
        let mut other = typed(&pods[2]).await;
        let last = other.cursor_read(read).await.unwrap().into_inner();
        assert_eq!((last.index.as_str(), last.id), (index, 0));
        assert_eq!([first.rows, last.rows].concat(), answer.rows);
    }
    // A cursor opened and read through an alias names the index.
    let open = open_cursor(&pods[0], "other").await;
    let read = pb::CursorReadRequest {
        index: "other".into(),
        id: open.id,
        count: None,
    };
    let next = client.cursor_read(read).await.unwrap().into_inner();
    assert_eq!((open.index.as_str(), next.index.as_str()), ("ix", "ix"));
}

/// The text for a document without `price`: every fifth one of the seed.
const NO_PRICE: &str = "Could not find the value for a parameter name, consider using exists() \
                        if applicable for price";

/// By price, the documents without one last.
fn by_price() -> pb::AggregateStep {
    step(Kind::SortBy(pb::AggregateSort {
        keys: vec![pb::AggregateSortKey {
            field: "price".into(),
            order: pb::Order::Asc as i32,
        }],
        max: Some(30),
    }))
}

fn twice_price() -> pb::AggregateStep {
    step(Kind::Apply(pb::AggregateApply {
        expression: "@price * 2".into(),
        alias: "double".into(),
    }))
}

async fn answered(pod: &Pod, query: &str, steps: Vec<pb::AggregateStep>) -> pb::AggregateResponse {
    let request = pb::AggregateRequest {
        index: "ix".into(),
        query: query.into(),
        steps,
        ..Default::default()
    };
    typed(pod)
        .await
        .aggregate(request)
        .await
        .unwrap()
        .into_inner()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_missing_field_that_ends_the_rows_is_reported() {
    let pods = seeded().await;
    let found = answered(&pods[1], "*", vec![by_price(), twice_price()]).await;
    assert_eq!(found.rows.len(), 24);
    assert_eq!(found.warnings, [NO_PRICE]);
    let none = answered(
        &pods[2],
        "@title:t05",
        vec![load(&["price"]), twice_price()],
    )
    .await;
    assert!(none.rows.is_empty());
    assert_eq!(none.warnings, [NO_PRICE]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_guarded_field_or_a_full_page_reports_nothing() {
    let pods = seeded().await;
    let guard = step(Kind::Filter("exists(@price)".into()));
    let found = answered(&pods[1], "*", vec![by_price(), guard, twice_price()]).await;
    assert_eq!(found.rows.len(), 24);
    assert!(found.warnings.is_empty(), "{:?}", found.warnings);
    // How many documents the unsorted read gives before the first one without a price.
    // Of these, one in five has none, so that a document with a price is read first.
    let query = "@title:(t01|t02|t03|t04|t05)";
    let all = answered(&pods[1], query, vec![load(&["price"])]).await;
    let before = all
        .rows
        .iter()
        .position(|row| {
            let value = row
                .fields
                .first()
                .and_then(|f| f.value.as_ref()?.kind.as_ref());
            !matches!(value, Some(V::Text(_)))
        })
        .unwrap();
    assert!(before > 0, "a page can be full before it");
    let page = step(Kind::Limit(pb::SearchLimit {
        offset: 0,
        count: before as u64,
    }));
    let steps = vec![load(&["price"]), twice_price(), page];
    let full = answered(&pods[1], query, steps).await;
    assert_eq!(full.rows.len(), before);
    assert!(full.warnings.is_empty(), "{:?}", full.warnings);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sort_or_group_after_a_missing_field_is_refused() {
    let pods = seeded().await;
    let sort = step(Kind::SortBy(pb::AggregateSort {
        keys: vec![pb::AggregateSortKey {
            field: "double".into(),
            order: pb::Order::Asc as i32,
        }],
        max: None,
    }));
    for later in [sort, group_by(&["double"], Vec::new())] {
        let request = pb::AggregateRequest {
            index: "ix".into(),
            query: "*".into(),
            steps: vec![load(&["price"]), twice_price(), later],
            ..Default::default()
        };
        let mut client = typed(&pods[0]).await;
        let refused = client.aggregate(request.clone()).await.unwrap_err();
        assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
        assert!(refused.message().ends_with("for price"), "{refused:?}");
        let cursor = pb::AggregateCursorRequest {
            aggregate: Some(request),
            count: Some(5),
            max_idle_ms: None,
        };
        let refused = client.aggregate_cursor(cursor).await.unwrap_err();
        assert!(refused.message().ends_with("for price"), "{refused:?}");
    }
}

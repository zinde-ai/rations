//! The typed index calls over a three-partition cluster (T212): every call, through any pod,
//! and the status codes of the errors.

mod support;

use rations_server::partition_of;
use rations_server::pb::{
    self, aggregate_step::Kind as Step, aggregate_value::Kind as Val, IndexFieldType as Type,
};
use support::error_words::Refused;
use support::typed_seed::{hash_get, hash_set};
use support::{cluster, typed};
use tonic::Code;

fn field(name: &str, kind: Type) -> pb::IndexField {
    pb::IndexField {
        name: name.to_owned(),
        r#type: kind as i32,
        ..Default::default()
    }
}

fn shop() -> pb::CreateIndexRequest {
    pb::CreateIndexRequest {
        name: "shop".to_owned(),
        prefixes: vec!["item:".to_owned()],
        fields: vec![
            pb::IndexField {
                alias: "name".to_owned(),
                weight: Some(2.0),
                no_stem: true,
                ..field("title", Type::Text)
            },
            pb::IndexField {
                separator: "|".to_owned(),
                case_sensitive: true,
                ..field("cat", Type::Tag)
            },
            pb::IndexField {
                sortable: true,
                ..field("price", Type::Numeric)
            },
        ],
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_is_created_described_altered_and_dropped_through_any_pod() {
    let pods = cluster(3).await;
    let mut first = typed(&pods[0]).await;
    let mut other = typed(&pods[2]).await;

    first.create_index(shop()).await.unwrap();
    assert_eq!(
        other
            .list_indexes(pb::ListIndexesRequest {})
            .await
            .unwrap()
            .into_inner()
            .names,
        ["shop"]
    );

    let info = other
        .get_index(pb::GetIndexRequest {
            name: "shop".to_owned(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(info.name, "shop");
    assert_eq!(info.prefixes, ["item:"]);
    assert_eq!(info.default_score, 1.0);
    assert_eq!(info.num_docs, 0);
    assert_eq!(info.fields.len(), 3);
    let title = &info.fields[0];
    assert_eq!(
        (title.name.as_str(), title.alias.as_str()),
        ("title", "name")
    );
    assert_eq!((title.weight, title.no_stem), (Some(2.0), true));
    let cat = &info.fields[1];
    assert_eq!((cat.separator.as_str(), cat.case_sensitive), ("|", true));
    assert!(info.fields[2].sortable);

    // Hashes under the prefix are counted over every partition.
    for i in 0..12 {
        hash_set(
            &pods[1],
            &format!("item:{i}"),
            &[("cat", &format!("c{}|x", i % 2)), ("price", &i.to_string())],
        )
        .await;
    }
    let info = first
        .get_index(pb::GetIndexRequest {
            name: "shop".to_owned(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(info.num_docs, 12);

    // The tag values come back sorted.
    let tags = other
        .tag_values(pb::TagValuesRequest {
            index: "shop".to_owned(),
            field: "cat".to_owned(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(tags.values, [b"c0".to_vec(), b"c1".to_vec(), b"x".to_vec()]);

    // ALTER adds a field.
    first
        .alter_index(pb::AlterIndexRequest {
            name: "shop".to_owned(),
            add_fields: vec![field("brand", Type::Tag)],
        })
        .await
        .unwrap();
    let info = other
        .get_index(pb::GetIndexRequest {
            name: "shop".to_owned(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(info.fields.len(), 4);

    // Aliases.
    first
        .add_alias(pb::AliasRequest {
            alias: "store".to_owned(),
            index: "shop".to_owned(),
        })
        .await
        .unwrap();
    let by_alias = other
        .get_index(pb::GetIndexRequest {
            name: "store".to_owned(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(by_alias.name, "shop");
    first
        .create_index(pb::CreateIndexRequest {
            name: "shop2".to_owned(),
            fields: vec![field("t", Type::Tag)],
            ..Default::default()
        })
        .await
        .unwrap();
    other
        .update_alias(pb::AliasRequest {
            alias: "store".to_owned(),
            index: "shop2".to_owned(),
        })
        .await
        .unwrap();
    let by_alias = first
        .get_index(pb::GetIndexRequest {
            name: "store".to_owned(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(by_alias.name, "shop2");
    other
        .delete_alias(pb::AliasRequest {
            alias: "store".to_owned(),
            index: String::new(),
        })
        .await
        .unwrap();
    let gone = first
        .get_index(pb::GetIndexRequest {
            name: "store".to_owned(),
        })
        .await
        .unwrap_err();
    assert_eq!(gone.code(), Code::NotFound);

    // Drop keeps the hashes unless asked.
    first
        .drop_index(pb::DropIndexRequest {
            name: "shop".to_owned(),
            delete_documents: false,
        })
        .await
        .unwrap();
    let kept = other
        .key_exists(pb::KeysRequest {
            keys: vec!["item:1".to_owned()],
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(kept.count, 1);
    first
        .drop_index(pb::DropIndexRequest {
            name: "shop2".to_owned(),
            delete_documents: true,
        })
        .await
        .unwrap();
    assert!(first
        .list_indexes(pb::ListIndexesRequest {})
        .await
        .unwrap()
        .into_inner()
        .names
        .is_empty());
}

/// The definition that `pod` shows has the plain name and a partition's part of every search uses
/// it, on an index created with the field and on one it is added to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_field_may_be_named_like_an_option() {
    let pods = cluster(3).await;
    let mut first = typed(&pods[0]).await;
    let mut other = typed(&pods[2]).await;
    let names = [
        "sortable",
        "unf",
        "noindex",
        "indexmissing",
        "indexempty",
        "casesensitive",
        "separator",
        "nostem",
        "withsuffixtrie",
        "weight",
        "analyzer",
        "languageversions",
        "phonetic",
        "as",
        "text",
        "tag",
        "numeric",
        "schema",
        "prefix",
        "filter",
        "add",
        "skipinitialscan",
        "analyzers",
        "score",
        "WEIGHT",
        "Sortable",
    ];
    // Hashes on every partition.
    for i in 0..12 {
        let value = format!("c{}", i % 2);
        let mut fields = vec![("a", "1"), ("b", "1")];
        fields.extend(names.iter().map(|name| (*name, value.as_str())));
        hash_set(&pods[1], &format!("d:{i}"), &fields).await;
    }
    for name in names {
        for kind in [Type::Tag, Type::Text, Type::Numeric] {
            let index = |index: &str, fields: Vec<pb::IndexField>| pb::CreateIndexRequest {
                name: index.to_owned(),
                prefixes: vec!["d:".to_owned()],
                fields,
                ..Default::default()
            };
            let made = vec![field("a", kind), field(name, Type::Tag), field("b", kind)];
            first
                .create_index(index("made", made))
                .await
                .unwrap_or_else(|e| panic!("{name}: {e}"));
            first
                .create_index(index("altered", vec![field("a", kind)]))
                .await
                .unwrap();
            first
                .alter_index(pb::AlterIndexRequest {
                    name: "altered".to_owned(),
                    add_fields: vec![field("b", kind), field(name, Type::Tag)],
                })
                .await
                .unwrap_or_else(|e| panic!("{name}: {e}"));
            for (index, fields) in [("made", ["a", name, "b"]), ("altered", ["a", "b", name])] {
                let info = other
                    .get_index(pb::GetIndexRequest {
                        name: index.to_owned(),
                    })
                    .await
                    .unwrap()
                    .into_inner();
                let shown: Vec<(&str, &str)> = info
                    .fields
                    .iter()
                    .map(|f| (f.name.as_str(), f.alias.as_str()))
                    .collect();
                assert_eq!(shown, fields.map(|f| (f, "")), "{name} in {index}");
                let found = other
                    .search(keys_request(index, &format!("@{name}:{{c1}}")))
                    .await
                    .unwrap_or_else(|e| panic!("{name} in {index}: {e}"))
                    .into_inner();
                assert_eq!(found.total, 6, "{name} in {index}");
                let values = other
                    .tag_values(pb::TagValuesRequest {
                        index: index.to_owned(),
                        field: name.to_owned(),
                    })
                    .await
                    .unwrap()
                    .into_inner()
                    .values;
                assert_eq!(values, [b"c0".to_vec(), b"c1".to_vec()], "{name}");
                first
                    .drop_index(pb::DropIndexRequest {
                        name: index.to_owned(),
                        delete_documents: false,
                    })
                    .await
                    .unwrap();
            }
        }
    }
    // A refused field is shown by its plain name.
    let twice = pb::CreateIndexRequest {
        name: "twice".to_owned(),
        fields: ["a", "weight", "weight"]
            .map(|f| field(f, Type::Tag))
            .into(),
        ..Default::default()
    };
    let error = first.create_index(twice).await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument);
    assert_eq!(error.message(), "Duplicate field in schema - weight");
}

/// A search of `index` for `query` that answers the keys only.
fn keys_request(index: &str, query: &str) -> pb::SearchRequest {
    pb::SearchRequest {
        index: index.to_owned(),
        query: query.to_owned(),
        no_content: true,
        ..Default::default()
    }
}

/// The error of a missing index starts with its name, which may start like the word that pods use
/// for a kind of error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_missing_index_is_not_found_whatever_its_name() {
    let pods = cluster(3).await;
    let mut c = typed(&pods[1]).await;
    for start in ["", "TRYAGAIN ", "TIMEOUT ", "REFUSED ", "OOM ", "ERR "] {
        let name = format!("{start}nope");
        let get = pb::GetIndexRequest { name: name.clone() };
        let drop = pb::DropIndexRequest {
            name: name.clone(),
            ..Default::default()
        };
        let tags = pb::TagValuesRequest {
            index: name.clone(),
            field: "brand".into(),
        };
        let set = pb::SetSynonymGroupRequest {
            index: name.clone(),
            group: "g".into(),
            words: vec!["a".into(), "b".into()],
        };
        let delete = pb::DeleteSynonymGroupRequest {
            index: name.clone(),
            group: "g".into(),
        };
        let read = pb::CursorReadRequest {
            index: name.clone(),
            id: 1,
            count: None,
        };
        let cursor = pb::CursorRequest {
            index: name.clone(),
            id: 1,
        };
        let sweep = pb::CursorSweepRequest {
            index: name.clone(),
        };
        for error in [
            c.set_synonym_group(set).await.unwrap_err(),
            c.delete_synonym_group(delete).await.unwrap_err(),
            c.cursor_read(read).await.unwrap_err(),
            c.cursor_delete(cursor).await.unwrap_err(),
            c.cursor_sweep(sweep).await.unwrap_err(),
            c.get_index(get).await.unwrap_err(),
            c.drop_index(drop).await.unwrap_err(),
            c.tag_values(tags).await.unwrap_err(),
        ] {
            assert_eq!(error.code(), Code::NotFound, "{name}: {error}");
            assert_eq!(error.message(), format!("{name}: no such index"));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_made_over_existing_hashes_is_queried_and_dropped_through_different_pods() {
    let pods = cluster(3).await;
    let mut first = typed(&pods[0]).await;
    let mut other = typed(&pods[1]).await;
    // The hashes are there before the index, over every partition.
    for i in 0..30 {
        let (cat, price) = (format!("c{}", i % 3), i.to_string());
        let title = format!("red item {i}");
        let pairs = [("cat", &*cat), ("price", &*price), ("title", &*title)];
        hash_set(&pods[0], &format!("d:{i}"), &pairs).await;
    }
    for p in 0..3 {
        assert!(
            (0..30).any(|i| partition_of(&format!("d:{i}"), 3) == p),
            "partition {p} holds no document"
        );
    }
    first
        .create_index(pb::CreateIndexRequest {
            name: "idx".to_owned(),
            prefixes: vec!["d:".to_owned()],
            fields: vec![
                field("cat", Type::Tag),
                pb::IndexField {
                    sortable: true,
                    ..field("price", Type::Numeric)
                },
                field("title", Type::Text),
            ],
            ..Default::default()
        })
        .await
        .unwrap();
    let listed = other.list_indexes(pb::ListIndexesRequest {}).await.unwrap();
    assert_eq!(listed.into_inner().names, ["idx"]);

    // Counts, sorted pages and words merge every partition.
    let page = other
        .search(pb::SearchRequest {
            sort_by: Some(pb::SortField {
                field: "price".to_owned(),
                order: pb::Order::Asc as i32,
            }),
            limit: Some(pb::SearchLimit {
                offset: 0,
                count: 3,
            }),
            ..keys_request("idx", "@cat:{c1}")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(page.total, 10);
    let keys: Vec<&str> = page.documents.iter().map(|d| d.key.as_str()).collect();
    assert_eq!(keys, ["d:1", "d:4", "d:7"]);
    let words = other.search(keys_request("idx", "red")).await.unwrap();
    assert_eq!(words.into_inner().total, 30);

    // So do groups.
    let step = |kind| pb::AggregateStep { kind: Some(kind) };
    let reducer = |function: &str, args: &[&str], alias: &str| pb::AggregateReducer {
        function: function.to_owned(),
        args: args.iter().map(|a| (*a).to_owned()).collect(),
        alias: alias.to_owned(),
    };
    let grouped = other
        .aggregate(pb::AggregateRequest {
            index: "idx".to_owned(),
            query: "*".to_owned(),
            steps: vec![
                step(Step::GroupBy(pb::AggregateGroupBy {
                    fields: vec!["cat".to_owned()],
                    reducers: vec![
                        reducer("COUNT", &[], "n"),
                        reducer("SUM", &["@price"], "total"),
                    ],
                })),
                step(Step::SortBy(pb::AggregateSort {
                    keys: vec![pb::AggregateSortKey {
                        field: "cat".to_owned(),
                        order: pb::Order::Asc as i32,
                    }],
                    max: None,
                })),
            ],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(grouped.total, 3);
    let row: Vec<(&str, &[u8])> = grouped.rows[0]
        .fields
        .iter()
        .map(|f| match f.value.as_ref().and_then(|v| v.kind.as_ref()) {
            Some(Val::Text(t)) => (f.name.as_str(), t.as_slice()),
            other => panic!("{} is not text: {other:?}", f.name),
        })
        .collect();
    let expected: [(&str, &[u8]); 3] = [("cat", b"c0"), ("n", b"10"), ("total", b"135")];
    assert_eq!(row, expected);

    // An alias and the drop made through one pod hold on another.
    first
        .add_alias(pb::AliasRequest {
            alias: "live".to_owned(),
            index: "idx".to_owned(),
        })
        .await
        .unwrap();
    let live = other.search(keys_request("live", "*")).await.unwrap();
    assert_eq!(live.into_inner().total, 30);
    first
        .drop_index(pb::DropIndexRequest {
            name: "idx".to_owned(),
            delete_documents: false,
        })
        .await
        .unwrap();
    let missing = other.search(keys_request("idx", "*")).await.unwrap_err();
    assert_eq!(missing.code(), Code::NotFound, "{missing}");
    assert!(missing.message().contains("idx"), "{missing}");
    assert_eq!(
        hash_get(&pods[1], "d:2", "cat").await,
        Some(b"c2".to_vec()),
        "the drop kept the hashes"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_options_of_an_index_are_kept_and_shown() {
    let pods = cluster(3).await;
    let mut client = typed(&pods[1]).await;
    client
        .create_index(pb::CreateIndexRequest {
            name: "opts".to_owned(),
            filter: "@price > 10".to_owned(),
            default_score: Some(0.5),
            language: "english".to_owned(),
            storage_options: vec![
                pb::IndexStorageOption::NoOffsets as i32,
                pb::IndexStorageOption::NoFreqs as i32,
            ],
            fields: vec![
                pb::IndexField {
                    index_missing: true,
                    index_empty: true,
                    sortable: true,
                    unf: true,
                    ..field("t", Type::Tag)
                },
                pb::IndexField {
                    no_index: true,
                    ..field("price", Type::Numeric)
                },
            ],
            ..Default::default()
        })
        .await
        .unwrap();
    let info = client
        .get_index(pb::GetIndexRequest {
            name: "opts".to_owned(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(info.prefixes.is_empty(), "no prefix: every hash");
    assert_eq!(info.filter, "@price > 10");
    assert_eq!(info.default_score, 0.5);
    assert_eq!(
        info.storage_options,
        [
            pb::IndexStorageOption::NoOffsets as i32,
            pb::IndexStorageOption::NoFreqs as i32
        ]
    );
    let tag = &info.fields[0];
    assert!(tag.index_missing && tag.index_empty && tag.sortable && tag.unf);
    assert_eq!(tag.separator, ",");
    assert!(info.fields[1].no_index);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wrong_request_has_the_documented_status_code() {
    let pods = cluster(3).await;
    let mut client = typed(&pods[0]).await;
    client.create_index(shop()).await.unwrap();

    let code = |e: tonic::Status| e.code();
    // Already exists.
    assert_eq!(
        code(client.create_index(shop()).await.unwrap_err()),
        Code::AlreadyExists
    );
    // Unknown index.
    let unknown = pb::GetIndexRequest {
        name: "nope".to_owned(),
    };
    assert_eq!(
        code(client.get_index(unknown).await.unwrap_err()),
        Code::NotFound
    );
    let drop = pb::DropIndexRequest {
        name: "nope".to_owned(),
        delete_documents: false,
    };
    assert_eq!(
        code(client.drop_index(drop).await.unwrap_err()),
        Code::NotFound
    );
    // A field without a type.
    let request = pb::CreateIndexRequest {
        name: "bad".to_owned(),
        fields: vec![pb::IndexField {
            name: "f".to_owned(),
            ..Default::default()
        }],
        ..Default::default()
    };
    assert_eq!(
        code(client.create_index(request).await.unwrap_err()),
        Code::InvalidArgument
    );
    // No schema, and a wrong option for the type.
    let request = pb::CreateIndexRequest {
        name: "bad".to_owned(),
        ..Default::default()
    };
    assert_eq!(
        code(client.create_index(request).await.unwrap_err()),
        Code::InvalidArgument
    );
    let request = pb::CreateIndexRequest {
        name: "bad".to_owned(),
        fields: vec![pb::IndexField {
            no_stem: true,
            ..field("f", Type::Tag)
        }],
        ..Default::default()
    };
    assert_eq!(
        code(client.create_index(request).await.unwrap_err()),
        Code::InvalidArgument
    );
    // The failed calls left nothing behind.
    assert_eq!(
        client
            .list_indexes(pb::ListIndexesRequest {})
            .await
            .unwrap()
            .into_inner()
            .names,
        ["shop"]
    );
    // Not a tag field, no such field.
    let request = pb::TagValuesRequest {
        index: "shop".to_owned(),
        field: "price".to_owned(),
    };
    assert_eq!(
        code(client.tag_values(request).await.unwrap_err()),
        Code::InvalidArgument
    );
    let request = pb::TagValuesRequest {
        index: "shop".to_owned(),
        field: "zzz".to_owned(),
    };
    assert_eq!(
        code(client.tag_values(request).await.unwrap_err()),
        Code::NotFound
    );
    // Aliases.
    let alias = |a: &str, i: &str| pb::AliasRequest {
        alias: a.to_owned(),
        index: i.to_owned(),
    };
    assert_eq!(
        code(client.add_alias(alias("a", "nope")).await.unwrap_err()),
        Code::NotFound
    );
    client.add_alias(alias("a", "shop")).await.unwrap();
    assert_eq!(
        code(client.add_alias(alias("a", "shop")).await.unwrap_err()),
        Code::AlreadyExists
    );
    assert_eq!(
        code(client.delete_alias(alias("zz", "")).await.unwrap_err()),
        Code::NotFound
    );
}

/// Every call goes to each pod, so an error comes from the pod asked and from the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn error_texts_name_no_command_words() {
    const BAD: Code = Code::InvalidArgument;
    let pods = cluster(3).await;
    let mut client = typed(&pods[0]).await;
    client.create_index(shop()).await.unwrap();
    let alias = |alias: &str, index: &str| pb::AliasRequest {
        alias: alias.to_owned(),
        index: index.to_owned(),
    };
    client.add_alias(alias("shown", "shop")).await.unwrap();
    // One hash that no numeric field `size` can hold, on one partition.
    hash_set(&pods[0], "item:1", &[("size", "large")]).await;

    let index = |name: &str, field: pb::IndexField| pb::CreateIndexRequest {
        name: name.to_owned(),
        fields: vec![field],
        ..Default::default()
    };
    let new = |field: pb::IndexField| index("new", field);
    let (text, tag, number) = (
        || field("a", Type::Text),
        || field("a", Type::Tag),
        || field("a", Type::Numeric),
    );
    let bar = || "|".to_owned();
    let creates: Vec<(&str, Code, pb::CreateIndexRequest)> = vec![
        ("a taken name", Code::AlreadyExists, shop()),
        ("the name of an alias", BAD, index("shown", tag())),
        (
            "no field",
            BAD,
            pb::CreateIndexRequest {
                fields: vec![],
                ..new(tag())
            },
        ),
        ("no type", BAD, new(pb::IndexField { r#type: 0, ..tag() })),
        (
            "one field twice",
            BAD,
            pb::CreateIndexRequest {
                fields: vec![tag(), text()],
                ..new(tag())
            },
        ),
        (
            "an unknown storage option",
            BAD,
            pb::CreateIndexRequest {
                storage_options: vec![99],
                ..new(tag())
            },
        ),
        (
            "an option of another type on a field whose name reads like another failure",
            BAD,
            new(pb::IndexField {
                weight: Some(2.0),
                ..field("no such index", Type::Numeric)
            }),
        ),
        (
            "a default score above 1",
            BAD,
            pb::CreateIndexRequest {
                default_score: Some(2.0),
                ..new(tag())
            },
        ),
        (
            "a language",
            BAD,
            pb::CreateIndexRequest {
                language: "klingon".to_owned(),
                ..new(tag())
            },
        ),
        (
            "a filter",
            BAD,
            pb::CreateIndexRequest {
                filter: "@a >".to_owned(),
                ..new(tag())
            },
        ),
        (
            "a separator of two characters",
            BAD,
            new(pb::IndexField {
                separator: "ab".to_owned(),
                ..tag()
            }),
        ),
        (
            "a weight of 0",
            BAD,
            new(pb::IndexField {
                weight: Some(0.0),
                ..text()
            }),
        ),
        (
            "no_index with index_missing",
            BAD,
            new(pb::IndexField {
                no_index: true,
                index_missing: true,
                ..tag()
            }),
        ),
        (
            "weight on a tag",
            BAD,
            new(pb::IndexField {
                weight: Some(2.0),
                ..tag()
            }),
        ),
        (
            "weight on a number",
            BAD,
            new(pb::IndexField {
                weight: Some(2.0),
                ..number()
            }),
        ),
        (
            "no_stem on a tag",
            BAD,
            new(pb::IndexField {
                no_stem: true,
                ..tag()
            }),
        ),
        (
            "no_stem on a number",
            BAD,
            new(pb::IndexField {
                no_stem: true,
                ..number()
            }),
        ),
        (
            "separator on a text",
            BAD,
            new(pb::IndexField {
                separator: bar(),
                ..text()
            }),
        ),
        (
            "separator on a number",
            BAD,
            new(pb::IndexField {
                separator: bar(),
                ..number()
            }),
        ),
        (
            "case_sensitive on a text",
            BAD,
            new(pb::IndexField {
                case_sensitive: true,
                ..text()
            }),
        ),
        (
            "case_sensitive on a number",
            BAD,
            new(pb::IndexField {
                case_sensitive: true,
                ..number()
            }),
        ),
        (
            "index_empty on a number",
            BAD,
            new(pb::IndexField {
                index_empty: true,
                ..number()
            }),
        ),
        (
            "with_suffix_trie on a number",
            BAD,
            new(pb::IndexField {
                with_suffix_trie: true,
                ..number()
            }),
        ),
        (
            "a hash that does not fit",
            BAD,
            new(field("size", Type::Numeric)),
        ),
    ];
    let alter = |name: &str, add_fields: Vec<pb::IndexField>| pb::AlterIndexRequest {
        name: name.to_owned(),
        add_fields,
    };
    let drop = |name: &str| pb::DropIndexRequest {
        name: name.to_owned(),
        delete_documents: false,
    };
    let values = |index: &str, field: &str| pb::TagValuesRequest {
        index: index.to_owned(),
        field: field.to_owned(),
    };
    let mut refused = Refused::default();
    for pod in &pods {
        let mut c = typed(pod).await;
        for (what, code, request) in &creates {
            refused.add(what, *code, c.create_index(request.clone()).await);
        }
        for (what, code, request) in [
            ("alter no index", Code::NotFound, alter("none", vec![tag()])),
            ("alter by an alias", BAD, alter("shown", vec![tag()])),
            ("alter with no field", BAD, alter("shop", vec![])),
            (
                "alter with a known field",
                BAD,
                alter("shop", vec![field("cat", Type::Tag)]),
            ),
            (
                "alter with a hash that does not fit",
                BAD,
                alter("shop", vec![field("size", Type::Numeric)]),
            ),
        ] {
            refused.add(what, code, c.alter_index(request).await);
        }
        refused.add(
            "drop no index",
            Code::NotFound,
            c.drop_index(drop("none")).await,
        );
        refused.add("drop by an alias", BAD, c.drop_index(drop("shown")).await);
        let none = pb::GetIndexRequest {
            name: "none".to_owned(),
        };
        refused.add("describe no index", Code::NotFound, c.get_index(none).await);
        refused.add(
            "a taken alias",
            Code::AlreadyExists,
            c.add_alias(alias("shown", "shop")).await,
        );
        refused.add(
            "an alias of no index",
            Code::NotFound,
            c.add_alias(alias("other", "none")).await,
        );
        refused.add(
            "an alias named like an index",
            BAD,
            c.add_alias(alias("shop", "shop")).await,
        );
        refused.add(
            "update to no index",
            Code::NotFound,
            c.update_alias(alias("shown", "none")).await,
        );
        refused.add(
            "delete no alias",
            Code::NotFound,
            c.delete_alias(alias("none", "")).await,
        );
        refused.add(
            "tags of no index",
            Code::NotFound,
            c.tag_values(values("none", "cat")).await,
        );
        refused.add(
            "tags of no field",
            Code::NotFound,
            c.tag_values(values("shop", "none")).await,
        );
        refused.add(
            "tags of a number",
            BAD,
            c.tag_values(values("shop", "price")).await,
        );
    }
    refused.check();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_keeps_its_priority() {
    let pods = cluster(3).await;
    for (name, priority) in [
        ("none", 0),
        ("low", -3),
        ("least", i32::MIN),
        ("most", i32::MAX),
    ] {
        let mut client = typed(&pods[0]).await;
        client
            .create_index(pb::CreateIndexRequest {
                name: name.to_owned(),
                priority,
                ..shop()
            })
            .await
            .unwrap();
        let alter = pb::AlterIndexRequest {
            name: name.to_owned(),
            add_fields: vec![field("size", Type::Tag)],
        };
        client.alter_index(alter).await.unwrap();
        for pod in &pods {
            let request = pb::GetIndexRequest {
                name: name.to_owned(),
            };
            let info = typed(pod).await.get_index(request).await.unwrap();
            assert_eq!(info.into_inner().priority, priority, "{name}");
            let stored = rations::registry::definitions(pod.node.database()).unwrap();
            let stored = stored.iter().find(|def| def.name == name).unwrap();
            assert_eq!(stored.priority, priority, "{name}");
        }
    }
}

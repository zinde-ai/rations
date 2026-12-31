//! The typed hash and key calls over a three-partition cluster: each call through one
//! pod and read through another, an indexed hash searchable once the write returns, expiry,
//! and one wrong request for each kind of call.

mod support;

use rations_server::partition_of;
use rations_server::pb::{self, Field};
use rations_server::reserved::HASHES;
use support::error_words::Refused;
use support::typed_seed::{create_index, hash_get, numeric_sortable, tag, IndexSpec};
use support::{cluster, typed};
use tonic::Code;

fn field(name: &str, value: &str) -> Field {
    Field {
        name: name.to_owned(),
        value: value.as_bytes().to_vec(),
    }
}

fn key(k: &str) -> pb::HashKeyRequest {
    pb::HashKeyRequest { key: k.to_owned() }
}

fn pair(k: &str, f: &str) -> pb::HashFieldRequest {
    pb::HashFieldRequest {
        key: k.to_owned(),
        field: f.to_owned(),
    }
}

fn names(mut fields: Vec<Field>) -> Vec<String> {
    fields.sort_by(|a, b| a.name.cmp(&b.name));
    fields
        .into_iter()
        .map(|f| format!("{}={}", f.name, String::from_utf8_lossy(&f.value)))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hashes_written_through_one_pod_are_read_through_another() {
    let pods = cluster(3).await;
    let mut a = typed(&pods[0]).await;
    let mut b = typed(&pods[2]).await;
    for i in 0..12 {
        let k = format!("h:{i}");
        let added = a
            .hash_set(pb::HashSetRequest {
                key: k.clone(),
                fields: vec![field("a", "1"), field("b", "x")],
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(added.added, 2);
    }
    let got = b
        .hash_get(pb::HashGetRequest {
            key: "h:3".into(),
            field: "b".into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!((got.found, got.value), (true, b"x".to_vec()));
    let none = b
        .hash_get(pb::HashGetRequest {
            key: "h:3".into(),
            field: "zz".into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(!none.found);
    let none = b
        .hash_get(pb::HashGetRequest {
            key: "nokey".into(),
            field: "a".into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(!none.found);

    let many = b
        .hash_get_many(pb::HashGetManyRequest {
            key: "h:3".into(),
            fields: vec!["a".into(), "zz".into(), "b".into()],
        })
        .await
        .unwrap()
        .into_inner();
    let shown: Vec<(bool, Vec<u8>)> = many
        .values
        .into_iter()
        .map(|v| (v.found, v.value))
        .collect();
    assert_eq!(
        shown,
        [
            (true, b"1".to_vec()),
            (false, vec![]),
            (true, b"x".to_vec())
        ]
    );

    let all = a.hash_get_all(key("h:4")).await.unwrap().into_inner();
    assert_eq!(names(all.fields), ["a=1", "b=x"]);
    assert_eq!(b.hash_len(key("h:4")).await.unwrap().into_inner().len, 2);
    let mut keys = b
        .hash_field_names(key("h:4"))
        .await
        .unwrap()
        .into_inner()
        .names;
    keys.sort();
    assert_eq!(keys, ["a", "b"]);
    let mut vals = b
        .hash_field_values(key("h:4"))
        .await
        .unwrap()
        .into_inner()
        .values;
    vals.sort();
    assert_eq!(vals, [b"1".to_vec(), b"x".to_vec()]);
    assert_eq!(
        b.hash_field_len(pair("h:4", "b"))
            .await
            .unwrap()
            .into_inner()
            .len,
        1
    );
    assert_eq!(
        b.hash_field_len(pair("h:4", "zz"))
            .await
            .unwrap()
            .into_inner()
            .len,
        0
    );
    assert!(
        b.hash_has(pair("h:4", "a"))
            .await
            .unwrap()
            .into_inner()
            .exists
    );
    assert!(
        !b.hash_has(pair("h:4", "zz"))
            .await
            .unwrap()
            .into_inner()
            .exists
    );

    // SETNX, INCRBY and INCRBYFLOAT.
    let nx = |f: &str| pb::HashFieldValueRequest {
        key: "h:5".into(),
        field: f.into(),
        value: b"new".to_vec(),
    };
    assert!(
        !a.hash_set_if_absent(nx("a"))
            .await
            .unwrap()
            .into_inner()
            .set
    );
    assert!(
        a.hash_set_if_absent(nx("c"))
            .await
            .unwrap()
            .into_inner()
            .set
    );
    let by = |n: i64| pb::HashIncrementRequest {
        key: "h:5".into(),
        field: "a".into(),
        by: n,
    };
    assert_eq!(b.hash_increment(by(4)).await.unwrap().into_inner().value, 5);
    assert_eq!(
        b.hash_increment(by(-7)).await.unwrap().into_inner().value,
        -2
    );
    let float = pb::HashIncrementFloatRequest {
        key: "h:5".into(),
        field: "f".into(),
        by: 1.5,
    };
    assert_eq!(
        a.hash_increment_float(float)
            .await
            .unwrap()
            .into_inner()
            .value,
        "1.5"
    );

    // DEL of the last field deletes the hash.
    let del = pb::HashRemoveRequest {
        key: "h:6".into(),
        fields: vec!["a".into(), "b".into(), "zz".into()],
    };
    assert_eq!(a.hash_remove(del).await.unwrap().into_inner().removed, 2);
    let exists = pb::KeysRequest {
        keys: vec!["h:6".into(), "h:7".into()],
    };
    assert_eq!(b.key_exists(exists).await.unwrap().into_inner().count, 1);

    // Random fields and scan.
    let one = a
        .hash_random_fields(pb::HashRandomFieldsRequest {
            key: "h:7".into(),
            count: None,
            with_values: false,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(one.fields.len(), 1);
    let some = a
        .hash_random_fields(pb::HashRandomFieldsRequest {
            key: "h:7".into(),
            count: Some(5),
            with_values: true,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(names(some.fields), ["a=1", "b=x"]);
    let missing = a
        .hash_random_fields(pb::HashRandomFieldsRequest {
            key: "nokey".into(),
            count: None,
            with_values: false,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(missing.fields.is_empty());
    let scan = a
        .hash_fields_matching(pb::HashFieldsMatchingRequest {
            key: "h:7".into(),
            pattern: "a*".into(),
            no_values: false,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(names(scan.fields), ["a=1"]);
    let scan = a
        .hash_fields_matching(pb::HashFieldsMatchingRequest {
            key: "h:7".into(),
            pattern: String::new(),
            no_values: true,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(names(scan.fields), ["a=", "b="]);

    // KEYS over every partition, and DEL counts.
    let listed = b
        .list_keys(pb::ListKeysRequest {
            pattern: "h:1*".into(),
        })
        .await
        .unwrap()
        .into_inner()
        .keys;
    assert_eq!(listed, ["h:1", "h:10", "h:11"]);
    let del = pb::KeysRequest {
        keys: (0..12)
            .map(|i| format!("h:{i}"))
            .chain(["zzz".to_owned()])
            .collect(),
    };
    assert_eq!(a.delete_keys(del).await.unwrap().into_inner().count, 11);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pattern_of_many_stars_is_answered() {
    let pods = cluster(1).await;
    let mut c = typed(&pods[0]).await;
    let long = "a".repeat(50_001);
    let pattern = "*a".repeat(50_000);
    c.hash_set(pb::HashSetRequest {
        key: long.clone(),
        fields: vec![field(&long, "1"), field("b", "2")],
    })
    .await
    .unwrap();

    let list = pb::ListKeysRequest {
        pattern: pattern.clone(),
    };
    let listed = c.list_keys(list).await.unwrap().into_inner().keys;
    assert!(listed == [long.as_str()], "{} keys", listed.len());

    let matching = pb::HashFieldsMatchingRequest {
        key: long.clone(),
        pattern,
        no_values: false,
    };
    let found = c.hash_fields_matching(matching).await.unwrap().into_inner();
    assert!(
        names(found.fields) == [format!("{long}=1")],
        "only the long field matches"
    );

    // The server is still there for the next call.
    assert_eq!(c.hash_len(key(&long)).await.unwrap().into_inner().len, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plain_hash_is_stored_in_the_partition_of_its_key_only() {
    let pods = cluster(3).await;
    let mut first = typed(&pods[0]).await;
    let mut last = typed(&pods[2]).await;
    let mut keys: Vec<String> = (0..30).map(|i| format!("d:{i}")).collect();
    for p in 0..3 {
        assert!(
            keys.iter().any(|k| partition_of(k, 3) == p),
            "partition {p} has no key"
        );
    }
    // Every key is written through one pod, whichever partition owns it.
    for key in &keys {
        let wrote = first
            .hash_set(pb::HashSetRequest {
                key: key.clone(),
                fields: vec![field("a", "1"), field("b", "x")],
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(wrote.added, 2, "{key}");
    }
    for key in &keys {
        assert_eq!(
            hash_get(&pods[2], key, "b").await,
            Some(b"x".to_vec()),
            "{key}"
        );
        let owner = partition_of(key, 3) as usize;
        for (p, pod) in pods.iter().enumerate() {
            let hashes = pod.node.database().collection(HASHES);
            let here = hashes.is_ok_and(|c| c.exists(key));
            assert_eq!(here, p == owner, "{key} in partition {p}");
        }
    }
    let by = pb::HashIncrementRequest {
        key: "d:1".into(),
        field: "a".into(),
        by: 4,
    };
    assert_eq!(last.hash_increment(by).await.unwrap().into_inner().value, 5);
    // The list of keys merges every partition.
    let mut listed = first
        .list_keys(pb::ListKeysRequest {
            pattern: "d:*".into(),
        })
        .await
        .unwrap()
        .into_inner()
        .keys;
    listed.sort();
    keys.sort();
    assert_eq!(listed, keys);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_indexed_hash_is_searchable_when_the_write_returns() {
    let pods = cluster(3).await;
    let mut client = typed(&pods[1]).await;
    create_index(
        &pods[2],
        &IndexSpec {
            name: "idx",
            prefixes: &["d:"],
            fields: vec![tag("cat"), numeric_sortable("price")],
        },
    )
    .await;
    for i in 0..9 {
        client
            .hash_set(pb::HashSetRequest {
                key: format!("d:{i}"),
                fields: vec![
                    field("cat", if i % 3 == 0 { "a" } else { "b" }),
                    field("price", &i.to_string()),
                ],
            })
            .await
            .unwrap();
    }
    let mut reader = typed(&pods[2]).await;
    let found = reader
        .search(pb::SearchRequest {
            index: "idx".into(),
            query: "@cat:{a}".into(),
            no_content: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(found.total, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn expiry_is_set_read_and_cleared() {
    let pods = cluster(3).await;
    let mut a = typed(&pods[0]).await;
    let mut b = typed(&pods[1]).await;
    a.hash_set(pb::HashSetRequest {
        key: "k".into(),
        fields: vec![field("f", "v")],
    })
    .await
    .unwrap();
    let ttl = b.key_ttl(key("k")).await.unwrap().into_inner();
    assert_eq!((ttl.found, ttl.has_expiry), (true, false));
    let applied = a
        .expire_key(pb::ExpireKeyRequest {
            key: "k".into(),
            seconds: 100,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(applied.applied);
    let ttl = b.key_ttl(key("k")).await.unwrap().into_inner();
    assert!(
        ttl.has_expiry && ttl.remaining_ms > 90_000 && ttl.remaining_ms <= 100_000,
        "{ttl:?}"
    );
    assert!(b.persist_key(key("k")).await.unwrap().into_inner().applied);
    assert!(!b.persist_key(key("k")).await.unwrap().into_inner().applied);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    assert!(
        a.expire_key_at(pb::ExpireKeyRequest {
            key: "k".into(),
            seconds: now + 50
        })
        .await
        .unwrap()
        .into_inner()
        .applied
    );
    let ttl = a.key_ttl(key("k")).await.unwrap().into_inner();
    assert!(ttl.has_expiry && ttl.remaining_ms <= 50_000);
    // A time in the past deletes the key.
    assert!(
        a.expire_key(pb::ExpireKeyRequest {
            key: "k".into(),
            seconds: 0
        })
        .await
        .unwrap()
        .into_inner()
        .applied
    );
    assert!(!a.key_ttl(key("k")).await.unwrap().into_inner().found);
    assert!(
        !a.expire_key(pb::ExpireKeyRequest {
            key: "k".into(),
            seconds: 5
        })
        .await
        .unwrap()
        .into_inner()
        .applied
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wrong_request_has_a_status_code() {
    let pods = cluster(3).await;
    let mut c = typed(&pods[0]).await;
    c.hash_set(pb::HashSetRequest {
        key: "k".into(),
        fields: vec![field("s", "text")],
    })
    .await
    .unwrap();
    let code = |e: tonic::Status| e.code();
    // Setting no fields; incrementing a text value; incrementing by NaN.
    assert_eq!(
        code(
            c.hash_set(pb::HashSetRequest {
                key: "k".into(),
                fields: vec![]
            })
            .await
            .unwrap_err()
        ),
        Code::InvalidArgument
    );
    let by = pb::HashIncrementRequest {
        key: "k".into(),
        field: "s".into(),
        by: 1,
    };
    assert_eq!(
        code(c.hash_increment(by).await.unwrap_err()),
        Code::InvalidArgument
    );
    let by = pb::HashIncrementFloatRequest {
        key: "k".into(),
        field: "n".into(),
        by: f64::NAN,
    };
    assert_eq!(
        code(c.hash_increment_float(by).await.unwrap_err()),
        Code::InvalidArgument
    );
    // DEL and EXISTS need a key; WITHVALUES needs a count.
    assert_eq!(
        code(
            c.delete_keys(pb::KeysRequest { keys: vec![] })
                .await
                .unwrap_err()
        ),
        Code::InvalidArgument
    );
    assert_eq!(
        code(
            c.key_exists(pb::KeysRequest { keys: vec![] })
                .await
                .unwrap_err()
        ),
        Code::InvalidArgument
    );
    let rand = pb::HashRandomFieldsRequest {
        key: "k".into(),
        count: None,
        with_values: true,
    };
    assert_eq!(
        code(c.hash_random_fields(rand).await.unwrap_err()),
        Code::InvalidArgument
    );
    // A suggestion dictionary is not a hash.
    c.suggest_add(pb::SuggestAddRequest {
        dict: "dict".into(),
        text: "hello".into(),
        score: 1.0,
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(
        code(
            c.hash_get(pb::HashGetRequest {
                key: "dict".into(),
                field: "f".into()
            })
            .await
            .unwrap_err()
        ),
        Code::FailedPrecondition
    );
    // An out-of-range count.
    let rand = pb::HashRandomFieldsRequest {
        key: "k".into(),
        count: Some(i64::MIN),
        with_values: false,
    };
    assert_eq!(
        code(c.hash_random_fields(rand).await.unwrap_err()),
        Code::InvalidArgument
    );
}

/// A refused write repeats its key: what that reads like does not change the code.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn words_in_a_key_do_not_change_the_error_code() {
    let pods = cluster(3).await;
    let index = IndexSpec {
        name: "ix",
        prefixes: &["d:"],
        fields: vec![numeric_sortable("price")],
    };
    create_index(&pods[0], &index).await;
    let mut c = typed(&pods[1]).await;
    for phrase in [
        "no such index",
        "no such field",
        "unknown index name",
        "alias does not exist",
        "cursor does not exist",
        "cursor not found",
        "dropped while the cursor was idle",
        "already exists",
        "too many open cursors",
        "unexpected reply",
        "is damaged",
        "are damaged",
        "server task failed",
    ] {
        let set = pb::HashSetRequest {
            key: format!("d:file {phrase}"),
            fields: vec![field(phrase, phrase), field("price", phrase)],
        };
        let refused = c.hash_set(set).await.unwrap_err();
        assert_eq!(refused.code(), Code::InvalidArgument, "{phrase}: {refused}");
        assert!(refused.message().contains(phrase), "{refused}");
    }
}

/// No rpc or message of the proto is named after a Redis hash command (`HSet`, `HGet`, ...), and
/// the cursor sweep is no `CursorGc`.
#[test]
fn the_proto_has_no_redis_hash_names() {
    const PROTO: &str = include_str!("../../rations-proto/proto/rations/v1/rations.proto");
    const REDIS: [&str; 18] = [
        "HSet",
        "HGet",
        "HMGet",
        "HmGet",
        "HGetAll",
        "HDel",
        "HSetNx",
        "HExists",
        "HLen",
        "HKeys",
        "HVals",
        "HStrLen",
        "HIncrBy",
        "HIncrByFloat",
        "HRandField",
        "HScan",
        "HKey",
        "HField",
    ];
    let mut seen = 0;
    for line in PROTO.lines() {
        let line = line.trim();
        let Some(rest) = line
            .strip_prefix("rpc ")
            .or_else(|| line.strip_prefix("message "))
        else {
            continue;
        };
        let name: String = rest
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric())
            .collect();
        let stem = name
            .strip_suffix("Request")
            .or_else(|| name.strip_suffix("Response"))
            .unwrap_or(&name);
        seen += 1;
        assert!(!REDIS.contains(&stem), "`{name}` is a Redis hash name");
        assert!(
            !stem.starts_with("HFieldValue"),
            "`{name}` is a Redis hash name"
        );
        assert!(
            !stem.starts_with("HFields"),
            "`{name}` is a Redis hash name"
        );
        assert!(!stem.starts_with("CursorGc"), "`{name}` is a Redis name");
    }
    assert!(seen > 100, "the proto was not read: {seen} names");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seeding_through_one_pod_reads_back_through_another() {
    use support::typed_seed::{hash_get_all, hash_set, hash_set_many};
    let pods = cluster(3).await;
    create_index(
        &pods[0],
        &IndexSpec {
            name: "ix",
            prefixes: &["s:"],
            fields: vec![tag("cat"), numeric_sortable("price")],
        },
    )
    .await;
    // The index is known to every pod.
    for pod in &pods {
        let names = typed(pod)
            .await
            .list_indexes(pb::ListIndexesRequest {})
            .await
            .unwrap()
            .into_inner()
            .names;
        assert_eq!(names, ["ix"]);
    }
    // One hash through one pod, read through each.
    hash_set(&pods[0], "s:one", &[("cat", "a"), ("price", "5")]).await;
    for pod in &pods {
        assert_eq!(hash_get(pod, "s:one", "cat").await, Some(b"a".to_vec()));
        assert_eq!(hash_get(pod, "s:one", "none").await, None);
    }
    // Many hashes spread over the pods, every one read through the next pod.
    let hashes: Vec<(String, Vec<(String, String)>)> = (0..18)
        .map(|i| {
            (
                format!("s:{i}"),
                vec![
                    ("cat".to_owned(), format!("c{}", i % 2)),
                    ("price".to_owned(), i.to_string()),
                ],
            )
        })
        .collect();
    hash_set_many(&pods, &hashes).await;
    for (i, (key, pairs)) in hashes.iter().enumerate() {
        let all = hash_get_all(&pods[(i + 1) % 3], key).await;
        let want: Vec<(String, Vec<u8>)> = pairs
            .iter()
            .map(|(n, v)| (n.clone(), v.as_bytes().to_vec()))
            .collect();
        assert_eq!(all, want);
    }
    // The documents are indexed over every partition (`s:one` and the 18 others).
    let found = typed(&pods[2])
        .await
        .search(pb::SearchRequest {
            index: "ix".into(),
            query: "*".into(),
            no_content: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(found.total, 19);
}

/// Every call goes to each pod, so an error comes from the pod asked and from the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn error_texts_name_no_command_words() {
    const BAD: Code = Code::InvalidArgument;
    const OTHER: Code = Code::FailedPrecondition;
    let pods = cluster(3).await;
    create_index(
        &pods[0],
        &IndexSpec {
            name: "ix",
            prefixes: &["d:"],
            fields: vec![numeric_sortable("price")],
        },
    )
    .await;
    let mut c = typed(&pods[0]).await;
    let largest = i64::MAX.to_string();
    let fields = vec![
        field("word", "x"),
        field("big", &largest),
        field("float", "1e308"),
    ];
    c.hash_set(pb::HashSetRequest {
        key: "h".into(),
        fields,
    })
    .await
    .unwrap();
    c.suggest_add(pb::SuggestAddRequest {
        dict: "dict".into(),
        text: "hello".into(),
        score: 1.0,
        ..Default::default()
    })
    .await
    .unwrap();
    let set = |key: &str, fields: Vec<Field>| pb::HashSetRequest {
        key: key.into(),
        fields,
    };
    let absent = |key: &str, name: &str| pb::HashFieldValueRequest {
        key: key.into(),
        field: name.into(),
        value: b"x".to_vec(),
    };
    let add = |key: &str, name: &str| pb::HashIncrementRequest {
        key: key.into(),
        field: name.into(),
        by: 1,
    };
    let add_float = |name: &str, by: f64| pb::HashIncrementFloatRequest {
        key: "h".into(),
        field: name.into(),
        by,
    };
    let random = |count: Option<i64>, with_values: bool| pb::HashRandomFieldsRequest {
        key: "h".into(),
        count,
        with_values,
    };
    let expiry = pb::ExpireKeyRequest {
        key: "h".into(),
        seconds: i64::MAX,
    };
    let many = |key: &str, fields: &[&str]| pb::HashGetManyRequest {
        key: key.into(),
        fields: fields.iter().map(|f| (*f).to_owned()).collect(),
    };
    let remove = |key: &str, fields: &[&str]| pb::HashRemoveRequest {
        key: key.into(),
        fields: fields.iter().map(|f| (*f).to_owned()).collect(),
    };
    let none = || pb::KeysRequest { keys: vec![] };
    let mut refused = Refused::default();
    for pod in &pods {
        let mut c = typed(pod).await;
        refused.add("set no field", BAD, c.hash_set(set("h", vec![])).await);
        // Hashes that do not fit the index, on every partition.
        for i in 0..6 {
            let key = format!("d:{i}");
            let fields = vec![field("price", "x")];
            refused.add(
                "set a word as a number",
                BAD,
                c.hash_set(set(&key, fields)).await,
            );
            refused.add(
                "set it if absent",
                BAD,
                c.hash_set_if_absent(absent(&key, "price")).await,
            );
        }
        refused.add("get no field", BAD, c.hash_get_many(many("h", &[])).await);
        refused.add(
            "remove no field",
            BAD,
            c.hash_remove(remove("h", &[])).await,
        );
        refused.add(
            "increment a word",
            BAD,
            c.hash_increment(add("h", "word")).await,
        );
        refused.add(
            "increment past 2^63",
            BAD,
            c.hash_increment(add("h", "big")).await,
        );
        refused.add(
            "a float to a word",
            BAD,
            c.hash_increment_float(add_float("word", 1.0)).await,
        );
        refused.add(
            "a float that is none",
            BAD,
            c.hash_increment_float(add_float("float", f64::NAN)).await,
        );
        refused.add(
            "a float past the range",
            BAD,
            c.hash_increment_float(add_float("float", f64::MAX)).await,
        );
        for (what, request) in [
            ("values without a count", random(None, true)),
            ("the smallest count", random(Some(i64::MIN), false)),
            ("a count too large for values", random(Some(i64::MAX), true)),
            ("too many repeated fields", random(Some(-2_000_000), false)),
        ] {
            refused.add(what, BAD, c.hash_random_fields(request).await);
        }
        refused.add("delete no key", BAD, c.delete_keys(none()).await);
        refused.add("is there no key", BAD, c.key_exists(none()).await);
        refused.add(
            "expire past the range",
            BAD,
            c.expire_key(expiry.clone()).await,
        );
        refused.add(
            "expire at past the range",
            BAD,
            c.expire_key_at(expiry.clone()).await,
        );
        // A suggestion dictionary is not a hash.
        let dict = || key("dict");
        refused.add(
            "set",
            OTHER,
            c.hash_set(set("dict", vec![field("f", "v")])).await,
        );
        refused.add(
            "set if absent",
            OTHER,
            c.hash_set_if_absent(absent("dict", "f")).await,
        );
        let get = pb::HashGetRequest {
            key: "dict".into(),
            field: "f".into(),
        };
        refused.add("get", OTHER, c.hash_get(get).await);
        refused.add(
            "get many",
            OTHER,
            c.hash_get_many(many("dict", &["f"])).await,
        );
        refused.add("get all", OTHER, c.hash_get_all(dict()).await);
        refused.add("remove", OTHER, c.hash_remove(remove("dict", &["f"])).await);
        refused.add("has", OTHER, c.hash_has(pair("dict", "f")).await);
        refused.add("length", OTHER, c.hash_len(dict()).await);
        refused.add("names", OTHER, c.hash_field_names(dict()).await);
        refused.add("values", OTHER, c.hash_field_values(dict()).await);
        refused.add(
            "length of a field",
            OTHER,
            c.hash_field_len(pair("dict", "f")).await,
        );
        refused.add("increment", OTHER, c.hash_increment(add("dict", "f")).await);
        let matching = pb::HashFieldsMatchingRequest {
            key: "dict".into(),
            ..Default::default()
        };
        refused.add("matching", OTHER, c.hash_fields_matching(matching).await);
    }
    refused.check();
}

#[test]
fn typed_tests_use_no_command_words() {
    // The words are built from parts so that this file does not hold them itself.
    let con = ["C", "on"].concat();
    let set = ["HS", "ET"].concat();
    let ft = ["F", "T."].concat();
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
    for name in [
        "typed_aggregate.rs",
        "typed_hashes.rs",
        "typed_indexes.rs",
        "typed_search.rs",
        "typed_suggest.rs",
    ] {
        let source = std::fs::read_to_string(dir.join(name)).unwrap();
        assert!(!source.contains(&set), "{name} mentions `{set}`");
        assert!(!source.contains(&ft), "{name} mentions `{ft}`");
        // The word on its own, not the start of a longer name.
        let bytes = source.as_bytes();
        for (at, _) in source.match_indices(&con) {
            let after = bytes.get(at + con.len()).copied().unwrap_or(b' ');
            let before = if at == 0 { b' ' } else { bytes[at - 1] };
            let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
            assert!(
                word(after) || word(before),
                "{name} mentions `{con}` at byte {at}"
            );
        }
    }
}

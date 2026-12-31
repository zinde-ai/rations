//! The typed suggestion calls over a three-partition cluster (T216): each call through any
//! pod, and the Redis-style errors.

mod support;

use rations_server::pb;
use support::error_words::Refused;
use support::typed_seed::hash_set;
use support::{cluster, typed};
use tonic::Code;

fn add(dict: &str, text: &str, score: f64) -> pb::SuggestAddRequest {
    pb::SuggestAddRequest {
        dict: dict.into(),
        text: text.into(),
        score,
        ..Default::default()
    }
}

fn get(dict: &str, prefix: &str) -> pb::SuggestGetRequest {
    pb::SuggestGetRequest {
        dict: dict.into(),
        prefix: prefix.into(),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn suggestions_are_added_found_deleted_and_counted_through_any_pod() {
    let pods = cluster(3).await;
    let mut a = typed(&pods[0]).await;
    let mut b = typed(&pods[2]).await;
    assert_eq!(
        a.suggest_add(add("names", "hello", 1.0))
            .await
            .unwrap()
            .into_inner()
            .size,
        1
    );
    assert_eq!(
        b.suggest_add(add("names", "help", 3.0))
            .await
            .unwrap()
            .into_inner()
            .size,
        2
    );
    let with_payload = pb::SuggestAddRequest {
        payload: Some(b"p1".to_vec()),
        ..add("names", "helmet", 2.0)
    };
    assert_eq!(
        a.suggest_add(with_payload).await.unwrap().into_inner().size,
        3
    );
    // INCR adds to the score.
    let incr = pb::SuggestAddRequest {
        incr: true,
        ..add("names", "hello", 5.0)
    };
    assert_eq!(b.suggest_add(incr).await.unwrap().into_inner().size, 3);

    let plain = b
        .suggest_get(get("names", "hel"))
        .await
        .unwrap()
        .into_inner();
    let texts: Vec<&str> = plain.suggestions.iter().map(|s| s.text.as_str()).collect();
    assert_eq!(texts, ["hello", "help", "helmet"], "best score first");
    assert!(plain
        .suggestions
        .iter()
        .all(|s| s.score.is_none() && s.payload.is_none()));

    let full = a
        .suggest_get(pb::SuggestGetRequest {
            with_scores: true,
            with_payloads: true,
            max: Some(2),
            ..get("names", "hel")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(full.suggestions.len(), 2);
    assert!(full.suggestions[0].score.unwrap() >= full.suggestions[1].score.unwrap());
    let all = a
        .suggest_get(pb::SuggestGetRequest {
            with_payloads: true,
            ..get("names", "hel")
        })
        .await
        .unwrap()
        .into_inner();
    let helmet = all.suggestions.iter().find(|s| s.text == "helmet").unwrap();
    assert_eq!(helmet.payload.as_deref(), Some(&b"p1"[..]));
    assert!(all
        .suggestions
        .iter()
        .filter(|s| s.text != "helmet")
        .all(|s| s.payload.is_none()));

    // FUZZY finds a string one edit from the prefix.
    let none = a
        .suggest_get(get("names", "hxl"))
        .await
        .unwrap()
        .into_inner();
    assert!(none.suggestions.is_empty());
    let fuzzy = a
        .suggest_get(pb::SuggestGetRequest {
            fuzzy: true,
            ..get("names", "hxl")
        })
        .await
        .unwrap()
        .into_inner();
    assert!(!fuzzy.suggestions.is_empty());
    let trim = a
        .suggest_get(pb::SuggestGetRequest {
            trim: true,
            ..get("names", "hel")
        })
        .await
        .unwrap()
        .into_inner();
    assert!(!trim.suggestions.is_empty());

    assert_eq!(
        b.suggest_len(pb::SuggestLenRequest {
            dict: "names".into()
        })
        .await
        .unwrap()
        .into_inner()
        .len,
        3
    );
    let del = |text: &str| pb::SuggestDeleteRequest {
        dict: "names".into(),
        text: text.into(),
    };
    assert!(
        a.suggest_delete(del("help"))
            .await
            .unwrap()
            .into_inner()
            .deleted
    );
    assert!(
        !a.suggest_delete(del("help"))
            .await
            .unwrap()
            .into_inner()
            .deleted
    );
    assert_eq!(
        a.suggest_len(pb::SuggestLenRequest {
            dict: "names".into()
        })
        .await
        .unwrap()
        .into_inner()
        .len,
        2
    );
    // An unknown dictionary is empty.
    assert_eq!(
        a.suggest_len(pb::SuggestLenRequest {
            dict: "nope".into()
        })
        .await
        .unwrap()
        .into_inner()
        .len,
        0
    );
    assert!(a
        .suggest_get(get("nope", "he"))
        .await
        .unwrap()
        .into_inner()
        .suggestions
        .is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wrong_requests_have_status_codes() {
    let pods = cluster(3).await;
    let mut c = typed(&pods[1]).await;
    let code = |e: tonic::Status| e.code();
    // A prefix of one character, a prefix over 100.
    assert_eq!(
        code(c.suggest_get(get("d", "h")).await.unwrap_err()),
        Code::InvalidArgument
    );
    assert_eq!(
        code(c.suggest_get(get("d", &"x".repeat(101))).await.unwrap_err()),
        Code::InvalidArgument
    );
    // A score that is not a number.
    assert_eq!(
        code(c.suggest_add(add("d", "x", f64::NAN)).await.unwrap_err()),
        Code::InvalidArgument
    );
    // A dictionary named like a hash.
    hash_set(&pods[0], "somehash", &[("f", "v")]).await;
    assert_eq!(
        code(c.suggest_add(add("somehash", "x", 1.0)).await.unwrap_err()),
        Code::FailedPrecondition
    );
    assert_eq!(
        code(
            c.suggest_len(pb::SuggestLenRequest {
                dict: "somehash".into()
            })
            .await
            .unwrap_err()
        ),
        Code::FailedPrecondition
    );
}

/// Every call goes to each pod, so an error comes from the pod asked and from the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn error_texts_name_no_command_words() {
    let pods = cluster(3).await;
    hash_set(&pods[0], "hash", &[("f", "v")]).await;
    let mut refused = Refused::default();
    for pod in &pods {
        let mut c = typed(pod).await;
        for (what, code, request) in [
            ("a short prefix", Code::InvalidArgument, get("d", "h")),
            (
                "a long prefix",
                Code::InvalidArgument,
                get("d", &"x".repeat(101)),
            ),
            (
                "a max of 0",
                Code::InvalidArgument,
                pb::SuggestGetRequest {
                    max: Some(0),
                    ..get("d", "he")
                },
            ),
            (
                "strings of a hash",
                Code::FailedPrecondition,
                get("hash", "he"),
            ),
        ] {
            refused.add(what, code, c.suggest_get(request).await);
        }
        for (what, code, request) in [
            ("no score", Code::InvalidArgument, add("d", "x", f64::NAN)),
            (
                "add to a hash",
                Code::FailedPrecondition,
                add("hash", "x", 1.0),
            ),
        ] {
            refused.add(what, code, c.suggest_add(request).await);
        }
        let delete = pb::SuggestDeleteRequest {
            dict: "hash".into(),
            text: "x".into(),
        };
        refused.add(
            "delete from a hash",
            Code::FailedPrecondition,
            c.suggest_delete(delete).await,
        );
        let len = pb::SuggestLenRequest {
            dict: "hash".into(),
        };
        refused.add(
            "size of a hash",
            Code::FailedPrecondition,
            c.suggest_len(len).await,
        );
    }
    refused.check();
}

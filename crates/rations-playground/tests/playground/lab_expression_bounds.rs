//! The aggregation route's `apply` and `filter` expressions are bounded in depth and in size:
//! an expression over the bound is a 400 that names it, and no expression crashes the process.
//! Each huge expression runs in a child process, because a stack overflow aborts the process it
//! happens in.

use crate::lab_support::Lab;
use axum::http::StatusCode;
use rations_server::pb;
use serde_json::{json, Value};

/// A lab with the sample index `docs` and the sample documents.
async fn sample_lab() -> Lab {
    Lab::with_documents(200).await
}

fn load_price() -> Value {
    json!({"load": {"fields": [{"name": "price"}]}})
}

/// The expression of a case: `parens`, `sum` or a long `literal`.
fn huge_expression(case: &str) -> String {
    match case {
        "parens" => format!("{}@price{}", "(".repeat(1_000), ")".repeat(1_000)),
        "sum" => vec!["@price"; 2_000].join(" + "),
        _ => format!("strlen(\"{}\")", "é".repeat(200_000)),
    }
}

/// The typed `Aggregate` call for the same steps: the oracle the route must agree with.
async fn typed(
    lab: &Lab,
    expression: &str,
    as_filter: bool,
) -> Result<pb::AggregateResponse, tonic::Status> {
    use pb::aggregate_step::Kind;
    let step = if as_filter {
        Kind::Filter(expression.to_owned())
    } else {
        Kind::Apply(pb::AggregateApply {
            expression: expression.to_owned(),
            alias: "x".to_owned(),
        })
    };
    let load = Kind::Load(pb::AggregateLoad {
        fields: vec![pb::ReturnField {
            name: "price".to_owned(),
            alias: String::new(),
        }],
        all: false,
    });
    lab.client()
        .await
        .aggregate(pb::AggregateRequest {
            index: "docs".to_owned(),
            query: "*".to_owned(),
            steps: vec![
                pb::AggregateStep { kind: Some(load) },
                pb::AggregateStep { kind: Some(step) },
            ],
            ..Default::default()
        })
        .await
        .map(|r| r.into_inner())
}

/// Runs the route and the typed call with `expression` as an `apply` or a `filter` step. They
/// must agree (the same total, or the same error and a 400); gives the route's answer.
async fn same_as_typed(lab: &Lab, expression: &str, as_filter: bool) -> (StatusCode, Value) {
    let step = if as_filter {
        json!({"filter": expression})
    } else {
        json!({"apply": {"expression": expression, "alias": "x"}})
    };
    let body = json!({"index": "docs", "query": "*", "row_limit": 1,
                      "steps": [load_price(), step]});
    let (status, out) = lab.call("POST", "/api/lab/aggregate", Some(body)).await;
    match typed(lab, expression, as_filter).await {
        Ok(reply) => {
            assert_eq!(status, StatusCode::OK, "{out}");
            assert_eq!(out["total"], reply.total, "{out}");
        }
        Err(err) => {
            assert_eq!(
                err.code(),
                tonic::Code::InvalidArgument,
                "{}",
                err.message()
            );
            assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
            assert_eq!(
                out["error"],
                format!("{:?}: {}", err.code(), err.message()),
                "the route words the server's error"
            );
        }
    }
    (status, out)
}

/// Runs in a child process (see below); does nothing in the normal run.
#[tokio::test]
async fn huge_expression_child() {
    let Ok(case) = std::env::var("LAB_HUGE_CASE") else {
        return;
    };
    let as_filter = std::env::var("LAB_HUGE_STEP").is_ok_and(|s| s == "filter");
    let lab = sample_lab().await;
    let (status, out) = same_as_typed(&lab, &huge_expression(&case), as_filter).await;
    match case.as_str() {
        // Over a bound: refused, and the bound is in the text.
        "parens" => {
            assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
            assert!(out["error"].as_str().unwrap().contains("128"), "{out}");
        }
        "sum" => {
            assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
            assert!(out["error"].as_str().unwrap().contains("1000"), "{out}");
        }
        // One long string is one term: answered with a value.
        _ => assert_eq!(status, StatusCode::OK, "{out}"),
    }
    lab.stop().await;
}

#[test]
fn deep_and_huge_expressions_do_not_abort_the_process() {
    let exe = std::env::current_exe().unwrap();
    let mut crashed = Vec::new();
    for step in ["apply", "filter"] {
        for case in ["parens", "sum", "literal"] {
            let output = std::process::Command::new(&exe)
                .args([
                    "--exact",
                    "lab_expression_bounds::huge_expression_child",
                    "--nocapture",
                ])
                .env("LAB_HUGE_CASE", case)
                .env("LAB_HUGE_STEP", step)
                .output()
                .unwrap();
            // A name that matches no test also succeeds.
            let ran = String::from_utf8_lossy(&output.stdout).contains("running 1 test");
            assert!(ran, "the child test was not found");
            if !output.status.success() {
                let stderr = String::from_utf8_lossy(&output.stderr);
                let why = stderr
                    .lines()
                    .find(|l| l.contains("overflow") || l.contains("panicked"));
                crashed.push(format!(
                    "{step} {case}: {} {}",
                    output.status,
                    why.unwrap_or("")
                ));
            }
        }
    }
    assert!(crashed.is_empty(), "the process died on: {crashed:#?}");
}

/// Just under and just over each bound, on both steps: the route and the typed call agree.
#[tokio::test]
async fn expressions_at_the_bounds_are_answered_alike_on_both_steps() {
    let lab = sample_lab().await;
    let parens = |n: usize| format!("{}@price{}", "(".repeat(n), ")".repeat(n));
    let sum = |n: usize| vec!["@price"; n].join(" + ");
    for as_filter in [false, true] {
        for (expression, ok, bound) in [
            (parens(128), true, ""),
            (parens(129), false, "128"),
            (sum(1000), true, ""),
            (sum(1001), false, "1000"),
        ] {
            let (status, out) = same_as_typed(&lab, &expression, as_filter).await;
            if ok {
                assert_eq!(status, StatusCode::OK, "{out}");
            } else {
                assert_eq!(status, StatusCode::BAD_REQUEST, "{out}");
                assert!(out["error"].as_str().unwrap().contains(bound), "{out}");
            }
        }
    }
    lab.stop().await;
}

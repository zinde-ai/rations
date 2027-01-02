//! What a pod with `--metrics-listen` tells a Prometheus: the metrics of the guide under their names,
//! and a histogram that adds up.

use std::collections::{BTreeMap, BTreeSet};

use rations_server::pb;
use rations_server::pb::admin_client::AdminClient;
use tonic::Code;

mod scraping;

use scraping::{command, free_address, hash, new_dir, scrape, wait_for, Labels, Server, MIB};

const CALLS: &str = "rpc_server_call_duration_seconds";
const SET: &str = "rations.v1.Rations/HashSet";

/// The names in the column "In Prometheus" of the guide, each with the type that Prometheus has for
/// its kind.
fn guide() -> BTreeMap<String, String> {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../docs/OPERATIONS.md");
    let text = std::fs::read_to_string(path).unwrap();
    let rows = text
        .lines()
        .skip_while(|line| !line.starts_with("| Metric | In Prometheus |"))
        .skip(2)
        .take_while(|line| line.starts_with('|'));
    let metrics: BTreeMap<String, String> = rows
        .map(|row| {
            let cells: Vec<&str> = row.split('|').map(str::trim).collect();
            let kind = match cells[3].split(',').next().unwrap() {
                "counter" => "counter",
                "up-down counter" | "gauge" => "gauge",
                "histogram" => "histogram",
                other => panic!("kind {other}"),
            };
            (cells[2].trim_matches('`').to_owned(), kind.to_owned())
        })
        .collect();
    assert!(metrics.len() > 15, "{metrics:?}");
    metrics
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pod_serves_its_metrics_to_prometheus() {
    let mut expected = guide();
    // This pod has no replica, no split and no bucket.
    for unknown in [
        "rations_replication_lag_seconds",
        "rations_split_active",
        "rations_s3_upload_errors_total",
        "rations_s3_upload_lag",
    ] {
        expected.remove(unknown).unwrap();
    }

    // Once by the flag, once by the variable.
    for by_flag in [true, false] {
        let (address, dir) = (free_address(), new_dir("names"));
        let mut command = command(1024 * MIB);
        command.args(["--snapshot-interval-secs", "1", "--snapshot-dir"]);
        command.arg(&dir);
        if by_flag {
            command.args(["--metrics-listen", &address.to_string()]);
        } else {
            command.env("RATIONS_METRICS_LISTEN", address.to_string());
        }
        let mut server = Server::spawn(command);
        let mut client = server.client().await;
        client.hash_set(hash("k", true)).await.unwrap();

        // The first look at the memory and the first snapshot take about a second.
        let mut last = BTreeMap::new();
        let found = wait_for("all metrics of the guide", || {
            let found = scrape(address);
            // A metric has a type only if it has a number.
            let with_numbers: BTreeSet<&str> = found
                .samples
                .iter()
                .map(|s| s.name.strip_suffix("_bucket").unwrap_or(&s.name))
                .collect();
            for name in found.types.keys() {
                assert!(with_numbers.contains(name.as_str()), "{name} has no number");
            }
            if last != found.types {
                eprintln!("{:?}", found.types);
                last.clone_from(&found.types);
            }
            (found.types == expected).then_some(found)
        });

        for sample in &found.samples {
            let partition = sample.labels.get("rations_partition").map(String::as_str);
            let own = sample.name.starts_with("rations_");
            assert_eq!(partition, own.then_some("2"), "{sample:?}");
            let scope = |label: &String| label.starts_with("otel_");
            assert!(!sample.labels.keys().any(scope), "{sample:?}");
        }
        let uri = format!("http://{}", server.grpc());
        let mut admin = AdminClient::connect(uri).await.unwrap();
        let status = admin.cluster_status(pb::ClusterStatusRequest::default());
        let said = status.await.unwrap().into_inner().partitions.remove(0);
        let guard = said.memory_guard_bytes as f64;
        assert!(guard > 0.0);
        for (name, value) in [
            ("rations_memory_limit_bytes", (1024 * MIB) as f64),
            ("rations_partition_data_limit_bytes", guard),
            ("rations_partition_leader", 1.0),
            ("rations_partition_nearly_full", 0.0),
            ("rations_write_refusals_total", 0.0),
            ("rations_snapshot_failures_total", 0.0),
        ] {
            assert_eq!(found.value(name), value, "{name}");
        }
        assert!(found.value("process_memory_usage_bytes") > MIB as f64);
        assert!(found.value("rations_snapshot_last_timestamp_seconds") > 1.7e9);
        assert_eq!(found.calls(SET, "OK"), 1.0);
        drop(server);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Without a snapshot directory there are no metrics about snapshots: nothing stands in for what is
/// unknown.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_pod_cannot_know_is_left_out() {
    let address = free_address();
    let mut command = command(1024 * MIB);
    command.args(["--metrics-listen", &address.to_string()]);
    let mut server = Server::spawn(command);
    server.grpc();
    let found = wait_for("the first look at the memory", || {
        let found = scrape(address);
        let looked = found.types.contains_key("rations_partition_nearly_full");
        looked.then_some(found)
    });
    for missing in [
        "rations_snapshot_last_timestamp_seconds",
        "rations_snapshot_failures_total",
        "rations_replication_lag_seconds",
        "rations_split_active",
        // No client has called.
        CALLS,
    ] {
        assert!(!found.types.contains_key(missing), "{missing}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_scraped_histogram_adds_up() {
    let address = free_address();
    let mut command = command(1024 * MIB);
    command.args(["--metrics-listen", &address.to_string()]);
    let mut server = Server::spawn(command);
    let mut client = server.client().await;
    for i in 0..20 {
        let set = client.hash_set(hash(&format!("k{i}"), true)).await;
        set.unwrap();
    }
    for _ in 0..3 {
        let refused = client.hash_set(hash("k", false)).await.unwrap_err();
        assert_eq!(refused.code(), Code::InvalidArgument);
    }
    // A call is measured at the end of its reply, which the client may see first.
    let found = wait_for("all calls", || {
        let found = scrape(address);
        let calls = [found.calls(SET, "OK"), found.calls(SET, "INVALID_ARGUMENT")];
        (calls == [20.0, 3.0]).then_some(found)
    });

    assert_eq!(found.types[CALLS], "histogram");
    let counts = found.of(&format!("{CALLS}_count"));
    assert_eq!(counts.len(), 2, "{counts:?}");
    assert_eq!(found.of(&format!("{CALLS}_sum")).len(), 2);
    let all_buckets = found.of(&format!("{CALLS}_bucket"));
    let mut in_series = 0;
    for (status, error) in [("OK", None), ("INVALID_ARGUMENT", Some("INVALID_ARGUMENT"))] {
        let mut labels = Labels::from(
            [
                ("rpc_system_name", "grpc"),
                ("rpc_method", SET),
                ("rpc_response_status_code", status),
            ]
            .map(|(name, value)| (name.to_owned(), value.to_owned())),
        );
        labels.extend(error.map(|error| ("error_type".to_owned(), error.to_owned())));
        let of_series = |end: &str| {
            let samples = found.of(&format!("{CALLS}_{end}"));
            let own: Vec<f64> = samples
                .iter()
                .filter(|s| s.labels == labels)
                .map(|s| s.value)
                .collect();
            assert_eq!(own.len(), 1, "{end} of {labels:?}: {samples:?}");
            own[0]
        };
        let (count, sum) = (of_series("count"), of_series("sum"));

        // In the order of the answer, which has to be that of the bounds.
        let buckets: Vec<(f64, f64)> = all_buckets
            .iter()
            .filter_map(|s| {
                let mut without = s.labels.clone();
                let bound = without.remove("le").expect("a bucket has a bound");
                let bound = match bound.as_str() {
                    "+Inf" => f64::INFINITY,
                    number => number.parse().unwrap(),
                };
                (without == labels).then_some((bound, s.value))
            })
            .collect();
        in_series += buckets.len();
        assert!(buckets.len() > 10, "{buckets:?}");
        for pair in buckets.windows(2) {
            assert!(pair[0].0 < pair[1].0, "bounds: {buckets:?}");
            assert!(pair[0].1 <= pair[1].1, "counts: {buckets:?}");
        }
        assert_eq!(*buckets.last().unwrap(), (f64::INFINITY, count));

        // The sum lies between what the buckets allow.
        let (mut least, mut most, mut before) = (0.0, 0.0, (0.0, 0.0));
        for (bound, upto) in &buckets {
            let inside = upto - before.1;
            least += inside * before.0;
            // `inf * 0` is no number.
            most += if inside > 0.0 { inside * bound } else { 0.0 };
            before = (*bound, *upto);
        }
        assert!(
            sum > 0.0 && least <= sum && sum <= most,
            "{sum}: {buckets:?}"
        );
    }
    assert_eq!(in_series, all_buckets.len(), "buckets of no series");
}

/// The name of a replica is a label, and a user may choose any.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quotes_backslashes_and_line_breaks_in_a_label_are_escaped() {
    const NAME: &str = "a \"b\" \\n c\\\nd=},é";
    let address = free_address();
    let mut of_master = command(1024 * MIB);
    of_master.args(["--metrics-listen", &address.to_string()]);
    let mut master = Server::spawn(of_master);
    let grpc = master.grpc();
    let mut of_replica = command(1024 * MIB);
    of_replica.args(["--node-name", NAME, "--replica-of", &grpc]);
    let _replica = Server::spawn(of_replica);

    let mut admin = AdminClient::connect(format!("http://{grpc}"))
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + scraping::LIMIT;
    loop {
        let status = admin.cluster_status(pb::ClusterStatusRequest::default());
        let said = status.await.unwrap().into_inner().partitions.remove(0);
        if said.replicas.iter().any(|replica| replica.node == NAME) {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "no replica: {said:?}");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let found = scrape(address);
    let lag = found.of("rations_replication_lag_seconds");
    assert_eq!(lag.len(), 1, "{lag:?}");
    assert_eq!(lag[0].labels["rations_replica"], NAME);
    assert_eq!(lag[0].labels["rations_partition"], "2");
}

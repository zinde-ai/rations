//! The times of the lease: what the server uses without any settings, and that the Helm chart sets the
//! same. That the guide shows the defaults of both is checked in `ops_docs.rs`.

use std::fs;
use std::path::Path;
use std::time::Duration;

use clap::{CommandFactory, Parser};
use rations_server::config::ServerConfig;
use rations_server::ElectionConfig;

fn chart(file: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../deploy/helm/rations")
        .join(file);
    fs::read_to_string(&path).unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()))
}

/// Value of the chart, flag of the server, its variable, default.
const TIMES: [(&str, &str, &str, &str); 2] = [
    (
        "leaseDurationMs",
        "lease-duration-ms",
        "RATIONS_LEASE_DURATION_MS",
        "2000",
    ),
    (
        "leaseRenewMs",
        "lease-renew-ms",
        "RATIONS_LEASE_RENEW_MS",
        "500",
    ),
];

#[test]
fn a_lease_lasts_two_seconds_and_is_renewed_every_half_second_by_default() {
    let flags = ServerConfig::parse_from(["rations-server"]);
    for times in [flags.election_config().unwrap(), ElectionConfig::default()] {
        assert_eq!(times.lease_duration, Duration::from_millis(2000));
        assert_eq!(times.renew_interval, Duration::from_millis(500));
        assert_eq!(times.orphan_restore_after, Duration::from_secs(60));
    }
    assert_eq!(flags.ack_config().replica_lag_max, Duration::from_secs(10));
}

#[test]
fn the_charts_times_of_the_lease_are_the_servers_defaults() {
    let values = chart("values.yaml");
    let command = ServerConfig::command();
    for (value, flag, _, default) in TIMES {
        let set: Vec<&str> = values
            .lines()
            .filter_map(|line| line.strip_prefix(&format!("{value}:")))
            .map(|rest| rest.split('#').next().unwrap().trim())
            .collect();
        assert_eq!(set, [default], "{value}");
        let mut flags = command.get_arguments();
        let flag = flags.find(|a| a.get_long() == Some(flag)).unwrap();
        let defaults: Vec<_> = flag.get_default_values().iter().collect();
        assert_eq!(defaults, set, "{value}");
    }
}

/// The server takes the times it is given, and the chart gives it the user's values.
#[test]
fn times_that_a_user_sets_win() {
    let set = ServerConfig::parse_from([
        "rations-server",
        "--lease-duration-ms=10000",
        "--lease-renew-ms=2000",
    ]);
    let times = set.election_config().unwrap();
    assert_eq!(times.lease_duration, Duration::from_secs(10));
    assert_eq!(times.renew_interval, Duration::from_secs(2));

    let template = chart("templates/_partition.tpl");
    let lines: Vec<&str> = template.lines().map(str::trim).collect();
    for (value, _, variable, _) in TIMES {
        let at = lines
            .iter()
            .position(|line| *line == format!("- name: {variable}"))
            .unwrap_or_else(|| panic!("the chart does not set {variable}"));
        assert!(
            lines[at + 1].contains(&format!(".Values.{value} ")),
            "{variable} is {}",
            lines[at + 1]
        );
    }
}

/// What the guide says of a release that sets only one of the two values, next to the chart's default.
#[test]
fn the_guide_says_what_happens_if_only_one_time_is_set() {
    let times = |flag: &str| ServerConfig::parse_from(["rations-server", flag]).election_config();
    let guide = chart("../../../docs/OPERATIONS.md");
    let guide = guide.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(guide.contains("Always set both values together."));

    assert!(times("--lease-renew-ms=1999").is_ok());
    let refused = times("--lease-renew-ms=2000").unwrap_err();
    assert!(
        guide.contains(&format!("refuses to start with `{}`", refused.0)),
        "the guide does not quote: {}",
        refused.0
    );

    let long = times("--lease-duration-ms=10000").unwrap();
    assert_eq!(long.renew_interval, Duration::from_millis(500));
    assert!(guide
        .contains("With only `leaseDurationMs=10000` the server starts and renews every 500 ms"));
}

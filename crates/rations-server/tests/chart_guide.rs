//! `docs/OPERATIONS.md` describes the disruption budgets and the NetworkPolicy of the chart. That every
//! value of the chart has a row with its default is checked in `ops_docs.rs`; here it is that the chart
//! has these values, and that the guide no longer tells users to make the objects themselves.

use std::fs;
use std::path::Path;

/// A file of the repository, with every run of white space as one space.
fn words(path: &str) -> String {
    let full = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(path);
    let text =
        fs::read_to_string(&full).unwrap_or_else(|e| panic!("cannot read {}: {e}", full.display()));
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[test]
fn the_guide_lists_the_values_of_the_budgets_and_the_network_policy() {
    let guide =
        fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/OPERATIONS.md"))
            .expect("the guide");
    let table = guide
        .split("\n## ")
        .find(|section| section.starts_with("Helm values\n"))
        .expect("the section `Helm values`");
    for (value, default) in [
        ("podDisruptionBudget.enabled", "`true`"),
        ("networkPolicy.enabled", "`false`"),
        ("networkPolicy.allowFrom", "`[]`"),
    ] {
        let rows: Vec<&str> = table
            .lines()
            .filter(|line| line.starts_with(&format!("| `{value}` |")))
            .collect();
        assert_eq!(rows.len(), 1, "rows for `{value}`: {rows:?}");
        let shown = rows[0].split('|').nth(2).expect("the default").trim();
        assert_eq!(shown, default, "the default of `{value}`");
    }
}

#[test]
fn the_guide_no_longer_says_that_the_chart_makes_no_budget_or_network_policy() {
    let guide = words("docs/OPERATIONS.md");
    for old in [
        "no PodDisruptionBudget or NetworkPolicy",
        "A PodDisruptionBudget per partition does not cover added ones",
    ] {
        assert!(!guide.contains(old), "the guide still says: {old}");
    }
}

#[test]
fn the_example_of_an_address_range_is_narrow_and_warns_about_the_pods() {
    for path in ["docs/OPERATIONS.md", "deploy/helm/rations/values.yaml"] {
        // The comments of the values file wrap as the text of the guide does.
        let text = words(path).replace(" # ", " ");
        let ranges: Vec<&str> = text
            .split("ipBlock: {cidr: ")
            .skip(1)
            .filter_map(|rest| rest.split('}').next())
            .collect();
        assert!(!ranges.is_empty(), "{path} has no example of an ipBlock");
        for range in ranges {
            let (address, bits) = range.split_once('/').expect("a range");
            let address: std::net::Ipv4Addr = address.parse().expect("an address");
            let bits: u8 = bits.parse().expect("the bits of the range");
            assert!(bits >= 24, "{path}: {range} is not narrow");
            // Clusters take the addresses of their pods from the private ranges.
            assert!(!address.is_private(), "{path}: {range} may be pods");
        }
        assert!(
            text.contains("must not cover") && text.contains("could let every pod connect"),
            "{path} does not say that the range must not cover the pods"
        );
    }
}

#[test]
fn the_guide_says_that_a_drain_waits_for_a_pod_that_stays_not_ready() {
    let guide = words("docs/OPERATIONS.md");
    let install = guide
        .split("**Node drains.**")
        .nth(1)
        .and_then(|rest| rest.split("**NetworkPolicy.**").next())
        .expect("the part about node drains");
    for said in [
        "not ready",
        "crash loop",
        "never gets in sync",
        "cannot be drained until",
    ] {
        assert!(install.contains(said), "the guide does not say: {said}");
    }
}

//! `docs/OPERATIONS.md` documents every Helm value and every server flag (T036).
//!
//! The guide has one table per kind. This test reads the chart's `values.yaml` and the
//! server's `clap` definition and fails when a value or flag has no row (or two), when a row
//! does not show the default, when a row names something that does not exist, when the `Sets`
//! column of a value names a flag that does not exist, or when the guide mentions a
//! `RATIONS_*` variable the server does not read. Numbers in the guide's prose are not checked.
//!
//! The flags of the controller have a table under their own heading, without variables.
//!
//! One more test reads the source of the gRPC benchmark, whose numbers `docs/BENCHMARKS.md` shows,
//! one the modules the crate exports, one the list of metrics, and one the rules for alerts in
//! `deploy/alerts`.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;

use clap::CommandFactory;
use rations_server::config::ServerConfig;
use rations_server::controller::ControllerConfig;
use rations_server::metrics::Instrument;

fn repo_file(path: &str) -> String {
    let full: PathBuf = [env!("CARGO_MANIFEST_DIR"), "..", ".."]
        .iter()
        .collect::<PathBuf>()
        .join(path);
    fs::read_to_string(&full).unwrap_or_else(|e| panic!("cannot read {}: {e}", full.display()))
}

/// A leaf of `values.yaml`: its dotted path and its default as written (quotes kept for
/// strings, `[]` and `{}` for empty collections).
#[derive(Debug, Eq, PartialEq)]
struct Leaf {
    path: String,
    default: String,
}

/// The leaves of the chart's values file. Understands only what that file uses: nested
/// mappings by indentation, `key: scalar`, `key: []`, `key: {}`, comments, and no block lists.
fn yaml_leaves(text: &str) -> Vec<Leaf> {
    // (indent, key) of the open mappings.
    let mut stack: Vec<(usize, String)> = Vec::new();
    let lines: Vec<(usize, &str)> = text
        .lines()
        .filter(|line| !line.trim().is_empty() && !line.trim_start().starts_with('#'))
        .map(|line| (line.len() - line.trim_start().len(), line.trim()))
        .collect();
    let mut leaves = Vec::new();
    for (i, (indent, line)) in lines.iter().enumerate() {
        let (key, value) = line
            .split_once(':')
            .unwrap_or_else(|| panic!("values.yaml line without a colon: {line}"));
        while stack.last().is_some_and(|(top, _)| top >= indent) {
            stack.pop();
        }
        let value = strip_comment(value.trim());
        let has_children = lines.get(i + 1).is_some_and(|(next, _)| next > indent);
        if value.is_empty() && has_children {
            stack.push((*indent, key.to_owned()));
            continue;
        }
        assert!(!value.is_empty(), "values.yaml: `{key}` has no value");
        let path: Vec<&str> = stack
            .iter()
            .map(|(_, k)| k.as_str())
            .chain(std::iter::once(key))
            .collect();
        leaves.push(Leaf {
            path: path.join("."),
            default: value,
        });
    }
    leaves
}

/// The value without a trailing ` # comment` (a `#` inside quotes is kept).
fn strip_comment(value: &str) -> String {
    if let Some(rest) = value.strip_prefix('"') {
        let end = rest.find('"').expect("unterminated string");
        return value[..end + 2].to_owned();
    }
    match value.find(" #") {
        Some(at) => value[..at].trim_end().to_owned(),
        None => value.to_owned(),
    }
}

/// The lines of the table under the `## <heading>` of the guide.
fn table_rows<'a>(doc: &'a str, heading: &str) -> Vec<&'a str> {
    let mut in_section = false;
    let mut rows = Vec::new();
    for line in doc.lines() {
        if let Some(title) = line.strip_prefix("## ") {
            in_section = title.trim() == heading;
        } else if in_section && line.starts_with('|') {
            rows.push(line);
        }
    }
    assert!(
        !rows.is_empty(),
        "OPERATIONS.md has no table under `## {heading}`"
    );
    rows
}

/// The text of the first `` `code` `` span of a table row.
fn first_code(row: &str) -> Option<&str> {
    let start = row.find('`')? + 1;
    let end = start + row[start..].find('`')?;
    Some(&row[start..end])
}

/// The only row of the table that starts with `name`; `None` if there is none. Panics if
/// the name has two rows, since one of them would go unchecked.
fn row_for<'a>(rows: &[&'a str], name: &str) -> Option<&'a str> {
    let mut found = rows
        .iter()
        .copied()
        .filter(|row| first_code(row) == Some(name));
    let row = found.next();
    assert!(
        found.next().is_none(),
        "`{name}` has two rows in OPERATIONS.md"
    );
    row
}

/// The names of the server's flags, with their `--`.
fn server_flags() -> BTreeSet<String> {
    long_flags(&ServerConfig::command())
}

fn long_flags(command: &clap::Command) -> BTreeSet<String> {
    command
        .get_arguments()
        .filter_map(|arg| arg.get_long())
        .map(|long| format!("--{long}"))
        .collect()
}

#[test]
fn every_helm_value_is_documented_with_its_default() {
    let doc = repo_file("docs/OPERATIONS.md");
    let rows = table_rows(&doc, "Helm values");
    let leaves = yaml_leaves(&repo_file("deploy/helm/rations/values.yaml"));
    // Guards against a reader that silently finds nothing.
    for path in [
        "partitions",
        "s3.bucket",
        "resources.requests.cpu",
        "extraEnv",
    ] {
        assert!(
            leaves.iter().any(|l| l.path == path),
            "values.yaml has no leaf `{path}`"
        );
    }
    let flags = server_flags();
    let mut problems = Vec::new();
    for leaf in &leaves {
        let flags = match leaf.path.starts_with("autoGrow.") {
            true => &long_flags(&ControllerConfig::command()),
            false => &flags,
        };
        match row_for(&rows, &leaf.path) {
            None => problems.push(format!("value `{}` has no row", leaf.path)),
            Some(row) => {
                // The `Sets` column (third) names the flags a value reaches.
                let sets = row.split('|').nth(3).unwrap_or("");
                for span in sets.split('`').skip(1).step_by(2) {
                    if span.starts_with("--") && !flags.contains(span) {
                        problems.push(format!("value `{}` sets `{span}`, not a flag", leaf.path));
                    }
                }
                let shown = format!("`{}`", leaf.default);
                // The default is the second cell.
                let cell = row.split('|').nth(2).unwrap_or("").trim();
                if cell != shown {
                    problems.push(format!(
                        "value `{}`: default cell is `{cell}`, values.yaml says {shown}",
                        leaf.path
                    ));
                }
            }
        }
    }
    // Rows must name real values.
    let known: BTreeSet<&str> = leaves.iter().map(|l| l.path.as_str()).collect();
    for row in rows.iter().skip(2) {
        let name = first_code(row).unwrap_or("");
        if !known.contains(name) {
            problems.push(format!("row `{name}` is not a value in values.yaml"));
        }
    }
    assert!(
        problems.is_empty(),
        "OPERATIONS.md, Helm values:\n{}",
        problems.join("\n")
    );
}

/// The chart always passes its own default, so it must be the one the server was measured with.
#[test]
fn the_charts_memory_guard_and_warning_are_the_servers_defaults() {
    let leaves = yaml_leaves(&repo_file("deploy/helm/rations/values.yaml"));
    let command = ServerConfig::command();
    for (value, flag) in [
        ("server.memoryGuardPercent", "memory-guard-percent"),
        ("server.memoryWarnPercent", "memory-warn-percent"),
    ] {
        let leaf = leaves.iter().find(|l| l.path == value).unwrap();
        let mut flags = command.get_arguments();
        let flag = flags.find(|a| a.get_long() == Some(flag)).unwrap();
        assert_eq!([leaf.default.as_str()], flag.get_default_values());
    }
}

#[test]
fn every_server_flag_is_documented_with_its_variable_and_default() {
    let doc = repo_file("docs/OPERATIONS.md");
    let rows = table_rows(&doc, "Server flags");
    let command = ServerConfig::command();
    let mut problems = Vec::new();
    let mut flags = BTreeSet::new();
    let mut variables = BTreeSet::new();
    for arg in command.get_arguments() {
        let Some(long) = arg.get_long() else { continue };
        if long == "help" || long == "version" {
            continue;
        }
        let flag = format!("--{long}");
        flags.insert(flag.clone());
        let Some(row) = row_for(&rows, &flag) else {
            problems.push(format!("flag `{flag}` has no row"));
            continue;
        };
        let cells: Vec<&str> = row.split('|').map(str::trim).collect();
        // | flag | variable | default | meaning |
        let env = arg
            .get_env()
            .and_then(|e| e.to_str())
            .unwrap_or_else(|| panic!("{flag} has no environment variable"));
        variables.insert(env.to_owned());
        if cells.get(2) != Some(&format!("`{env}`").as_str()) {
            problems.push(format!("flag `{flag}`: variable cell is not `{env}`"));
        }
        let defaults: Vec<String> = arg
            .get_default_values()
            .iter()
            .map(|v| v.to_string_lossy().into_owned())
            .filter(|v| !v.is_empty())
            .collect();
        let expected = match defaults.as_slice() {
            [] => "none".to_owned(),
            [one] => format!("`{one}`"),
            many => panic!("{flag} has several defaults: {many:?}"),
        };
        if cells.get(3) != Some(&expected.as_str()) {
            problems.push(format!(
                "flag `{flag}`: default cell is `{}`, the server's default is {expected}",
                cells.get(3).copied().unwrap_or("")
            ));
        }
    }
    for row in rows.iter().skip(2) {
        let name = first_code(row).unwrap_or("");
        if !flags.contains(name) {
            problems.push(format!("row `{name}` is not a server flag"));
        }
    }
    // Every RATIONS_* variable the guide mentions is one the server reads.
    for word in doc.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')) {
        if word.starts_with("RATIONS_") && !variables.contains(word) {
            problems.push(format!("the guide mentions {word}, which no flag reads"));
        }
    }
    assert!(
        problems.is_empty(),
        "OPERATIONS.md, Server flags:\n{}",
        problems.join("\n")
    );
}

/// The guide has a row for every flag of `rations-controller`, with its default, and one for its
/// command, and says what the chart lets it do.
#[test]
fn the_guide_lists_the_controller() {
    let doc = repo_file("docs/OPERATIONS.md");
    let rows = table_rows(&doc, "Controller flags");
    let command = ControllerConfig::command();
    let mut expected: BTreeMap<String, String> = BTreeMap::new();
    for arg in command.get_arguments() {
        let Some(long) = arg.get_long() else { continue };
        if long == "help" || long == "version" {
            continue;
        }
        let default = match arg.get_default_values() {
            [] => "none".to_owned(),
            [one] => format!("`{}`", one.to_string_lossy()),
            many => panic!("--{long} has several defaults: {many:?}"),
        };
        expected.insert(format!("--{long}"), default);
    }
    for command in command.get_subcommands() {
        expected.insert(command.get_name().to_owned(), "none".to_owned());
    }
    assert!(expected.len() > 7, "{expected:?}");
    // | flag | default | meaning |
    let default = |row: &&str| row.split('|').nth(2).unwrap_or("").trim().to_owned();
    let shown = rows.iter().skip(2);
    let shown = shown.map(|row| (first_code(row).unwrap_or("").to_owned(), default(row)));
    assert_eq!(shown.clone().count(), expected.len(), "a flag has two rows");
    assert_eq!(shown.collect::<BTreeMap<_, _>>(), expected);

    // The defaults of the chart are those of the binary.
    let leaves = yaml_leaves(&repo_file("deploy/helm/rations/values.yaml"));
    for (value, flag) in [
        ("autoGrow.thresholdPercent", "--threshold-percent"),
        ("autoGrow.forSeconds", "--for-seconds"),
    ] {
        let leaf = leaves.iter().find(|l| l.path == value).unwrap();
        assert_eq!(format!("`{}`", leaf.default), expected[flag]);
    }
}

/// The name that Prometheus gives a metric that comes by OTLP.
fn prometheus_name(metric: &Instrument) -> String {
    let unit = match metric.unit {
        "By" => "_bytes",
        "s" => "_seconds",
        // Units in braces are left out.
        other => {
            assert!(other.is_empty() || other.starts_with('{'), "{other}");
            ""
        }
    };
    let total = if metric.kind == "counter" {
        "_total"
    } else {
        ""
    };
    format!("{}{unit}{total}", metric.name.replace('.', "_"))
}

/// The table of the guide has every metric of the server with its kind, its unit and the name that
/// Prometheus gives it, and no other metric.
#[test]
fn every_metric_is_documented() {
    let doc = repo_file("docs/OPERATIONS.md");
    let rows = table_rows(&doc, "Metrics");
    let instruments = rations_server::metrics::instruments();
    let mut problems = Vec::new();
    for metric in &instruments {
        let prometheus = format!("`{}`", prometheus_name(metric));
        let kind = match metric.unit {
            "" => metric.kind.to_owned(),
            unit => format!("{}, `{unit}`", metric.kind),
        };
        let Some(row) = row_for(&rows, metric.name) else {
            problems.push(format!("metric `{}` has no row", metric.name));
            continue;
        };
        let cells: Vec<&str> = row.split('|').map(str::trim).collect();
        if cells[2..4] != [prometheus.as_str(), kind.as_str()] {
            let expected = format!("{prometheus} | {kind}");
            problems.push(format!("metric `{}`: expected {expected}", metric.name));
        }
    }
    for row in rows.iter().skip(2) {
        let name = first_code(row).unwrap_or("");
        if !instruments.iter().any(|metric| metric.name == name) {
            problems.push(format!("row `{name}` is not a metric"));
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

/// The names in `text`, such as those of metrics, functions and labels, each with what follows it.
/// What is between double quotes in a query is no name.
fn names(text: &str) -> Vec<(&str, &str)> {
    let is_part = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let mut names = Vec::new();
    let mut rest = text;
    while let Some(start) = rest.find(is_part) {
        let end = rest[start..]
            .find(|c| !is_part(c))
            .map_or(rest.len(), |len| start + len);
        names.push((&rest[start..end], &rest[end..]));
        rest = &rest[end..];
    }
    names
}

/// The labels that `text`, of a query or a template, takes from a metric: in `by (...)`, in
/// `{...}` behind a metric, and as `$labels.name`.
fn labels(text: &str) -> BTreeSet<&str> {
    let mut labels = BTreeSet::new();
    for (i, _) in text.match_indices("by (") {
        let list = text[i + "by (".len()..].split(')').next().unwrap();
        labels.extend(list.split(',').map(str::trim));
    }
    for (_, after) in names(text) {
        let matchers = after.strip_prefix('{').and_then(|m| m.split('}').next());
        let matchers = matchers.into_iter().flat_map(|m| m.split(','));
        labels.extend(matchers.map(|m| m.split(['=', '!']).next().unwrap().trim()));
    }
    for (i, start) in text.match_indices("$labels.") {
        labels.insert(names(&text[i + start.len()..])[0].0);
    }
    labels
}

/// The rules for Prometheus use metrics that the server sends, with labels that these have: a wrong
/// name would make an alert that never fires.
#[test]
fn the_alerts_use_metrics_that_exist() {
    let doc = repo_file("docs/OPERATIONS.md");
    let rows = table_rows(&doc, "Metrics");
    let instruments = rations_server::metrics::instruments();
    // The labels of each metric: the partition, what its row in the guide names, and those that
    // Prometheus makes of who sends it ("Metrics" in the guide).
    let mut known: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for metric in &instruments {
        let name = prometheus_name(metric);
        let row = row_for(&rows, metric.name).unwrap();
        assert!(row.contains(&format!("| `{name}` |")), "{row}");
        let own = row.split('`').skip(1).step_by(2).filter(|code| {
            code.starts_with("rations.") && !instruments.iter().any(|i| i.name == *code)
        });
        let partition = metric
            .name
            .starts_with("rations.")
            .then_some("rations.partition");
        let labels = own.chain(partition).map(|l| l.replace('.', "_"));
        known.insert(
            name,
            labels
                .chain(["job", "instance"].map(str::to_owned))
                .collect(),
        );
    }
    let lag = &known["rations_replication_lag_seconds"];
    let expected = ["instance", "job", "rations_partition", "rations_replica"];
    assert_eq!(lag.iter().collect::<Vec<_>>(), expected);

    let file = repo_file("deploy/alerts/rations.yaml");
    let text: Vec<&str> = file
        .lines()
        .filter(|line| !line.trim_start().starts_with('#'))
        .collect();
    let text = text.join("\n");
    let alerts: Vec<&str> = text.split("- alert: ").skip(1).collect();
    assert_eq!(alerts.len(), 4);
    let words = ["by", "max", "sum", "unless", "and", "or", "on", "ignoring"];
    for alert in alerts {
        let title = alert.lines().next().unwrap();
        let labels = labels(alert);
        assert!(labels.contains("rations_partition"), "{title}: {labels:?}");
        // Every name of the query that is no function, word, label or number.
        let query = alert.split("expr:").nth(1).unwrap();
        let query = query.split("\n        for:").next().unwrap();
        let query = query.split("\n        labels:").next().unwrap();
        let in_query = names(query).into_iter().filter(|(name, after)| {
            !after.starts_with('(')
                && !words.contains(name)
                && !labels.contains(name)
                && !name.starts_with(|c: char| c.is_ascii_digit())
        });
        // In the texts, those that look like one of ours.
        let in_texts = names(alert).into_iter().filter(|(name, _)| {
            let ours = ["rations_", "rpc_", "process_"];
            ours.iter().any(|start| name.starts_with(start)) && !labels.contains(name)
        });
        let metrics: BTreeSet<&str> = in_query.chain(in_texts).map(|(name, _)| name).collect();
        assert!(!metrics.is_empty(), "{title} has no metric");
        for metric in metrics {
            let has = known
                .get(metric)
                .unwrap_or_else(|| panic!("{title}: no metric is called {metric}"));
            for label in &labels {
                assert!(has.contains(*label), "{title}: {metric} has no {label}");
            }
        }
    }
}

#[test]
fn the_yaml_reader_finds_nested_leaves_and_empty_collections() {
    let leaves = yaml_leaves(
        "# comment\nimage:\n  tag: \"\"\n  pull: IfNotPresent # trailing\nlist: []\nmap: {}\n\
         res:\n  requests:\n    cpu: 500m\nport: 50051\n",
    );
    let got: Vec<(&str, &str)> = leaves
        .iter()
        .map(|l| (l.path.as_str(), l.default.as_str()))
        .collect();
    assert_eq!(
        got,
        [
            ("image.tag", "\"\""),
            ("image.pull", "IfNotPresent"),
            ("list", "[]"),
            ("map", "{}"),
            ("res.requests.cpu", "500m"),
            ("port", "50051"),
        ]
    );
}

/// The gRPC benchmark measures the typed calls: it makes each of them and builds no command.
#[test]
fn the_grpc_benchmark_uses_typed_calls() {
    let source = repo_file("crates/rations-server/benches/grpc.rs");
    for word_call in ["CommandRequest", "ForwardRequest", ".command("] {
        assert!(
            !source.contains(word_call),
            "the benchmark uses `{word_call}`"
        );
    }
    for call in [
        "hash_set",
        "hash_set_many",
        "search",
        "aggregate",
        "aggregate_cursor",
        "cursor_read",
    ] {
        assert!(
            source.contains(&format!(".{call}(")),
            "the benchmark never calls `{call}`"
        );
    }
}

/// The words that commands are made of are private to the server: `lib.rs` exports no module or
/// name of the command code, which it declares for the crate only.
#[test]
fn the_server_exports_no_command_module() {
    let source = repo_file("crates/rations-server/src/lib.rs");
    let code: String = source
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n");
    let exports: Vec<&str> = code
        .split(';')
        .filter_map(|item| {
            let start = item.find("pub mod ").or_else(|| item.find("pub use "))?;
            Some(&item[start..])
        })
        .collect();
    assert!(exports.contains(&"pub mod reserved"), "{exports:?}");
    for export in &exports {
        assert!(!export.to_lowercase().contains("command"), "{export}");
    }
    assert!(code.contains("pub(crate) mod commands;"));
}

//! The bench `open_snapshot` runs and prints how fast both kinds of snapshot open, and
//! `docs/BENCHMARKS.md` has its numbers for 10,000,000 records.

use std::path::{Path, PathBuf};
use std::process::Command;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// The number before `unit` in `line`, which may have commas between its digits.
fn number_before(line: &str, unit: &str) -> Option<f64> {
    let before = line[..line.find(unit)?].trim_end();
    let digits = |c: char| c.is_ascii_digit() || c == '.' || c == ',';
    let number = &before[before.trim_end_matches(digits).len()..];
    number.replace(',', "").parse().ok()
}

/// A run with few records, without optimization: it shows that the bench works, not how fast.
#[test]
fn the_bench_prints_the_seconds_and_records_per_second_of_both_kinds() {
    let output = Command::new(std::env::var("CARGO").unwrap_or_else(|_| "cargo".into()))
        .args(["bench", "--locked", "-p", "rations", "--all-features"])
        .args(["--profile", "dev", "--bench", "open_snapshot"])
        .env("RATIONS_BENCH_RECORDS", "20000")
        .current_dir(root())
        .output()
        .unwrap();
    let out = String::from_utf8_lossy(&output.stdout);
    let errors = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{out}\n{errors}");
    assert!(
        out.replace(',', "").contains("20000 records"),
        "it does not say how many records: {out}"
    );
    for kind in ["quiet", "written under writes"] {
        let line = out
            .lines()
            .find(|line| line.contains(kind) && line.contains(" records/s"))
            .unwrap_or_else(|| panic!("no line for `{kind}`: {out}"));
        let speed = number_before(line, " records/s");
        assert!(speed.is_some_and(|n| n > 0.0), "{line}");
        let seconds = number_before(line, " s");
        assert!(seconds.is_some_and(|n| n > 0.0), "{line}");
    }
}

#[test]
fn the_document_has_the_numbers_of_both_kinds_before_and_after() {
    let text = std::fs::read_to_string(root().join("docs/BENCHMARKS.md")).unwrap();
    let command = "cargo bench -p rations --bench open_snapshot";
    let section = text
        .split("\n### ")
        .flat_map(|part| part.split("\n## "))
        .find(|part| part.contains(command) && part.contains("10,000,000"))
        .expect("a section with the command and its run with 10,000,000 records");
    for word in ["taskset -c 0-3", "before", "after", "records per second"] {
        let found = section.to_lowercase().contains(word);
        assert!(found, "the section does not say `{word}`");
    }
    for kind in ["quiet", "written under writes"] {
        let row = section
            .lines()
            .find(|line| line.starts_with('|') && line.to_lowercase().contains(kind));
        assert!(row.is_some(), "no row for `{kind}`");
    }
    assert!(text.contains("RATIONS_BENCH_RECORDS"));
}

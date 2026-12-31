//! Checks the Proof column of `docs/FEATURES.md` (T204): every row names its proof, and each
//! proof exists. A `file::test` is a test in `crates/rations/tests/<file>.rs`, a
//! `src/path.rs::test` a unit test in the library, a `guide:Heading` a heading of
//! `docs/GUIDE.md`, and `pending Txxx` a row that waits for the todo task `Txxx`.

use std::fs;
use std::path::PathBuf;

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn read(path: PathBuf) -> String {
    fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// The rows of every table of FEATURES.md: the feature and the Proof cell.
fn rows() -> Vec<(String, String)> {
    let text = read(root().join("../../docs/FEATURES.md"));
    let mut rows = Vec::new();
    let mut proof_column = None;
    for line in text.lines() {
        if !line.starts_with('|') {
            proof_column = None;
            continue;
        }
        let cells: Vec<&str> = line.trim_matches('|').split(" | ").map(str::trim).collect();
        if cells.first() == Some(&"Feature") {
            proof_column = cells.iter().position(|c| *c == "Proof");
        } else if !line.starts_with("|---") {
            if let Some(at) = proof_column {
                rows.push((
                    cells[0].to_owned(),
                    cells.get(at).copied().unwrap_or("").to_owned(),
                ));
            }
        }
    }
    rows
}

fn has_test(reference: &str) -> bool {
    let Some((file, name)) = reference.rsplit_once("::") else {
        return false;
    };
    let path = if file.starts_with("src/") {
        root().join(file)
    } else {
        root().join("tests").join(format!("{file}.rs"))
    };
    fs::read_to_string(path).is_ok_and(|text| text.contains(&format!("fn {name}(")))
}

#[test]
fn every_row_names_a_proof_and_each_proof_exists() {
    let rows = rows();
    assert!(rows.len() > 60, "found only {} rows", rows.len());
    let guide = read(root().join("../../docs/GUIDE.md"));
    let mut missing = Vec::new();
    for (feature, proof) in &rows {
        if proof.is_empty() {
            missing.push(format!("{feature}: no proof"));
        }
        for reference in proof.split(", ").filter(|r| !r.is_empty()) {
            let ok = if let Some(heading) = reference.strip_prefix("guide:") {
                guide
                    .lines()
                    .any(|l| l.starts_with('#') && l.trim_start_matches('#').trim() == heading)
            } else if let Some(task) = reference.strip_prefix("pending ") {
                let todo = fs::read_dir(root().join("../../docs/backlog"))
                    .unwrap()
                    .flatten()
                    .filter(|e| e.file_name().to_string_lossy().starts_with(task))
                    .any(|e| read(e.path()).contains("status: todo"));
                assert!(todo, "{feature}: {task} is done, so the row needs its test");
                true
            } else {
                has_test(reference)
            };
            if !ok {
                missing.push(format!("{feature}: {reference} does not exist"));
            }
        }
    }
    assert!(missing.is_empty(), "{}", missing.join("\n"));
}

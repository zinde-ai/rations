//! All integration tests of the playground, in one program. A file of its own in `tests/` would be a
//! program of its own: each of them links the whole server, about 150 MB.
//!
//! One file: `cargo test -p rations-playground --all-features --test playground lab_search::`.

mod cluster_support;
mod lab_support;

mod api;
mod coverage;
mod data;
mod dataset_examples;
mod dataset_generate;
mod dataset_generate_edge;
mod dataset_import;
mod dataset_import_edge;
mod dataset_load_edge;
mod datasets;
mod datasets_edge;
mod lab_aggregate;
mod lab_aggregate_edge;
mod lab_aliases;
mod lab_aliases_edge;
mod lab_analyzers;
mod lab_bodies;
mod lab_cursors;
mod lab_cursors_edge;
mod lab_documents;
mod lab_documents_edge;
mod lab_expression_bounds;
mod lab_fields;
mod lab_fields_edge;
mod lab_index_language;
mod lab_indexes;
mod lab_indexes_edge;
mod lab_indexes_filter_depth;
mod lab_prefix;
mod lab_search;
mod lab_search_edge;
mod lab_suggest;
mod lab_suggest_edge;
mod lab_synonyms;
mod lab_text_queries;
mod lab_time_limit;
mod lab_ttl;
mod lab_warnings;
mod playground_docs;
mod ui;

/// A file without a `mod` line here is not compiled, so its tests would not run and nothing would say it.
#[test]
fn every_test_file_is_in_this_program() {
    let tests = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
    let main = include_str!("main.rs");
    let mut found = 0;
    for entry in std::fs::read_dir(tests.join("playground")).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        let module = name.strip_suffix(".rs").unwrap_or(&name);
        if module == "main" {
            continue;
        }
        found += 1;
        assert!(
            main.lines().any(|line| line == format!("mod {module};")),
            "add `mod {module};` to tests/playground/main.rs"
        );
    }
    assert!(found > 30, "only {found} files: is the folder right?");
    for entry in std::fs::read_dir(&tests).unwrap() {
        let name = entry.unwrap().file_name();
        assert_eq!(name, "playground", "move it to tests/playground/");
    }
}

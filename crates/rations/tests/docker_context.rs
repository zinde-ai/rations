//! The image builds copy only some paths of the repository. A crate that includes a file from
//! outside `crates/` (for example `docs/GUIDE.md` as its crate documentation) fails to compile in
//! the image when that file is missing from the build context, so this test checks that every
//! such include is covered by both Dockerfiles and not excluded by `.dockerignore`.

use std::fs;
use std::path::{Path, PathBuf};

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("read dir").flatten() {
        let path = entry.path();
        if path.is_dir() {
            if path.file_name().is_some_and(|n| n == "target") {
                continue;
            }
            rust_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

/// Top-level repository directories (or files) that sources under `crates/` include from
/// outside `crates/`, as `(top-level name, source file)`.
fn external_includes() -> Vec<(String, PathBuf)> {
    let root = repo_root();
    let mut files = Vec::new();
    rust_files(&root.join("crates"), &mut files);
    let mut found = Vec::new();
    for file in files {
        let text = fs::read_to_string(&file).expect("read source");
        for marker in ["include_str!(\"", "include_bytes!(\"", "include!(\""] {
            for part in text.split(marker).skip(1) {
                let Some(rel) = part.split('"').next() else {
                    continue;
                };
                let Some(dir) = file.parent() else { continue };
                let Ok(resolved) = dir.join(rel).canonicalize() else {
                    panic!("{} includes {rel}, which does not exist", file.display());
                };
                let root = root.canonicalize().expect("root");
                let Ok(inside) = resolved.strip_prefix(&root) else {
                    continue;
                };
                let top = inside
                    .components()
                    .next()
                    .map(|c| c.as_os_str().to_string_lossy().into_owned());
                if let Some(top) = top.filter(|t| t != "crates") {
                    found.push((top, file.clone()));
                }
            }
        }
    }
    found
}

#[test]
fn files_included_from_outside_crates_are_in_the_image_build_context() {
    let root = repo_root();
    let ignore = fs::read_to_string(root.join(".dockerignore")).expect(".dockerignore");
    let dockerfiles = ["Dockerfile", "deploy/playground/Dockerfile"]
        .map(|p| (p, fs::read_to_string(root.join(p)).expect("Dockerfile")));
    let includes = external_includes();
    assert!(
        !includes.is_empty(),
        "expected the docs includes of the crates"
    );
    for (top, file) in includes {
        assert!(
            !ignore
                .lines()
                .any(|l| l.trim().trim_end_matches('/') == top),
            "{} includes {top}/..., but .dockerignore excludes {top}",
            file.display()
        );
        for (name, text) in &dockerfiles {
            let copied = text.lines().any(|l| {
                l.starts_with("COPY ")
                    && !l.contains("--from")
                    && l.split_whitespace().any(|w| w.trim_end_matches('/') == top)
            });
            assert!(
                copied,
                "{} includes {top}/..., but {name} does not COPY {top}",
                file.display()
            );
        }
    }
}

/// The dictionary of the analyzer `chinese` is compiled into the server, and its license asks for the
/// notice wherever the server goes. `every_image_has_the_license_notices` checks the images.
#[test]
fn the_image_carries_the_jieba_notice() {
    let root = repo_root();
    let read = |path: &str| fs::read_to_string(root.join(path)).expect(path);
    let text = read("crates/rations/src/analyzer/COPYING.jieba");
    for part in [
        "Copyright (c) 2013 Sun Junyi",
        "Copyright (c) Meta Platforms, Inc.",
        "BSD-3-Clause",
        "include-flate",
        "Apache License",
        "The above copyright notice and this permission notice shall be included",
    ] {
        assert!(text.contains(part), "{part}");
    }
    assert!(read(NOTICES).contains(text.trim()));
}

/// The file with the license notices of all that is compiled in.
const NOTICES: &str = "THIRD-PARTY-NOTICES.txt";

#[test]
fn every_image_has_the_license_notices() {
    let root = repo_root();
    let read = |path: &str| fs::read_to_string(root.join(path)).expect(path);
    assert!(!read(".dockerignore").contains("NOTICES"));
    let copy = format!("COPY {NOTICES} /usr/share/doc/rations/{NOTICES}");
    for (name, stage) in final_stages() {
        assert!(
            stage.lines().any(|l| l == copy),
            "{name}: no `{copy}` in the stage {:?}",
            stage.lines().next()
        );
    }
}

/// The stages of both Dockerfiles that are an image somebody gets (every stage but the one that
/// builds), as `(Dockerfile, stage)`.
fn final_stages() -> Vec<(&'static str, String)> {
    let mut found = Vec::new();
    for (name, images) in [("Dockerfile", 1), ("deploy/playground/Dockerfile", 2)] {
        let dockerfile = fs::read_to_string(repo_root().join(name)).expect(name);
        let stages: Vec<&str> = dockerfile
            .split("\nFROM ")
            .skip(1)
            .filter(|stage| {
                !stage
                    .lines()
                    .next()
                    .is_some_and(|l| l.ends_with(" AS build"))
            })
            .collect();
        assert_eq!(stages.len(), images, "{name}");
        found.extend(stages.into_iter().map(|stage| (name, stage.to_owned())));
    }
    found
}

/// Whether a line of `.dockerignore` can leave out `file`, a file at the top of the repository.
/// It reads only what stands before the first `*` and after the last one, so it errs towards yes.
fn may_exclude(line: &str, file: &str) -> bool {
    let line = line
        .trim()
        .trim_start_matches("**/")
        .trim_start_matches('/');
    match (line.split_once('*'), line.rsplit_once('*')) {
        (Some((start, _)), Some((_, end))) => file.starts_with(start) && file.ends_with(end),
        _ => line == file,
    }
}

#[test]
fn every_image_has_the_license_of_rations() {
    let root = repo_root();
    let read = |path: &str| fs::read_to_string(root.join(path)).expect(path);
    let texts: [(&str, &[&str]); 2] = [
        (
            "LICENSE-MIT",
            &[
                "Copyright (c) 2026 Ahmet Aşık",
                "Permission is hereby granted, free of charge",
                "OTHER DEALINGS IN THE\nSOFTWARE.",
            ],
        ),
        (
            "LICENSE-APACHE",
            &[
                "Apache License\n",
                "Version 2.0, January 2004",
                "TERMS AND CONDITIONS FOR USE, REPRODUCTION, AND DISTRIBUTION",
                "END OF TERMS AND CONDITIONS",
                "APPENDIX: How to apply the Apache License to your work.",
                "Copyright [yyyy] [name of copyright owner]",
                "limitations under the License.",
            ],
        ),
    ];
    let ignore = read(".dockerignore");
    for (file, parts) in texts {
        let text = read(file);
        for part in parts {
            assert!(text.contains(part), "{file}: no {part:?}");
        }
        // Neither by name nor by a pattern such as `LICENSE*`.
        assert!(
            !ignore.lines().any(|line| may_exclude(line, file)),
            ".dockerignore excludes {file}"
        );
        let copy = format!("COPY {file} /usr/share/doc/rations/{file}");
        for (name, stage) in final_stages() {
            assert!(
                stage.lines().any(|l| l == copy),
                "{name}: no `{copy}` in the stage {:?}",
                stage.lines().next()
            );
        }
    }
}

//! `THIRD-PARTY-NOTICES.txt` goes with the images and with programs that use the Go library, so it must
//! have the notices of everything compiled into them. `scripts/license-notices.py` writes it.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

const NOTICES: &str = "THIRD-PARTY-NOTICES.txt";
/// How the one entry of the Rust standard library starts; its version follows.
const STD: &str = "Rust standard library ";
const RUN: &str = "run `python3 -I scripts/license-notices.py`";

const LINUX: &[&str] = &["x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu"];
const MACOS: &[&str] = &["x86_64-apple-darwin", "aarch64-apple-darwin"];

fn repo_root() -> PathBuf {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    root.canonicalize().expect("root")
}

/// `name version` of every crate that is not ours and is compiled into `package` for `target`.
fn compiled_in(package: &str, target: &str) -> BTreeSet<String> {
    let root = repo_root();
    let out = Command::new(env!("CARGO"))
        .current_dir(&root)
        .args(["tree", "--locked", "--all-features", "--no-dedupe"])
        .args(["-e", "normal", "--prefix", "none", "-f", "{p}"])
        .args(["-p", package, "--target", target])
        .output()
        .expect("cargo tree");
    assert!(
        out.status.success(),
        "cargo tree of {package} for {target}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let ours = root.to_string_lossy().into_owned();
    String::from_utf8(out.stdout)
        .expect("utf-8")
        .lines()
        .filter(|line| !line.is_empty() && !line.contains(&ours))
        .map(|line| {
            let mut words = line.split(' ');
            let name = words.next().expect("name");
            let version = words.next().expect("version").trim_start_matches('v');
            format!("{name} {version}")
        })
        .collect()
}

fn copying_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("read dir").flatten() {
        let path = entry.path();
        if path.is_dir() {
            copying_files(&path, out);
        } else if entry.file_name().to_string_lossy().starts_with("COPYING.") {
            out.push(path);
        }
    }
}

/// The list at the top (an entry and the numbers of its notices), and the notices by number.
fn parse(text: &str) -> (BTreeMap<String, Vec<usize>>, BTreeMap<usize, String>) {
    let line = "=".repeat(78);
    let start = format!("{line}\nNotice ");
    let mut parts = text.split(&start);
    let entries = parts
        .next()
        .expect("list")
        .lines()
        .filter_map(|l| {
            let (entry, numbers) = l.rsplit_once(": ")?;
            let numbers = numbers.split(", ").map(|n| n.parse().ok());
            let entry = entry.split(" (").next()?;
            Some((entry.to_string(), numbers.collect::<Option<Vec<_>>>()?))
        })
        .collect();
    let notices = parts
        .map(|part| {
            let (number, text) = part.split_once(&format!("\n{line}\n")).expect("notice");
            (number.parse().expect("number"), text.trim().to_string())
        })
        .collect();
    (entries, notices)
}

#[test]
fn the_notices_are_complete() {
    let root = repo_root();
    let text = fs::read_to_string(root.join(NOTICES)).expect(NOTICES);
    let (entries, notices) = parse(&text);
    for (entry, numbers) in &entries {
        assert!(!numbers.is_empty(), "{entry} has no notice");
        for n in numbers {
            assert!(
                notices.get(n).is_some_and(|text| !text.is_empty()),
                "{entry}: no notice {n}"
            );
        }
    }

    let mut wanted = BTreeSet::new();
    let shipped = [
        ("rations-server", LINUX),
        ("rations-playground", LINUX),
        ("rations-ffi", LINUX),
        ("rations-ffi", MACOS),
    ];
    for (package, targets) in shipped {
        for target in targets {
            let found = compiled_in(package, target);
            assert!(found.len() > 20, "{package} for {target}: {found:?}");
            wanted.extend(found);
        }
    }
    let mut files = Vec::new();
    copying_files(&root.join("crates/rations/src/analyzer"), &mut files);
    assert!(files.len() >= 4, "{files:?}");
    for file in files {
        let name = file.strip_prefix(&root).expect("inside").to_string_lossy();
        let own = fs::read_to_string(&file).expect("COPYING file");
        let listed = entries.get(name.as_ref()).is_some_and(|numbers| {
            numbers
                .iter()
                .any(|n| notices.get(n).is_some_and(|text| text == own.trim()))
        });
        assert!(listed, "{NOTICES} does not have the text of {name}; {RUN}");
        wanted.insert(name.into_owned());
    }

    let std: Vec<_> = entries.keys().filter(|e| e.starts_with(STD)).collect();
    assert_eq!(std.len(), 1, "{NOTICES} has {std:?}; {RUN}");
    wanted.insert(std[0].clone());

    let missing: Vec<_> = wanted
        .iter()
        .filter(|w| !entries.contains_key(*w))
        .collect();
    assert!(missing.is_empty(), "{NOTICES} lacks {missing:?}; {RUN}");
    let gone: Vec<_> = entries.keys().filter(|e| !wanted.contains(*e)).collect();
    assert!(gone.is_empty(), "{NOTICES} still has {gone:?}; {RUN}");
}

#[test]
fn the_standard_library_has_its_notice() {
    let text = fs::read_to_string(repo_root().join(NOTICES)).expect(NOTICES);
    let (entries, notices) = parse(&text);
    let list = text.split(&"=".repeat(78)).next().expect("list");
    let lines: Vec<_> = list.lines().filter(|l| l.starts_with(STD)).collect();
    assert_eq!(lines.len(), 1, "{NOTICES}: {lines:?}; {RUN}");

    let (entry, rest) = lines[0].split_once(" (").expect("parenthesis");
    let version: Vec<_> = entry[STD.len()..].split('.').collect();
    assert!(
        version.len() == 3 && version.iter().all(|n| n.parse::<u32>().is_ok()),
        "{entry}"
    );

    let (inside, _) = rest.split_once("): ").expect("numbers");
    let crates: BTreeSet<_> = inside
        .split_once("with ")
        .expect("crates")
        .1
        .split(", ")
        .collect();
    for name in [
        "addr2line",
        "adler2",
        "cfg-if",
        "gimli",
        "hashbrown",
        "libc",
        "libm",
        "memchr",
        "miniz_oxide",
        "object",
        "rustc-demangle",
    ] {
        assert!(crates.contains(name), "{name} is not in {crates:?}");
    }
    for name in ["clap", "rug", "gmp-mpfr-sys"] {
        assert!(!crates.contains(name), "{name} is in {crates:?}");
    }

    let numbers = &entries[entry];
    assert!(!numbers.is_empty(), "{entry} has no notice");
    let own: Vec<&str> = numbers.iter().map(|n| notices[n].as_str()).collect();
    assert!(own.iter().all(|text| !text.is_empty()));
    let has = |parts: &[&str]| own.iter().any(|t| parts.iter().all(|p| t.contains(p)));

    let overview = own.iter().any(|t| {
        t.contains("The Rust Project Developers")
            && t.contains("library/core/src/unicode")
            && (2024..2100).any(|year| t.contains(&format!("1991-{year} Unicode, Inc")))
    });
    assert!(overview, "no copyright overview of the library");
    assert!(has(&["Apache License", "END OF TERMS AND CONDITIONS"]));
    assert!(has(&[
        "MIT License",
        "Permission is hereby granted",
        "THE SOFTWARE IS PROVIDED"
    ]));
    assert!(has(&[
        "LLVM Exceptions to the Apache 2.0 License",
        "only with respect to the Combined"
    ]));
    assert!(has(&[
        "UNICODE LICENSE V3",
        "THE DATA FILES AND SOFTWARE ARE PROVIDED"
    ]));
    // addr2line, with a small g
    assert!(has(&["The gimli Developers"]), "no notice of addr2line");
    // object
    assert!(has(&["The Gimli Developers"]), "no notice of object");
    // miniz_oxide
    assert!(has(&["Frommi", "oyvindln"]));

    let markup = [
        "<p>", "</p>", "<pre>", "</pre>", "<div", "</div>", "<b>", "<code>", "<br", "<a href",
        "<details", "<summary", "&#", "&lt;", "&gt;", "&amp;", "&quot;",
    ];
    for text in &own {
        for tag in markup {
            assert!(!text.contains(tag), "{tag} in: {text}");
        }
    }
}

#[test]
fn the_go_readme_names_the_notices() {
    let readme = fs::read_to_string(repo_root().join("go/README.md")).expect("go/README.md");
    assert!(readme.contains(NOTICES));
}

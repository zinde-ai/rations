//! The scripts the Makefile runs must work with the bash and the BSD tools of macOS: bash 3.2
//! (no `mapfile`, `readarray`, associative arrays, `${x,,}`, `wait -n`, `&>>`) and BSD `sed`,
//! `date`, `grep`, `stat`, `readlink` and `mktemp`, and no GNU-only `timeout`. `bash -n` does not
//! catch a missing builtin, so this test scans every shell script for the constructs that broke
//! (or would break) on a Mac. A line that is correct on purpose (for example a command that runs
//! inside a Linux container) ends with `# portable: <why>` to be skipped.

use std::fs;
use std::path::{Path, PathBuf};

/// `(pattern, why)`: a script line containing `pattern` is refused.
const FORBIDDEN: &[(&str, &str)] = &[
    ("mapfile", "bash 4+; read the lines in a `while read` loop"),
    (
        "readarray",
        "bash 4+; read the lines in a `while read` loop",
    ),
    ("declare -A", "associative arrays are bash 4+"),
    ("local -A", "associative arrays are bash 4+"),
    (
        ",,}",
        "`${x,,}` is bash 4+; use `tr '[:upper:]' '[:lower:]'`",
    ),
    (
        "^^}",
        "`${x^^}` is bash 4+; use `tr '[:lower:]' '[:upper:]'`",
    ),
    ("wait -n", "bash 4.3+"),
    ("&>>", "bash 4+; write `>>file 2>&1`"),
    ("|&", "bash 4+; write `2>&1 |`"),
    ("coproc", "bash 4+"),
    (";;&", "bash 4+"),
    (
        "readlink -f",
        "GNU only (BSD readlink has no -f); use `cd ... && pwd`",
    ),
    (
        "date -d",
        "GNU only; use python3 or arithmetic on `date +%s`",
    ),
    ("stat -c", "GNU only (BSD stat uses -f)"),
    ("grep -P", "GNU only; use `grep -E`"),
    ("xargs -r", "GNU only"),
    ("sort -V", "GNU only"),
    (
        "sed -i",
        "differs between GNU and BSD sed (BSD needs a suffix argument); write a temp file",
    ),
    ("echo -e", "not portable; use printf"),
    (
        "mktemp -d)",
        "BSD mktemp needs a template: `mktemp -d -t name.XXXXXX`",
    ),
    (
        "mktemp)",
        "BSD mktemp needs a template: `mktemp -t name.XXXXXX`",
    ),
    (
        "timeout ",
        "`timeout` does not exist on macOS (only as an option of another command)",
    ),
];

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn scripts(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("read dir").flatten() {
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if path.is_dir() {
            if !matches!(name.as_str(), "target" | ".git" | "node_modules") {
                scripts(&path, out);
            }
        } else if name.ends_with(".sh") {
            out.push(path);
        }
    }
}

fn all_scripts() -> Vec<PathBuf> {
    let mut found = Vec::new();
    scripts(&repo_root(), &mut found);
    found.sort();
    found
}

#[test]
fn scripts_avoid_bash4_and_gnu_only_features() {
    let found = all_scripts();
    assert!(
        found.len() >= 8,
        "expected the deploy and scripts shell scripts, found {found:?}"
    );
    let mut problems = Vec::new();
    for script in &found {
        let text = fs::read_to_string(script).expect("read script");
        for (n, line) in text.lines().enumerate() {
            let code = line.trim_start();
            if code.starts_with('#') || line.contains("# portable:") {
                continue;
            }
            for (pattern, why) in FORBIDDEN {
                if line.contains(pattern) {
                    problems.push(format!(
                        "{}:{}: `{pattern}`: {why}",
                        script.display(),
                        n + 1
                    ));
                }
            }
        }
    }
    assert!(
        problems.is_empty(),
        "not portable to macOS (bash 3.2, BSD tools):\n{}",
        problems.join("\n")
    );
}

#[test]
fn scripts_start_with_the_env_bash_line() {
    for script in all_scripts() {
        let text = fs::read_to_string(&script).expect("read script");
        assert_eq!(
            text.lines().next(),
            Some("#!/usr/bin/env bash"),
            "{} must start with `#!/usr/bin/env bash` (macOS /bin/bash is 3.2; a Homebrew bash comes first on PATH)",
            script.display()
        );
    }
}

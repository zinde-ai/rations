//! The dictionaries of the analyzers `japanese` and `korean`.

use std::path::{Path, PathBuf};
use std::process::Command;

/// The directory that holds them; they are downloaded if they are not there.
pub fn dictionaries() -> PathBuf {
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/../../scripts/dictionary.sh");
    let run = Command::new(script).output().unwrap();
    let error = String::from_utf8_lossy(&run.stderr);
    assert!(run.status.success(), "{error}");
    Path::new(String::from_utf8(run.stdout).unwrap().trim()).to_owned()
}

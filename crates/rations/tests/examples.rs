//! Runs the example programs under `cargo test`, so CI executes them (their `assert!`s
//! check the documented behaviour) and not just compiles them.

#[path = "../examples/expiry_and_snapshots.rs"]
mod expiry_and_snapshots;
#[path = "../examples/grouping.rs"]
mod grouping;
#[path = "../examples/quickstart.rs"]
mod quickstart;

#[test]
fn quickstart_runs() {
    quickstart::main().expect("quickstart example");
}

#[test]
fn grouping_runs() {
    grouping::main().expect("grouping example");
}

#[test]
fn expiry_and_snapshots_runs() {
    expiry_and_snapshots::main().expect("expiry_and_snapshots example");
}

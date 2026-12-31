//! `docs/PLAYGROUND.md` lists every environment variable the playground scripts read, with
//! the default the scripts use, and nothing else. It also names every page of the UI and lists
//! every route of the lab and the datasets, as the docs of those modules do. Its import example runs.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;

use crate::lab_support::Lab;
use rations_playground::{local_app, system_clock, DataService};
use serde_json::Value;
use tokio::net::TcpListener;

fn repo() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// `NAME -> default` for every `${NAME:-default}` in the scripts of `deploy/playground`.
fn script_options() -> BTreeMap<String, String> {
    let mut options = BTreeMap::new();
    let dir = repo().join("deploy/playground");
    for entry in fs::read_dir(&dir).expect("deploy/playground exists") {
        let path = entry.expect("directory entry").path();
        if path.extension().and_then(|e| e.to_str()) != Some("sh") {
            continue;
        }
        let text = fs::read_to_string(&path).expect("script is readable");
        for line in text.lines() {
            let mut rest = line;
            while let Some(at) = rest.find("${") {
                rest = &rest[at + 2..];
                let name: String = rest
                    .chars()
                    .take_while(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || *c == '_')
                    .collect();
                let after = &rest[name.len()..];
                if name.is_empty() {
                    continue;
                }
                for other in [":=", ":?", ":+", "-", "="] {
                    assert!(
                        !after.starts_with(other),
                        "{name} uses `${{{name}{other}...}}`: options are read as `${{NAME:-default}}` (line: {line})"
                    );
                }
                if !after.starts_with(":-") {
                    continue;
                }
                let default = after[2..].split('}').next().unwrap_or_default();
                let default = default.trim_matches('"').to_owned();
                if let Some(first) = options.get(&name) {
                    assert_eq!(
                        first, &default,
                        "{name} has two different defaults in the scripts"
                    );
                }
                options.insert(name, default);
            }
        }
    }
    options
}

/// `NAME -> default` from the rows of the options table of the guide.
fn documented_options() -> BTreeMap<String, String> {
    let text = fs::read_to_string(repo().join("docs/PLAYGROUND.md")).expect("guide exists");
    let mut options = BTreeMap::new();
    for line in text.lines() {
        let cells: Vec<&str> = line.split('|').map(str::trim).collect();
        // `| `NAME` | `default` | ...`
        if cells.len() < 4 || !cells[1].starts_with('`') {
            continue;
        }
        let name = cells[1].trim_matches('`');
        if !name
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
        {
            continue;
        }
        let default = match cells[2] {
            "(empty)" => String::new(),
            other => other.trim_matches('`').to_owned(),
        };
        options.insert(name.to_owned(), default);
    }
    options
}

#[test]
fn the_guide_lists_every_option_of_the_scripts_with_its_default() {
    let scripts = script_options();
    let documented = documented_options();
    assert!(scripts.len() > 10, "found too few options: {scripts:?}");
    for (name, default) in &scripts {
        match documented.get(name) {
            None => panic!("docs/PLAYGROUND.md has no row for {name} (default `{default}`)"),
            Some(doc) => assert_eq!(
                doc, default,
                "docs/PLAYGROUND.md gives the default of {name} as `{doc}`, the scripts use `{default}`"
            ),
        }
    }
    for name in documented.keys() {
        assert!(
            scripts.contains_key(name),
            "docs/PLAYGROUND.md lists {name}, which no script reads"
        );
    }
}

fn entry_name(path: &std::path::Path) -> String {
    let name = path.file_name().expect("an entry has a name");
    name.to_string_lossy().into_owned()
}

/// `METHOD /path` for every `.route(...)` call in the source files of `src/<module>`, tests left out.
fn registered_routes(module: &str) -> BTreeSet<String> {
    let mut routes = BTreeSet::new();
    let dir = repo().join("crates/rations-playground/src").join(module);
    for entry in fs::read_dir(&dir).expect("the module exists") {
        let path = entry.expect("directory entry").path();
        if path.is_dir() {
            let below = format!("{module}/{}", entry_name(&path));
            routes.extend(registered_routes(&below));
            continue;
        }
        let text = fs::read_to_string(&path).expect("source is readable");
        let code = text.split("#[cfg(test)]").next().unwrap_or_default();
        for call in code.split(".route(").skip(1) {
            let mut depth = 1;
            let end = call
                .find(|c| {
                    match c {
                        '(' => depth += 1,
                        ')' => depth -= 1,
                        _ => {}
                    }
                    depth == 0
                })
                .expect("the route call is closed");
            let mut parts = call[..end].splitn(3, '"').skip(1);
            let route = parts.next().expect("the route path is a literal");
            let handlers = parts.next().expect("the route has handlers");
            let before = routes.len();
            // `get(list).post(create)`: a method is a word right before an opening parenthesis.
            for (at, _) in handlers.match_indices('(') {
                let word = handlers[..at]
                    .rsplit(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                    .next()
                    .unwrap_or_default();
                if ["get", "post", "put", "patch", "delete"].contains(&word) {
                    routes.insert(format!("{} {route}", word.to_uppercase()));
                }
            }
            assert!(routes.len() > before, "no method found for {route}");
        }
    }
    routes
}

/// `METHOD /path` of every table row in `text` whose route is `root` or below it.
fn listed_routes(text: &str, root: &str) -> BTreeSet<String> {
    text.lines()
        .filter_map(|line| line.trim_start_matches("//!").trim().strip_prefix("| `"))
        .filter_map(|row| row.split('`').next())
        .filter(|cell| {
            let path = cell.split(' ').nth(1).and_then(|p| p.strip_prefix(root));
            path.is_some_and(|below| below.is_empty() || below.starts_with('/'))
        })
        .map(str::to_owned)
        .collect()
}

/// The part of the guide on the routes that the pages call.
fn api_section(guide: &str) -> &str {
    let (_, section) = guide
        .split_once("\n### The dataset and lab API\n")
        .expect("the guide has a section on the API");
    section.split("\n## ").next().unwrap_or_default()
}

/// The routes below `root` are the same in `src/<module>`, in the docs of that module, in the
/// API section of the guide and in the whole guide. There are more than `floor` of them.
fn assert_routes_documented(module: &str, root: &str, floor: usize) {
    let registered = registered_routes(module);
    assert!(registered.len() > floor, "found too few: {registered:?}");

    let docs = format!("crates/rations-playground/src/{module}/mod.rs");
    let docs = fs::read_to_string(repo().join(docs)).expect("the module is readable");
    assert_eq!(
        listed_routes(&docs, root),
        registered,
        "left: the docs of {module}/mod.rs, right: the registered routes"
    );

    let guide = fs::read_to_string(repo().join("docs/PLAYGROUND.md")).expect("guide exists");
    assert_eq!(
        listed_routes(api_section(&guide), root),
        registered,
        "left: the API section of docs/PLAYGROUND.md, right: the registered routes"
    );
    assert_eq!(
        listed_routes(&guide, root),
        registered,
        "left: all of docs/PLAYGROUND.md, right: the registered routes"
    );
}

#[test]
fn every_lab_route_is_documented() {
    assert_routes_documented("lab", "/api/lab", 10);
}

#[test]
fn every_page_and_route_is_documented() {
    assert_routes_documented("dataset", "/api/datasets", 5);
    assert_routes_documented("lab", "/api/lab", 10);

    // Every page has a section with text under "The UI".
    let guide = fs::read_to_string(repo().join("docs/PLAYGROUND.md")).expect("guide exists");
    let (_, ui) = guide.split_once("\n## The UI\n").expect("a part on the UI");
    let ui = ui.split("\n## ").next().unwrap_or_default();
    let pages = sidebar_pages();
    assert!(pages.len() > 3, "found too few pages: {pages:?}");
    for (_, title) in pages {
        let (_, section) = ui
            .split_once(&format!("\n### {title} page\n"))
            .unwrap_or_else(|| panic!("\"The UI\" has no section on the page {title}"));
        let text = section.split("\n### ").next().unwrap_or_default();
        assert!(text.trim().len() > 100, "{title} is not described: {text}");
    }
}

/// Runs the example of the guide in a shell, as a reader does, against the local playground over
/// an in-process server.
#[tokio::test]
async fn the_import_example_runs() {
    let guide = fs::read_to_string(repo().join("docs/PLAYGROUND.md")).expect("guide exists");
    let example = api_section(&guide)
        .split("```sh\n")
        .skip(1)
        .filter_map(|block| block.split("```").next())
        .find(|block| block.contains("/api/datasets/import/load"))
        .expect("the section has an import example")
        .to_owned();

    let lab = Lab::start().await;
    let service = DataService::new(&lab.addr, system_clock()).unwrap();
    let app = local_app(Arc::new(service));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let playground = tokio::spawn(async move { axum::serve(listener, app).await });

    let run = move || {
        Command::new("sh")
            .args(["-ec", &example])
            .env("URL", url)
            .env("NO_PROXY", "*")
            .env("no_proxy", "*")
            .output()
    };
    let output = tokio::task::spawn_blocking(run).await.unwrap().unwrap();
    playground.abort();
    let errors = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "the example failed: {errors}");

    // One JSON answer for each call: the index, the import, the search.
    let answers: Vec<Value> = serde_json::Deserializer::from_slice(&output.stdout)
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(answers.len(), 3, "{answers:?}");
    assert_eq!(answers[1]["done"], 2, "{answers:?}");
    assert_eq!(answers[1]["skipped_count"], 0, "{answers:?}");
    assert_eq!(answers[2]["total"], 1, "{answers:?}");
    assert_eq!(answers[2]["documents"][0]["key"], "movies:2");
    assert!(lab.hash_exists("movies:1").await);
}

/// `(address, title)` of every tab in the sidebar of the UI.
fn sidebar_pages() -> Vec<(String, String)> {
    let page = repo().join("crates/rations-playground/ui/index.html");
    let page = fs::read_to_string(page).expect("the page is readable");
    page.split("data-tab=\"")
        .skip(1)
        .map(|tab| {
            let address = tab.split('"').next().unwrap_or_default();
            let title = tab.split("<span>").nth(1).expect("the tab has a title");
            let title = title.split('<').next().unwrap_or_default();
            (address.to_owned(), title.to_owned())
        })
        .collect()
}

#[test]
fn the_guide_names_the_pages_that_exist() {
    let guide = fs::read_to_string(repo().join("docs/PLAYGROUND.md")).expect("guide exists");
    let pages = sidebar_pages();
    assert!(pages.len() > 3, "found too few pages: {pages:?}");

    // `| Title | `#address` | ...`
    let listed: Vec<(String, String)> = guide
        .lines()
        .filter_map(|line| {
            let cells: Vec<&str> = line.split('|').map(str::trim).collect();
            let address = cells.get(2)?.strip_prefix("`#")?.strip_suffix('`')?;
            Some((address.to_owned(), cells[1].to_owned()))
        })
        .collect();
    assert_eq!(
        listed, pages,
        "left: docs/PLAYGROUND.md, right: the sidebar"
    );

    for (_, title) in &pages {
        assert!(
            guide.contains(&format!("\n### {title} page\n")),
            "docs/PLAYGROUND.md has no section on the page {title}"
        );
    }
}

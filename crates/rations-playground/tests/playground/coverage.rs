//! Every call of the `Rations` gRPC service has a place in the playground: [`CALLS`] names its
//! route and the file of the UI that calls it, or says why it has none. The tests compare the table
//! with the contract, the router and the files the UI serves.
//! [`OPTIONS`] does the same for every option of a search, an aggregation and a new index.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use crate::lab_support::Lab;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use rations_playground::ui;
use serde_json::{json, Value};
use tower::ServiceExt;

use Place::{Body, Excluded, Route};

/// Where the playground makes a call.
#[derive(Clone, Copy)]
enum Place {
    /// The method and the path of the route, written as in the router (`/api/lab/documents/{*key}`),
    /// and the file of `ui/` that calls it.
    Route(&'static str, &'static str, &'static str),
    /// The name of an option in the body of its call's route.
    Body(&'static str),
    /// No route, and why an application does not need the call.
    Excluded(&'static str),
}

// You added a call to `service Rations` and a test here fails? Add one row, in the order of the
// proto file:
//
//  1. The playground has a route for the call, and a page that calls the route:
//         ("NewCall", Route("POST", "/api/lab/new-call", "page.js")),
//     Write the path as the router does, with its `{parameters}`. If several routes make the call,
//     name the one that is there for it. `page.js` is the file of `ui/` with the control.
//  2. No application needs the call (server maintenance only):
//         ("NewCall", Excluded("the reason")),
//
// A call that is removed or renamed in the proto changes its row too. A new option of a
// search, an aggregation or a new index needs a row in `OPTIONS`.
const CALLS: &[(&str, Place)] = &[
    // Indexes.
    (
        "CreateIndex",
        Route("POST", "/api/lab/indexes", "datasets.js"),
    ),
    (
        "AlterIndex",
        Route("POST", "/api/lab/indexes/{name}/fields", "lab-manage.js"),
    ),
    (
        "SetSynonymGroup",
        Route(
            "PUT",
            "/api/lab/indexes/{name}/synonyms/{group}",
            "lab-manage.js",
        ),
    ),
    (
        "DeleteSynonymGroup",
        Route(
            "DELETE",
            "/api/lab/indexes/{name}/synonyms/{group}",
            "lab-manage.js",
        ),
    ),
    (
        "SynonymGroups",
        Route("GET", "/api/lab/indexes/{name}/synonyms", "lab-manage.js"),
    ),
    (
        "DropIndex",
        Route("DELETE", "/api/lab/indexes/{name}", "lab-manage.js"),
    ),
    // The pickers read the indexes grouped into datasets.
    ("ListIndexes", Route("GET", "/api/datasets", "dataset.js")),
    (
        "GetIndex",
        Route("GET", "/api/lab/indexes/{name}", "lab-indexes.js"),
    ),
    (
        "AddAlias",
        Route("POST", "/api/lab/aliases/{alias}", "lab-manage.js"),
    ),
    // The same route with `replace`.
    (
        "UpdateAlias",
        Route("POST", "/api/lab/aliases/{alias}", "lab-manage.js"),
    ),
    (
        "DeleteAlias",
        Route("DELETE", "/api/lab/aliases/{alias}", "lab-manage.js"),
    ),
    (
        "TagValues",
        Route(
            "GET",
            "/api/lab/indexes/{name}/tags/{field}",
            "lab-manage.js",
        ),
    ),
    ("Analyze", Route("POST", "/api/lab/analyze", "analyzer.js")),
    // Hashes and keys.
    (
        "HashSet",
        Route("PATCH", "/api/lab/documents/{*key}", "record.js"),
    ),
    // Sample rows make it too.
    (
        "HashSetMany",
        Route("POST", "/api/datasets/import/load", "dataset-import.js"),
    ),
    (
        "HashGet",
        Route("POST", "/api/lab/fields/get", "document-fields.js"),
    ),
    (
        "HashGetMany",
        Route("POST", "/api/lab/fields/get-many", "document-fields.js"),
    ),
    (
        "HashGetAll",
        Route("GET", "/api/lab/documents/{*key}", "record.js"),
    ),
    (
        "HashRemove",
        Route("POST", "/api/lab/fields/remove", "document-fields.js"),
    ),
    (
        "HashSetIfAbsent",
        Route(
            "POST",
            "/api/lab/fields/set-if-absent",
            "document-fields.js",
        ),
    ),
    (
        "HashHas",
        Route("POST", "/api/lab/fields/has", "document-fields.js"),
    ),
    (
        "HashLen",
        Route("POST", "/api/lab/fields/count", "document-fields.js"),
    ),
    (
        "HashFieldNames",
        Route("POST", "/api/lab/fields/names", "document-fields.js"),
    ),
    (
        "HashFieldValues",
        Route("POST", "/api/lab/fields/values", "document-fields.js"),
    ),
    (
        "HashFieldLen",
        Route("POST", "/api/lab/fields/length", "document-fields.js"),
    ),
    (
        "HashIncrement",
        Route("POST", "/api/lab/fields/increment", "document-fields.js"),
    ),
    (
        "HashIncrementFloat",
        Route(
            "POST",
            "/api/lab/fields/increment-float",
            "document-fields.js",
        ),
    ),
    (
        "HashRandomFields",
        Route("POST", "/api/lab/fields/random", "document-fields.js"),
    ),
    (
        "HashFieldsMatching",
        Route("POST", "/api/lab/fields/matching", "document-fields.js"),
    ),
    (
        "DeleteKeys",
        Route("POST", "/api/lab/keys/delete", "documents.js"),
    ),
    (
        "KeyExists",
        Route("POST", "/api/lab/keys/exists", "documents.js"),
    ),
    ("ListKeys", Route("GET", "/api/lab/keys", "documents.js")),
    // One route: the body has `seconds` or `at`.
    (
        "ExpireKey",
        Route("PUT", "/api/lab/ttl/{*key}", "record.js"),
    ),
    (
        "ExpireKeyAt",
        Route("PUT", "/api/lab/ttl/{*key}", "record.js"),
    ),
    ("KeyTtl", Route("GET", "/api/lab/ttl/{*key}", "record.js")),
    (
        "PersistKey",
        Route("DELETE", "/api/lab/ttl/{*key}", "record.js"),
    ),
    // Search, aggregation and cursors.
    ("Search", Route("POST", "/api/lab/search", "lab-search.js")),
    (
        "Aggregate",
        Route("POST", "/api/lab/aggregate", "lab-aggregate.js"),
    ),
    (
        "AggregateCursor",
        Route("POST", "/api/lab/cursors", "lab-cursor.js"),
    ),
    (
        "CursorRead",
        Route("POST", "/api/lab/cursors/read", "lab-cursor.js"),
    ),
    (
        "CursorDelete",
        Route("DELETE", "/api/lab/cursors/{index}/{id}", "lab-cursor.js"),
    ),
    (
        "CursorSweep",
        Excluded("a maintenance call of the server, not one an application needs"),
    ),
    // Suggestions.
    (
        "SuggestAdd",
        Route("POST", "/api/lab/suggestions/add", "suggestions.js"),
    ),
    (
        "SuggestGet",
        Route("POST", "/api/lab/suggestions/get", "suggestions.js"),
    ),
    (
        "SuggestDelete",
        Route("POST", "/api/lab/suggestions/delete", "suggestions.js"),
    ),
    (
        "SuggestLen",
        Route("POST", "/api/lab/suggestions/len", "suggestions.js"),
    ),
];

/// The messages whose fields [`OPTIONS`] lists, and the route that takes them.
const MESSAGES: &[(&str, &str)] = &[
    ("SearchRequest", "/api/lab/search"),
    ("AggregateRequest", "/api/lab/aggregate"),
    ("AggregateCursorRequest", "/api/lab/cursors"),
    ("CreateIndexRequest", "/api/lab/indexes"),
    ("IndexField", "/api/lab/indexes"),
];

const ONE_SCORER: &str = "there is only one scorer";
const NO_TIMEOUT: &str = "the server accepts it and does not enforce it";
const ONE_LANGUAGE: &str = "english is the only language";

// You added a field to one of these messages and a test here fails? Give the option a control on
// its page and a name in the body, and add one row, in the order of the proto file:
//
//         ("SearchRequest.new_option", Body("new_option")),
//
// Without a place it is `Excluded("the reason")`, as in `CALLS`.
const OPTIONS: &[(&str, Place)] = &[
    ("CreateIndexRequest.name", Body("name")),
    ("CreateIndexRequest.prefixes", Body("prefixes")),
    ("CreateIndexRequest.filter", Body("filter")),
    ("CreateIndexRequest.default_score", Body("default_score")),
    ("CreateIndexRequest.language", Excluded(ONE_LANGUAGE)),
    (
        "CreateIndexRequest.storage_options",
        Excluded("they say how the server stores the index, no answer depends on them"),
    ),
    ("CreateIndexRequest.fields", Body("fields")),
    ("CreateIndexRequest.analyzers", Body("analyzers")),
    ("CreateIndexRequest.priority", Body("priority")),
    ("IndexField.name", Body("name")),
    ("IndexField.alias", Body("alias")),
    ("IndexField.type", Body("type")),
    ("IndexField.sortable", Body("sortable")),
    ("IndexField.unf", Body("unf")),
    ("IndexField.no_index", Body("no_index")),
    ("IndexField.separator", Body("separator")),
    ("IndexField.case_sensitive", Body("case_sensitive")),
    ("IndexField.index_empty", Body("index_empty")),
    ("IndexField.index_missing", Body("index_missing")),
    ("IndexField.no_stem", Body("no_stem")),
    ("IndexField.weight", Body("weight")),
    ("IndexField.with_suffix_trie", Body("with_suffix_trie")),
    ("IndexField.analyzer", Body("analyzer")),
    ("IndexField.languages", Body("languages")),
    (
        "IndexField.language",
        Excluded("only GetIndex sets it, a request with it is refused"),
    ),
    ("SearchRequest.index", Body("index")),
    ("SearchRequest.query", Body("query")),
    // `offset` is next to it.
    ("SearchRequest.limit", Body("limit")),
    ("SearchRequest.sort_by", Body("sort_by")),
    ("SearchRequest.return_fields", Body("return_fields")),
    ("SearchRequest.no_content", Body("no_content")),
    ("SearchRequest.with_scores", Body("with_scores")),
    ("SearchRequest.explain_score", Body("explain_score")),
    ("SearchRequest.with_sort_keys", Body("with_sort_keys")),
    ("SearchRequest.scorer", Excluded(ONE_SCORER)),
    ("SearchRequest.in_fields", Body("in_fields")),
    ("SearchRequest.in_keys", Body("in_keys")),
    ("SearchRequest.filters", Body("filters")),
    ("SearchRequest.params", Body("params")),
    ("SearchRequest.dialect", Body("dialect")),
    ("SearchRequest.verbatim", Body("verbatim")),
    ("SearchRequest.slop", Body("slop")),
    ("SearchRequest.in_order", Body("in_order")),
    ("SearchRequest.summarize", Body("summarize")),
    ("SearchRequest.highlight", Body("highlight")),
    ("SearchRequest.language", Excluded(ONE_LANGUAGE)),
    ("SearchRequest.timeout_ms", Excluded(NO_TIMEOUT)),
    ("SearchRequest.with_page_token", Body("with_page_token")),
    ("SearchRequest.after", Body("after")),
    ("SearchRequest.field_filters", Body("field_filters")),
    ("SearchRequest.text", Body("text")),
    ("SearchRequest.key_prefix", Body("key_prefix")),
    ("SearchRequest.should", Body("should")),
    ("AggregateRequest.index", Body("index")),
    ("AggregateRequest.query", Body("query")),
    ("AggregateRequest.steps", Body("steps")),
    ("AggregateRequest.params", Body("params")),
    ("AggregateRequest.dialect", Body("dialect")),
    ("AggregateRequest.verbatim", Body("verbatim")),
    ("AggregateRequest.add_scores", Body("add_scores")),
    ("AggregateRequest.timeout_ms", Excluded(NO_TIMEOUT)),
    ("AggregateRequest.in_fields", Body("in_fields")),
    ("AggregateRequest.key_prefix", Body("key_prefix")),
    // Its fields are names of the body itself, the steps among them.
    ("AggregateCursorRequest.aggregate", Body("steps")),
    ("AggregateCursorRequest.count", Body("count")),
    ("AggregateCursorRequest.max_idle_ms", Body("max_idle_ms")),
];

fn repo_file(path: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(path)
}

fn proto() -> String {
    let path = repo_file("crates/rations-proto/proto/rations/v1/rations.proto");
    fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// A proto text without its comments.
fn without_comments(proto: &str) -> String {
    proto
        .lines()
        .map(|line| line.split("//").next().unwrap_or(""))
        .collect::<Vec<_>>()
        .join("\n")
}

/// The fields of the [`MESSAGES`] of a proto text, as `Message.field`; also those of a `oneof`.
fn options(proto: &str) -> Vec<String> {
    let code = without_comments(proto);
    let mut out = Vec::new();
    for (message, _) in MESSAGES {
        let (_, rest) = code
            .split_once(&format!("message {message} {{"))
            .unwrap_or_else(|| panic!("the proto has no `message {message} {{`"));
        let mut depth = 1;
        // A field is what stands before the `=` of a statement, its name last.
        for part in rest.split_inclusive(['{', '}', ';']) {
            if let Some((field, _)) = part.split_once('=') {
                let name = field.split_whitespace().last().unwrap_or_default();
                out.push(format!("{message}.{name}"));
            }
            match part.chars().last() {
                Some('{') => depth += 1,
                Some('}') => depth -= 1,
                _ => {}
            }
            if depth == 0 {
                break;
            }
        }
    }
    out
}

/// The `rpc` names inside `service Rations { ... }` of a proto text, in order.
fn rations_calls(proto: &str) -> Vec<String> {
    let code = without_comments(proto);
    // Punctuation becomes words of its own, so spacing and line breaks do not matter.
    let spaced = code
        .replace('{', " { ")
        .replace('}', " } ")
        .replace('(', " ( ");
    let words: Vec<&str> = spaced.split_whitespace().collect();
    let start = words
        .windows(3)
        .position(|w| w == ["service", "Rations", "{"])
        .expect("the proto has no `service Rations {`");
    let mut depth = 0;
    let mut calls = Vec::new();
    for pair in words[start + 2..].windows(2) {
        match pair[0] {
            "{" => depth += 1,
            "}" => depth -= 1,
            "rpc" if depth == 1 => calls.push(pair[1].to_owned()),
            _ => {}
        }
        if depth == 0 {
            break;
        }
    }
    calls
}

/// What is wrong with `table` for the calls of `proto`; empty when it covers them all.
fn problems(proto: &str, table: &[(&str, Place)]) -> Vec<String> {
    let calls = rations_calls(proto);
    compare(&calls, "CALLS", "a call of `service Rations`", table)
}

/// What is wrong with [`OPTIONS`] for the messages of `proto`.
fn option_problems(proto: &str) -> Vec<String> {
    let what = "a field of its message";
    compare(&options(proto), "OPTIONS", what, OPTIONS)
}

/// What is wrong with the table called `title` for `names`, each of which is `what`.
fn compare(names: &[String], title: &str, what: &str, table: &[(&str, Place)]) -> Vec<String> {
    let mut out = Vec::new();
    for wanted in names {
        if !table.iter().any(|(name, _)| name == wanted) {
            out.push(format!(
                "{wanted}: no row in {title} (see the comment above the table)"
            ));
        }
    }
    let mut seen = BTreeSet::new();
    for (name, place) in table {
        if !names.iter().any(|known| known == name) {
            out.push(format!("{name}: not {what}"));
        }
        if !seen.insert(name) {
            out.push(format!("{name}: has two rows"));
        }
        match place {
            Excluded(reason) if reason.trim().is_empty() => {
                out.push(format!("{name}: excluded without a reason"));
            }
            _ => {}
        }
    }
    out
}

/// Sends a request to a route of the table; the error says that the router does not have it.
/// Any answer of a handler is fine, also an error: the bodies are empty objects.
async fn probe(lab: &Lab, method: &str, route: &str) -> Result<(), String> {
    // Each `{parameter}` becomes a plain segment.
    let path: Vec<&str> = route
        .split('/')
        .map(|part| if part.starts_with('{') { "1" } else { part })
        .collect();
    let body = matches!(method, "POST" | "PUT" | "PATCH").then(|| json!({}));
    let (status, answer) = lab.call(method, &path.join("/"), body).await;
    match status {
        // A handler's 404 (no such index) has a JSON body, the router's has none.
        StatusCode::NOT_FOUND if answer == Value::Null => {
            Err(format!("{method} {route}: no such path"))
        }
        StatusCode::METHOD_NOT_ALLOWED => {
            Err(format!("{method} {route}: the path has no such method"))
        }
        // The guard answers before the router, so this would hide a missing route.
        StatusCode::FORBIDDEN => Err(format!("{method} {route}: refused by the guard: {answer}")),
        _ => Ok(()),
    }
}

/// One call of the playground API in a JavaScript file: the text of its method argument, and its
/// path with `{}` for each inserted value (`/api/lab/ttl/{}`).
type UiCall = (String, String);

/// The arguments of a JavaScript call; `text` starts after the opening parenthesis.
fn arguments(text: &str) -> Vec<&str> {
    let mut out = Vec::new();
    // What is open: a bracket, a quote, or `$` for the `${` of a template.
    let mut open: Vec<char> = Vec::new();
    let (mut from, mut before) = (0, ' ');
    for (at, c) in text.char_indices() {
        match (open.last(), c) {
            (Some(quote @ ('"' | '\'' | '`')), _) => {
                if before != '\\' && c == *quote {
                    open.pop();
                } else if *quote == '`' && before == '$' && c == '{' {
                    open.push('$');
                }
            }
            (_, '"' | '\'' | '`' | '(' | '[' | '{') => open.push(c),
            (None, ')') => {
                out.push(text[from..at].trim());
                return out;
            }
            (None, ',') => {
                out.push(text[from..at].trim());
                from = at + 1;
            }
            (_, ')' | ']' | '}') => {
                open.pop();
            }
            _ => {}
        }
        before = c;
    }
    out
}

/// The path that a JavaScript expression starts with, without its query: a string, a template, or
/// a name that `code` defines as one (`const recordPath = (key) => ...`).
fn ui_path(expression: &str, code: &str) -> Option<String> {
    let named: String = expression
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
        .collect();
    let mut text = expression;
    if !named.is_empty() {
        let (_, definition) = code.split_once(&format!("const {named} = "))?;
        text = definition.lines().next()?;
        text = text.split_once("=> ").map_or(text, |(_, value)| value);
    }
    let quote = text.chars().next().filter(|c| matches!(c, '"' | '`'))?;
    let mut path = String::new();
    let mut depth = 0;
    for c in text[1..].chars() {
        match c {
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                path.push_str("{}");
            }
            '$' => {}
            _ if depth > 0 => {}
            _ if c == quote || c == '?' => break,
            _ => path.push(c),
        }
    }
    Some(path)
}

/// Every call of the playground API in a JavaScript file.
fn ui_calls(code: &str) -> Vec<UiCall> {
    let mut out = Vec::new();
    // Each function that calls the API, and where its method (none: it posts) and its path stand.
    for (function, method, path) in [
        ("api(", Some(0), 1),
        ("labCall(", Some(0), 1),
        ("datasetsJob(", None, 1),
    ] {
        for (at, _) in code.match_indices(function) {
            if code[..at].ends_with(|c: char| c.is_ascii_alphanumeric() || c == '_') {
                continue; // the end of a longer name
            }
            let given = arguments(&code[at + function.len()..]);
            let method = method.map_or(Some("\"POST\""), |at: usize| given.get(at).copied());
            let path = given.get(path).and_then(|path| ui_path(path, code));
            if let (Some(method), Some(path)) = (method, path) {
                out.push((method.to_owned(), path));
            }
        }
    }
    out
}

/// Whether a JavaScript file calls the route of the table.
fn ui_makes(script: &str, method: &str, route: &str) -> bool {
    let code: String = script
        .lines()
        .filter(|line| !["//", "/*", "*"].iter().any(|c| line.trim().starts_with(c)))
        .flat_map(|line| [line, "\n"])
        .collect();
    ui_calls(&code).iter().any(|(methods, path)| {
        let (wanted, made): (Vec<_>, Vec<_>) =
            (route.split('/').collect(), path.split('/').collect());
        methods.contains(&format!("\"{method}\""))
            && wanted.len() == made.len()
            && wanted.iter().zip(made).all(|(wanted, made)| match made {
                "{}" if wanted.starts_with('{') => true,
                // One function makes several calls: the last part is in a list, or an argument.
                "{}" => ["op: ", "Call(", "Write("]
                    .iter()
                    .any(|before| code.contains(&format!("{before}\"{wanted}\""))),
                _ => *wanted == made,
            })
    })
}

#[test]
fn every_rations_call_has_a_route_or_a_reason() {
    let found = problems(&proto(), CALLS);
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test]
async fn every_listed_route_is_served() {
    let lab = Lab::start().await;
    let mut missing = Vec::new();
    for (call, place) in CALLS {
        if let Route(method, route, _) = place {
            if let Err(why) = probe(&lab, method, route).await {
                missing.push(format!("{call}: {why}"));
            }
        }
    }
    assert!(missing.is_empty(), "{}", missing.join("\n"));
    lab.stop().await;
}

/// The files are asked of the UI's own router, so one that is not embedded is missing here too.
#[tokio::test]
async fn every_routed_call_is_used_by_the_ui() {
    let served = |file: &'static str| async move {
        let request = Request::get(format!("/{file}"))
            .body(axum::body::Body::empty())
            .unwrap();
        let answer = ui::router(true).oneshot(request).await.unwrap();
        let ok = answer.status() == StatusCode::OK;
        let body = answer.into_body().collect().await.unwrap().to_bytes();
        ok.then(|| String::from_utf8(body.to_vec()).unwrap())
    };
    let mut missing = Vec::new();
    for (call, place) in CALLS {
        let Route(method, route, file) = place else {
            continue;
        };
        match served(file).await {
            None => missing.push(format!("{call}: the UI does not serve {file}")),
            Some(script) if !ui_makes(&script, method, route) => {
                missing.push(format!("{call}: {file} does not call {method} {route}"));
            }
            Some(_) => {}
        }
    }
    assert!(missing.is_empty(), "{}", missing.join("\n"));
}

#[test]
fn a_call_that_the_ui_does_not_make_is_reported() {
    let script = r#"
// api("GET", "/api/commented")
const TEN = "/api/ten";
const one = (key) => `/api/one/${encodeURIComponent(key)}`;
const many = (call, body) => api("POST", `/api/many/${call}`, body);
const OPS = [{ op: "first" }, { label: "third" }];
await api(gone ? "DELETE" : "PUT", one(key), { a: [1, 2], b: "x)" });
await labCall("GET", `/api/two/${enc(name)}/tags/${enc(field)}?limit=${max}`, undefined, "indexes");
manyCall("second");
datasetsJob("box", TEN, body);
myapi("GET", "/api/other");
"#;
    for (method, route) in [
        ("PUT", "/api/one/{*key}"),
        ("DELETE", "/api/one/{*key}"),
        ("GET", "/api/two/{name}/tags/{field}"),
        ("POST", "/api/many/first"),
        ("POST", "/api/many/second"),
        ("POST", "/api/ten"),
    ] {
        assert!(ui_makes(script, method, route), "{method} {route}");
    }
    for (method, route) in [
        ("GET", "/api/commented"),
        ("GET", "/api/one/{*key}"),
        ("GET", "/api/two/{name}"),
        ("GET", "/api/two/{name}/tags/fixed"),
        ("POST", "/api/many/third"),
        ("GET", "/api/ten"),
        ("GET", "/api/other"),
    ] {
        assert!(!ui_makes(script, method, route), "{method} {route}");
    }
}

#[tokio::test]
async fn a_route_that_is_not_served_is_reported() {
    let lab = Lab::start().await;
    for (method, route, why) in [
        ("POST", "/api/lab/no-such-route", "no such path"),
        ("GET", "/api/lab/no-such-route/{name}", "no such path"),
        ("PUT", "/api/lab/indexes/{name}", "no such method"),
    ] {
        let error = probe(&lab, method, route).await.unwrap_err();
        assert!(error.contains(why), "{error}");
    }
    lab.stop().await;
}

#[test]
fn a_new_call_is_reported() {
    let text = proto();
    let extra = text.replacen(
        "service Rations {",
        "service Rations {\n  // rpc Commented(A) returns (B);\n  rpc BrandNew(A) returns (B) { option x = 1; }",
        1,
    );
    assert_ne!(extra, text);
    let found = problems(&extra, CALLS);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].starts_with("BrandNew: no row"), "{found:?}");

    // A call of another service is not the playground's business.
    let other = format!("{text}\nservice Other {{\n  rpc Elsewhere(A) returns (B);\n}}\n");
    assert_eq!(problems(&other, CALLS), Vec::<String>::new());
}

#[test]
fn a_wrong_row_is_reported() {
    let text = "service Rations {\n  rpc One(A) returns (B);\n}";
    let check = |table: &[(&str, Place)]| problems(text, table);
    let route = Route("GET", "/api/one", "one.js");

    assert_eq!(check(&[("One", route)]), Vec::<String>::new());
    assert_eq!(
        check(&[("One", Excluded(" "))]),
        ["One: excluded without a reason"]
    );
    assert_eq!(
        check(&[("One", route), ("Two", route)]),
        ["Two: not a call of `service Rations`"]
    );
    assert_eq!(
        check(&[("One", route), ("One", route)]),
        ["One: has two rows"]
    );
}

#[test]
fn every_option_has_a_place_or_a_reason() {
    let found = option_problems(&proto());
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[test]
fn a_new_option_is_reported() {
    let text = proto();
    for (message, _) in MESSAGES {
        let start = format!("message {message} {{");
        let field = "\n  // string commented = 98;\n  optional string brand_new = 99;";
        let extra = text.replacen(&start, &format!("{start}{field}"), 1);
        let found = option_problems(&extra);
        assert_eq!(found.len(), 1, "{found:?}");
        let wanted = format!("{message}.brand_new: no row in OPTIONS");
        assert!(found[0].starts_with(&wanted), "{found:?}");
    }
    // A `oneof` and a map are options too, and a removed field leaves its row behind.
    let start = "message SearchRequest {";
    let extra = text.replacen(
        start,
        &format!("{start} oneof o {{ A one = 97; }} map<string, bytes> two = 98;"),
        1,
    );
    assert_eq!(option_problems(&extra).len(), 2);
    let gone = text.replacen("bool verbatim = ", "bool literal = ", 1);
    assert_eq!(option_problems(&gone).len(), 2);
}

/// The names in [`OPTIONS`] are the ones the routes take: none is an unknown name.
#[tokio::test]
async fn every_listed_option_is_taken_by_its_route() {
    let lab = Lab::start().await;
    for (option, place) in OPTIONS {
        let Body(name) = place else { continue };
        let message = option.split('.').next().unwrap();
        let (_, route) = MESSAGES.iter().find(|(m, _)| *m == message).unwrap();
        let ask = |name: &str| {
            // No option takes a list with a number in it, so the body is refused by its value.
            let option = json!({ name: [1] });
            let body = if message == "IndexField" {
                json!({"name": "i", "fields": [option]})
            } else {
                option
            };
            lab.call("POST", route, Some(body))
        };
        let (status, out) = ask(name).await;
        let error = out["error"].as_str().unwrap();
        assert_eq!(status, StatusCode::BAD_REQUEST, "{option}: {out}");
        assert!(!error.contains("unknown field"), "{option}: {error}");
        let (_, out) = ask("no_such_option").await;
        assert!(out.to_string().contains("unknown field"), "{option}: {out}");
    }
    lab.stop().await;
}

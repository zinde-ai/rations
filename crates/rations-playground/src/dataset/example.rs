//! Ready schemas to start a dataset from (see [`super`]): `articles`, `logs` and `people`.
//!
//! `GET /api/datasets/examples` answers
//! `{"examples": [{"id", "title", "prefix", "index"}]}`. `prefix` is a key prefix that goes with it
//! and `index` a body for `POST /api/lab/indexes`, with the id as the name; the caller changes in
//! it what it wants. [`super::generate`] makes rows for the fields, as for those of any index.

use std::sync::Arc;

use axum::routing::get;
use axum::{Json, Router};
use serde_json::{json, Value};

use crate::data::DataService;

/// A ready schema.
#[derive(Debug)]
pub struct Example {
    /// The name in the list, and the default name of the index.
    pub id: &'static str,
    /// What a page calls it.
    pub title: &'static str,
    fields: fn() -> Value,
}

/// Every ready schema, in the order a page shows them.
pub static EXAMPLES: [Example; 3] = [
    Example {
        id: "articles",
        title: "Articles with long texts",
        fields: articles,
    },
    Example {
        id: "logs",
        title: "Log lines of services",
        fields: logs,
    },
    Example {
        id: "people",
        title: "People and their skills",
        fields: people,
    },
];

impl Example {
    /// The key prefix that goes with the schema.
    pub fn prefix(&self) -> String {
        format!("{}:", self.id)
    }

    /// A body for `POST /api/lab/indexes`.
    ///
    /// ```
    /// use rations_playground::dataset::example::EXAMPLES;
    ///
    /// let logs = EXAMPLES[1].index();
    /// assert_eq!(logs["name"], "logs");
    /// assert_eq!(logs["fields"][0]["name"], "message");
    /// ```
    pub fn index(&self) -> Value {
        json!({
            "name": self.id,
            "prefixes": [self.prefix()],
            "fields": (self.fields)(),
        })
    }
}

fn articles() -> Value {
    json!([
        {"name": "title", "type": "text", "weight": 2.0, "sortable": true},
        {"name": "description", "type": "text"},
        {"name": "tags", "type": "tag", "separator": ","},
        {"name": "price", "type": "numeric", "sortable": true},
        {"name": "rating", "type": "numeric", "sortable": true},
    ])
}

fn logs() -> Value {
    json!([
        {"name": "message", "type": "text"},
        {"name": "service", "type": "tag", "sortable": true},
        {"name": "level", "type": "tag", "sortable": true},
        {"name": "host", "type": "tag", "sortable": true},
        {"name": "status", "type": "numeric", "sortable": true},
        {"name": "duration", "type": "numeric", "sortable": true},
        {"name": "time", "type": "numeric", "sortable": true},
    ])
}

fn people() -> Value {
    json!([
        {"name": "name", "type": "text", "no_stem": true, "sortable": true},
        {"name": "biography", "type": "text"},
        {"name": "city", "type": "tag", "sortable": true},
        {"name": "skills", "type": "tag", "separator": ","},
        {"name": "age", "type": "numeric", "sortable": true},
        {"name": "salary", "type": "numeric", "sortable": true},
    ])
}

/// The example route, to be merged into [`super::router`].
pub(crate) fn routes() -> Router<Arc<DataService>> {
    Router::new().route("/api/datasets/examples", get(list))
}

async fn list() -> Json<Value> {
    let examples: Vec<Value> = EXAMPLES
        .iter()
        .map(|e| json!({"id": e.id, "title": e.title, "prefix": e.prefix(), "index": e.index()}))
        .collect();
    Json(json!({ "examples": examples }))
}

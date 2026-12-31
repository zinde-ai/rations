//! Datasets: JSON routes for the hashes under a set of key prefixes together with the indexes over
//! that set. Nothing is stored for a dataset: the playground derives the list from the indexes the
//! server has, so an index an application made shows up too.
//!
//! | Route | Does |
//! |---|---|
//! | `GET /api/datasets` | every dataset with its indexes (`ListIndexes`, `GetIndex`) |
//! | `POST /api/datasets/preview-drop` | what a drop would remove, and which datasets it touches (`ListKeys`) |
//! | `POST /api/datasets/drop` | drops the indexes and deletes the keys (`DropIndex`, `ListKeys`, `DeleteKeys`) |
//! | `GET /api/datasets/examples` | ready schemas, each as an index definition ([`example`]) |
//! | `POST /api/datasets/generate/preview` | shows sample rows made from the fields of an index, or from fields (`GetIndex`; [`generate`]) |
//! | `POST /api/datasets/generate/load` | writes such rows after those there are (`GetIndex`, `ListKeys`, `HashSetMany`) |
//! | `POST /api/datasets/generate/churn` | changes, adds and deletes such rows (`GetIndex`, `ListKeys`, `HashSetMany`, `DeleteKeys`) |
//! | `POST /api/datasets/import/preview` | reads a CSV or JSON text and suggests index fields; no call ([`import`]) |
//! | `POST /api/datasets/import/check` | which rows of such a text would change a hash that exists (`KeyExists`) |
//! | `POST /api/datasets/import/load` | writes the rows of such a text as hashes (`HashSetMany`) |
//!
//! The conventions are those of the Search lab ([`crate::lab`]): JSON bodies and answers with
//! snake_case names, `{"error": ...}` for errors, no authentication, and
//! [`data::router`](crate::data::router) adds the guard. See [`list`] for the bodies.

use std::sync::Arc;

use axum::{middleware, Router};

use crate::data::DataService;

pub mod example;
pub mod generate;
pub mod import;
pub mod list;
pub mod parse;
pub mod suggest;
mod write;

/// The dataset routes (see the module docs). They are not guarded here:
/// [`data::router`](crate::data::router) adds the guard.
pub fn router(service: Arc<DataService>) -> Router {
    Router::new()
        .merge(list::routes())
        .merge(example::routes())
        .merge(generate::routes())
        .merge(import::routes())
        .with_state(service)
        .layer(middleware::map_response(crate::lab::json_rejections))
}

//! # rations-playground
//!
//! The backend of the playground: a small web server that shows the live
//! state of a rations cluster on a local Kubernetes and can break it on request. It is a
//! developer aid.
//!
//! **There is no authentication and no TLS. Anyone who can reach the playground can delete
//! the cluster's pods. Run it only in a local cluster (minikube, kind), never where others
//! can reach it.**
//!
//! What it does:
//!
//! - [`Playground::cluster`] asks Kubernetes for the pods, StatefulSets and leader Leases
//!   and every pod for its own `Admin.ClusterStatus`, and builds the
//!   [`ClusterView`](model::ClusterView): per partition its pods with a
//!   [`Role`](model::Role), generation, LSNs and lag. A pod that does not answer is `down`.
//! - A [`Timeline`] records what changed between two looks (leader changes, generation
//!   changes, pods lost and returning) and the failure actions that were run; the last 500
//!   events are kept in memory.
//! - Failure actions delete one pod, a partition's master, all pods of a partition or every
//!   pod, and stop or start MinIO by scaling its Deployment.
//!
//! The data side ([`data`]) seeds a deterministic dummy database ([`dummy`]), changes it and
//! runs the library's queries and single-record calls through the rations client Service.
//!
//! The Search lab routes ([`lab`]) call the typed `Rations` calls (indexes, search, aggregation)
//! on the same Service.
//!
//! The dataset routes ([`dataset`]) group the indexes by their key prefixes and drop a whole group.
//!
//! The web UI ([`ui`]) is plain HTML, CSS and JavaScript from the `ui/` directory, embedded in the
//! binary and served at `/`.
//!
//! [`app`] is all of this together. [`local_app`] is the playground without a cluster: the data side
//! and the UI over one server, with no cluster route and no Overview page.
//!
//! The Kubernetes API and the gRPC calls sit behind the traits [`KubeApi`] and
//! [`StatusSource`], so the logic is tested with fakes. The JSON routes are listed in
//! [`api`].
//!
//! Kubernetes permissions the playground's service account needs, in its namespace:
//! `get`, `list` and `delete` on `pods`; `get` and `list` on `statefulsets`, `leases` and
//! `deployments`; `patch` on `deployments/scale`.

pub mod api;
pub mod data;
pub mod dataset;
pub mod dummy;
pub mod grpc_impl;
pub mod guard;
pub mod kube_impl;
pub mod lab;
pub mod model;
pub mod playground;
pub mod ports;
pub mod settings;
pub mod timeline;
pub mod ui;
pub mod view;

pub use data::DataService;
pub use grpc_impl::GrpcStatus;
pub use kube_impl::KubeCluster;
pub use playground::{system_clock, Clock, Grace, Playground, PlaygroundError};
pub use ports::{KubeApi, LeaseInfo, PodInfo, PortError, StatefulSetInfo, StatusSource};
pub use settings::Settings;
pub use timeline::Timeline;

use std::sync::Arc;

/// The whole playground of a cluster: its API, the data side and the web UI.
pub fn app(playground: Arc<Playground>, data: Arc<DataService>) -> axum::Router {
    api::router(playground)
        .merge(data::router(data))
        .merge(ui::router(true))
}

/// The playground without a cluster: the data side and the web UI over one rations server. The routes of
/// [`api`] are not served, and the page has no Overview.
pub fn local_app(data: Arc<DataService>) -> axum::Router {
    data::router(data).merge(ui::router(false))
}

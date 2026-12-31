//! The JSON API (axum routes). There is **no authentication**: the playground must only
//! run in a local cluster.
//!
//! Only a playground with a cluster serves these routes ([`crate::local_app`] does not).
//!
//! | Route | Returns |
//! |---|---|
//! | `GET /api/cluster` | the [`ClusterView`](crate::model::ClusterView): partitions, pods, roles |
//! | `GET /api/events?since=<id>` | the [`EventList`](crate::model::EventList) timeline |
//! | `POST /api/actions/delete-pod` `{"pod": "..."}` | an [`ActionOutcome`](crate::model::ActionOutcome) |
//! | `POST /api/actions/delete-master` `{"partition": 0}` | the same |
//! | `POST /api/actions/isolate-master` `{"partition": 0}` | the same, after the replicas lose eligibility |
//! | `POST /api/actions/delete-partition` `{"partition": 0}` | the same |
//! | `POST /api/actions/delete-all` | the same |
//! | `POST /api/actions/minio-stop`, `POST /api/actions/minio-start` | the same |
//!
//! Every `POST` needs `Content-Type: application/json` or the header `x-playground: 1`, and a foreign
//! `Origin` is refused with 403 (see [`crate::guard`]).
//!
//! Every deletion body may add `"grace_seconds": 0` to kill the pod without the usual grace
//! wait (a fast kill: the kubelet still sends SIGTERM, so the lease is handed over, T058);
//! without it the pod gets its normal grace period and shuts down cleanly. Errors are
//! `{"error": "..."}` with status 404 (no such pod, partition or MinIO Deployment), 400 (bad body), 409
//! (for example no master to delete) or 502 (Kubernetes refused).

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::json;

use crate::playground::{Grace, Playground, PlaygroundError};

/// The shared state of the handlers.
pub type AppState = Arc<Playground>;

/// The router with every route of this crate's API.
pub fn router(state: AppState) -> Router {
    crate::guard::guarded(
        Router::new()
            .route("/api/cluster", get(cluster))
            .route("/api/events", get(events))
            .route("/api/actions/delete-pod", post(delete_pod))
            .route("/api/actions/isolate-master", post(isolate_master))
            .route("/api/actions/delete-master", post(delete_master))
            .route("/api/actions/delete-partition", post(delete_partition))
            .route("/api/actions/delete-all", post(delete_all))
            .route("/api/actions/minio-stop", post(minio_stop))
            .route("/api/actions/minio-start", post(minio_start))
            .with_state(state),
    )
}

impl IntoResponse for PlaygroundError {
    fn into_response(self) -> Response {
        let status = match self {
            Self::NotFound(_) => StatusCode::NOT_FOUND,
            Self::Conflict(_) => StatusCode::CONFLICT,
            Self::Kube(_) => StatusCode::BAD_GATEWAY,
            Self::BadRequest(_) => StatusCode::BAD_REQUEST,
        };
        (status, Json(json!({ "error": self.to_string() }))).into_response()
    }
}

type ApiResult<T> = Result<Json<T>, PlaygroundError>;

async fn cluster(State(pg): State<AppState>) -> ApiResult<crate::model::ClusterView> {
    Ok(Json(pg.cluster().await?))
}

#[derive(Deserialize)]
struct EventsQuery {
    #[serde(default)]
    since: u64,
}

async fn events(
    State(pg): State<AppState>,
    Query(q): Query<EventsQuery>,
) -> Json<crate::model::EventList> {
    Json(pg.events(q.since))
}

#[derive(Deserialize)]
struct PodBody {
    pod: String,
    grace_seconds: Option<u32>,
}

#[derive(Deserialize)]
struct PartitionBody {
    partition: u32,
    grace_seconds: Option<u32>,
}

#[derive(Deserialize)]
struct GraceBody {
    grace_seconds: Option<u32>,
}

async fn delete_pod(
    State(pg): State<AppState>,
    Json(body): Json<PodBody>,
) -> ApiResult<crate::model::ActionOutcome> {
    Ok(Json(
        pg.delete_pod(&body.pod, Grace(body.grace_seconds)).await?,
    ))
}

async fn delete_master(
    State(pg): State<AppState>,
    Json(body): Json<PartitionBody>,
) -> ApiResult<crate::model::ActionOutcome> {
    Ok(Json(
        pg.delete_master(body.partition, Grace(body.grace_seconds))
            .await?,
    ))
}

async fn isolate_master(
    State(pg): State<AppState>,
    Json(body): Json<PartitionBody>,
) -> ApiResult<crate::model::ActionOutcome> {
    Ok(Json(pg.isolate_master(body.partition).await?))
}

async fn delete_partition(
    State(pg): State<AppState>,
    Json(body): Json<PartitionBody>,
) -> ApiResult<crate::model::ActionOutcome> {
    Ok(Json(
        pg.delete_partition(body.partition, Grace(body.grace_seconds))
            .await?,
    ))
}

async fn delete_all(
    State(pg): State<AppState>,
    body: Bytes,
) -> ApiResult<crate::model::ActionOutcome> {
    // The body is optional: empty means the default grace period, whatever the content type.
    let grace = if body.is_empty() {
        None
    } else {
        serde_json::from_slice::<GraceBody>(&body)
            .map_err(|e| PlaygroundError::BadRequest(format!("bad JSON body: {e}")))?
            .grace_seconds
    };
    Ok(Json(pg.delete_all(Grace(grace)).await?))
}

async fn minio_stop(State(pg): State<AppState>) -> ApiResult<crate::model::ActionOutcome> {
    Ok(Json(pg.scale_minio(0).await?))
}

async fn minio_start(State(pg): State<AppState>) -> ApiResult<crate::model::ActionOutcome> {
    Ok(Json(pg.scale_minio(1).await?))
}

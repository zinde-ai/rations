//! Test support for the Search lab routes: an in-process rations server, the playground's
//! routes in front of it, and a call helper. Every `lab_<name>.rs` beside it
//! uses [`Lab`].
#![allow(dead_code)] // each test file uses some of these

pub mod sample;

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use rations::db::{Config, Database};
use rations_playground::data::{self, DataService};
use rations_playground::system_clock;
use rations_server::pb::rations_client::RationsClient;
use rations_server::{pb, serve, Node};
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::transport::Channel;
use tower::ServiceExt;

/// A server node and the playground's routes ([`data::router`], which holds the lab routes) in
/// front of it.
pub struct Lab {
    /// The node, kept alive for the test.
    pub node: Arc<Node>,
    /// The server's address (`http://127.0.0.1:port`).
    pub addr: String,
    app: axum::Router,
    stop: Option<oneshot::Sender<()>>,
    server: JoinHandle<()>,
}

impl Lab {
    /// Starts a server on a random port and the routes in front of it.
    pub async fn start() -> Lab {
        let db = Database::new(Config {
            log_enabled: true,
            ..Config::default()
        });
        let node = Arc::new(Node::new(db, "lab"));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let (stop, stopped) = oneshot::channel::<()>();
        let serving = Arc::clone(&node);
        let server = tokio::spawn(async move {
            serve(serving, listener, async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        });
        let service = Arc::new(DataService::new(&addr, system_clock()).unwrap());
        Lab {
            node,
            addr,
            app: data::router(service),
            stop: Some(stop),
            server,
        }
    }

    /// Calls a route with the `x-playground` marker the guard wants; a body is sent as JSON.
    /// Gives the status and the JSON answer (`null` if the body is not JSON).
    pub async fn call(&self, method: &str, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
        let mut headers = vec![("x-playground", "1")];
        if body.is_some() {
            headers.push(("content-type", "application/json"));
        }
        self.request(method, uri, &headers, body.map(|b| b.to_string()))
            .await
    }

    /// Calls a route with exactly these headers and this raw body.
    pub async fn request(
        &self,
        method: &str,
        uri: &str,
        headers: &[(&str, &str)],
        body: Option<String>,
    ) -> (StatusCode, Value) {
        self.request_bytes(method, uri, headers, body.unwrap_or_default().into_bytes())
            .await
    }

    /// Like [`Lab::request`] with a body of any bytes (not only text).
    pub async fn request_bytes(
        &self,
        method: &str,
        uri: &str,
        headers: &[(&str, &str)],
        body: Vec<u8>,
    ) -> (StatusCode, Value) {
        let (status, bytes) = self.request_raw(method, uri, headers, body).await;
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    /// Like [`Lab::request_bytes`], giving the answer as text.
    pub async fn request_text(
        &self,
        method: &str,
        uri: &str,
        headers: &[(&str, &str)],
        body: Vec<u8>,
    ) -> (StatusCode, String) {
        let (status, bytes) = self.request_raw(method, uri, headers, body).await;
        (status, String::from_utf8_lossy(&bytes).into_owned())
    }

    async fn request_raw(
        &self,
        method: &str,
        uri: &str,
        headers: &[(&str, &str)],
        body: Vec<u8>,
    ) -> (StatusCode, Vec<u8>) {
        let mut request = Request::builder().method(method).uri(uri);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let response = self
            .app
            .clone()
            .oneshot(request.body(Body::from(body)).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (status, bytes.to_vec())
    }

    /// A typed client of the server itself, to write or read hashes behind the playground's back.
    pub async fn client(&self) -> RationsClient<Channel> {
        RationsClient::connect(self.addr.clone()).await.unwrap()
    }

    /// Writes a hash with the typed `HashSet` call.
    pub async fn hset(&self, key: &str, fields: &[(&str, &str)]) {
        self.client()
            .await
            .hash_set(pb::HashSetRequest {
                key: key.to_owned(),
                fields: fields
                    .iter()
                    .map(|(name, value)| pb::Field {
                        name: (*name).to_owned(),
                        value: value.as_bytes().to_vec(),
                    })
                    .collect(),
            })
            .await
            .unwrap();
    }

    /// Whether the hash `key` exists, read with the typed `HashGetAll` call.
    pub async fn hash_exists(&self, key: &str) -> bool {
        let reply = self
            .client()
            .await
            .hash_get_all(pb::HashKeyRequest {
                key: key.to_owned(),
            })
            .await
            .unwrap()
            .into_inner();
        !reply.fields.is_empty()
    }

    /// Stops the server.
    pub async fn stop(mut self) {
        self.stop_server().await;
    }

    /// Stops the server and keeps the routes, which then have no server to call.
    pub async fn stop_server(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
            let _ = (&mut self.server).await;
        }
    }
}

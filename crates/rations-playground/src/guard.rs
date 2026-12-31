//! Refuses cross-site requests to the state-changing routes of the API (T056).
//!
//! The API has no authentication by design, but a web page the developer
//! has open must not be able to delete the cluster's pods with a blind cross-site `POST`
//! (an HTML form or a `fetch` in `no-cors` mode). Every `POST`, `PUT`, `PATCH` and `DELETE`
//! under `/api/` therefore needs the header `x-playground: 1` (the UI sends it; with `curl`
//! add `-H 'x-playground: 1'`) or `Content-Type: application/json`: a page on another site
//! cannot send either without a CORS preflight, which this server never approves. A request
//! whose `Origin` header names another host than its `Host` header is refused as well, even
//! with the header. Reads (`GET`) are not guarded.

use axum::extract::Request;
use axum::http::{header, HeaderMap, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
use serde_json::json;

/// The header that marks a request as made on purpose (any value is accepted).
pub const MARKER_HEADER: &str = "x-playground";

/// Adds the guard to every route of `router`.
pub fn guarded(router: Router) -> Router {
    router.layer(middleware::from_fn(check))
}

async fn check(request: Request, next: Next) -> Response {
    if let Err(why) = verdict(request.method(), request.uri().path(), request.headers()) {
        let body = Json(json!({ "error": why }));
        return (StatusCode::FORBIDDEN, body).into_response();
    }
    next.run(request).await
}

/// Whether a request may proceed; the error says why not.
fn verdict(method: &Method, path: &str, headers: &HeaderMap) -> Result<(), &'static str> {
    let changes_state = !matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS);
    if !changes_state || !path.starts_with("/api/") {
        return Ok(());
    }
    if let Some(origin) = headers.get(header::ORIGIN) {
        let host = headers.get(header::HOST).and_then(|h| h.to_str().ok());
        let origin_host = origin
            .to_str()
            .ok()
            .and_then(|o| o.split_once("://").map(|(_, rest)| rest));
        match (origin_host, host) {
            (Some(o), Some(h)) if o.eq_ignore_ascii_case(h) => {}
            _ => return Err("cross-site request refused: the Origin is not this host"),
        }
    }
    let json = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(';')
                .next()
                .is_some_and(|t| t.trim().eq_ignore_ascii_case("application/json"))
        });
    if json || headers.contains_key(MARKER_HEADER) {
        Ok(())
    } else {
        Err("send `Content-Type: application/json` or the header `x-playground: 1`")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (k, v) in pairs {
            map.insert(
                axum::http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                v.parse().unwrap(),
            );
        }
        map
    }

    #[test]
    fn reads_and_other_paths_pass() {
        let evil = headers(&[
            ("origin", "http://evil.example"),
            ("host", "localhost:8080"),
        ]);
        assert!(verdict(&Method::GET, "/api/cluster", &evil).is_ok());
        assert!(verdict(&Method::POST, "/index.html", &evil).is_ok());
    }

    #[test]
    fn a_blind_post_is_refused() {
        let plain = headers(&[("host", "h"), ("content-type", "text/plain")]);
        assert!(verdict(&Method::POST, "/api/actions/delete-all", &plain).is_err());
        assert!(verdict(&Method::DELETE, "/api/x", &headers(&[("host", "h")])).is_err());
    }

    #[test]
    fn the_marker_or_json_passes_without_an_origin() {
        let marked = headers(&[("host", "h"), ("x-playground", "1")]);
        assert!(verdict(&Method::POST, "/api/actions/delete-all", &marked).is_ok());
        let json = headers(&[
            ("host", "h"),
            ("content-type", "application/json; charset=utf-8"),
        ]);
        assert!(verdict(&Method::PUT, "/api/x", &json).is_ok());
    }

    #[test]
    fn a_foreign_origin_is_refused_even_with_the_marker() {
        let foreign = headers(&[
            ("host", "localhost:8080"),
            ("origin", "http://evil.example"),
            ("x-playground", "1"),
        ]);
        assert!(verdict(&Method::POST, "/api/actions/delete-all", &foreign).is_err());
        let null = headers(&[("host", "h"), ("origin", "null"), ("x-playground", "1")]);
        assert!(verdict(&Method::POST, "/api/x", &null).is_err());
        let same = headers(&[
            ("host", "localhost:8080"),
            ("origin", "http://localhost:8080"),
            ("x-playground", "1"),
        ]);
        assert!(verdict(&Method::POST, "/api/x", &same).is_ok());
    }
}

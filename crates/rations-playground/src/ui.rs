//! The web UI: plain HTML, CSS and JavaScript files from `crates/rations-playground/ui/`,
//! embedded in the binary and served at `/`. There is no build step and the
//! page loads nothing from the network.
//!
//! **No authentication**: like the API behind it, the UI must only be served in a local
//! cluster; the page footer says so.

use axum::http::{header, HeaderValue};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;

/// One embedded file: its URL path, content type and text.
struct Asset {
    path: &'static str,
    content_type: &'static str,
    body: &'static str,
}

const ASSETS: &[Asset] = &[
    Asset {
        path: "/",
        content_type: "text/html; charset=utf-8",
        body: include_str!("../ui/index.html"),
    },
    Asset {
        path: "/style.css",
        content_type: "text/css; charset=utf-8",
        body: include_str!("../ui/style.css"),
    },
    Asset {
        path: "/app.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/app.js"),
    },
    Asset {
        path: "/dataset.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/dataset.js"),
    },
    Asset {
        path: "/cluster.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/cluster.js"),
    },
    Asset {
        path: "/data.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/data.js"),
    },
    Asset {
        path: "/lab.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/lab.js"),
    },
    Asset {
        path: "/record.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/record.js"),
    },
    Asset {
        path: "/document-fields.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/document-fields.js"),
    },
    Asset {
        path: "/lab-indexes.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/lab-indexes.js"),
    },
    Asset {
        path: "/datasets.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/datasets.js"),
    },
    Asset {
        path: "/dataset-sample.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/dataset-sample.js"),
    },
    Asset {
        path: "/dataset-import.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/dataset-import.js"),
    },
    Asset {
        path: "/lab-manage.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/lab-manage.js"),
    },
    Asset {
        path: "/documents.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/documents.js"),
    },
    Asset {
        path: "/lab-search.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/lab-search.js"),
    },
    Asset {
        path: "/lab-search-marks.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/lab-search-marks.js"),
    },
    Asset {
        path: "/lab-query.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/lab-query.js"),
    },
    Asset {
        path: "/lab-text.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/lab-text.js"),
    },
    Asset {
        path: "/search-form.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/search-form.js"),
    },
    Asset {
        path: "/lab-aggregate.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/lab-aggregate.js"),
    },
    Asset {
        path: "/lab-cursor.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/lab-cursor.js"),
    },
    Asset {
        path: "/suggestions.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/suggestions.js"),
    },
    Asset {
        path: "/analyzer.js",
        content_type: "text/javascript; charset=utf-8",
        body: include_str!("../ui/analyzer.js"),
    },
];

/// The script that tells the page whether there is a cluster: `HAS_CLUSTER` is a constant that the other
/// scripts read, so the page never starts without the answer.
const fn mode(has_cluster: bool) -> &'static Asset {
    const WITH: Asset = Asset {
        path: "/mode.js",
        content_type: "text/javascript; charset=utf-8",
        body: "const HAS_CLUSTER = true;\n",
    };
    const WITHOUT: Asset = Asset {
        body: "const HAS_CLUSTER = false;\n",
        ..WITH
    };
    if has_cluster {
        &WITH
    } else {
        &WITHOUT
    }
}

/// The URL paths the UI serves: the page, then the files it loads.
pub fn paths() -> Vec<&'static str> {
    let files = ASSETS.iter().map(|a| a.path);
    files.chain([mode(true).path]).collect()
}

fn serve(asset: &'static Asset) -> Response {
    (
        [
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static(asset.content_type),
            ),
            // The files change with the binary, never while it runs: let the browser revalidate.
            (header::CACHE_CONTROL, HeaderValue::from_static("no-cache")),
        ],
        asset.body,
    )
        .into_response()
}

/// The router that serves the UI files; `has_cluster` tells the page whether to show the Overview page.
/// Merge it with the API routers.
pub fn router(has_cluster: bool) -> Router {
    let files = ASSETS.iter().chain([mode(has_cluster)]);
    files.fold(Router::new(), |router, asset| {
        router.route(asset.path, get(move || async move { serve(asset) }))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_asset_is_non_empty_and_the_page_references_only_served_files() {
        for asset in ASSETS {
            assert!(!asset.body.trim().is_empty(), "{} is empty", asset.path);
        }
        let page = ASSETS[0].body;
        for path in &paths()[1..] {
            assert!(
                page.contains(&format!("\"{path}\"")),
                "index.html does not reference {path}"
            );
        }
        // Every local file the page references is served.
        for attr in ["href=\"/", "src=\"/"] {
            for part in page.split(attr).skip(1) {
                let name = part.split('"').next().unwrap_or_default();
                assert!(
                    paths().contains(&format!("/{name}").as_str()),
                    "index.html references /{name}, which is not served"
                );
            }
        }
    }

    #[test]
    fn the_page_loads_nothing_from_the_network_and_warns_about_exposure() {
        for asset in ASSETS {
            assert!(
                !asset.body.contains("https://"),
                "{} uses https://",
                asset.path
            );
            assert!(
                !asset.body.contains("http://"),
                "{} uses http://",
                asset.path
            );
        }
        assert!(ASSETS[0].body.contains("No authentication"));
    }
}

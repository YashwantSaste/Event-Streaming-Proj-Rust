use axum::Router;
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE};
use axum::response::IntoResponse;
use axum::routing::get;

/// The web interface is three static files compiled into the gateway, so there is nothing
/// to build, install or serve separately.
struct StaticFile {
    content_type: &'static str,
    content: &'static str,
}

const PAGE: StaticFile = StaticFile {
    content_type: "text/html; charset=utf-8",
    content: include_str!("../ui/index.html"),
};
const SCRIPT: StaticFile = StaticFile {
    content_type: "text/javascript; charset=utf-8",
    content: include_str!("../ui/app.js"),
};
const STYLES: StaticFile = StaticFile {
    content_type: "text/css; charset=utf-8",
    content: include_str!("../ui/styles.css"),
};

impl StaticFile {
    fn response(&'static self) -> impl IntoResponse {
        let headers = [
            (CONTENT_TYPE, self.content_type),
            // The files change with the gateway binary, so a browser must not keep old ones.
            (CACHE_CONTROL, "no-cache"),
        ];
        (headers, self.content)
    }
}

pub fn routes<S: Clone + Send + Sync + 'static>() -> Router<S> {
    Router::new()
        .route("/", get(|| async { PAGE.response() }))
        .route("/ui/app.js", get(|| async { SCRIPT.response() }))
        .route("/ui/styles.css", get(|| async { STYLES.response() }))
}

pub mod cluster;
pub mod consumers;
pub mod metrics;
pub mod topics;

use std::sync::Arc;
use std::time::Duration;

use axum::routing::{delete, get, post};
use axum::{Json, Router, middleware};
use client::admin_client::AdminClient;
use client::cluster_client::ClusterClient;
use producer::producer_client::ProducerClient;

use crate::access_control::AccessToken;
use crate::api_error::ApiError;
use crate::cluster_monitor::ClusterMonitor;
use crate::consumer_sessions::ConsumerSessions;
use crate::metrics_history::MetricsHistory;
use crate::web_interface;

pub const API_PREFIX: &str = "/api/v1";

/// What every request handler works with.
pub struct GatewayState {
    pub cluster: Arc<ClusterClient>,
    pub admin: Arc<AdminClient>,
    pub producer: ProducerClient,
    pub monitor: Arc<ClusterMonitor>,
    pub metrics_history: Arc<MetricsHistory>,
    pub consumers: Arc<ConsumerSessions>,
    pub metrics_sample_interval: Duration,
}

pub type SharedState = Arc<GatewayState>;
pub type ApiResult<T> = Result<Json<T>, ApiError>;

/// Everything the gateway serves. The API and the metrics need the access token; the web
/// interface's own files and the liveness probe do not, as they reveal nothing.
pub fn routes(state: SharedState, access_token: Arc<AccessToken>) -> Router {
    let api = Router::new()
        .route("/health", get(cluster::health))
        .route("/brokers", get(cluster::brokers))
        .route("/brokers/{broker_id}/logs", get(cluster::broker_logs))
        .route(
            "/brokers/{broker_id}/configuration",
            get(cluster::broker_configuration).put(cluster::write_broker_configuration),
        )
        .route("/groups", get(cluster::groups))
        .route("/topics", get(topics::list).post(topics::create))
        .route(
            "/topics/{topic}",
            get(topics::describe).patch(topics::alter),
        )
        .route("/topics/{topic}/records", post(topics::produce))
        .route(
            "/topics/{topic}/partitions/{partition}/records",
            get(topics::fetch),
        )
        .route("/consumers", post(consumers::open))
        .route("/consumers/{consumer_id}", delete(consumers::close))
        .route("/consumers/{consumer_id}/records", get(consumers::poll))
        .route("/consumers/{consumer_id}/offsets", post(consumers::commit))
        .route("/metrics/history", get(metrics::history));

    let protected = Router::new()
        .nest(API_PREFIX, api)
        .route("/metrics", get(metrics::prometheus))
        .layer(middleware::from_fn_with_state(
            access_token,
            AccessToken::require,
        ));

    Router::new()
        .route("/healthz", get(cluster::liveness))
        .merge(protected)
        .with_state(state)
        .merge(web_interface::routes())
}

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use common::logging::log_level::LogLevel;
use common::models::identifiers::{BrokerId, Timestamp};
use common::protocol::operations::BrokerConfigurationView;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::api::{ApiResult, SharedState};
use crate::api_error::ApiError;
use crate::cluster_views::{BrokerView, GroupView, HealthStatus, HealthView};

const DEFAULT_LOG_LINES: u32 = 200;
const MAX_LOG_LINES: u32 = 2_000;

/// For load balancers and process supervisors: answers without a token and without detail.
pub async fn liveness(State(state): State<SharedState>) -> (StatusCode, Json<Value>) {
    let status = match state.monitor.observation().await {
        Ok(observation) => HealthView::of(&observation).status,
        Err(_) => HealthStatus::Unavailable,
    };
    let http_status = match status {
        HealthStatus::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        HealthStatus::Healthy | HealthStatus::Degraded => StatusCode::OK,
    };
    (http_status, Json(json!({ "status": status })))
}

pub async fn health(State(state): State<SharedState>) -> ApiResult<HealthView> {
    let observation = state.monitor.observation().await?;
    Ok(Json(HealthView::of(&observation)))
}

pub async fn brokers(State(state): State<SharedState>) -> ApiResult<Vec<BrokerView>> {
    let observation = state.monitor.observation().await?;
    Ok(Json(BrokerView::all(&observation)))
}

pub async fn groups(State(state): State<SharedState>) -> ApiResult<Vec<GroupView>> {
    let observation = state.monitor.observation().await?;
    Ok(Json(GroupView::all(&observation)))
}

#[derive(Debug, Deserialize)]
pub struct LogsQuery {
    /// The sequence of the last line already seen; only later lines are returned.
    after: Option<u64>,
    max_lines: Option<u32>,
    level: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct LogLineView {
    sequence: u64,
    timestamp: Timestamp,
    level: String,
    message: String,
}

pub async fn broker_logs(
    State(state): State<SharedState>,
    Path(broker_id): Path<BrokerId>,
    Query(query): Query<LogsQuery>,
) -> ApiResult<Vec<LogLineView>> {
    let minimum_level = match query.level {
        Some(level) => level.parse::<LogLevel>()?,
        None => LogLevel::Info,
    };
    let max_lines = query
        .max_lines
        .unwrap_or(DEFAULT_LOG_LINES)
        .min(MAX_LOG_LINES);

    let lines = state
        .admin
        .broker_logs(
            broker_id,
            query.after.unwrap_or(0),
            max_lines,
            minimum_level,
        )
        .await?;
    let lines = lines
        .into_iter()
        .map(|line| LogLineView {
            sequence: line.sequence,
            timestamp: line.timestamp,
            level: line.level.to_string(),
            message: line.message,
        })
        .collect();
    Ok(Json(lines))
}

pub async fn broker_configuration(
    State(state): State<SharedState>,
    Path(broker_id): Path<BrokerId>,
) -> ApiResult<BrokerConfigurationView> {
    Ok(Json(state.admin.broker_configuration(broker_id).await?))
}

#[derive(Debug, Deserialize)]
pub struct ConfigurationFile {
    content: String,
}

/// The broker checks that it could start with the new content before replacing its file.
pub async fn write_broker_configuration(
    State(state): State<SharedState>,
    Path(broker_id): Path<BrokerId>,
    Json(file): Json<ConfigurationFile>,
) -> Result<StatusCode, ApiError> {
    state
        .admin
        .write_broker_configuration(broker_id, file.content)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

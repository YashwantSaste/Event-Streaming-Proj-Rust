use axum::Json;
use axum::extract::{Query, State};
use axum::http::header::CONTENT_TYPE;
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};

use crate::api::SharedState;
use crate::api_error::ApiError;
use crate::metrics_export::{CsvExport, PrometheusText};
use crate::metrics_history::MetricsSample;

const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";
const CSV_CONTENT_TYPE: &str = "text/csv; charset=utf-8";

#[derive(Debug, Deserialize)]
pub struct HistoryQuery {
    /// `csv` returns the samples as a table instead of JSON.
    format: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct MetricsHistoryView {
    sample_interval_ms: u64,
    samples: Vec<MetricsSample>,
}

pub async fn history(
    State(state): State<SharedState>,
    Query(query): Query<HistoryQuery>,
) -> Response {
    let samples = state.metrics_history.samples();
    match query.format.as_deref() {
        Some("csv") => {
            ([(CONTENT_TYPE, CSV_CONTENT_TYPE)], CsvExport::of(&samples)).into_response()
        }
        _ => Json(MetricsHistoryView {
            sample_interval_ms: state.metrics_sample_interval.as_millis() as u64,
            samples,
        })
        .into_response(),
    }
}

/// The scrape target for Prometheus and compatible monitoring systems.
pub async fn prometheus(State(state): State<SharedState>) -> Result<Response, ApiError> {
    let observation = state.monitor.observation().await?;
    let exposition = PrometheusText::of(&observation);
    Ok(([(CONTENT_TYPE, PROMETHEUS_CONTENT_TYPE)], exposition).into_response())
}

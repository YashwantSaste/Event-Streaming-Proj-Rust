use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use serde::Serialize;

use crate::api::{ApiResult, SharedState};
use crate::api_error::ApiError;
use crate::consumer_sessions::NewConsumer;
use crate::record_text::StoredRecordView;

#[derive(Debug, Serialize)]
pub struct OpenedConsumer {
    consumer_id: String,
}

/// Joins a consumer group. The returned id stands for the consumer in every later call.
pub async fn open(
    State(state): State<SharedState>,
    Json(new_consumer): Json<NewConsumer>,
) -> Result<(StatusCode, Json<OpenedConsumer>), ApiError> {
    let consumer_id = state.consumers.open(new_consumer).await?;
    state.monitor.discard_recent_observation();
    Ok((StatusCode::CREATED, Json(OpenedConsumer { consumer_id })))
}

#[derive(Debug, Serialize)]
pub struct PolledRecords {
    records: Vec<StoredRecordView>,
}

/// Returns the next records of the consumer's partitions, waiting briefly when there are none.
pub async fn poll(
    State(state): State<SharedState>,
    Path(consumer_id): Path<String>,
) -> ApiResult<PolledRecords> {
    let session = state.consumers.session(&consumer_id)?;
    let batches = session
        .with_consumer(async |consumer| Ok(consumer.poll().await?))
        .await?;

    let records = batches
        .iter()
        .flat_map(|batch| {
            let records = batch.records.iter();
            records.map(|record| StoredRecordView::of(&batch.partition, record))
        })
        .collect();
    Ok(Json(PolledRecords { records }))
}

/// Commits everything returned by earlier polls, so a restarted consumer continues after it.
pub async fn commit(
    State(state): State<SharedState>,
    Path(consumer_id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let session = state.consumers.session(&consumer_id)?;
    session
        .with_consumer(async |consumer| Ok(consumer.commit().await?))
        .await?;
    state.monitor.discard_recent_observation();
    Ok(StatusCode::NO_CONTENT)
}

/// Leaves the group right away instead of waiting for the idle timeout.
pub async fn close(
    State(state): State<SharedState>,
    Path(consumer_id): Path<String>,
) -> Result<StatusCode, ApiError> {
    state.consumers.close(&consumer_id).await?;
    state.monitor.discard_recent_observation();
    Ok(StatusCode::NO_CONTENT)
}

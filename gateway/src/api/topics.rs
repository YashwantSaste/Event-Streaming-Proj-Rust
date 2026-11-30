use std::time::Duration;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use client::client_error::ClientError;
use common::models::identifiers::{Offset, PartitionId, TopicName};
use common::models::partition::TopicPartition;
use common::models::topic::TopicSettings;
use common::protocol::request::{FetchRequest, RequestPayload};
use common::protocol::response::ResponsePayload;
use serde::{Deserialize, Serialize};

use crate::api::{ApiResult, SharedState};
use crate::api_error::ApiError;
use crate::cluster_views::TopicView;
use crate::record_text::{RecordToProduce, StoredRecordView};

const DEFAULT_FETCH_RECORDS: u32 = 100;
const MAX_FETCH_RECORDS: u32 = 1_000;
const FETCH_MAX_BYTES: u32 = 4 * 1024 * 1024;
const MAX_FETCH_WAIT: Duration = Duration::from_secs(10);
const CHANGE_VISIBILITY_ATTEMPTS: u32 = 30;
const CHANGE_VISIBILITY_PAUSE: Duration = Duration::from_millis(100);

pub async fn list(State(state): State<SharedState>) -> ApiResult<Vec<TopicView>> {
    let observation = state.monitor.observation().await?;
    Ok(Json(TopicView::all(&observation)))
}

pub async fn describe(
    State(state): State<SharedState>,
    Path(topic): Path<TopicName>,
) -> ApiResult<TopicView> {
    let observation = state.monitor.observation().await?;
    TopicView::of(&observation, &topic)
        .map(Json)
        .ok_or_else(|| ApiError::not_found(format!("Topic '{topic}' does not exist")))
}

#[derive(Debug, Deserialize)]
pub struct NewTopic {
    name: TopicName,
    /// Anything left out takes the cluster's default.
    #[serde(flatten)]
    settings: TopicSettings,
}

pub async fn create(
    State(state): State<SharedState>,
    Json(new_topic): Json<NewTopic>,
) -> Result<(StatusCode, Json<TopicView>), ApiError> {
    let settings = new_topic.settings;
    let topic = state
        .admin
        .create_topic(new_topic.name, settings.clone())
        .await?;
    let created = describe_once_in_effect(&state, &topic, &settings).await?;
    Ok((StatusCode::CREATED, created))
}

/// Changes what can change while a topic is in use: `min_in_sync_replicas`,
/// `unclean_leader_election` and `segment_max_bytes`.
pub async fn alter(
    State(state): State<SharedState>,
    Path(topic): Path<TopicName>,
    Json(settings): Json<TopicSettings>,
) -> ApiResult<TopicView> {
    state
        .admin
        .alter_topic(topic.clone(), settings.clone())
        .await?;
    describe_once_in_effect(&state, &topic, &settings).await
}

/// The controller confirms a change before every broker has applied it, so the broker asked
/// next may still describe the topic as it was. This waits until the change shows.
async fn describe_once_in_effect(
    state: &SharedState,
    topic: &TopicName,
    settings: &TopicSettings,
) -> ApiResult<TopicView> {
    let mut observation = state.monitor.observe_now().await?;
    for _ in 1..CHANGE_VISIBILITY_ATTEMPTS {
        let change_shows = observation
            .cluster
            .topics
            .get(topic)
            .is_some_and(|metadata| settings.are_in_effect(&metadata.configuration));
        if change_shows {
            break;
        }
        tokio::time::sleep(CHANGE_VISIBILITY_PAUSE).await;
        observation = state.monitor.observe_now().await?;
    }
    TopicView::of(&observation, topic)
        .map(Json)
        .ok_or_else(|| ApiError::not_found(format!("Topic '{topic}' does not exist")))
}

#[derive(Debug, Deserialize)]
pub struct RecordsToProduce {
    records: Vec<RecordToProduce>,
}

#[derive(Debug, Serialize)]
pub struct ProducedRecords {
    /// Where each record was stored, in the order the records were given.
    records: Vec<ProducedRecord>,
}

#[derive(Debug, Serialize)]
pub struct ProducedRecord {
    partition: PartitionId,
    offset: Offset,
}

pub async fn produce(
    State(state): State<SharedState>,
    Path(topic): Path<TopicName>,
    Json(body): Json<RecordsToProduce>,
) -> ApiResult<ProducedRecords> {
    let new_records = body
        .records
        .into_iter()
        .map(RecordToProduce::into_new_record)
        .collect::<Result<Vec<_>, _>>()?;
    if new_records.is_empty() {
        return Err(ApiError::invalid_request("At least one record is required"));
    }

    let stored = state.producer.send_batch(&topic, new_records).await?;
    let records = stored
        .into_iter()
        .map(|record| ProducedRecord {
            partition: record.partition.partition_id,
            offset: record.offset,
        })
        .collect();
    Ok(Json(ProducedRecords { records }))
}

#[derive(Debug, Deserialize)]
pub struct FetchQuery {
    offset: Option<Offset>,
    max_records: Option<u32>,
    /// How long to wait for records when none are available yet.
    max_wait_ms: Option<u64>,
}

#[derive(Debug, Serialize)]
pub struct FetchedRecords {
    records: Vec<StoredRecordView>,
    high_watermark: Offset,
    /// The offset to ask for next to continue after these records.
    next_offset: Offset,
}

/// Reads one partition from a chosen offset without joining a consumer group.
pub async fn fetch(
    State(state): State<SharedState>,
    Path((topic, partition_id)): Path<(TopicName, PartitionId)>,
    Query(query): Query<FetchQuery>,
) -> ApiResult<FetchedRecords> {
    let partition = TopicPartition::new(topic, partition_id);
    let offset = query.offset.unwrap_or_default();
    let max_wait = Duration::from_millis(query.max_wait_ms.unwrap_or(0)).min(MAX_FETCH_WAIT);
    let request = RequestPayload::Fetch(FetchRequest {
        partition: partition.clone(),
        offset,
        max_records: query
            .max_records
            .unwrap_or(DEFAULT_FETCH_RECORDS)
            .min(MAX_FETCH_RECORDS),
        max_bytes: FETCH_MAX_BYTES,
        max_wait_ms: max_wait.as_millis() as u64,
    });

    let response = state
        .cluster
        .send_to_partition_leader(&partition, request, max_wait)
        .await?;
    let ResponsePayload::Fetch(fetched) = response else {
        return Err(ClientError::unexpected_response(&response).into());
    };

    let next_offset = fetched
        .records
        .last()
        .map_or(offset, |last_record| last_record.offset.next());
    Ok(Json(FetchedRecords {
        records: fetched
            .records
            .iter()
            .map(|record| StoredRecordView::of(&partition, record))
            .collect(),
        high_watermark: fetched.high_watermark,
        next_offset,
    }))
}

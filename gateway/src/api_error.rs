use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use client::client_error::{ClientError, ClientErrorKind};
use common::error::application_error::ApplicationError;
use common::error::configuration_error::ConfigurationError;
use common::protocol::error_code::ErrorCode;
use serde_json::json;

/// A failure as every caller of the API sees it:
/// `{"error": {"code": "...", "message": "..."}}` with a matching HTTP status.
#[derive(Debug)]
pub struct ApiError {
    status: StatusCode,
    code: String,
    message: String,
}

impl ApiError {
    pub fn new(status: StatusCode, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            status,
            code: code.into(),
            message: message.into(),
        }
    }

    pub fn unauthorized() -> Self {
        Self::new(
            StatusCode::UNAUTHORIZED,
            "Unauthorized",
            "Present the gateway's access token as 'Authorization: Bearer <token>'",
        )
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, "NotFound", message)
    }

    pub fn invalid_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "InvalidRequest", message)
    }

    fn status_of(code: ErrorCode) -> StatusCode {
        match code {
            ErrorCode::UnknownTopicOrPartition => StatusCode::NOT_FOUND,
            ErrorCode::TopicAlreadyExists
            | ErrorCode::UnknownGroupMember
            | ErrorCode::StaleGroupGeneration => StatusCode::CONFLICT,
            ErrorCode::InvalidRequest
            | ErrorCode::InvalidReplicationFactor
            | ErrorCode::OffsetOutOfRange => StatusCode::BAD_REQUEST,
            // Worth retrying: the cluster is electing a leader or lacks replicas right now.
            retriable if retriable.is_retriable() => StatusCode::SERVICE_UNAVAILABLE,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = json!({ "error": { "code": self.code, "message": self.message } });
        (self.status, Json(body)).into_response()
    }
}

impl From<ClientError> for ApiError {
    fn from(error: ClientError) -> Self {
        let (status, code) = match error.kind() {
            ClientErrorKind::Broker(code) => (Self::status_of(code), code.to_string()),
            ClientErrorKind::Network => (
                StatusCode::SERVICE_UNAVAILABLE,
                "ClusterUnreachable".to_string(),
            ),
            ClientErrorKind::NotFound => (StatusCode::NOT_FOUND, "NotFound".to_string()),
            ClientErrorKind::InvalidInput => {
                (StatusCode::BAD_REQUEST, "InvalidRequest".to_string())
            }
            ClientErrorKind::UnexpectedResponse => {
                (StatusCode::BAD_GATEWAY, "UnexpectedResponse".to_string())
            }
        };
        Self::new(status, code, error.message())
    }
}

impl From<ApplicationError> for ApiError {
    fn from(error: ApplicationError) -> Self {
        Self::invalid_request(error.message())
    }
}

impl From<ConfigurationError> for ApiError {
    fn from(error: ConfigurationError) -> Self {
        Self::invalid_request(error.message())
    }
}

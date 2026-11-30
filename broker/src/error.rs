use std::fmt::{Display, Formatter};

use common::error::application_error::ApplicationError;
use common::error::configuration_error::ConfigurationError;
use common::error::network_error::NetworkError;
use common::error::protocol_error::ProtocolError;
use common::error::storage_error::StorageError;
use common::protocol::error_code::ErrorCode;
use common::protocol::response::ErrorResponse;

/// A failure the broker reports to whoever sent the request, with a code the sender can act on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerError {
    code: ErrorCode,
    message: String,
}

impl BrokerError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub fn code(&self) -> ErrorCode {
        self.code
    }
}

impl Display for BrokerError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for BrokerError {}

impl From<BrokerError> for ErrorResponse {
    fn from(error: BrokerError) -> Self {
        Self {
            code: error.code,
            message: error.message,
        }
    }
}

impl From<ErrorResponse> for BrokerError {
    fn from(response: ErrorResponse) -> Self {
        Self::new(response.code, response.message)
    }
}

macro_rules! broker_error_from {
    ($($source:ty => $code:expr),+ $(,)?) => {
        $(impl From<$source> for BrokerError {
            fn from(error: $source) -> Self {
                Self::new($code, error.message())
            }
        })+
    };
}

broker_error_from!(
    StorageError => ErrorCode::StorageFailure,
    NetworkError => ErrorCode::Internal,
    ProtocolError => ErrorCode::Internal,
    ApplicationError => ErrorCode::InvalidRequest,
    ConfigurationError => ErrorCode::InvalidRequest,
);

use std::fmt::{Display, Formatter};

use common::error::application_error::ApplicationError;
use common::error::configuration_error::ConfigurationError;
use common::error::network_error::NetworkError;
use common::error::protocol_error::ProtocolError;
use common::protocol::error_code::ErrorCode;
use common::protocol::response::{ErrorResponse, ResponsePayload};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientErrorKind {
    /// The broker understood the request and refused it.
    Broker(ErrorCode),
    /// The broker could not be reached or did not answer in time.
    Network,
    InvalidInput,
    /// The request names something the cluster does not have, such as a broker id.
    NotFound,
    UnexpectedResponse,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientError {
    kind: ClientErrorKind,
    message: String,
}

impl ClientError {
    pub fn new(kind: ClientErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    pub fn broker(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::new(ClientErrorKind::Broker(code), message)
    }

    pub fn unexpected_response(response: &ResponsePayload) -> Self {
        Self::new(
            ClientErrorKind::UnexpectedResponse,
            format!("Broker answered with an unexpected response: {response:?}"),
        )
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    pub fn kind(&self) -> ClientErrorKind {
        self.kind
    }

    pub fn error_code(&self) -> Option<ErrorCode> {
        match self.kind {
            ClientErrorKind::Broker(code) => Some(code),
            _ => None,
        }
    }

    pub fn is_retriable(&self) -> bool {
        match self.kind {
            ClientErrorKind::Broker(code) => code.is_retriable(),
            ClientErrorKind::Network => true,
            ClientErrorKind::InvalidInput
            | ClientErrorKind::NotFound
            | ClientErrorKind::UnexpectedResponse => false,
        }
    }
}

impl Display for ClientError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self.kind {
            ClientErrorKind::Broker(code) => write!(formatter, "{code}: {}", self.message),
            _ => formatter.write_str(&self.message),
        }
    }
}

impl std::error::Error for ClientError {}

impl From<ErrorResponse> for ClientError {
    fn from(response: ErrorResponse) -> Self {
        Self::broker(response.code, response.message)
    }
}

impl From<NetworkError> for ClientError {
    fn from(error: NetworkError) -> Self {
        Self::new(ClientErrorKind::Network, error.message())
    }
}

macro_rules! invalid_input_from {
    ($($source:ty),+) => {
        $(impl From<$source> for ClientError {
            fn from(error: $source) -> Self {
                Self::new(ClientErrorKind::InvalidInput, error.message())
            }
        })+
    };
}

invalid_input_from!(ApplicationError, ConfigurationError, ProtocolError);

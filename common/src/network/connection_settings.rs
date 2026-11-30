use std::time::Duration;

use crate::configuration::configuration::Configuration;
use crate::error::configuration_error::ConfigurationError;

pub const DEFAULT_MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct ConnectionSettings {
    pub connect_timeout: Duration,
    pub request_timeout: Duration,
    pub max_frame_bytes: usize,
}

impl ConnectionSettings {
    /// Reads `<section>.connect_timeout_ms`, `<section>.request_timeout_ms` and `<section>.max_frame_bytes`.
    pub fn from_configuration(
        configuration: &Configuration,
        section: &str,
    ) -> Result<Self, ConfigurationError> {
        Ok(Self {
            connect_timeout: configuration
                .milliseconds_or(&format!("{section}.connect_timeout_ms"), 3_000)?,
            request_timeout: configuration
                .milliseconds_or(&format!("{section}.request_timeout_ms"), 10_000)?,
            max_frame_bytes: configuration.parsed_or(
                &format!("{section}.max_frame_bytes"),
                DEFAULT_MAX_FRAME_BYTES,
            )?,
        })
    }
}

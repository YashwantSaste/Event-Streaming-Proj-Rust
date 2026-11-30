use std::collections::HashMap;

use crate::configuration::configuration::Configuration;
use crate::configuration::configuration_reader::ConfigurationReader;
use crate::error::configuration_error::ConfigurationError;

/// Reads `PREFIX_SECTION_SOME_KEY=value` variables as `section.some_key` settings.
pub struct EnvironmentConfigurationReader {
    prefix: String,
}

impl EnvironmentConfigurationReader {
    pub fn new(prefix: impl Into<String>) -> Self {
        Self {
            prefix: prefix.into(),
        }
    }

    fn configuration_key(&self, variable: &str) -> Option<String> {
        let name = variable
            .strip_prefix(&self.prefix)?
            .strip_prefix('_')?
            .to_ascii_lowercase();
        let (section, key) = name.split_once('_')?;
        (!section.is_empty() && !key.is_empty()).then(|| format!("{section}.{key}"))
    }
}

impl ConfigurationReader for EnvironmentConfigurationReader {
    fn read(&self) -> Result<Configuration, ConfigurationError> {
        let values = std::env::vars()
            .filter_map(|(variable, value)| Some((self.configuration_key(&variable)?, value)))
            .collect::<HashMap<_, _>>();

        Ok(Configuration::new(values))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_word_after_the_prefix_names_the_section() {
        let reader = EnvironmentConfigurationReader::new("ES");

        let key = |variable| reader.configuration_key(variable);

        assert_eq!(key("ES_BROKER_PORT").as_deref(), Some("broker.port"));
        assert_eq!(
            key("ES_STORAGE_SEGMENT_MAX_BYTES").as_deref(),
            Some("storage.segment_max_bytes")
        );
        assert_eq!(key("ESCAPE_BROKER_PORT"), None);
        assert_eq!(key("ES_BROKER"), None);
        assert_eq!(key("PATH"), None);
    }
}

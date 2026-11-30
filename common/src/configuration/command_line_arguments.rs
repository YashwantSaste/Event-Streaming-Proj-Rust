use std::collections::HashMap;
use std::fmt::Display;
use std::str::FromStr;

use crate::configuration::configuration::Configuration;
use crate::error::configuration_error::ConfigurationError;

const OPTION_PREFIX: &str = "--";
const FLAG_WITHOUT_VALUE: &str = "true";

/// `--option value` pairs, bare `--flags`, and the positional arguments between them.
#[derive(Debug, Clone, Default)]
pub struct CommandLineArguments {
    positional: Vec<String>,
    options: HashMap<String, String>,
}

impl CommandLineArguments {
    pub fn from_environment() -> Self {
        Self::parse(std::env::args().skip(1))
    }

    pub fn parse(arguments: impl IntoIterator<Item = String>) -> Self {
        let mut parsed = Self::default();
        let mut arguments = arguments.into_iter().peekable();

        while let Some(argument) = arguments.next() {
            let Some(option) = argument.strip_prefix(OPTION_PREFIX) else {
                parsed.positional.push(argument);
                continue;
            };
            let value = arguments
                .next_if(|next| !next.starts_with(OPTION_PREFIX))
                .unwrap_or_else(|| FLAG_WITHOUT_VALUE.to_string());
            parsed.options.insert(option.to_string(), value);
        }

        parsed
    }

    pub fn positional(&self, index: usize) -> Option<&str> {
        self.positional.get(index).map(String::as_str)
    }

    pub fn without_first_positional(mut self) -> Self {
        if !self.positional.is_empty() {
            self.positional.remove(0);
        }
        self
    }

    pub fn option(&self, name: &str) -> Option<&str> {
        self.options.get(name).map(String::as_str)
    }

    pub fn has_option(&self, name: &str) -> bool {
        self.options.contains_key(name)
    }

    pub fn required(&self, name: &str) -> Result<&str, ConfigurationError> {
        self.option(name).ok_or_else(|| {
            ConfigurationError::new(format!("Missing required option {OPTION_PREFIX}{name}"))
        })
    }

    pub fn parsed<T>(&self, name: &str) -> Result<Option<T>, ConfigurationError>
    where
        T: FromStr,
        T::Err: Display,
    {
        self.option(name)
            .map(|value| {
                value.parse::<T>().map_err(|error| {
                    ConfigurationError::new(format!(
                        "Invalid {OPTION_PREFIX}{name} '{value}': {error}"
                    ))
                })
            })
            .transpose()
    }

    pub fn required_parsed<T>(&self, name: &str) -> Result<T, ConfigurationError>
    where
        T: FromStr,
        T::Err: Display,
    {
        self.required(name)?;
        Ok(self.parsed(name)?.expect("a required option is present"))
    }

    /// Turns options into configuration overrides.
    ///
    /// `--section.some-key value` overrides `section.some_key` directly; an option listed in
    /// `aliases` overrides the key it is a shorthand for. Every other option is left alone.
    pub fn configuration_overrides(&self, aliases: &[(&str, &str)]) -> Configuration {
        let mut overrides = Configuration::empty();
        for (option, value) in &self.options {
            let aliased_key = aliases
                .iter()
                .find(|(alias, _)| alias == option)
                .map(|(_, key)| key.to_string());
            let dotted_key = option.contains('.').then(|| option.replace('-', "_"));
            if let Some(key) = aliased_key.or(dotted_key) {
                overrides.insert(key, value.clone());
            }
        }
        overrides
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn arguments(command_line: &str) -> CommandLineArguments {
        CommandLineArguments::parse(command_line.split_whitespace().map(str::to_string))
    }

    #[test]
    fn options_take_the_following_value_and_flags_stand_alone() {
        let arguments = arguments("consume --topic orders --show-offsets --partition 2 extra");

        assert_eq!(arguments.positional(0), Some("consume"));
        assert_eq!(arguments.positional(1), Some("extra"));
        assert_eq!(arguments.option("topic"), Some("orders"));
        assert_eq!(arguments.option("show-offsets"), Some("true"));
        assert_eq!(arguments.parsed::<u32>("partition").unwrap(), Some(2));
        assert!(arguments.parsed::<u32>("topic").is_err());
        assert!(arguments.required("group").is_err());
    }

    #[test]
    fn only_aliased_and_dotted_options_override_the_configuration() {
        let arguments = arguments("--acks leader --producer.linger-ms 5 --topic orders");

        let overrides = arguments.configuration_overrides(&[("acks", "producer.acks")]);

        assert_eq!(overrides.get("producer.acks"), Some("leader"));
        assert_eq!(overrides.get("producer.linger_ms"), Some("5"));
        assert_eq!(overrides.values().len(), 2);
    }
}

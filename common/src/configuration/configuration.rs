use std::collections::{BTreeMap, HashMap};
use std::fmt::Display;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::configuration::configuration_reader::ConfigurationReader;
use crate::error::configuration_error::ConfigurationError;
use crate::sync::PoisonTolerantMutex;

/// Flat `section.key` settings, independent of whether they came from a file, the environment or the command line.
#[derive(Debug, Clone, Default)]
pub struct Configuration {
    values: HashMap<String, String>,
    /// Every setting that was asked for, with the value it resolved to, defaults included.
    /// Clones share it, so it shows what a program really runs with.
    resolved_settings: Arc<Mutex<BTreeMap<String, String>>>,
}

impl Configuration {
    pub fn new(values: HashMap<String, String>) -> Self {
        Self {
            values,
            resolved_settings: Arc::default(),
        }
    }

    pub fn empty() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.values.insert(key.into(), value.into());
    }

    pub fn merge(&mut self, other: Configuration) {
        self.values.extend(other.values);
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        let value = self.values.get(key).map(String::as_str);
        if let Some(value) = value {
            self.remember_resolved(key, value);
        }
        value
    }

    pub fn get_or<'a>(&'a self, key: &str, default: &'a str) -> &'a str {
        let value = self.get(key).unwrap_or(default);
        self.remember_resolved(key, value);
        value
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.values.contains_key(key)
    }

    pub fn values(&self) -> &HashMap<String, String> {
        &self.values
    }

    pub fn resolved_settings(&self) -> BTreeMap<String, String> {
        self.resolved_settings.acquire().clone()
    }

    pub fn parsed<T>(&self, key: &str) -> Result<Option<T>, ConfigurationError>
    where
        T: FromStr,
        T::Err: Display,
    {
        self.get(key)
            .map(|value| {
                value.trim().parse::<T>().map_err(|error| {
                    ConfigurationError::new(format!("Invalid {key} '{value}': {error}"))
                })
            })
            .transpose()
    }

    pub fn parsed_or<T>(&self, key: &str, default: T) -> Result<T, ConfigurationError>
    where
        T: FromStr + Display,
        T::Err: Display,
    {
        let value = self.parsed(key)?.unwrap_or(default);
        self.remember_resolved(key, value.to_string());
        Ok(value)
    }

    pub fn milliseconds_or(
        &self,
        key: &str,
        default_milliseconds: u64,
    ) -> Result<Duration, ConfigurationError> {
        self.parsed_or(key, default_milliseconds)
            .map(Duration::from_millis)
    }

    /// Splits a comma-separated value into its non-empty items.
    pub fn list(&self, key: &str) -> Vec<String> {
        self.get(key)
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|item| !item.is_empty())
            .map(str::to_string)
            .collect()
    }

    pub fn parsed_list<T>(&self, key: &str) -> Result<Vec<T>, ConfigurationError>
    where
        T: FromStr,
        T::Err: Display,
    {
        self.list(key)
            .iter()
            .map(|item| {
                item.parse::<T>().map_err(|error| {
                    ConfigurationError::new(format!("Invalid {key} item '{item}': {error}"))
                })
            })
            .collect()
    }

    /// For a setting whose effective value is decided outside the lookup methods.
    pub fn remember_resolved(&self, key: &str, value: impl Into<String>) {
        self.resolved_settings
            .acquire()
            .insert(key.to_string(), value.into());
    }
}

impl ConfigurationReader for Configuration {
    fn read(&self) -> Result<Configuration, ConfigurationError> {
        Ok(self.clone())
    }
}

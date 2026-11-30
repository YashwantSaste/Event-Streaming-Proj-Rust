use std::fmt::{Display, Formatter};
use std::str::FromStr;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::error::application_error::ApplicationError;

fn validate_name(label: &str, value: &str) -> Result<(), ApplicationError> {
    if value.is_empty() {
        return Err(ApplicationError::new(format!("{label} cannot be empty")));
    }

    let is_allowed =
        |character: char| character.is_ascii_alphanumeric() || character == '_' || character == '-';
    if !value.chars().all(is_allowed) {
        return Err(ApplicationError::new(format!(
            "{label} may only contain ASCII letters, numbers, underscores, and hyphens"
        )));
    }

    Ok(())
}

macro_rules! validated_name {
    ($name:ident, $label:literal) => {
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(try_from = "String", into = "String")]
        pub struct $name(String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Result<Self, ApplicationError> {
                let value = value.into();
                validate_name($label, &value)?;
                Ok(Self(value))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl TryFrom<String> for $name {
            type Error = ApplicationError;

            fn try_from(value: String) -> Result<Self, Self::Error> {
                Self::new(value)
            }
        }

        impl From<$name> for String {
            fn from(name: $name) -> Self {
                name.0
            }
        }

        impl FromStr for $name {
            type Err = ApplicationError;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                Self::new(value)
            }
        }

        impl Display for $name {
            fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
                formatter.write_str(&self.0)
            }
        }
    };
}

macro_rules! numeric_identifier {
    ($name:ident, $inner:ty) => {
        #[derive(
            Debug,
            Clone,
            Copy,
            Default,
            PartialEq,
            Eq,
            Hash,
            PartialOrd,
            Ord,
            Serialize,
            Deserialize,
        )]
        #[serde(transparent)]
        pub struct $name($inner);

        impl $name {
            pub const fn new(value: $inner) -> Self {
                Self(value)
            }

            pub const fn value(self) -> $inner {
                self.0
            }

            pub const fn next(self) -> Self {
                Self(self.0.saturating_add(1))
            }
        }

        impl FromStr for $name {
            type Err = std::num::ParseIntError;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                value.parse::<$inner>().map(Self)
            }
        }

        impl Display for $name {
            fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
                write!(formatter, "{}", self.0)
            }
        }
    };
}

validated_name!(TopicName, "topic name");
validated_name!(ConsumerId, "consumer id");
validated_name!(ConsumerGroupId, "consumer group id");

numeric_identifier!(BrokerId, u32);
numeric_identifier!(PartitionId, u32);
numeric_identifier!(Offset, u64);
numeric_identifier!(LeaderEpoch, u32);
numeric_identifier!(GroupGeneration, u32);
numeric_identifier!(Term, u64);
numeric_identifier!(LogIndex, u64);
numeric_identifier!(Timestamp, u64);

impl Offset {
    pub const fn zero() -> Self {
        Self(0)
    }

    pub const fn advanced_by(self, record_count: u64) -> Self {
        Self(self.0.saturating_add(record_count))
    }
}

impl LogIndex {
    pub const fn previous(self) -> Self {
        Self(self.0.saturating_sub(1))
    }

    pub const fn advanced_by(self, entry_count: u64) -> Self {
        Self(self.0.saturating_add(entry_count))
    }

    pub const fn entries_since(self, earlier: LogIndex) -> u64 {
        self.0.saturating_sub(earlier.0)
    }
}

impl Timestamp {
    pub fn now() -> Self {
        let since_epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        Self(u64::try_from(since_epoch.as_millis()).unwrap_or(u64::MAX))
    }
}

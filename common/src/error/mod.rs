macro_rules! define_message_error {
    ($name:ident) => {
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub struct $name {
            message: String,
        }

        impl $name {
            pub fn new(message: impl Into<String>) -> Self {
                Self {
                    message: message.into(),
                }
            }

            pub fn with_cause(
                context: impl std::fmt::Display,
                cause: impl std::fmt::Display,
            ) -> Self {
                Self::new(format!("{context}: {cause}"))
            }

            pub fn message(&self) -> &str {
                &self.message
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str(&self.message)
            }
        }

        impl std::error::Error for $name {}
    };
}

macro_rules! convert_message_error {
    ($source:ty => $target:ty) => {
        impl From<$source> for $target {
            fn from(source: $source) -> Self {
                Self::new(source.message())
            }
        }
    };
}

pub mod application_error;
pub mod configuration_error;
pub mod network_error;
pub mod protocol_error;
pub mod storage_error;

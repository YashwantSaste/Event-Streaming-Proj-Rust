use crate::error::application_error::ApplicationError;

define_message_error!(ConfigurationError);
convert_message_error!(ApplicationError => ConfigurationError);

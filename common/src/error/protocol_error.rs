use crate::error::application_error::ApplicationError;

define_message_error!(ProtocolError);
convert_message_error!(ApplicationError => ProtocolError);

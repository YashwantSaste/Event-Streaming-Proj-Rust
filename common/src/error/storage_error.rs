use crate::error::application_error::ApplicationError;
use crate::error::protocol_error::ProtocolError;

define_message_error!(StorageError);
convert_message_error!(ApplicationError => StorageError);
convert_message_error!(ProtocolError => StorageError);

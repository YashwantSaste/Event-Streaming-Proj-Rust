use crate::error::protocol_error::ProtocolError;

define_message_error!(NetworkError);
convert_message_error!(ProtocolError => NetworkError);

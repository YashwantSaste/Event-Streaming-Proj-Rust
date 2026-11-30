use crate::error::protocol_error::ProtocolError;
use crate::protocol::request::Request;
use crate::protocol::response::Response;

/// Turns requests and responses into frame bodies and back.
///
/// Implement this to speak a custom format, then add it to a
/// [`ProtocolRegistry`](crate::protocol::protocol_registry::ProtocolRegistry). Framing and
/// protocol negotiation are handled by the connection, so an implementation only deals with
/// the bytes of one message.
pub trait WireProtocol: Send + Sync + 'static {
    /// The name clients announce when connecting and operators use in configuration.
    fn name(&self) -> &str;

    fn encode_request(&self, request: &Request) -> Result<Vec<u8>, ProtocolError>;

    fn decode_request(&self, frame: &[u8]) -> Result<Request, ProtocolError>;

    fn encode_response(&self, response: &Response) -> Result<Vec<u8>, ProtocolError>;

    fn decode_response(&self, frame: &[u8]) -> Result<Response, ProtocolError>;
}

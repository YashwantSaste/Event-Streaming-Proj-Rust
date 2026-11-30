use std::sync::Arc;

use common::error::network_error::NetworkError;
use common::network::frame_io::{FrameReader, FrameWriter};
use common::network::protocol_handshake::ProtocolHandshake;
use common::protocol::error_code::ErrorCode;
use common::protocol::protocol_registry::ProtocolRegistry;
use common::protocol::request::Request;
use common::protocol::response::{ErrorResponse, Response, ResponsePayload};
use common::protocol::wire_protocol::WireProtocol;
use tokio::net::TcpStream;
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;

use crate::network::broker_server::ServerSettings;
use crate::network::request_router::RequestRouter;

/// Serves one client connection in the wire protocol the client chose.
///
/// Requests are answered concurrently and responses carry the request's correlation id, so
/// one slow request does not hold up the others on the connection.
pub struct ClientSession {
    pub accepted_protocols: Arc<ProtocolRegistry>,
    pub router: Arc<RequestRouter>,
    pub settings: ServerSettings,
}

impl ClientSession {
    pub async fn serve(self, mut stream: TcpStream) -> Result<(), NetworkError> {
        let _ = stream.set_nodelay(true);
        let handshake = ProtocolHandshake::accept(&mut stream, &self.accepted_protocols);
        let protocol = tokio::time::timeout(self.settings.handshake_timeout, handshake)
            .await
            .map_err(|_| NetworkError::new("Client did not complete the protocol handshake"))??;

        let (incoming, outgoing) = stream.into_split();
        let mut frames = FrameReader::new(incoming, self.settings.max_frame_bytes);
        let responses = FrameWriter::spawn(outgoing);
        let requests_in_flight = Arc::new(Semaphore::new(
            self.settings.max_in_flight_requests_per_connection,
        ));
        // Dropping the set when the session ends cancels the requests it was still answering.
        let mut answering = JoinSet::new();

        while let Some(frame) = frames.read_frame().await? {
            let request = protocol.decode_request(&frame)?;
            let Ok(in_flight_slot) = Arc::clone(&requests_in_flight).acquire_owned().await else {
                break;
            };
            while answering.try_join_next().is_some() {}

            let session = RequestAnswering {
                protocol: Arc::clone(&protocol),
                router: Arc::clone(&self.router),
                responses: responses.clone(),
                max_frame_bytes: self.settings.max_frame_bytes,
            };
            answering.spawn(async move {
                session.answer(request).await;
                drop(in_flight_slot);
            });
        }
        Ok(())
    }
}

struct RequestAnswering {
    protocol: Arc<dyn WireProtocol>,
    router: Arc<RequestRouter>,
    responses: mpsc::Sender<Vec<u8>>,
    max_frame_bytes: usize,
}

impl RequestAnswering {
    async fn answer(self, request: Request) {
        let correlation_id = request.correlation_id;
        let response = Response {
            correlation_id,
            payload: self.router.route(request.payload).await,
        };

        let frame = match self.protocol.encode_response(&response) {
            Ok(frame) if frame.len() <= self.max_frame_bytes => Some(frame),
            Ok(_) => self.encode_failure(correlation_id, "The response exceeds max_frame_bytes"),
            Err(error) => self.encode_failure(correlation_id, error.message()),
        };
        if let Some(frame) = frame {
            let _ = self.responses.send(frame).await;
        }
    }

    fn encode_failure(&self, correlation_id: u32, reason: &str) -> Option<Vec<u8>> {
        let failure = Response {
            correlation_id,
            payload: ResponsePayload::Error(ErrorResponse {
                code: ErrorCode::Internal,
                message: reason.to_string(),
            }),
        };
        self.protocol.encode_response(&failure).ok()
    }
}

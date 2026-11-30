use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::net::TcpStream;
use tokio::net::tcp::OwnedReadHalf;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;

use crate::error::network_error::NetworkError;
use crate::models::cluster::BrokerAddress;
use crate::network::connection_settings::ConnectionSettings;
use crate::network::frame_io::{FrameReader, FrameWriter};
use crate::network::protocol_handshake::ProtocolHandshake;
use crate::protocol::request::{Request, RequestPayload};
use crate::protocol::response::ResponsePayload;
use crate::protocol::wire_protocol::WireProtocol;
use crate::sync::PoisonTolerantMutex;

/// Requests still waiting for their response; `None` once the connection is closed.
type PendingResponses = Mutex<Option<HashMap<u32, oneshot::Sender<ResponsePayload>>>>;

/// One TCP connection shared by any number of concurrent requests.
///
/// Responses are matched to requests by correlation id, so a slow request (a long poll, a
/// write waiting for replication) never blocks the others travelling on the same connection.
pub struct BrokerConnection {
    protocol: Arc<dyn WireProtocol>,
    outgoing_frames: mpsc::Sender<Vec<u8>>,
    pending_responses: Arc<PendingResponses>,
    next_correlation_id: AtomicU32,
    settings: ConnectionSettings,
    response_delivery: JoinHandle<()>,
}

impl BrokerConnection {
    pub async fn connect(
        address: &BrokerAddress,
        protocol: Arc<dyn WireProtocol>,
        settings: &ConnectionSettings,
    ) -> Result<Self, NetworkError> {
        let stream = timeout(
            settings.connect_timeout,
            Self::open_stream(address, protocol.name()),
        )
        .await
        .map_err(|_| NetworkError::new(format!("Timed out connecting to broker {address}")))??;

        let (incoming, outgoing) = stream.into_split();
        let pending_responses = Arc::new(Mutex::new(Some(HashMap::new())));
        let response_delivery = tokio::spawn(Self::deliver_responses(
            FrameReader::new(incoming, settings.max_frame_bytes),
            Arc::clone(&protocol),
            Arc::clone(&pending_responses),
        ));

        Ok(Self {
            protocol,
            outgoing_frames: FrameWriter::spawn(outgoing),
            pending_responses,
            next_correlation_id: AtomicU32::new(0),
            settings: settings.clone(),
            response_delivery,
        })
    }

    pub async fn send(&self, payload: RequestPayload) -> Result<ResponsePayload, NetworkError> {
        self.send_within(payload, self.settings.request_timeout)
            .await
    }

    pub async fn send_within(
        &self,
        payload: RequestPayload,
        response_timeout: Duration,
    ) -> Result<ResponsePayload, NetworkError> {
        let correlation_id = self.next_correlation_id.fetch_add(1, Ordering::Relaxed);
        let frame = self.protocol.encode_request(&Request {
            correlation_id,
            payload,
        })?;
        if frame.len() > self.settings.max_frame_bytes {
            return Err(NetworkError::new(format!(
                "Request of {} bytes exceeds max_frame_bytes {}",
                frame.len(),
                self.settings.max_frame_bytes
            )));
        }

        let response = self.expect_response(correlation_id)?;
        if self.outgoing_frames.send(frame).await.is_err() {
            self.close();
            return Err(Self::closed());
        }

        match timeout(response_timeout, response).await {
            Ok(Ok(payload)) => Ok(payload),
            Ok(Err(_)) => Err(Self::closed()),
            Err(_) => {
                self.stop_expecting_response(correlation_id);
                Err(NetworkError::new(format!(
                    "Broker did not respond within {response_timeout:?}"
                )))
            }
        }
    }

    pub fn is_closed(&self) -> bool {
        self.pending_responses.acquire().is_none()
    }

    async fn open_stream(
        address: &BrokerAddress,
        protocol_name: &str,
    ) -> Result<TcpStream, NetworkError> {
        let mut stream = TcpStream::connect(address.as_str())
            .await
            .map_err(|error| {
                NetworkError::with_cause(format!("Failed to connect to broker {address}"), error)
            })?;
        stream
            .set_nodelay(true)
            .map_err(|error| NetworkError::with_cause("Failed to disable send delay", error))?;
        ProtocolHandshake::propose(&mut stream, protocol_name).await?;
        Ok(stream)
    }

    async fn deliver_responses(
        mut frames: FrameReader<OwnedReadHalf>,
        protocol: Arc<dyn WireProtocol>,
        pending_responses: Arc<PendingResponses>,
    ) {
        while let Ok(Some(frame)) = frames.read_frame().await {
            let Ok(response) = protocol.decode_response(&frame) else {
                break;
            };
            let waiting_request = pending_responses
                .acquire()
                .as_mut()
                .and_then(|pending| pending.remove(&response.correlation_id));
            if let Some(waiting_request) = waiting_request {
                let _ = waiting_request.send(response.payload);
            }
        }
        pending_responses.acquire().take();
    }

    fn expect_response(
        &self,
        correlation_id: u32,
    ) -> Result<oneshot::Receiver<ResponsePayload>, NetworkError> {
        let (waiting_request, response) = oneshot::channel();
        self.pending_responses
            .acquire()
            .as_mut()
            .ok_or_else(Self::closed)?
            .insert(correlation_id, waiting_request);
        Ok(response)
    }

    fn stop_expecting_response(&self, correlation_id: u32) {
        if let Some(pending) = self.pending_responses.acquire().as_mut() {
            pending.remove(&correlation_id);
        }
    }

    fn close(&self) {
        self.pending_responses.acquire().take();
    }

    fn closed() -> NetworkError {
        NetworkError::new("Connection to the broker was closed")
    }
}

impl Drop for BrokerConnection {
    fn drop(&mut self) {
        self.response_delivery.abort();
    }
}

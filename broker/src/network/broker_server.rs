use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use common::error::network_error::NetworkError;
use common::logging::logger::Logger;
use common::protocol::protocol_registry::ProtocolRegistry;
use tokio::net::TcpListener;
use tokio::task::JoinSet;

use crate::network::client_session::ClientSession;
use crate::network::request_router::RequestRouter;

const PAUSE_AFTER_FAILED_ACCEPT: Duration = Duration::from_millis(100);

#[derive(Debug, Clone)]
pub struct ServerSettings {
    pub max_frame_bytes: usize,
    /// Reading from a connection pauses while this many of its requests are being answered.
    pub max_in_flight_requests_per_connection: usize,
    pub handshake_timeout: Duration,
}

pub struct BrokerServer {
    listener: TcpListener,
    accepted_protocols: Arc<ProtocolRegistry>,
    router: Arc<RequestRouter>,
    settings: ServerSettings,
    logger: Arc<dyn Logger>,
}

impl BrokerServer {
    pub fn new(
        listener: TcpListener,
        accepted_protocols: Arc<ProtocolRegistry>,
        router: Arc<RequestRouter>,
        settings: ServerSettings,
        logger: Arc<dyn Logger>,
    ) -> Self {
        Self {
            listener,
            accepted_protocols,
            router,
            settings,
            logger,
        }
    }

    pub async fn bind(address: &str) -> Result<TcpListener, NetworkError> {
        TcpListener::bind(address).await.map_err(|error| {
            NetworkError::with_cause(format!("Failed to listen on {address}"), error)
        })
    }

    /// Serves connections until the task is cancelled, which also closes every open session.
    pub async fn serve(self) {
        let mut sessions = JoinSet::new();
        loop {
            match self.listener.accept().await {
                Ok((stream, client_address)) => {
                    while sessions.try_join_next().is_some() {}
                    sessions.spawn(self.serve_session(stream, client_address));
                }
                Err(error) => {
                    self.logger
                        .warn(&format!("Failed to accept a connection: {error}"));
                    tokio::time::sleep(PAUSE_AFTER_FAILED_ACCEPT).await;
                }
            }
        }
    }

    fn serve_session(
        &self,
        stream: tokio::net::TcpStream,
        client_address: SocketAddr,
    ) -> impl Future<Output = ()> + Send + 'static {
        let session = ClientSession {
            accepted_protocols: Arc::clone(&self.accepted_protocols),
            router: Arc::clone(&self.router),
            settings: self.settings.clone(),
        };
        let logger = Arc::clone(&self.logger);
        async move {
            if let Err(error) = session.serve(stream).await {
                logger.debug(&format!("Connection from {client_address} ended: {error}"));
            }
        }
    }
}

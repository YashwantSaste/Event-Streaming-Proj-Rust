use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::error::network_error::NetworkError;
use crate::models::cluster::BrokerAddress;
use crate::network::broker_connection::BrokerConnection;
use crate::network::connection_settings::ConnectionSettings;
use crate::protocol::request::RequestPayload;
use crate::protocol::response::ResponsePayload;
use crate::protocol::wire_protocol::WireProtocol;
use crate::sync::PoisonTolerantMutex;

type ConnectionSlot = Arc<tokio::sync::Mutex<Option<Arc<BrokerConnection>>>>;

/// Keeps one multiplexed connection per broker and replaces it when it breaks.
pub struct ConnectionPool {
    protocol: Arc<dyn WireProtocol>,
    settings: ConnectionSettings,
    slots: Mutex<HashMap<BrokerAddress, ConnectionSlot>>,
}

impl ConnectionPool {
    pub fn new(protocol: Arc<dyn WireProtocol>, settings: ConnectionSettings) -> Self {
        Self {
            protocol,
            settings,
            slots: Mutex::new(HashMap::new()),
        }
    }

    pub fn request_timeout(&self) -> Duration {
        self.settings.request_timeout
    }

    pub async fn send(
        &self,
        address: &BrokerAddress,
        payload: RequestPayload,
    ) -> Result<ResponsePayload, NetworkError> {
        self.send_within(address, payload, self.settings.request_timeout)
            .await
    }

    pub async fn send_within(
        &self,
        address: &BrokerAddress,
        payload: RequestPayload,
        response_timeout: Duration,
    ) -> Result<ResponsePayload, NetworkError> {
        self.connection_to(address)
            .await?
            .send_within(payload, response_timeout)
            .await
    }

    async fn connection_to(
        &self,
        address: &BrokerAddress,
    ) -> Result<Arc<BrokerConnection>, NetworkError> {
        // Connecting holds only this broker's slot, so an unreachable broker never delays the others.
        let slot = Arc::clone(self.slots.acquire().entry(address.clone()).or_default());
        let mut connection = slot.lock().await;

        if let Some(open_connection) = connection.as_ref().filter(|open| !open.is_closed()) {
            return Ok(Arc::clone(open_connection));
        }

        let new_connection = Arc::new(
            BrokerConnection::connect(address, Arc::clone(&self.protocol), &self.settings).await?,
        );
        *connection = Some(Arc::clone(&new_connection));
        Ok(new_connection)
    }
}

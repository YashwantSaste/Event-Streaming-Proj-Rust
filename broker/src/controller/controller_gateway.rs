use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use common::models::cluster::BrokerAddress;
use common::models::identifiers::BrokerId;
use common::network::connection_pool::ConnectionPool;
use common::protocol::controller::{
    ControllerRequest, ControllerResponse, ForwardableControllerRequest,
};
use common::protocol::error_code::ErrorCode;
use common::protocol::request::RequestPayload;
use common::protocol::response::ResponsePayload;
use tokio::time::Instant;

use crate::controller::controller_service::{ClusterConsensus, ControllerService};
use crate::error::BrokerError;

#[derive(Debug, Clone)]
pub struct ForwardingSettings {
    /// How long to keep looking for the active controller, for example during an election.
    pub patience: Duration,
    pub retry_interval: Duration,
}

/// The way to reach the active controller from any broker: requests are handled here when
/// this broker is the controller and relayed to the controller otherwise.
pub struct ControllerGateway {
    broker_id: BrokerId,
    consensus: Arc<ClusterConsensus>,
    service: Arc<ControllerService>,
    peers: Arc<ConnectionPool>,
    controller_addresses: BTreeMap<BrokerId, BrokerAddress>,
    voter_rotation: AtomicUsize,
    settings: ForwardingSettings,
}

impl ControllerGateway {
    pub fn new(
        broker_id: BrokerId,
        consensus: Arc<ClusterConsensus>,
        service: Arc<ControllerService>,
        peers: Arc<ConnectionPool>,
        controller_addresses: BTreeMap<BrokerId, BrokerAddress>,
        settings: ForwardingSettings,
    ) -> Self {
        Self {
            broker_id,
            consensus,
            service,
            peers,
            controller_addresses,
            voter_rotation: AtomicUsize::new(0),
            settings,
        }
    }

    /// For requests that originate on this broker.
    pub async fn submit(
        &self,
        request: ControllerRequest,
    ) -> Result<ControllerResponse, BrokerError> {
        self.handle(ForwardableControllerRequest::from_origin(request))
            .await
    }

    pub async fn handle(
        &self,
        forwardable: ForwardableControllerRequest,
    ) -> Result<ControllerResponse, BrokerError> {
        if self.consensus.is_leader() {
            return self.service.handle(forwardable.request).await;
        }
        // A request that was already relayed here is answered, never relayed on: the sender
        // had outdated information and retries with the controller it learns about next.
        if forwardable.forwarded_by.is_some() {
            return Err(Self::no_active_controller());
        }
        self.forward_to_active_controller(forwardable.request).await
    }

    async fn forward_to_active_controller(
        &self,
        request: ControllerRequest,
    ) -> Result<ControllerResponse, BrokerError> {
        let give_up_at = Instant::now() + self.settings.patience;
        loop {
            if self.consensus.is_leader() {
                return self.service.handle(request).await;
            }

            match self.forward_once(&request).await {
                Err(error) if error.code() == ErrorCode::NotController => {
                    if Instant::now() + self.settings.retry_interval >= give_up_at {
                        return Err(error);
                    }
                    tokio::time::sleep(self.settings.retry_interval).await;
                }
                answered => return answered,
            }
        }
    }

    async fn forward_once(
        &self,
        request: &ControllerRequest,
    ) -> Result<ControllerResponse, BrokerError> {
        let (next_hop, forwarded_by) = self.next_hop().ok_or_else(Self::no_active_controller)?;
        let forwarded = RequestPayload::Controller(ForwardableControllerRequest {
            request: request.clone(),
            forwarded_by,
        });

        match self.peers.send(next_hop, forwarded).await {
            Ok(ResponsePayload::Controller(response)) => Ok(response),
            Ok(ResponsePayload::Error(error)) => Err(error.into()),
            Ok(_) | Err(_) => Err(Self::no_active_controller()),
        }
    }

    /// The controller itself when this broker knows it, marked as relayed so it goes no further.
    ///
    /// A broker outside the voters hears from the controller only after it has registered,
    /// so until then it hands its request to a voter, unmarked, for that voter to relay.
    /// Voters never do this among themselves, which rules out requests circling the quorum.
    fn next_hop(&self) -> Option<(&BrokerAddress, Option<BrokerId>)> {
        let known_controller = self
            .consensus
            .current_leader()
            .and_then(|controller| self.controller_addresses.get(&controller));
        if let Some(controller_address) = known_controller {
            return Some((controller_address, Some(self.broker_id)));
        }

        let is_voter = self.controller_addresses.contains_key(&self.broker_id);
        if is_voter {
            return None;
        }
        let voter_count = self.controller_addresses.len().max(1);
        let next_voter = self.voter_rotation.fetch_add(1, Ordering::Relaxed) % voter_count;
        let voter_address = self.controller_addresses.values().nth(next_voter)?;
        Some((voter_address, None))
    }

    fn no_active_controller() -> BrokerError {
        BrokerError::new(
            ErrorCode::NotController,
            "No active controller is reachable right now",
        )
    }
}

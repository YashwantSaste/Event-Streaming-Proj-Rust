use std::sync::Arc;
use std::time::Duration;

use common::logging::logger::Logger;
use common::models::identifiers::BrokerId;
use common::models::topic::TopicConfiguration;
use common::protocol::controller::{
    BrokerRegistration, ControllerRequest, ControllerResponse, GroupMember, TopicSettingsRequest,
};

use crate::consensus::raft_node::RaftNode;
use crate::controller::cluster_state_machine::ClusterStateMachine;
use crate::controller::metadata_command::MetadataCommand;
use crate::controller::session_tracker::SessionTracker;
use crate::error::BrokerError;

pub type ClusterConsensus = RaftNode<ClusterStateMachine>;

#[derive(Debug, Clone)]
pub struct ControllerSettings {
    /// A broker silent for this long is declared dead and loses its partition leaderships.
    pub broker_session_timeout: Duration,
    pub session_check_interval: Duration,
    /// What a topic gets for every setting its creator left unspecified.
    pub default_topic: TopicConfiguration,
}

/// The duties of the active controller: it turns requests into replicated metadata changes
/// and watches the liveness of brokers and consumer group members.
pub struct ControllerService {
    /// The broker this controller runs on.
    own_registration: BrokerRegistration,
    consensus: Arc<ClusterConsensus>,
    settings: ControllerSettings,
    broker_sessions: SessionTracker<BrokerId>,
    group_member_sessions: SessionTracker<GroupMember>,
    logger: Arc<dyn Logger>,
}

impl ControllerService {
    pub fn new(
        own_registration: BrokerRegistration,
        consensus: Arc<ClusterConsensus>,
        settings: ControllerSettings,
        logger: Arc<dyn Logger>,
    ) -> Self {
        Self {
            own_registration,
            consensus,
            settings,
            broker_sessions: SessionTracker::new(),
            group_member_sessions: SessionTracker::new(),
            logger,
        }
    }

    pub async fn handle(
        &self,
        request: ControllerRequest,
    ) -> Result<ControllerResponse, BrokerError> {
        // A controller elected before its own first heartbeat must still count as a live broker.
        self.keep_broker_registered(self.own_registration.clone())
            .await?;

        match request {
            ControllerRequest::CreateTopic(request) => self.create_topic(request).await,
            ControllerRequest::AlterTopic(request) => {
                let command = MetadataCommand::AlterTopic {
                    topic: request.topic,
                    settings: request.settings,
                };
                self.replicate(command).await
            }
            ControllerRequest::DescribeGroups => {
                let groups = self.consensus.read_state(|state| state.describe_groups());
                Ok(ControllerResponse::Groups(groups))
            }
            ControllerRequest::JoinGroup(request) => {
                self.group_member_sessions.touch(request.member.clone());
                self.replicate(MetadataCommand::JoinGroup(request)).await
            }
            ControllerRequest::LeaveGroup(member) => {
                self.replicate(MetadataCommand::LeaveGroup(member)).await
            }
            ControllerRequest::GroupHeartbeat(member) => {
                let membership = self
                    .consensus
                    .read_state(|state| state.group_membership(&member))?;
                self.group_member_sessions.touch(member);
                Ok(ControllerResponse::GroupMembership(membership))
            }
            ControllerRequest::CommitOffsets(request) => {
                self.replicate(MetadataCommand::CommitOffsets(request))
                    .await
            }
            ControllerRequest::FetchCommittedOffsets(request) => {
                let offsets = self
                    .consensus
                    .read_state(|state| state.committed_offsets(&request));
                Ok(ControllerResponse::CommittedOffsets(offsets))
            }
            ControllerRequest::BrokerHeartbeat(registration) => {
                self.keep_broker_registered(registration).await
            }
            ControllerRequest::AlterInSyncReplicas(change) => {
                self.replicate(MetadataCommand::AlterInSyncReplicas(change))
                    .await
            }
        }
    }

    pub async fn run_session_expiry(self: Arc<Self>) {
        let mut was_active_controller = false;
        loop {
            tokio::time::sleep(self.settings.session_check_interval).await;

            let is_active_controller = self.consensus.is_leader();
            if is_active_controller && !was_active_controller {
                self.broker_sessions.restart_all();
                self.group_member_sessions.restart_all();
            }
            was_active_controller = is_active_controller;

            if is_active_controller {
                self.fence_silent_brokers().await;
                self.remove_silent_group_members().await;
            }
        }
    }

    async fn create_topic(
        &self,
        request: TopicSettingsRequest,
    ) -> Result<ControllerResponse, BrokerError> {
        let configuration = request
            .settings
            .or_defaults(&self.settings.default_topic)
            .validated()?;
        let command = MetadataCommand::CreateTopic {
            topic: request.topic,
            configuration,
        };
        self.replicate(command).await
    }

    async fn keep_broker_registered(
        &self,
        registration: BrokerRegistration,
    ) -> Result<ControllerResponse, BrokerError> {
        self.broker_sessions.touch(registration.broker_id);
        let is_registered = self
            .consensus
            .read_state(|state| state.is_registered(&registration));
        if is_registered {
            return Ok(ControllerResponse::Acknowledged);
        }

        self.logger.info(&format!(
            "Registering broker {} at {}",
            registration.broker_id, registration.address
        ));
        self.replicate(MetadataCommand::RegisterBroker(registration))
            .await
    }

    async fn fence_silent_brokers(&self) {
        let other_alive_brokers = self
            .consensus
            .read_state(|state| state.cluster().alive_broker_ids())
            .into_iter()
            .filter(|broker_id| *broker_id != self.own_registration.broker_id)
            .map(|broker_id| (broker_id, self.settings.broker_session_timeout));

        for silent_broker in self.broker_sessions.expired(other_alive_brokers) {
            self.logger.warn(&format!(
                "Broker {silent_broker} stopped sending heartbeats and is fenced"
            ));
            self.replicate_in_background(MetadataCommand::FenceBroker(silent_broker))
                .await;
        }
    }

    async fn remove_silent_group_members(&self) {
        let member_sessions = self
            .consensus
            .read_state(|state| state.group_member_sessions());

        for silent_member in self.group_member_sessions.expired(member_sessions) {
            self.logger.info(&format!(
                "Consumer '{}' left group '{}' by staying silent",
                silent_member.member_id, silent_member.group_id
            ));
            self.replicate_in_background(MetadataCommand::LeaveGroup(silent_member))
                .await;
        }
    }

    async fn replicate(&self, command: MetadataCommand) -> Result<ControllerResponse, BrokerError> {
        self.consensus.propose(command.to_replicated()?).await?
    }

    /// For changes no client waits for; a failure is retried by the next session check.
    async fn replicate_in_background(&self, command: MetadataCommand) {
        if let Err(error) = self.replicate(command).await {
            self.logger.warn(&format!(
                "Controller could not apply a metadata change: {error}"
            ));
        }
    }
}

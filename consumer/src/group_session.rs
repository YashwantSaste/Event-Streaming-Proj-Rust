use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use client::client_error::ClientError;
use client::cluster_client::ClusterClient;
use common::models::consumer_group::GroupMembership;
use common::models::identifiers::{ConsumerId, TopicName};
use common::protocol::controller::{
    ControllerRequest, ControllerResponse, GroupMember, JoinGroupRequest,
};
use common::protocol::error_code::ErrorCode;
use common::sync::PoisonTolerantMutex;
use tokio::task::JoinHandle;

use crate::consumer_configuration::ConsumerConfiguration;

/// One consumer's membership of a group, kept alive by heartbeats in the background.
pub struct GroupSession {
    cluster: Arc<ClusterClient>,
    member: GroupMember,
    membership: Arc<Mutex<GroupMembership>>,
    heartbeats: JoinHandle<()>,
}

impl GroupSession {
    pub async fn join(
        cluster: Arc<ClusterClient>,
        configuration: &ConsumerConfiguration,
        topics: Vec<TopicName>,
    ) -> Result<Self, ClientError> {
        let join_request = JoinGroupRequest {
            member: GroupMember {
                group_id: configuration.group_id.clone(),
                member_id: Self::unique_member_id()?,
            },
            topics,
            session_timeout_ms: u64::try_from(configuration.session_timeout.as_millis())
                .unwrap_or(u64::MAX),
        };

        let joined = ControllerRequest::JoinGroup(join_request.clone());
        let membership = Arc::new(Mutex::new(
            Self::request_membership(&cluster, joined).await?,
        ));
        let heartbeats = tokio::spawn(Self::keep_membership_alive(
            Arc::clone(&cluster),
            join_request.clone(),
            Arc::clone(&membership),
            configuration.heartbeat_interval,
        ));

        Ok(Self {
            cluster,
            member: join_request.member,
            membership,
            heartbeats,
        })
    }

    pub fn member(&self) -> &GroupMember {
        &self.member
    }

    /// The assignment as of the last heartbeat; it changes whenever the group rebalances.
    pub fn membership(&self) -> GroupMembership {
        self.membership.acquire().clone()
    }

    /// Hands this consumer's partitions back immediately instead of after the session timeout.
    pub async fn leave(self) -> Result<(), ClientError> {
        self.heartbeats.abort();
        let leaving = ControllerRequest::LeaveGroup(self.member.clone());
        self.cluster.send_to_controller(leaving).await.map(|_| ())
    }

    async fn keep_membership_alive(
        cluster: Arc<ClusterClient>,
        join_request: JoinGroupRequest,
        membership: Arc<Mutex<GroupMembership>>,
        heartbeat_interval: Duration,
    ) {
        loop {
            tokio::time::sleep(heartbeat_interval).await;

            let heartbeat = ControllerRequest::GroupHeartbeat(join_request.member.clone());
            let current_membership = match Self::request_membership(&cluster, heartbeat).await {
                Err(error) if error.error_code() == Some(ErrorCode::UnknownGroupMember) => {
                    let rejoin = ControllerRequest::JoinGroup(join_request.clone());
                    Self::request_membership(&cluster, rejoin).await
                }
                answered => answered,
            };

            if let Ok(current_membership) = current_membership {
                *membership.acquire() = current_membership;
            }
        }
    }

    async fn request_membership(
        cluster: &ClusterClient,
        request: ControllerRequest,
    ) -> Result<GroupMembership, ClientError> {
        match cluster.send_to_controller(request).await? {
            ControllerResponse::GroupMembership(membership) => Ok(membership),
            unexpected => Err(ClientError::new(
                client::client_error::ClientErrorKind::UnexpectedResponse,
                format!("Controller answered a group request with {unexpected:?}"),
            )),
        }
    }

    fn unique_member_id() -> Result<ConsumerId, ClientError> {
        let random_suffix = RandomState::new().build_hasher().finish();
        Ok(ConsumerId::new(format!("consumer-{random_suffix:016x}"))?)
    }
}

impl Drop for GroupSession {
    fn drop(&mut self) {
        self.heartbeats.abort();
    }
}

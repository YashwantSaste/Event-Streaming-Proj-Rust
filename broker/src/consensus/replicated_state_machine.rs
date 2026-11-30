use common::error::storage_error::StorageError;
use common::models::cluster::BrokerAddress;
use common::models::identifiers::BrokerId;
use common::protocol::consensus::{ReplicatedCommand, StateSnapshot};

/// The state every member of the quorum builds by applying the same commands in the same order.
///
/// `apply` must be deterministic: its result may depend only on the command and the current state.
pub trait ReplicatedStateMachine: Send + 'static {
    type Outcome: Send + 'static;

    fn apply(&mut self, command: &ReplicatedCommand) -> Self::Outcome;

    fn snapshot(&self) -> Result<StateSnapshot, StorageError>;

    fn restore(&mut self, snapshot: &StateSnapshot) -> Result<(), StorageError>;

    /// Members that receive every command but have no vote.
    fn observers(&self) -> Vec<(BrokerId, BrokerAddress)>;
}

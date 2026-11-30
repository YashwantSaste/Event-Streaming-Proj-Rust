use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use common::filesystem::local_file_system::LocalFileSystem;
use common::logging::console_logger::ConsoleLogger;
use common::logging::file_logger::FileLogger;
use common::logging::logger::Logger;
use common::models::cluster::ClusterMetadata;
use common::network::background_tasks::BackgroundTasks;
use common::network::connection_pool::ConnectionPool;
use common::protocol::controller::{BrokerRegistration, ControllerRequest};
use common::protocol::error_code::ErrorCode;
use common::protocol::protocol_registry::ProtocolRegistry;
use tokio::sync::watch;

use crate::application::broker_configuration::BrokerConfiguration;
use crate::consensus::raft_node::RaftNode;
use crate::controller::cluster_state_machine::ClusterStateMachine;
use crate::controller::controller_gateway::ControllerGateway;
use crate::controller::controller_service::{ClusterConsensus, ControllerService};
use crate::error::BrokerError;
use crate::network::broker_server::BrokerServer;
use crate::network::request_router::RequestRouter;
use crate::operations::log_history::LogHistory;
use crate::operations::operations_service::OperationsService;
use crate::operations::traffic_meter::TrafficMeter;
use crate::replication::replica_manager::ReplicaManager;

const METADATA_DIRECTORY: &str = "metadata";
const PARTITION_LOGS_DIRECTORY: &str = "logs";

/// Wires the parts of a broker together and runs them.
pub struct BrokerApplication {
    configuration: BrokerConfiguration,
    protocols: ProtocolRegistry,
}

impl BrokerApplication {
    pub fn new(configuration: BrokerConfiguration) -> Self {
        Self {
            configuration,
            protocols: ProtocolRegistry::with_built_in_protocols(),
        }
    }

    /// Replaces the wire protocols the broker knows, which is how a custom protocol is added.
    /// `network.accepted_protocols` still decides which of them clients may use.
    pub fn with_protocols(mut self, protocols: ProtocolRegistry) -> Self {
        self.protocols = protocols;
        self
    }

    /// Runs the broker until the process is interrupted.
    pub async fn run(self) -> Result<(), BrokerError> {
        let broker = self.start().await?;
        let _ = tokio::signal::ctrl_c().await;
        broker.shutdown().await;
        Ok(())
    }

    pub async fn start(self) -> Result<RunningBroker, BrokerError> {
        let configuration = self.configuration;
        let broker_id = configuration.broker_id;
        let log_history = Arc::new(LogHistory::recording(
            Self::log_destination(&configuration),
            configuration.log_level,
            configuration.log_history_lines,
        ));
        let logger: Arc<dyn Logger> = log_history.clone();

        let inter_broker_protocol = self
            .protocols
            .resolve(&configuration.inter_broker_protocol)?;
        let mut accepted_protocols = self
            .protocols
            .restricted_to(&configuration.accepted_protocols)?;
        accepted_protocols.register(Arc::clone(&inter_broker_protocol));

        let listener = BrokerServer::bind(&configuration.bind_address).await?;
        let local_address = listener.local_addr().map_err(|error| {
            BrokerError::new(
                ErrorCode::Internal,
                format!("No listening address: {error}"),
            )
        })?;
        let peers = Arc::new(ConnectionPool::new(
            inter_broker_protocol,
            configuration.inter_broker_connection.clone(),
        ));

        let (published_cluster, cluster) = watch::channel(Arc::new(ClusterMetadata::default()));
        let consensus = RaftNode::start(
            configuration.quorum.clone(),
            configuration.data_directory.join(METADATA_DIRECTORY),
            ClusterStateMachine::new(published_cluster),
            Arc::clone(&peers),
            Arc::clone(&logger),
        )?;
        let registration = BrokerRegistration {
            broker_id,
            address: configuration.advertised_address.clone(),
        };
        let controller_service = Arc::new(ControllerService::new(
            registration.clone(),
            Arc::clone(&consensus),
            configuration.controller.clone(),
            Arc::clone(&logger),
        ));
        let controller = Arc::new(ControllerGateway::new(
            broker_id,
            Arc::clone(&consensus),
            Arc::clone(&controller_service),
            Arc::clone(&peers),
            configuration.quorum.voters.clone(),
            configuration.forwarding.clone(),
        ));
        let replicas = Arc::new(ReplicaManager::new(
            broker_id,
            configuration.data_directory.join(PARTITION_LOGS_DIRECTORY),
            configuration.log.clone(),
            configuration.replication.clone(),
            cluster.clone(),
            peers,
            Arc::clone(&controller),
            Arc::clone(&logger),
        ));
        let traffic = Arc::new(TrafficMeter::default());
        let operations = Arc::new(OperationsService::new(
            registration.clone(),
            configuration.source.clone(),
            Arc::clone(&traffic),
            log_history,
            Arc::clone(&replicas),
            Arc::clone(&consensus),
            cluster.clone(),
        ));
        let router = Arc::new(RequestRouter::new(
            cluster,
            Arc::clone(&replicas),
            Arc::clone(&controller),
            Arc::clone(&consensus),
            operations,
            traffic,
            configuration.request_limits.clone(),
        ));
        let server = BrokerServer::new(
            listener,
            Arc::new(accepted_protocols),
            router,
            configuration.server.clone(),
            Arc::clone(&logger),
        );

        let tasks = BackgroundTasks::new();
        tasks.spawn(server.serve());
        tasks.spawn(controller_service.run_session_expiry());
        tasks.spawn(
            Arc::clone(&replicas).run_metadata_synchronization(consensus.state_is_current()),
        );
        tasks.spawn(Arc::clone(&replicas).run_in_sync_replica_maintenance());
        tasks.spawn(Self::send_heartbeats(
            controller,
            registration,
            configuration.heartbeat_interval,
            Arc::clone(&logger),
        ));

        logger.info(&format!(
            "Broker {broker_id} listens on {local_address} and stores data in {}",
            configuration.data_directory.display()
        ));
        Ok(RunningBroker {
            local_address,
            consensus,
            replicas,
            tasks,
        })
    }

    /// Heartbeats tell the controller this broker is alive; the first one registers it.
    async fn send_heartbeats(
        controller: Arc<ControllerGateway>,
        registration: BrokerRegistration,
        heartbeat_interval: Duration,
        logger: Arc<dyn Logger>,
    ) {
        loop {
            let heartbeat = ControllerRequest::BrokerHeartbeat(registration.clone());
            if let Err(error) = controller.submit(heartbeat).await {
                logger.debug(&format!("Heartbeat did not reach the controller: {error}"));
            }
            tokio::time::sleep(heartbeat_interval).await;
        }
    }

    fn log_destination(configuration: &BrokerConfiguration) -> Arc<dyn Logger> {
        let level = configuration.log_level;
        match &configuration.log_file {
            Some(log_file) => {
                if let Some(log_directory) = log_file.parent() {
                    let _ = std::fs::create_dir_all(log_directory);
                }
                Arc::new(FileLogger::new(
                    LocalFileSystem::new(),
                    log_file.clone(),
                    level,
                ))
            }
            None => {
                let source = format!("broker-{}", configuration.broker_id);
                Arc::new(ConsoleLogger::new(level, source))
            }
        }
    }
}

pub struct RunningBroker {
    local_address: SocketAddr,
    consensus: Arc<ClusterConsensus>,
    replicas: Arc<ReplicaManager>,
    tasks: BackgroundTasks,
}

impl RunningBroker {
    pub fn local_address(&self) -> SocketAddr {
        self.local_address
    }

    pub fn is_active_controller(&self) -> bool {
        self.consensus.is_leader()
    }

    /// Stops serving and closes every connection; data on disk stays for the next start.
    pub async fn shutdown(self) {
        self.tasks.shutdown().await;
        self.consensus.shutdown().await;
        self.replicas.stop_fetching_all();
    }
}

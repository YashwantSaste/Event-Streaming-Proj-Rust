use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use common::configuration::toml_configuration_reader::TomlConfigurationReader;
use common::filesystem::local_file_system::LocalFileSystem;
use common::models::cluster::ClusterMetadata;
use common::models::identifiers::Timestamp;
use common::protocol::controller::BrokerRegistration;
use common::protocol::error_code::ErrorCode;
use common::protocol::operations::{
    BrokerConfigurationView, BrokerStatus, OperationsRequest, OperationsResponse,
};
use tokio::sync::watch;

use crate::application::broker_configuration::BrokerConfiguration;
use crate::controller::controller_service::ClusterConsensus;
use crate::error::BrokerError;
use crate::operations::log_history::LogHistory;
use crate::operations::traffic_meter::TrafficMeter;
use crate::replication::replica_manager::ReplicaManager;
use crate::storage::atomic_file::AtomicFile;

/// Where a broker's settings came from, kept so an operator can inspect and edit them.
#[derive(Debug, Clone)]
pub struct ConfigurationSource {
    pub file: Option<PathBuf>,
    /// Relative paths in the configuration file are resolved against this directory.
    pub base_directory: PathBuf,
    pub effective_settings: BTreeMap<String, String>,
}

/// Answers what an operator asks of one broker: how it is doing, what it logged, and how it is configured.
pub struct OperationsService {
    registration: BrokerRegistration,
    started_at: Timestamp,
    configuration: ConfigurationSource,
    traffic: Arc<TrafficMeter>,
    log_history: Arc<LogHistory>,
    replicas: Arc<ReplicaManager>,
    consensus: Arc<ClusterConsensus>,
    cluster: watch::Receiver<Arc<ClusterMetadata>>,
}

impl OperationsService {
    pub fn new(
        registration: BrokerRegistration,
        configuration: ConfigurationSource,
        traffic: Arc<TrafficMeter>,
        log_history: Arc<LogHistory>,
        replicas: Arc<ReplicaManager>,
        consensus: Arc<ClusterConsensus>,
        cluster: watch::Receiver<Arc<ClusterMetadata>>,
    ) -> Self {
        Self {
            registration,
            started_at: Timestamp::now(),
            configuration,
            traffic,
            log_history,
            replicas,
            consensus,
            cluster,
        }
    }

    pub fn handle(&self, request: OperationsRequest) -> Result<OperationsResponse, BrokerError> {
        Ok(match request {
            OperationsRequest::Status => OperationsResponse::Status(self.status()),
            OperationsRequest::Logs(request) => {
                OperationsResponse::Logs(self.log_history.lines(&request))
            }
            OperationsRequest::ReadConfiguration => {
                OperationsResponse::Configuration(self.read_configuration()?)
            }
            OperationsRequest::WriteConfiguration { content } => {
                self.write_configuration(&content)?;
                OperationsResponse::ConfigurationWritten
            }
        })
    }

    fn status(&self) -> BrokerStatus {
        BrokerStatus {
            broker_id: self.registration.broker_id,
            address: self.registration.address.clone(),
            started_at: self.started_at,
            controller_id: self.consensus.current_leader(),
            metadata_is_current: *self.consensus.state_is_current().borrow(),
            metadata_version: self.cluster.borrow().version,
            traffic: self.traffic.counters(),
            partitions: self
                .replicas
                .hosted_replicas()
                .iter()
                .map(|replica| replica.status())
                .collect(),
        }
    }

    fn read_configuration(&self) -> Result<BrokerConfigurationView, BrokerError> {
        let file_content = match &self.configuration.file {
            Some(file) => AtomicFile::read_if_present(file)?
                .map(|content| String::from_utf8_lossy(&content).into_owned()),
            None => None,
        };
        Ok(BrokerConfigurationView {
            file_path: self
                .configuration
                .file
                .as_ref()
                .map(|file| file.display().to_string()),
            file_content,
            effective_settings: self.configuration.effective_settings.clone(),
        })
    }

    /// Only a configuration the broker could start with is written, so a mistake made
    /// remotely cannot keep the broker from coming back after its next restart.
    fn write_configuration(&self, content: &str) -> Result<(), BrokerError> {
        let file = self.configuration.file.as_ref().ok_or_else(|| {
            BrokerError::new(
                ErrorCode::InvalidRequest,
                "This broker was started without a configuration file",
            )
        })?;

        let settings = TomlConfigurationReader::<LocalFileSystem>::parse_document(content)?;
        BrokerConfiguration::from_configuration_with_base_dir(
            &settings,
            &self.configuration.base_directory,
        )?;
        AtomicFile::write(file, content.as_bytes())?;
        Ok(())
    }
}

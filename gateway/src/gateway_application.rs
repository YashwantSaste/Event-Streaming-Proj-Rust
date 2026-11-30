use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use client::admin_client::AdminClient;
use client::command_line_options::ClientCommandLine;
use common::configuration::configuration::Configuration;
use common::error::application_error::ApplicationError;
use common::network::background_tasks::BackgroundTasks;
use common::protocol::protocol_registry::ProtocolRegistry;
use producer::producer_client::ProducerClient;
use producer::producer_configuration::ProducerConfiguration;
use tokio::net::TcpListener;

use crate::access_control::AccessToken;
use crate::api::{self, GatewayState};
use crate::cluster_monitor::ClusterMonitor;
use crate::consumer_sessions::ConsumerSessions;
use crate::gateway_configuration::GatewayConfiguration;
use crate::metrics_history::MetricsHistory;

/// Wires the gateway together: a cluster client behind an HTTP server.
pub struct GatewayApplication {
    settings: Configuration,
    protocols: ProtocolRegistry,
}

impl GatewayApplication {
    pub fn new(settings: Configuration) -> Self {
        Self {
            settings,
            protocols: ProtocolRegistry::with_built_in_protocols(),
        }
    }

    /// Lets the gateway reach the cluster in a custom wire protocol.
    pub fn with_protocols(mut self, protocols: ProtocolRegistry) -> Self {
        self.protocols = protocols;
        self
    }

    /// Runs the gateway until the process is interrupted.
    pub async fn run(self) -> Result<(), ApplicationError> {
        let gateway = self.start().await?;
        eprintln!(
            "Gateway and web interface: http://{}",
            gateway.local_address()
        );
        if gateway.access_token.was_generated() {
            eprintln!(
                "Access token for this run (set gateway.access_token to keep one): {}",
                gateway.access_token.secret()
            );
        }

        let _ = tokio::signal::ctrl_c().await;
        gateway.shutdown().await;
        Ok(())
    }

    pub async fn start(self) -> Result<RunningGateway, ApplicationError> {
        let failed = |what: &str, error: &dyn std::fmt::Display| {
            ApplicationError::with_cause(format!("Cannot start the gateway: {what}"), error)
        };
        let configuration = GatewayConfiguration::from_configuration(&self.settings)
            .map_err(|error| failed("invalid settings", &error))?;
        let access_token = AccessToken::configured_or_generated(configuration.access_token.clone())
            .map_err(|error| failed("no access token", &error))?;
        let cluster = ClientCommandLine::cluster_client(&self.settings, &self.protocols)
            .map_err(|error| failed("invalid client settings", &error))?;
        let producer_configuration = ProducerConfiguration::from_configuration(&self.settings)
            .map_err(|error| failed("invalid producer settings", &error))?;

        let admin = Arc::new(AdminClient::new(Arc::clone(&cluster)));
        let monitor = Arc::new(ClusterMonitor::new(
            Arc::clone(&admin),
            configuration.observation_max_age,
        ));
        let metrics_history = Arc::new(MetricsHistory::keeping(
            configuration.metrics_history_samples,
        ));
        let consumers = Arc::new(ConsumerSessions::new(
            Arc::clone(&cluster),
            self.settings.clone(),
            configuration.consumer_idle_timeout,
        ));
        let state = Arc::new(GatewayState {
            producer: ProducerClient::new(Arc::clone(&cluster), producer_configuration),
            cluster,
            admin,
            monitor: Arc::clone(&monitor),
            metrics_history: Arc::clone(&metrics_history),
            consumers: Arc::clone(&consumers),
            metrics_sample_interval: configuration.metrics_sample_interval,
        });

        let listener = TcpListener::bind(&configuration.bind_address)
            .await
            .map_err(|error| failed(&configuration.bind_address, &error))?;
        let local_address = listener
            .local_addr()
            .map_err(|error| failed("no listening address", &error))?;
        let access_token = Arc::new(access_token);
        let routes = api::routes(state, Arc::clone(&access_token));

        let tasks = BackgroundTasks::new();
        tasks.spawn(async move {
            let _ = axum::serve(listener, routes).await;
        });
        tasks.spawn(consumers.run_idle_expiry());
        tasks.spawn(Self::sample_metrics(
            monitor,
            metrics_history,
            configuration.metrics_sample_interval,
        ));

        Ok(RunningGateway {
            local_address,
            access_token,
            tasks,
        })
    }

    async fn sample_metrics(
        monitor: Arc<ClusterMonitor>,
        metrics_history: Arc<MetricsHistory>,
        sample_interval: Duration,
    ) {
        loop {
            // An unreachable cluster leaves a gap in the history rather than a misleading sample.
            if let Ok(observation) = monitor.observe_now().await {
                metrics_history.record(&observation);
            }
            tokio::time::sleep(sample_interval).await;
        }
    }
}

pub struct RunningGateway {
    local_address: SocketAddr,
    access_token: Arc<AccessToken>,
    tasks: BackgroundTasks,
}

impl RunningGateway {
    pub fn local_address(&self) -> SocketAddr {
        self.local_address
    }

    pub fn access_token(&self) -> &str {
        self.access_token.secret()
    }

    pub async fn shutdown(self) {
        self.tasks.shutdown().await;
    }
}

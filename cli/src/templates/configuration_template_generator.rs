use common::constants::constants::{BROKER_CONFIG_FILE, CLIENT_CONFIG_FILE, CONFIG};
use common::filesystem::file_manager::FileManager;

use crate::base::cli_error::CliError;
use crate::templates::template_generator::TemplateGenerator;
use crate::workspace::workspace::Workspace;

/// Writes one documented default configuration file into a new workspace.
pub struct ConfigurationTemplateGenerator {
    file_name: &'static str,
    template: &'static str,
}

impl ConfigurationTemplateGenerator {
    pub fn broker() -> Self {
        Self {
            file_name: BROKER_CONFIG_FILE,
            template: include_str!("../../../assets/broker.toml"),
        }
    }

    pub fn client() -> Self {
        Self {
            file_name: CLIENT_CONFIG_FILE,
            template: include_str!("../../../assets/client.toml"),
        }
    }
}

impl TemplateGenerator for ConfigurationTemplateGenerator {
    fn generate(&self, workspace: &Workspace) -> Result<(), CliError> {
        let file = workspace.root().join(CONFIG).join(self.file_name);

        FileManager::write_file(file, self.template)
            .map_err(|error| CliError::UnexpectedError(error.to_string()))
    }
}

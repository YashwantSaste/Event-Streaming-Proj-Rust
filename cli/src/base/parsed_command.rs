use common::configuration::command_line_arguments::CommandLineArguments;

pub struct ParsedCommand {
    pub name: String,
    /// Everything after the command name.
    pub arguments: CommandLineArguments,
}

impl ParsedCommand {
    pub fn argument(&self, index: usize) -> Option<&str> {
        self.arguments.positional(index)
    }

    pub fn option(&self, key: &str) -> Option<&str> {
        self.arguments.option(key)
    }

    pub fn has_option(&self, key: &str) -> bool {
        self.arguments.has_option(key)
    }
}

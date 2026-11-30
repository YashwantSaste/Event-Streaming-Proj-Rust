use crate::logging::log_level::LogLevel;
use crate::logging::logger::Logger;

#[derive(Debug, Clone)]
pub struct ConsoleLogger {
    minimum_level: LogLevel,
    source: String,
}

impl ConsoleLogger {
    pub fn new(minimum_level: LogLevel, source: impl Into<String>) -> Self {
        Self {
            minimum_level,
            source: source.into(),
        }
    }
}

impl Logger for ConsoleLogger {
    fn log(&self, level: LogLevel, message: &str) {
        if level >= self.minimum_level {
            eprintln!("[{level}] [{}] {message}", self.source);
        }
    }
}

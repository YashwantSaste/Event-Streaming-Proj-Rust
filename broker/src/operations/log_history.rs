use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use common::logging::log_level::LogLevel;
use common::logging::logger::Logger;
use common::models::identifiers::Timestamp;
use common::protocol::operations::{LogLine, LogsRequest};
use common::sync::PoisonTolerantMutex;

struct RecentLines {
    lines: VecDeque<LogLine>,
    last_sequence: u64,
}

/// A logger that also keeps the most recent lines in memory, so an operator can read a
/// broker's log remotely without access to its console or files.
pub struct LogHistory {
    destination: Arc<dyn Logger>,
    minimum_level: LogLevel,
    capacity: usize,
    recent: Mutex<RecentLines>,
}

impl LogHistory {
    pub fn recording(
        destination: Arc<dyn Logger>,
        minimum_level: LogLevel,
        capacity: usize,
    ) -> Self {
        Self {
            destination,
            minimum_level,
            capacity,
            recent: Mutex::new(RecentLines {
                lines: VecDeque::with_capacity(capacity),
                last_sequence: 0,
            }),
        }
    }

    /// The newest lines that match the request, oldest first.
    pub fn lines(&self, request: &LogsRequest) -> Vec<LogLine> {
        let recent = self.recent.acquire();
        let matching: Vec<&LogLine> = recent
            .lines
            .iter()
            .filter(|line| line.sequence > request.after_sequence)
            .filter(|line| line.level >= request.minimum_level)
            .collect();
        let older_than_wanted = matching.len().saturating_sub(request.max_lines as usize);
        matching[older_than_wanted..]
            .iter()
            .map(|line| (*line).clone())
            .collect()
    }
}

impl Logger for LogHistory {
    fn log(&self, level: LogLevel, message: &str) {
        if level >= self.minimum_level && self.capacity > 0 {
            let mut recent = self.recent.acquire();
            if recent.lines.len() == self.capacity {
                recent.lines.pop_front();
            }
            recent.last_sequence += 1;
            let sequence = recent.last_sequence;
            recent.lines.push_back(LogLine {
                sequence,
                timestamp: Timestamp::now(),
                level,
                message: message.to_string(),
            });
        }
        self.destination.log(level, message);
    }
}

#[cfg(test)]
mod tests {
    use common::logging::console_logger::ConsoleLogger;

    use super::*;

    fn history(capacity: usize) -> LogHistory {
        let discarding = Arc::new(ConsoleLogger::new(LogLevel::Error, "test"));
        LogHistory::recording(discarding, LogLevel::Info, capacity)
    }

    fn messages(
        history: &LogHistory,
        after_sequence: u64,
        max_lines: u32,
        minimum_level: LogLevel,
    ) -> Vec<String> {
        let request = LogsRequest {
            after_sequence,
            max_lines,
            minimum_level,
        };
        history
            .lines(&request)
            .into_iter()
            .map(|line| line.message)
            .collect()
    }

    #[test]
    fn only_the_most_recent_lines_are_kept() {
        let history = history(2);
        history.info("first");
        history.info("second");
        history.info("third");

        assert_eq!(
            messages(&history, 0, 10, LogLevel::Info),
            ["second", "third"]
        );
    }

    #[test]
    fn a_viewer_follows_the_log_from_the_last_line_it_saw() {
        let history = history(10);
        history.info("seen");
        history.warn("new warning");
        history.info("new information");
        history.debug("below the recorded level");

        assert_eq!(
            messages(&history, 1, 10, LogLevel::Info),
            ["new warning", "new information"]
        );
        assert_eq!(messages(&history, 1, 10, LogLevel::Warn), ["new warning"]);
        assert_eq!(
            messages(&history, 0, 1, LogLevel::Info),
            ["new information"]
        );
    }
}

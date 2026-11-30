use std::collections::HashMap;
use std::hash::Hash;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use common::sync::PoisonTolerantMutex;

/// Remembers when each session last showed a sign of life.
///
/// Only the active controller tracks sessions, and it does so in memory: a newly elected
/// controller starts every session afresh instead of expiring it on stale information.
pub struct SessionTracker<K> {
    last_seen: Mutex<HashMap<K, Instant>>,
}

impl<K: Eq + Hash + Clone> SessionTracker<K> {
    pub fn new() -> Self {
        Self {
            last_seen: Mutex::new(HashMap::new()),
        }
    }

    pub fn touch(&self, session: K) {
        self.last_seen.acquire().insert(session, Instant::now());
    }

    pub fn restart_all(&self) {
        self.last_seen.acquire().clear();
    }

    /// Returns the open sessions silent for longer than their timeout and forgets closed ones.
    /// A session seen here for the first time counts as alive from now.
    pub fn expired(&self, open_sessions: impl IntoIterator<Item = (K, Duration)>) -> Vec<K> {
        let now = Instant::now();
        let mut last_seen = self.last_seen.acquire();
        let mut still_tracked = HashMap::new();
        let mut expired = Vec::new();

        for (session, timeout) in open_sessions {
            let seen_at = last_seen.get(&session).copied().unwrap_or(now);
            if now.duration_since(seen_at) > timeout {
                expired.push(session.clone());
            }
            still_tracked.insert(session, seen_at);
        }

        *last_seen = still_tracked;
        expired
    }
}

impl<K: Eq + Hash + Clone> Default for SessionTracker<K> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TIMEOUT: Duration = Duration::from_millis(40);

    #[test]
    fn a_session_expires_only_after_staying_silent_for_its_timeout() {
        let sessions = SessionTracker::new();
        let open_sessions = || [("silent", TIMEOUT), ("active", TIMEOUT)];

        assert!(sessions.expired(open_sessions()).is_empty());
        std::thread::sleep(TIMEOUT * 2);
        sessions.touch("active");

        assert_eq!(sessions.expired(open_sessions()), ["silent"]);
    }

    #[test]
    fn restarting_gives_every_session_a_full_timeout_again() {
        let sessions = SessionTracker::new();
        sessions.touch("member");
        std::thread::sleep(TIMEOUT * 2);

        sessions.restart_all();

        assert!(sessions.expired([("member", TIMEOUT)]).is_empty());
    }
}

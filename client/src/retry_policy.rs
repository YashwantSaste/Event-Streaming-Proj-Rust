use std::time::Duration;

#[derive(Debug, Clone)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
}

impl RetryPolicy {
    /// Doubles the wait after every failure, up to `max_backoff`.
    pub fn backoff_after(&self, failed_attempts: u32) -> Duration {
        let doublings = failed_attempts.saturating_sub(1).min(16);
        self.initial_backoff
            .saturating_mul(1 << doublings)
            .min(self.max_backoff)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_until_it_reaches_the_maximum() {
        let policy = RetryPolicy {
            max_attempts: 5,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_millis(350),
        };

        let backoffs: Vec<_> = (1..=4).map(|failed| policy.backoff_after(failed)).collect();

        assert_eq!(
            backoffs,
            [100, 200, 350, 350].map(Duration::from_millis).to_vec()
        );
    }
}

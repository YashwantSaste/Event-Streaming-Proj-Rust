use std::future::Future;
use std::sync::Mutex;

use tokio::task::JoinSet;

use crate::sync::PoisonTolerantMutex;

/// Tasks that live exactly as long as their owner: dropping or shutting down the owner cancels them.
#[derive(Default)]
pub struct BackgroundTasks {
    running: Mutex<JoinSet<()>>,
}

impl BackgroundTasks {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) {
        let mut running = self.running.acquire();
        while running.try_join_next().is_some() {}
        running.spawn(task);
    }

    pub async fn shutdown(&self) {
        let mut cancelled = std::mem::take(&mut *self.running.acquire());
        cancelled.shutdown().await;
    }
}

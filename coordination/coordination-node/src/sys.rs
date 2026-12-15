use std::time::{Duration, SystemTime};

use coordination_proto::Time;
use tokio::time::Instant;

#[derive(Debug, Clone, Copy)]
pub(crate) struct Clock {
    origin: Instant,
    epoch: u64,
}

impl Clock {
    pub(crate) fn start() -> Self {
        Self {
            origin: read_clocks().0,
            epoch: wall_clock_ms(),
        }
    }

    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
    }
    pub(crate) fn timestamp(&self) -> u64 {
        self.epoch.saturating_add(self.now().as_millis())
    }
    pub(crate) fn now(&self) -> Time {
        let elapsed = read_clocks().0.saturating_duration_since(self.origin);
        Time::from_millis(u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
    }

    pub(crate) async fn sleep_until(&self, at: Option<Time>) {
        let deadline = at.and_then(|at| {
            self.origin
                .checked_add(Duration::from_millis(at.as_millis()))
        });
        match deadline {
            Some(deadline) => wait_until(deadline).await,
            None => std::future::pending().await,
        }
    }
}

pub(crate) fn wall_clock_ms() -> u64 {
    let since_epoch = read_clocks()
        .1
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(since_epoch.as_millis()).unwrap_or(u64::MAX)
}

#[expect(
    clippy::disallowed_methods,
    reason = "R-004: the coordination runtime is the one place the coordination layer reads OS randomness, for a seed"
)]
pub(crate) fn os_seed() -> Result<[u8; 32], getrandom::Error> {
    let mut seed = [0u8; 32];
    getrandom::fill(&mut seed)?;
    Ok(seed)
}

#[expect(
    clippy::disallowed_methods,
    reason = "R-001: the coordination runtime is the one place the coordination layer reads time, monotonic and wall"
)]
fn read_clocks() -> (Instant, SystemTime) {
    (Instant::now(), SystemTime::now())
}

#[expect(
    clippy::disallowed_methods,
    reason = "R-002: the coordination runtime drives the timers the engine requests"
)]
async fn wait_until(deadline: Instant) {
    tokio::time::sleep_until(deadline).await;
}

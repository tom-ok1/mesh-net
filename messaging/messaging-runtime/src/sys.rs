use std::future::Future;
use std::time::{Duration, SystemTime};

use messaging_proto::Time;
use tokio::task::{AbortHandle, JoinError, JoinSet};
use tokio::time::Instant;
use tracing::{Instrument, Span};

#[derive(Debug, Clone, Copy)]
pub(crate) struct Clock {
    origin: Instant,
}

impl Clock {
    pub(crate) fn start() -> Self {
        Self {
            origin: read_clock(),
        }
    }

    pub(crate) fn now(&self) -> Time {
        let elapsed = read_clock().saturating_duration_since(self.origin);
        Time::from_millis(u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
    }

    pub(crate) async fn sleep_until(&self, at: Time) {
        match self
            .origin
            .checked_add(Duration::from_millis(at.as_millis()))
        {
            Some(deadline) => wait_until(deadline).await,
            None => std::future::pending().await,
        }
    }

    pub(crate) async fn sleep_for(&self, ms: u64) {
        let at = self.now().plus_millis(ms);
        self.sleep_until(at).await;
    }
}

fn read_clock() -> Instant {
    read_clocks().0
}

/// Milliseconds since the Unix epoch by the wall clock. Only for values that must
/// grow across process restarts, such as the first announcement sequence number
/// (docs/adr/0004); protocol timing uses the monotonic [`Clock`].
#[must_use]
pub fn wall_clock_ms() -> u64 {
    let since_epoch = read_clocks()
        .1
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(since_epoch.as_millis()).unwrap_or(u64::MAX)
}

/// A run for this start of the node, from OS randomness: the composition draws it
/// once per process start and passes it to `messaging_proto::Node::new`
/// (docs/adr/0021).
///
/// ```
/// let a = messaging_runtime::random_run()?;
/// let b = messaging_runtime::random_run()?;
/// assert_ne!(a, b);
/// # Ok::<(), getrandom::Error>(())
/// ```
///
/// # Errors
///
/// [`getrandom::Error`] if the OS has no randomness to give.
pub fn random_run() -> Result<u64, getrandom::Error> {
    getrandom::u64()
}

#[expect(
    clippy::disallowed_methods,
    reason = "R-001: the runtime is the single place mesh reads time, monotonic and wall"
)]
fn read_clocks() -> (Instant, SystemTime) {
    (Instant::now(), SystemTime::now())
}

#[expect(
    clippy::disallowed_methods,
    reason = "R-002: the runtime drives the timers the state machines request"
)]
async fn wait_until(deadline: Instant) {
    tokio::time::sleep_until(deadline).await;
}

#[derive(Debug)]
pub(crate) struct Supervisor<T> {
    tasks: JoinSet<T>,
    span: Span,
}

impl<T: Send + 'static> Supervisor<T> {
    pub(crate) fn new(span: Span) -> Self {
        Self {
            tasks: JoinSet::new(),
            span,
        }
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "R-003: the supervisor is the single spawn site; exits and panics come back through next_exit"
    )]
    pub(crate) fn spawn(&mut self, task: impl Future<Output = T> + Send + 'static) -> AbortHandle {
        self.tasks.spawn(task.instrument(self.span.clone()))
    }

    pub(crate) async fn next_exit(&mut self) -> Option<Result<T, JoinError>> {
        if self.tasks.is_empty() {
            std::future::pending::<()>().await;
        }
        self.tasks.join_next().await
    }
}

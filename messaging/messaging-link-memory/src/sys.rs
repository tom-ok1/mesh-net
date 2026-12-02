use tokio::time::Instant;

#[expect(
    clippy::disallowed_methods,
    reason = "R-001: the in-memory radio follows the clock of the tokio runtime it runs in, so a shaped link follows paused time"
)]
pub(crate) fn now() -> Instant {
    Instant::now()
}

#[expect(
    clippy::disallowed_methods,
    reason = "R-002: a receiver of the in-memory radio waits for a message's arrival time"
)]
pub(crate) async fn wait_until(deadline: Instant) {
    tokio::time::sleep_until(deadline).await;
}

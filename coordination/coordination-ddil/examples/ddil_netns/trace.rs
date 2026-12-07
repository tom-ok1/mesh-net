use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use coordination_ddil::transcript::Millis;
use tracing::level_filters::LevelFilter;
use tracing_subscriber::Layer as _;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::time::FormatTime;
use tracing_subscriber::layer::SubscriberExt as _;

use super::say;

pub(crate) const CRATES: [&str; 3] = [
    "messaging_runtime",
    "messaging_link_quinn",
    "coordination_node",
];

pub(crate) fn install(level: LevelFilter, time: TimeOfRun) {
    let filter = Targets::new()
        .with_targets(CRATES.map(|name| (name, level)))
        .with_default(LevelFilter::WARN);
    let lines = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .with_timer(time)
        .with_filter(filter);
    let subscriber = tracing_subscriber::registry().with(lines);
    if let Err(e) = tracing::subscriber::set_global_default(subscriber) {
        say(&format!("no subscriber: {e}"));
    }
}

#[derive(Debug, Clone)]
pub(crate) struct TimeOfRun(Arc<AtomicU64>);

impl TimeOfRun {
    const UNKNOWN: Millis = Millis::MAX;

    pub(crate) fn unknown() -> Self {
        Self(Arc::new(AtomicU64::new(Self::UNKNOWN)))
    }

    pub(crate) fn set(&self, now: Millis) {
        self.0.store(now, Ordering::Relaxed);
    }

    pub(crate) fn get(&self) -> Option<Millis> {
        Some(self.0.load(Ordering::Relaxed)).filter(|&now| now != Self::UNKNOWN)
    }
}

impl FormatTime for TimeOfRun {
    fn format_time(&self, w: &mut Writer<'_>) -> std::fmt::Result {
        match self.get() {
            Some(now) => write!(w, "{now}"),
            None => w.write_str("-"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_time_of_the_run_is_unknown_until_set() {
        let time = TimeOfRun::unknown();
        assert_eq!(time.get(), None);
        time.clone().set(1_234);
        assert_eq!(time.get(), Some(1_234));
    }
}

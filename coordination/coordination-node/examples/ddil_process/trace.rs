//! The subscriber of a node process: the worked example of what an application does
//! with the spans and events of docs/adr/0024. The crates of this repository emit
//! through `tracing` and install nothing; the application decides where the lines go,
//! which of them it keeps, and what stamps them.
//!
//! This one writes each event as one line on stderr: the time of the run in
//! milliseconds, the level, the spans the event is inside with their fields, its
//! target, its message and its fields. stdout stays the transcript.
//!
//! An application would change four things here: the writer (a file, the journal),
//! the levels (its own crates', and the WARN kept for quinn's), the stamp (the
//! default is the wall clock; this one is the time of the run, so that the lines of
//! several processes and their records line up), and the layer itself: an exporter
//! such as OpenTelemetry's in place of the lines or beside them.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tracing::level_filters::LevelFilter;
use tracing_subscriber::Layer as _;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::time::FormatTime;
use tracing_subscriber::layer::SubscriberExt as _;

use super::say;
use super::transcript::Millis;

/// The crates of this repository that emit. Every other target, quinn's among them,
/// is kept from WARN up.
pub(crate) const CRATES: [&str; 3] = [
    "messaging_runtime",
    "messaging_link_quinn",
    "coordination_node",
];

/// Installs the subscriber of the whole process: the events of this repository's
/// crates from `level` up and every other from WARN up, one line each on stderr,
/// stamped with `time`, without colour codes since the line goes to a file.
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

/// The time of the run in milliseconds: the node's clock sets it, and the subscriber
/// stamps each line with it, so that a line on stderr and a record on stdout of the
/// same instant carry the same number. It reads no clock (R-001). Until the `clock`
/// line arrives it is not known, and a line is stamped `-`.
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

use std::collections::BTreeSet;

use crate::time::Time;

/// How many seqs below an origin's highest accepted seq are still told apart
/// (docs/adr/0005-flooding-and-application-contract.md, kept by docs/adr/0013).
pub const PUBLISH_WINDOW: u64 = 1024;

/// How long an origin with nothing accepted is remembered before it is forgotten.
pub const PUBLISH_ORIGIN_EXPIRY_MS: u64 = 60_000;

/// The seqs accepted from one origin within [`PUBLISH_WINDOW`] of the highest.
#[derive(Debug, Clone)]
pub(crate) struct SeenWindow {
    seen: BTreeSet<u64>,
    last_accepted: Time,
}

impl SeenWindow {
    pub(crate) fn new(now: Time) -> Self {
        Self {
            seen: BTreeSet::new(),
            last_accepted: now,
        }
    }

    /// Whether `seq` would be accepted: above the highest, or inside the window and unseen.
    pub(crate) fn is_new(&self, seq: u64) -> bool {
        match self.seen.last() {
            None => true,
            Some(&highest) => {
                seq > highest || (highest - seq < PUBLISH_WINDOW && !self.seen.contains(&seq))
            }
        }
    }

    /// Records `seq` as accepted and drops seqs that fell out of the window.
    pub(crate) fn accept(&mut self, seq: u64, now: Time) {
        self.seen.insert(seq);
        self.last_accepted = now;
        if let Some(&highest) = self.seen.last() {
            let floor = highest.saturating_sub(PUBLISH_WINDOW - 1);
            self.seen = self.seen.split_off(&floor);
        }
    }

    /// When this origin is forgotten unless something is accepted before.
    pub(crate) fn expires_at(&self) -> Time {
        self.last_accepted.plus_millis(PUBLISH_ORIGIN_EXPIRY_MS)
    }
}

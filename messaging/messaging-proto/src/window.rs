use std::collections::BTreeSet;

use crate::time::Time;

pub const PUBLISH_WINDOW: u64 = 1024;

pub const PUBLISH_ORIGIN_EXPIRY_MS: u64 = 60_000;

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

    pub(crate) fn is_new(&self, seq: u64) -> bool {
        match self.seen.last() {
            None => true,
            Some(&highest) => {
                seq > highest || (highest - seq < PUBLISH_WINDOW && !self.seen.contains(&seq))
            }
        }
    }

    pub(crate) fn accept(&mut self, seq: u64, now: Time) {
        self.seen.insert(seq);
        self.last_accepted = now;
        if let Some(&highest) = self.seen.last() {
            let floor = highest.saturating_sub(PUBLISH_WINDOW - 1);
            self.seen = self.seen.split_off(&floor);
        }
    }

    pub(crate) fn expires_at(&self) -> Time {
        self.last_accepted.plus_millis(PUBLISH_ORIGIN_EXPIRY_MS)
    }
}

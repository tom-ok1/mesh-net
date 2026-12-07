//! Messaging timing for tests that take stations out of range.

use messaging_node::{Config, LinkConfig};

/// Messaging timing fast enough that a link out of range is noticed within a second.
pub(crate) fn fast(config: &mut LinkConfig<usize>) {
    config.protocol = Config {
        hello_interval_ms: 100,
        dead_interval_ms: 400,
        lsa_refresh_ms: 2_000,
        lsa_lifetime_ms: 6_000,
        hop_decrement_ms: 100,
        lsa_holddown_ms: 200,
        default_ttl: 16,
        ..Config::default()
    };
    config.neighbours.backoff_min_ms = 200;
    config.neighbours.backoff_max_ms = 400;
    config.neighbours.probe_max_ms = 400;
}

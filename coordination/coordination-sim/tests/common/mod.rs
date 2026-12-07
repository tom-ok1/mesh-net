//! What every scenario of coordination-sim runs with: fast timers, the seeds, the
//! task kind, and the count of what an engine handed its mesh node.

use coordination_proto::{EntityId, Purpose, TaskId, TaskKind};
use coordination_sim::{Config, CoordinationSim, SentKind};

pub(crate) type R<T = ()> = Result<T, String>;

pub(crate) const FAST: Config = Config {
    hello_interval_ms: 100,
    dead_interval_ms: 400,
    lsa_refresh_ms: 2_000,
    lsa_lifetime_ms: 6_000,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 200,
    default_ttl: 32,
    link_message_bytes: messaging_sim::LINK_MESSAGE_BYTES,
    link_publish_bytes: messaging_sim::LINK_PUBLISH_BYTES,
};
pub(crate) const SETTLE_MS: u64 = 3_000;
pub(crate) const SEEDS: std::ops::Range<u64> = 0..20;
pub(crate) const KIND: TaskKind = TaskKind::from_raw(7);
pub(crate) const LONG_MS: u64 = 3_600_000;

pub(crate) fn eid(s: &str) -> R<EntityId> {
    EntityId::new(s).map_err(|e| e.to_string())
}

/// How many requests for `purpose` node `i`'s engine handed its mesh node for task `id`.
pub(crate) fn requests_of(sim: &CoordinationSim, i: usize, id: TaskId, purpose: Purpose) -> usize {
    sim.sent(i)
        .iter()
        .filter(|s| {
            matches!(s.kind, SentKind::Request { tag, .. } if tag.task == id && tag.purpose == purpose)
        })
        .count()
}

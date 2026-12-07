//! Nodes an embedder starts over messaging-link-memory's in-memory radio, with
//! protocol and peering timing short enough for a test.

use messaging_node::{Config, LinkConfig, NodeId};

use crate::common::{MESH, issuer, records};

#[must_use]
pub fn seed(i: usize) -> [u8; 32] {
    [u8::try_from(i + 40).unwrap_or(u8::MAX); 32]
}

#[must_use]
pub fn id(i: usize) -> NodeId {
    NodeId::from_raw(u16::try_from(i + 1).unwrap_or(u16::MAX))
}

/// Node `me`, a member with the nodes of `all`, on fast timing.
#[must_use]
pub fn config(me: usize, all: &[usize]) -> LinkConfig<usize> {
    let members = all.iter().map(|i| (id(*i), seed(*i))).collect::<Vec<_>>();
    let mut config = LinkConfig::new(seed(me), MESH, issuer(), records(&members));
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
    config.neighbours.announce_interval_ms = 200;
    config.neighbours.startup_interval_ms = 50;
    config.neighbours.select_hold_ms = 0;
    config.neighbours.backoff_min_ms = 100;
    config.neighbours.backoff_max_ms = 400;
    config.neighbours.probe_max_ms = 400;
    config.neighbours.expiry_ms = 1_000;
    config
}

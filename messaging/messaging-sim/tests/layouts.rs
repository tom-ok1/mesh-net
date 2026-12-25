//! Property-based over seed and layout: nodes on one to four
//! switched segments (each node on one or two), or scattered on one radio medium,
//! settle maximal, converged and on loop-free shortest routes, and stay so through
//! random crashes, revivals, detaches, attaches and moves, delivering between every
//! pair of running nodes that has a path.
//!
//! LSAs live 20 s instead of 120 s so that the LSA of a node cut off by a crash,
//! detach or move ages out within one settle, which `check_converged` requires.

use std::collections::BTreeSet;

use messaging_proto::{Config, PeeringConfig, Topology};
use messaging_sim::{Event, MediumKind, Sim};
use messaging_wire::NodeId;
use proptest::prelude::*;

const SETTLE_MS: u64 = 45_000;
const SHORT_LIVED_LSAS: Config = Config {
    hello_interval_ms: 1_000,
    dead_interval_ms: 4_000,
    lsa_refresh_ms: 10_000,
    lsa_lifetime_ms: 20_000,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 1_000,
    default_ttl: 64,
    link_message_bytes: messaging_sim::LINK_MESSAGE_BYTES,
    link_publish_bytes: messaging_sim::LINK_PUBLISH_BYTES,
    fast_contacts: false,
};

/// Every node links to each it hears, up to the limit.
fn up_to_the_limit() -> PeeringConfig {
    PeeringConfig {
        topology: Topology::Fixed,
        ..PeeringConfig::default()
    }
}

#[derive(Debug, Clone, Copy)]
enum Op {
    Crash(usize),
    Revive,
    Detach(usize, usize),
    Attach(usize, usize),
    Move(usize, usize, usize),
}

fn op() -> impl Strategy<Value = Op> {
    let raw = (0usize..1_000, 0usize..1_000, 0usize..1_000);
    prop_oneof![
        raw.clone().prop_map(|(a, _, _)| Op::Crash(a)),
        Just(Op::Revive),
        raw.clone().prop_map(|(a, m, _)| Op::Detach(a, m)),
        raw.clone().prop_map(|(a, m, _)| Op::Attach(a, m)),
        raw.clone().prop_map(|(a, b, m)| Op::Move(a, b, m)),
    ]
}

fn settled_and_delivering(sim: &mut Sim) -> Result<(), String> {
    sim.run_for(SETTLE_MS).map_err(|e| e.to_string())?;
    sim.run_until_lsa_quiet(1_000).map_err(|e| e.to_string())?;
    sim.check_links_maximal().map_err(|e| e.to_string())?;
    sim.check_converged().map_err(|e| e.to_string())?;
    sim.check_routes().map_err(|e| e.to_string())?;
    let components = sim.components();
    let mut expected = Vec::new();
    for component in &components {
        for &from in component {
            for &to in component.iter().filter(|to| **to != from) {
                let payload = format!("{from}->{to} at {:?}", sim.now()).into_bytes();
                sim.notify(from, to, None, &payload)
                    .map_err(|e| e.to_string())?;
                expected.push((from, to, payload));
            }
        }
    }
    sim.run_for(2_000).map_err(|e| e.to_string())?;
    for (from, to, payload) in expected {
        let src = sim.id(from);
        if !delivered(sim, to)
            .iter()
            .any(|(s, p)| Some(*s) == src && *p == payload)
        {
            return Err(format!("{from} -> {to} not delivered at {:?}", sim.now()));
        }
    }
    Ok(())
}

fn apply(sim: &mut Sim, op: Op, media: usize, radio: bool) -> Result<(), String> {
    let n = sim.len();
    match op {
        Op::Crash(a) => sim.crash(a % n),
        Op::Revive => {
            if let Some(dead) = (0..n).find(|i| !sim.is_running(*i)) {
                sim.revive(dead).map_err(|e| e.to_string())?;
            }
        }
        Op::Detach(a, m) => sim.detach(a % n, m % media),
        Op::Attach(a, m) => sim.attach(a % n, m % media),
        Op::Move(a, b, _) if radio => {
            let (a, b) = (a % n, b % n);
            let in_range = sim.hears(0, a, b);
            sim.set_in_range(0, a, b, !in_range);
        }
        Op::Move(a, _, m) => {
            let a = a % n;
            let from = (0..media).find(|x| sim.is_attached(a, *x));
            let to = m % media;
            if let Some(from) = from {
                sim.detach(a, from);
            }
            sim.attach(a, to);
        }
    }
    Ok(())
}

fn run(mut sim: Sim, ops: &[Op], media: usize, radio: bool) -> Result<(), String> {
    settled_and_delivering(&mut sim).map_err(|e| format!("after start: {e}"))?;
    for (k, op) in ops.iter().enumerate() {
        apply(&mut sim, *op, media, radio)?;
        settled_and_delivering(&mut sim).map_err(|e| format!("after op {k} {op:?}: {e}"))?;
    }
    Ok(())
}

fn switched(
    seed: u64,
    n: usize,
    segments: usize,
    homes: &[(usize, Option<usize>)],
) -> Result<Sim, String> {
    let mut sim = Sim::with_peering(seed, n, SHORT_LIVED_LSAS, up_to_the_limit())
        .map_err(|e| e.to_string())?;
    for _ in 0..segments {
        sim.add_medium(MediumKind::Switched);
    }
    for (i, (first, second)) in homes.iter().take(n).enumerate() {
        sim.attach(i, first % segments);
        if let Some(second) = second {
            sim.attach(i, second % segments);
        }
    }
    Ok(sim)
}

fn radio(seed: u64, n: usize, in_range: &BTreeSet<(usize, usize)>) -> Result<Sim, String> {
    let mut sim = Sim::with_peering(seed, n, SHORT_LIVED_LSAS, up_to_the_limit())
        .map_err(|e| e.to_string())?;
    let air = sim.add_medium(MediumKind::Radio);
    for i in 0..n {
        sim.attach(i, air);
    }
    for &(a, b) in in_range {
        sim.set_in_range(air, a % n, b % n, true);
    }
    Ok(sim)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    #[test]
    fn nodes_on_up_to_four_switched_segments_stay_maximal_converged_and_delivering(
        seed in any::<u64>(),
        n in 6usize..=30,
        segments in 1usize..=4,
        homes in proptest::collection::vec((0usize..4, proptest::option::of(0usize..4)), 30),
        ops in proptest::collection::vec(op(), 1..=6),
    ) {
        let sim = switched(seed, n, segments, &homes).map_err(TestCaseError::fail)?;
        run(sim, &ops, segments, false).map_err(TestCaseError::fail)?;
    }

    #[test]
    fn nodes_scattered_on_one_radio_medium_stay_maximal_converged_and_delivering(
        seed in any::<u64>(),
        n in 6usize..=30,
        in_range in proptest::collection::btree_set((0usize..30, 0usize..30), 5..=120),
        ops in proptest::collection::vec(op(), 1..=6),
    ) {
        let sim = radio(seed, n, &in_range).map_err(TestCaseError::fail)?;
        run(sim, &ops, 1, true).map_err(TestCaseError::fail)?;
    }
}

/// Payloads node `i` was handed as notifications that name no channel, with their
/// claimed sender.
fn delivered(sim: &Sim, i: usize) -> Vec<(NodeId, Vec<u8>)> {
    sim.events(i)
        .iter()
        .filter_map(|(_, e)| match e {
            Event::Notification {
                claimed,
                channel: None,
                payload,
            } => Some((*claimed, payload.clone())),
            _ => None,
        })
        .collect()
}

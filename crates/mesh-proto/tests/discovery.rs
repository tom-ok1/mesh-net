//! Discovery rules of docs/adr/0004-predefined-node-autoconnect.md, checked by feeding
//! one Discovery hand-made announcements and inspecting what it emits.

use std::collections::BTreeSet;

use mesh_identity::{NodeKey, TrustedKeys};
use mesh_proto::{Discovery, DiscoveryConfig, DiscoveryOutput, Time, link_targets};
use mesh_wire::{AddrList, Announce, NodeId};
use proptest::prelude::*;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const CONFIG: DiscoveryConfig = DiscoveryConfig {
    announce_interval_ms: 2_000,
    startup_announces: 0,
    startup_interval_ms: 250,
    expiry_ms: 30_000,
    backoff_min_ms: 500,
    backoff_max_ms: 4_000,
    select_hold_ms: 0,
};

fn key(seed: u8) -> NodeKey {
    NodeKey::from_seed([seed; 32])
}

fn addrs(tag: &str) -> TestResult<AddrList> {
    Ok(AddrList::new([tag.as_bytes().to_vec()])?)
}

fn trusted(seeds: &[u8]) -> TestResult<TrustedKeys> {
    Ok(TrustedKeys::new(seeds.iter().map(|s| key(*s).node_id()))?)
}

fn two_seeds_low_first() -> (u8, u8) {
    if key(1).node_id() < key(2).node_id() {
        (1, 2)
    } else {
        (2, 1)
    }
}

fn discovery(seed: u8, trust: &[u8]) -> TestResult<Discovery> {
    let mut d = Discovery::new(
        key(seed),
        trusted(trust)?,
        CONFIG,
        addrs(&format!("addr-{seed}"))?,
        1_000,
        u64::from(seed),
        Time::ZERO,
    )?;
    drain(&mut d);
    Ok(d)
}

fn announcement(seed: u8, seq: u64, tag: &str) -> TestResult<Vec<u8>> {
    Ok(key(seed)
        .sign_announce(seq, addrs(tag)?)
        .as_announce()
        .encode())
}

fn drain(d: &mut Discovery) -> Vec<DiscoveryOutput> {
    std::iter::from_fn(|| d.poll_output()).collect()
}

fn dials(outputs: &[DiscoveryOutput]) -> Vec<(NodeId, AddrList)> {
    outputs
        .iter()
        .filter_map(|o| match o {
            DiscoveryOutput::Dial { peer, addrs } => Some((*peer, addrs.clone())),
            DiscoveryOutput::Announce { .. } | DiscoveryOutput::Close { .. } => None,
        })
        .collect()
}

#[test]
fn first_announcement_is_sent_at_start_and_verifies() -> TestResult {
    let mut d = Discovery::new(
        key(1),
        trusted(&[1])?,
        CONFIG,
        addrs("here")?,
        1_000,
        0,
        Time::ZERO,
    )?;
    let outputs = drain(&mut d);
    let [DiscoveryOutput::Announce { bytes }] = outputs.as_slice() else {
        return Err(format!("expected one announcement, got {outputs:?}").into());
    };
    let verified = trusted(&[1])?.verify_announce(Announce::decode(bytes)?)?;
    assert_eq!(verified.body().addrs, addrs("here")?);
    assert!(verified.body().seq > 1_000);
    Ok(())
}

#[test]
fn lower_id_dials_the_higher_at_its_signed_addresses_and_the_higher_never_dials() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut lower = discovery(low, &[1, 2])?;
    let mut higher = discovery(high, &[1, 2])?;

    lower.receive(Time::ZERO, &announcement(high, 5, "where-high-is")?);
    higher.receive(Time::ZERO, &announcement(low, 5, "where-low-is")?);

    assert_eq!(
        dials(&drain(&mut lower)),
        vec![(key(high).node_id(), addrs("where-high-is")?)]
    );
    assert_eq!(dials(&drain(&mut higher)), vec![]);
    Ok(())
}

#[test]
fn announcement_with_altered_addresses_is_ignored() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut lower = discovery(low, &[1, 2])?;
    let mut forged = Announce::decode(&announcement(high, 5, "real")?)?;
    forged.body.addrs = addrs("attacker")?;
    lower.receive(Time::ZERO, &forged.encode());
    assert_eq!(drain(&mut lower), vec![]);
    assert_eq!(lower.known().count(), 0);
    Ok(())
}

#[test]
fn untrusted_own_and_garbage_announcements_are_ignored() -> TestResult {
    let mut d = discovery(1, &[1, 2])?;
    d.receive(Time::ZERO, &announcement(3, 5, "stranger")?);
    d.receive(Time::ZERO, &announcement(1, 5, "myself")?);
    d.receive(Time::ZERO, b"not an announcement");
    assert_eq!(drain(&mut d), vec![]);
    assert_eq!(d.known().count(), 0);
    Ok(())
}

#[test]
fn stale_seq_is_dropped_and_a_restart_with_a_higher_start_seq_is_accepted() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = key(high).node_id();
    let mut d = discovery(low, &[1, 2])?;
    d.receive(Time::ZERO, &announcement(high, 10, "first")?);
    assert_eq!(dials(&drain(&mut d)), vec![(peer, addrs("first")?)]);
    d.dial_failed(Time::ZERO, peer);

    d.receive(Time::from_millis(200), &announcement(high, 10, "replayed")?);
    d.receive(Time::from_millis(400), &announcement(high, 9, "older")?);
    assert_eq!(
        drain(&mut d),
        vec![],
        "a stale announcement triggered a dial"
    );

    d.receive(
        Time::from_millis(600),
        &announcement(high, 50_000, "restarted")?,
    );
    assert_eq!(dials(&drain(&mut d)), vec![(peer, addrs("restarted")?)]);
    Ok(())
}

#[test]
fn failed_dials_back_off_with_jitter_up_to_the_limit_and_a_link_resets_it() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = key(high).node_id();
    let mut d = discovery(low, &[1, 2])?;
    let mut now = Time::ZERO;
    d.receive(now, &announcement(high, 1, "a")?);
    drain(&mut d);

    let mut base = CONFIG.backoff_min_ms;
    for _ in 0..6 {
        d.dial_failed(now, peer);
        let failed_at = now;
        let redialed_at = loop {
            now = d.poll_timeout();
            d.handle_timeout(now);
            if !dials(&drain(&mut d)).is_empty() {
                break now;
            }
            assert!(
                now.millis_since(failed_at) < base,
                "no re-dial within {base} ms"
            );
        };
        let wait = redialed_at.millis_since(failed_at);
        assert!(
            (base / 2..base).contains(&wait),
            "re-dialed after {wait} ms with base {base}"
        );
        base = (base * 2).min(CONFIG.backoff_max_ms);
    }

    d.dial_succeeded(now, peer);
    d.link_down(now, peer);
    assert_eq!(
        dials(&drain(&mut d)).len(),
        1,
        "lost link not re-dialed at once"
    );
    d.dial_failed(now, peer);
    assert!(d.poll_timeout().millis_since(now) < CONFIG.backoff_min_ms);
    Ok(())
}

#[test]
fn an_announcement_after_a_failed_dial_retries_once_without_waiting() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = key(high).node_id();
    let mut d = discovery(low, &[1, 2])?;
    d.receive(Time::ZERO, &announcement(high, 1, "a")?);
    drain(&mut d);
    for _ in 0..4 {
        d.dial_failed(Time::ZERO, peer);
    }
    d.receive(Time::from_millis(200), &announcement(high, 2, "a")?);
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    d.receive(Time::from_millis(400), &announcement(high, 3, "a")?);
    assert_eq!(
        dials(&drain(&mut d)).len(),
        0,
        "retried twice for one failure"
    );
    Ok(())
}

#[test]
fn no_dial_while_a_link_to_the_peer_is_up() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = key(high).node_id();
    let mut d = discovery(low, &[1, 2])?;
    d.link_up(Time::ZERO, peer);
    d.receive(Time::ZERO, &announcement(high, 1, "a")?);
    assert_eq!(dials(&drain(&mut d)), vec![]);
    Ok(())
}

#[test]
fn announcements_repeat_at_the_jittered_interval_with_rising_seq() -> TestResult {
    let mut d = Discovery::new(
        key(1),
        trusted(&[1])?,
        CONFIG,
        addrs("x")?,
        7,
        3,
        Time::ZERO,
    )?;
    let mut last_seq = 0;
    let mut now = Time::ZERO;
    for _ in 0..5 {
        for output in drain(&mut d) {
            if let DiscoveryOutput::Announce { bytes } = output {
                let seq = Announce::decode(&bytes)?.body.seq;
                assert!(seq > last_seq);
                last_seq = seq;
            }
        }
        let next = d.poll_timeout();
        let wait = next.millis_since(now);
        assert!(
            (CONFIG.announce_interval_ms / 2..CONFIG.announce_interval_ms).contains(&wait),
            "announced after {wait} ms"
        );
        now = next;
        d.handle_timeout(now);
    }
    Ok(())
}

fn closes(outputs: &[DiscoveryOutput]) -> Vec<NodeId> {
    outputs
        .iter()
        .filter_map(|o| match o {
            DiscoveryOutput::Close { peer } => Some(*peer),
            DiscoveryOutput::Announce { .. } | DiscoveryOutput::Dial { .. } => None,
        })
        .collect()
}

const HELD: DiscoveryConfig = DiscoveryConfig {
    select_hold_ms: 1_000,
    ..CONFIG
};

fn held_discovery(seed: u8, trust: &[u8]) -> TestResult<Discovery> {
    let mut d = Discovery::new(
        key(seed),
        trusted(trust)?,
        HELD,
        addrs(&format!("addr-{seed}"))?,
        1_000,
        u64::from(seed),
        Time::ZERO,
    )?;
    drain(&mut d);
    Ok(d)
}

#[test]
fn a_newly_chosen_peer_is_dialed_only_after_the_hold() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = held_discovery(low, &[1, 2])?;
    d.receive(Time::ZERO, &announcement(high, 1, "a")?);
    assert_eq!(dials(&drain(&mut d)), vec![]);
    let almost = Time::from_millis(HELD.select_hold_ms - 1);
    d.handle_timeout(almost);
    assert_eq!(dials(&drain(&mut d)), vec![]);
    let due = Time::from_millis(HELD.select_hold_ms);
    assert!(d.poll_timeout() <= due);
    d.handle_timeout(due);
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    Ok(())
}

const CROWD: u8 = 40;

fn a_pair_that_a_crowd_unchooses() -> Option<(u8, u8)> {
    let everyone: BTreeSet<NodeId> = (1..=CROWD).map(|s| key(s).node_id()).collect();
    for me in 1..=CROWD {
        for peer in 1..=CROWD {
            let (me_id, peer_id) = (key(me).node_id(), key(peer).node_id());
            if me_id < peer_id && !link_targets(me_id, &everyone).contains(&peer_id) {
                return Some((me, peer));
            }
        }
    }
    None
}

#[test]
fn a_dialed_link_to_a_peer_no_longer_chosen_is_closed_after_the_hold() -> TestResult {
    let (me, peer) = a_pair_that_a_crowd_unchooses().ok_or("no such pair")?;
    let crowd: Vec<u8> = (1..=CROWD).collect();
    let peer_id = key(peer).node_id();
    let mut d = held_discovery(me, &crowd)?;
    d.receive(Time::ZERO, &announcement(peer, 1, "peer")?);
    let t = Time::from_millis(HELD.select_hold_ms);
    d.handle_timeout(t);
    assert_eq!(dials(&drain(&mut d)), vec![(peer_id, addrs("peer")?)]);
    d.dial_succeeded(t, peer_id);

    for other in crowd.iter().filter(|s| **s != me && **s != peer) {
        d.receive(t, &announcement(*other, 1, "other")?);
    }
    drain(&mut d);
    d.handle_timeout(t.plus_millis(HELD.select_hold_ms - 1));
    assert_eq!(closes(&drain(&mut d)), vec![], "closed before the hold");
    d.handle_timeout(t.plus_millis(HELD.select_hold_ms));
    assert_eq!(closes(&drain(&mut d)), vec![peer_id]);
    Ok(())
}

#[test]
fn an_inbound_link_from_an_unchosen_peer_is_never_closed() -> TestResult {
    let (me, peer) = a_pair_that_a_crowd_unchooses().ok_or("no such pair")?;
    let crowd: Vec<u8> = (1..=CROWD).collect();
    let mut d = held_discovery(me, &crowd)?;
    d.link_up(Time::ZERO, key(peer).node_id());
    for other in crowd.iter().filter(|s| **s != me) {
        d.receive(Time::ZERO, &announcement(*other, 1, "other")?);
    }
    d.handle_timeout(Time::from_millis(5 * HELD.select_hold_ms));
    assert_eq!(closes(&drain(&mut d)), vec![]);
    Ok(())
}

#[test]
fn a_dial_that_completes_after_the_peer_was_unchosen_is_closed() -> TestResult {
    let (me, peer) = a_pair_that_a_crowd_unchooses().ok_or("no such pair")?;
    let crowd: Vec<u8> = (1..=CROWD).collect();
    let peer_id = key(peer).node_id();
    let mut d = discovery(me, &crowd)?;
    d.receive(Time::ZERO, &announcement(peer, 1, "peer")?);
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    for other in crowd.iter().filter(|s| **s != me && **s != peer) {
        d.receive(Time::ZERO, &announcement(*other, 1, "other")?);
    }
    drain(&mut d);
    d.dial_succeeded(Time::ZERO, peer_id);
    d.handle_timeout(Time::ZERO);
    assert_eq!(closes(&drain(&mut d)), vec![peer_id]);
    Ok(())
}

proptest! {
    #[test]
    fn link_targets_are_symmetric_connected_and_sparse(
        ids in proptest::collection::btree_set(any::<[u8; 32]>(), 1..120)
    ) {
        let ring: BTreeSet<NodeId> = ids.into_iter().map(NodeId::from_bytes).collect();
        let n = ring.len();
        let targets: Vec<(NodeId, BTreeSet<NodeId>)> =
            ring.iter().map(|me| (*me, link_targets(*me, &ring))).collect();
        let log2 = usize::try_from(usize::BITS - n.leading_zeros()).unwrap();
        let total: usize = targets.iter().map(|(_, t)| t.len()).sum();
        prop_assert!(total <= n * 3 * log2.max(1), "{} links for n={}", total / 2, n);
        for (me, mine) in &targets {
            prop_assert!(!mine.contains(me));
            for peer in mine {
                let theirs = &targets.iter().find(|(id, _)| id == peer).unwrap().1;
                prop_assert!(theirs.contains(me), "asymmetric pair");
            }
        }
        let mut seen = BTreeSet::from([*ring.iter().next().unwrap()]);
        let mut frontier: Vec<NodeId> = seen.iter().copied().collect();
        while let Some(at) = frontier.pop() {
            for peer in &targets.iter().find(|(id, _)| *id == at).unwrap().1 {
                if seen.insert(*peer) {
                    frontier.push(*peer);
                }
            }
        }
        prop_assert_eq!(seen.len(), n);
    }
}

fn brute_fingers(of: NodeId, ring: &BTreeSet<NodeId>) -> BTreeSet<NodeId> {
    let mut out = BTreeSet::new();
    for bit in 0..256usize {
        let mut point = *of.as_bytes();
        let mut carry = 1u16 << (bit % 8);
        for byte in point.iter_mut().rev().skip(bit / 8) {
            let sum = u16::from(*byte) + carry;
            let [low, high] = sum.to_le_bytes();
            *byte = low;
            carry = u16::from(high);
        }
        let point = NodeId::from_bytes(point);
        let successor = ring.range(point..).next().or_else(|| ring.iter().next());
        if let Some(peer) = successor.filter(|peer| **peer != of) {
            out.insert(*peer);
        }
    }
    out
}

proptest! {
    #[test]
    fn link_targets_match_the_finger_definition(
        ids in proptest::collection::btree_set(any::<[u8; 32]>(), 1..40),
        clustered in any::<bool>(),
    ) {
        let ring: BTreeSet<NodeId> = ids
            .into_iter()
            .map(|mut b| {
                if clustered {
                    b[..30].fill(0x77);
                }
                NodeId::from_bytes(b)
            })
            .collect();
        for me in &ring {
            let mut expected = brute_fingers(*me, &ring);
            expected.extend(ring.iter().filter(|p| brute_fingers(**p, &ring).contains(me)));
            expected.remove(me);
            prop_assert_eq!(link_targets(*me, &ring), expected);
        }
    }
}

#[test]
fn hearing_an_unlinked_chosen_peer_brings_the_next_announcement_forward() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut higher = discovery(high, &[1, 2])?;
    let t = Time::from_millis(100);
    higher.handle_timeout(t);
    drain(&mut higher);
    assert!(higher.poll_timeout().millis_since(t) >= CONFIG.announce_interval_ms / 2 - 100);

    higher.receive(t, &announcement(low, 1, "low")?);
    let soon = higher.poll_timeout();
    assert!(
        soon.millis_since(t) < CONFIG.startup_interval_ms,
        "next announcement still {} ms away",
        soon.millis_since(t)
    );
    higher.handle_timeout(soon);
    let announced = drain(&mut higher)
        .iter()
        .any(|o| matches!(o, DiscoveryOutput::Announce { .. }));
    assert!(announced);

    let mut linked = discovery(high, &[1, 2])?;
    linked.handle_timeout(t);
    drain(&mut linked);
    linked.link_up(t, key(low).node_id());
    linked.receive(t, &announcement(low, 1, "low")?);
    assert!(
        linked.poll_timeout().millis_since(t) >= CONFIG.announce_interval_ms / 2 - 100,
        "announced early for a peer it is already linked to"
    );
    Ok(())
}

#[test]
fn early_announcements_are_limited_to_one_per_interval() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut higher = discovery(high, &[1, 2])?;
    let mut now = Time::from_millis(100);
    higher.handle_timeout(now);
    drain(&mut higher);
    let mut announcements = 0;
    for seq in 1..=40 {
        higher.receive(now, &announcement(low, seq, "unreachable")?);
        now = now.plus_millis(100);
        higher.handle_timeout(now);
        announcements += drain(&mut higher)
            .iter()
            .filter(|o| matches!(o, DiscoveryOutput::Announce { .. }))
            .count();
    }
    let elapsed_intervals = 4_000 / CONFIG.announce_interval_ms;
    assert!(
        announcements <= 2 * usize::try_from(elapsed_intervals)? + 1,
        "{announcements} announcements in 4 s"
    );
    Ok(())
}

#[test]
fn a_replayed_announcement_never_readmits_a_forgotten_node() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = discovery(low, &[1, 2])?;
    let captured = announcement(high, 5_000, "genuine")?;
    d.receive(Time::ZERO, &captured);
    drain(&mut d);
    let mut now = Time::ZERO;
    for _ in 0..3 {
        now = now.plus_millis(CONFIG.expiry_ms);
        d.handle_timeout(now);
        assert_eq!(d.known().count(), 0, "silent node not forgotten");
        d.receive(now, &captured);
        assert_eq!(d.known().count(), 0, "replay readmitted a silent node");
        drain(&mut d);
    }
    d.receive(now, &announcement(high, 5_001, "restarted")?);
    assert_eq!(
        d.known().count(),
        1,
        "a genuinely newer announcement was refused"
    );
    Ok(())
}

#[test]
fn an_inbound_link_during_a_dial_does_not_allow_a_second_dial() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = key(high).node_id();
    let mut d = discovery(low, &[1, 2])?;
    d.receive(Time::ZERO, &announcement(high, 10, "high")?);
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    d.link_up(Time::from_millis(1), peer);
    d.link_down(Time::from_millis(2), peer);
    assert_eq!(
        dials(&drain(&mut d)),
        vec![],
        "second dial while the first runs"
    );
    d.dial_succeeded(Time::from_millis(3), peer);
    d.link_down(Time::from_millis(4), peer);
    assert_eq!(
        dials(&drain(&mut d)).len(),
        1,
        "lost dialed link not re-dialed"
    );
    Ok(())
}

#[test]
fn a_flood_of_forged_announcements_costs_few_signature_checks() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = discovery(low, &[1, 2])?;
    let mut forged = Announce::decode(&announcement(high, mesh_proto::MAX_SEQ, "x")?)?;
    forged.body.addrs = addrs("y")?;
    let forged = forged.encode();
    let mut over = Announce::decode(&announcement(high, u64::MAX, "x")?)?;
    over.body.addrs = addrs("y")?;
    let over = over.encode();
    let before = d.signature_checks();
    let mut now = Time::ZERO;
    for _ in 0..1_000 {
        d.receive(now, &forged);
        d.receive(now, &over);
        now = now.plus_millis(1);
    }
    let checks = d.signature_checks() - before;
    let per_gap = 1_000 / (CONFIG.startup_interval_ms / 2) + 1;
    assert!(
        checks <= per_gap,
        "{checks} signature checks for 2000 forged datagrams in 1 s"
    );
    assert_eq!(d.known().count(), 0);
    Ok(())
}

#[test]
fn a_start_seq_without_headroom_is_refused_and_seqs_above_the_ceiling_are_dropped() -> TestResult {
    let refused = Discovery::new(
        key(1),
        trusted(&[1])?,
        CONFIG,
        addrs("x")?,
        u64::MAX - 1,
        0,
        Time::ZERO,
    );
    assert!(refused.is_err());
    let (low, high) = two_seeds_low_first();
    let mut d = discovery(low, &[1, 2])?;
    let before = d.signature_checks();
    d.receive(
        Time::ZERO,
        &announcement(high, mesh_proto::MAX_SEQ + 1, "x")?,
    );
    assert_eq!(d.known().count(), 0);
    assert_eq!(
        d.signature_checks(),
        before,
        "verified a seq above the ceiling"
    );
    Ok(())
}

#[test]
fn a_linked_peer_is_not_forgotten_while_the_link_is_up() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = key(high).node_id();
    let mut d = discovery(low, &[1, 2])?;
    d.receive(Time::ZERO, &announcement(high, 10, "high")?);
    drain(&mut d);
    d.dial_succeeded(Time::ZERO, peer);
    let later = Time::from_millis(3 * CONFIG.expiry_ms);
    d.handle_timeout(later);
    assert_eq!(closes(&drain(&mut d)), vec![], "closed a link that is up");
    assert_eq!(d.known().count(), 1);
    assert!(
        d.poll_timeout() > later,
        "a linked peer keeps the timer due"
    );

    d.link_down(later, peer);
    d.handle_timeout(later.plus_millis(CONFIG.expiry_ms - 1));
    assert_eq!(
        d.known().count(),
        1,
        "forgotten before a full expiry after the link went down"
    );
    d.handle_timeout(later.plus_millis(CONFIG.expiry_ms));
    assert_eq!(d.known().count(), 0);
    Ok(())
}

// Sequence numbers that heal from copies held by peers (docs/adr/0006).

fn announces(outputs: &[DiscoveryOutput]) -> Vec<Vec<u8>> {
    outputs
        .iter()
        .filter_map(|o| match o {
            DiscoveryOutput::Announce { bytes } => Some(bytes.clone()),
            DiscoveryOutput::Dial { .. } | DiscoveryOutput::Close { .. } => None,
        })
        .collect()
}

fn announces_of(outputs: &[DiscoveryOutput], seed: u8) -> Vec<Vec<u8>> {
    let origin = key(seed).node_id();
    announces(outputs)
        .into_iter()
        .filter(|bytes| Announce::decode(bytes).is_ok_and(|a| a.body.origin == origin))
        .collect()
}

fn own_seqs(outputs: &[DiscoveryOutput]) -> TestResult<Vec<u64>> {
    announces(outputs)
        .iter()
        .map(|bytes| Ok(Announce::decode(bytes)?.body.seq))
        .collect()
}

fn run(d: &mut Discovery, from: Time, to: Time, step_ms: u64) -> Vec<DiscoveryOutput> {
    let mut outputs = Vec::new();
    let mut now = from;
    while now <= to {
        d.handle_timeout(now);
        outputs.extend(drain(d));
        now = now.plus_millis(step_ms);
    }
    outputs
}

#[test]
fn a_peer_gives_back_the_copy_it_holds_when_an_origin_announces_below_it() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = discovery(low, &[1, 2])?;
    let held = announcement(high, 5_000, "before-restart")?;
    d.receive(Time::ZERO, &held);
    drain(&mut d);

    let stale_at = Time::from_millis(100);
    d.receive(stale_at, &announcement(high, 10, "after-restart")?);
    let half = stale_at.plus_millis(CONFIG.startup_interval_ms / 2 - 1);
    assert_eq!(
        announces_of(&run(&mut d, stale_at, half, 1), high),
        Vec::<Vec<u8>>::new(),
        "gave the copy back before half a startup interval"
    );
    let due = stale_at.plus_millis(CONFIG.startup_interval_ms);
    let given_back = announces_of(&run(&mut d, half, due, 1), high);
    assert_eq!(given_back, vec![held]);
    Ok(())
}

#[test]
fn a_copy_with_the_held_seq_but_other_bytes_is_answered_too() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = discovery(low, &[1, 2])?;
    let held = announcement(high, 5_000, "before-restore")?;
    d.receive(Time::ZERO, &held);
    drain(&mut d);
    d.receive(
        Time::from_millis(100),
        &announcement(high, 5_000, "restored-vm")?,
    );
    let out = run(&mut d, Time::from_millis(100), Time::from_millis(400), 10);
    assert_eq!(announces_of(&out, high), vec![held]);
    Ok(())
}

#[test]
fn an_identical_copy_heard_first_cancels_giving_it_back() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = discovery(low, &[1, 2])?;
    let held = announcement(high, 5_000, "x")?;
    d.receive(Time::ZERO, &held);
    drain(&mut d);
    d.receive(Time::from_millis(100), &announcement(high, 10, "y")?);
    d.receive(Time::from_millis(110), &held);
    let out = run(&mut d, Time::from_millis(110), Time::from_millis(1_000), 10);
    assert_eq!(announces_of(&out, high), Vec::<Vec<u8>>::new());
    Ok(())
}

#[test]
fn copies_are_given_back_at_most_once_per_origin_per_announce_interval() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = discovery(low, &[1, 2])?;
    let held = announcement(high, 5_000, "x")?;
    d.receive(Time::ZERO, &held);
    drain(&mut d);
    let stale = announcement(high, 10, "replayed")?;
    let mut given_back = 0;
    let mut now = Time::ZERO;
    let span_ms = 3 * CONFIG.announce_interval_ms;
    while now.millis_since(Time::ZERO) < span_ms {
        d.receive(now, &stale);
        d.handle_timeout(now);
        given_back += announces(&drain(&mut d))
            .iter()
            .filter(|b| **b == held)
            .count();
        now = now.plus_millis(10);
    }
    assert!(
        given_back <= 3,
        "{given_back} copies given back in three intervals"
    );
    assert!(given_back >= 2, "only {given_back} copies given back");
    Ok(())
}

#[test]
fn an_origin_that_hears_its_own_higher_copy_announces_one_above_it_within_a_startup_interval()
-> TestResult {
    let mut d = discovery(1, &[1, 2])?;
    let heard = Time::from_millis(10);
    d.receive(heard, &announcement(1, 5_000, "old-run")?);
    let settle = heard.plus_millis(CONFIG.startup_interval_ms);
    let early = run(&mut d, heard, settle, 1);
    assert_eq!(own_seqs(&early)?, vec![5_001]);
    Ok(())
}

#[test]
fn an_origin_that_hears_its_seq_with_other_addresses_announces_one_above_it() -> TestResult {
    let mut d = discovery(1, &[1, 2])?;
    let current = 1_001;
    let heard = Time::from_millis(10);
    d.receive(heard, &announcement(1, current, "restored-vm")?);
    let settle = heard.plus_millis(CONFIG.startup_interval_ms);
    assert_eq!(own_seqs(&run(&mut d, heard, settle, 1))?, vec![current + 1]);
    Ok(())
}

#[test]
fn own_current_forged_and_over_ceiling_copies_change_nothing() -> TestResult {
    let mut d = discovery(1, &[1, 2])?;
    let now = Time::from_millis(10);
    d.receive(now, &announcement(1, 1_001, "addr-1")?);
    d.receive(now.plus_millis(200), &announcement(1, 500, "older")?);
    let mut forged = Announce::decode(&announcement(1, 9_000, "x")?)?;
    forged.body.addrs = addrs("forged")?;
    d.receive(now.plus_millis(400), &forged.encode());
    d.receive(
        now.plus_millis(600),
        &announcement(1, mesh_proto::MAX_SEQ + 1, "x")?,
    );
    assert_eq!(drain(&mut d), vec![]);
    let regular = run(
        &mut d,
        now,
        Time::from_millis(CONFIG.announce_interval_ms),
        10,
    );
    assert_eq!(own_seqs(&regular)?, vec![1_002]);
    Ok(())
}

#[test]
fn repeated_jumps_announce_at_once_at_most_once_per_announce_interval() -> TestResult {
    let mut d = discovery(1, &[1, 2])?;
    let mut now = Time::from_millis(10);
    let mut seq = 5_000;
    let mut announced = 0;
    let span_ms = 3 * CONFIG.announce_interval_ms;
    while now.millis_since(Time::ZERO) < span_ms {
        d.receive(now, &announcement(1, seq, "twin")?);
        d.handle_timeout(now);
        announced += announces(&drain(&mut d)).len();
        seq += 10;
        now = now.plus_millis(CONFIG.startup_interval_ms);
    }
    let intervals = usize::try_from(span_ms / CONFIG.announce_interval_ms)?;
    assert!(
        announced <= 2 * intervals + 1,
        "{announced} announcements in {intervals} intervals while jumping"
    );
    Ok(())
}

#[test]
fn a_restart_below_the_held_seq_is_readmitted_through_the_copy() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut peer = discovery(low, &[1, 2])?;
    peer.receive(Time::ZERO, &announcement(high, 5_000, "before")?);
    drain(&mut peer);
    peer.dial_failed(Time::ZERO, key(high).node_id());

    let mut restarted = Discovery::new(
        key(high),
        trusted(&[1, 2])?,
        CONFIG,
        addrs("after")?,
        10,
        7,
        Time::from_millis(100),
    )?;
    let mut now = Time::from_millis(100);
    let mut dialed = Vec::new();
    while now.millis_since(Time::ZERO) < 2 * CONFIG.announce_interval_ms {
        for bytes in announces(&drain(&mut restarted)) {
            peer.receive(now, &bytes);
        }
        let out = drain(&mut peer);
        for (to, at) in dials(&out) {
            peer.dial_failed(now, to);
            dialed.push((to, at));
        }
        for bytes in announces(&out) {
            restarted.receive(now, &bytes);
        }
        restarted.handle_timeout(now);
        peer.handle_timeout(now);
        now = now.plus_millis(10);
    }
    assert!(
        dialed.contains(&(key(high).node_id(), addrs("after")?)),
        "the restarted node was never dialed at its new address: {dialed:?}"
    );
    Ok(())
}

fn seeds_by_id(seeds: [u8; 3]) -> [u8; 3] {
    let mut sorted = seeds;
    sorted.sort_by_key(|s| key(*s).node_id());
    sorted
}

#[test]
fn two_holders_at_different_seqs_are_both_overtaken_within_two_startup_intervals() -> TestResult {
    let [p2_seed, p1_seed, r_seed] = seeds_by_id([1, 2, 3]);
    let r_id = key(r_seed).node_id();
    for rng in 0..40 {
        let mut p1 = Discovery::new(
            key(p1_seed),
            trusted(&[1, 2, 3])?,
            CONFIG,
            addrs("p1")?,
            1_000,
            rng,
            Time::ZERO,
        )?;
        let mut p2 = Discovery::new(
            key(p2_seed),
            trusted(&[1, 2, 3])?,
            CONFIG,
            addrs("p2")?,
            1_000,
            rng + 100,
            Time::ZERO,
        )?;
        p1.receive(Time::ZERO, &announcement(r_seed, 5_000, "before")?);
        p2.receive(Time::ZERO, &announcement(r_seed, 5_010, "before")?);
        let start = Time::from_millis(100);
        let r = Discovery::new(
            key(r_seed),
            trusted(&[1, 2, 3])?,
            CONFIG,
            addrs("after")?,
            10,
            rng + 200,
            start,
        )?;
        let mut nodes = [p1, p2, r];
        let mut now = start;
        let mut p2_has_new_addrs = false;
        while now.millis_since(start) <= 2 * CONFIG.startup_interval_ms + 10 && !p2_has_new_addrs {
            for node in &mut nodes {
                node.handle_timeout(now);
            }
            let mut sent = Vec::new();
            for (i, node) in nodes.iter_mut().enumerate() {
                for output in drain(node) {
                    match output {
                        DiscoveryOutput::Announce { bytes } => sent.push((i, bytes)),
                        DiscoveryOutput::Dial { peer, addrs: at } if peer == r_id && i == 1 => {
                            p2_has_new_addrs |= at == addrs("after")?;
                            node.dial_failed(now, peer);
                        }
                        DiscoveryOutput::Dial { peer, .. } => node.dial_failed(now, peer),
                        DiscoveryOutput::Close { .. } => {}
                    }
                }
            }
            for (from, bytes) in sent {
                for (to, node) in nodes.iter_mut().enumerate() {
                    if to != from {
                        node.receive(now, &bytes);
                    }
                }
            }
            now = now.plus_millis(1);
        }
        assert!(
            p2_has_new_addrs,
            "rng {rng}: the holder of the higher copy still dials the old address"
        );
    }
    Ok(())
}

#[test]
fn accepting_a_newer_announcement_cancels_giving_the_copy_back() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = discovery(low, &[1, 2])?;
    d.receive(Time::ZERO, &announcement(high, 5_000, "x")?);
    drain(&mut d);
    d.receive(Time::from_millis(100), &announcement(high, 10, "y")?);
    d.receive(Time::from_millis(130), &announcement(high, 5_001, "z")?);
    let out = run(&mut d, Time::from_millis(130), Time::from_millis(1_000), 10);
    assert_eq!(announces_of(&out, high), Vec::<Vec<u8>>::new());
    Ok(())
}

#[test]
fn a_cancelled_copy_counts_toward_the_rate() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = discovery(low, &[1, 2])?;
    let held = announcement(high, 5_000, "x")?;
    d.receive(Time::ZERO, &held);
    drain(&mut d);
    d.receive(Time::from_millis(100), &announcement(high, 10, "y")?);
    d.receive(Time::from_millis(110), &held);
    d.receive(Time::from_millis(120), &announcement(high, 11, "y")?);
    let before_allowed = Time::from_millis(110 + CONFIG.announce_interval_ms - 1);
    let out = run(&mut d, Time::from_millis(120), before_allowed, 10);
    assert_eq!(announces_of(&out, high), Vec::<Vec<u8>>::new());
    Ok(())
}

#[test]
fn a_scheduled_copy_keeps_the_timer_due() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = discovery(low, &[1, 2])?;
    d.receive(Time::ZERO, &announcement(high, 5_000, "x")?);
    drain(&mut d);
    let stale_at = Time::from_millis(100);
    d.receive(stale_at, &announcement(high, 10, "y")?);
    assert!(d.poll_timeout() <= stale_at.plus_millis(CONFIG.startup_interval_ms));
    Ok(())
}

#[test]
fn a_flood_of_forged_own_copies_costs_few_signature_checks() -> TestResult {
    let mut d = discovery(1, &[1, 2])?;
    let before = d.signature_checks();
    let mut now = Time::ZERO;
    for seq in 0..1_000 {
        let mut forged = Announce::decode(&announcement(1, 9_000 + seq, "x")?)?;
        forged.body.addrs = addrs("forged")?;
        d.receive(now, &forged.encode());
        now = now.plus_millis(1);
    }
    let checks = d.signature_checks() - before;
    let per_gap = 1_000 / (CONFIG.startup_interval_ms / 2) + 1;
    assert!(
        checks <= per_gap,
        "{checks} checks for 1000 forged own copies in 1 s"
    );
    Ok(())
}

#[test]
fn a_replayed_own_copy_after_a_jump_is_checked_once() -> TestResult {
    let mut d = discovery(1, &[1, 2])?;
    let copy = announcement(1, 5_000, "old-run")?;
    let before = d.signature_checks();
    let mut now = Time::from_millis(10);
    for _ in 0..100 {
        d.receive(now, &copy);
        now = now.plus_millis(CONFIG.startup_interval_ms);
    }
    assert_eq!(d.signature_checks() - before, 1);
    Ok(())
}

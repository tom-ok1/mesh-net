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

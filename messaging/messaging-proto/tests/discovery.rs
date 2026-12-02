//! Discovery rules of docs/adr/0004-predefined-node-autoconnect.md, checked by feeding
//! one Discovery hand-made announcements and inspecting what it emits.

mod members;

use messaging_identity::{Membership, NodeKey};
use messaging_proto::{
    Discovery, DiscoveryConfig, DiscoveryOutput, LinkKind, SegmentId, SegmentKind, Time,
};
use messaging_wire::{AddrList, Announce, Cost, NodeId};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const CONFIG: DiscoveryConfig = DiscoveryConfig {
    announce_interval_ms: 2_000,
    startup_announces: 0,
    startup_interval_ms: 250,
    expiry_ms: 30_000,
    backoff_min_ms: 500,
    backoff_max_ms: 4_000,
    select_hold_ms: 0,
    max_neighbors: 10,
    max_links_per_peer: 2,
    stable_link_ms: 10_000,
};

const SEG: SegmentId = SegmentId::from_raw(1);

/// The kind of every segment of a test that does not say otherwise: two of them
/// are two interfaces of one bearer.
const KIND: SegmentKind = SegmentKind {
    bearer: 0,
    cost: Cost::MIN,
};

fn key(seed: u8) -> TestResult<NodeKey> {
    Ok(NodeKey::new([seed; 32], &members::members(&[seed])?)?)
}

fn id(seed: u8) -> NodeId {
    NodeId::from_raw(u16::from(seed))
}

fn addrs(tag: &str) -> TestResult<AddrList> {
    Ok(AddrList::new([tag.as_bytes().to_vec()])?)
}

fn trusted(seeds: &[u8]) -> TestResult<Membership> {
    members::members(seeds)
}

fn two_seeds_low_first() -> (u8, u8) {
    if id(1) < id(2) { (1, 2) } else { (2, 1) }
}

fn started(
    key: NodeKey,
    trusted: Membership,
    config: DiscoveryConfig,
    addrs: AddrList,
    start_seq: u64,
    rng: u64,
    now: Time,
) -> TestResult<Discovery> {
    let mut d = Discovery::new(key, trusted, config, start_seq, rng, now)?;
    d.segment_up(now, SEG, KIND, addrs);
    Ok(d)
}

fn discovery(seed: u8, trust: &[u8]) -> TestResult<Discovery> {
    let mut d = started(
        key(seed)?,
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
    Ok(key(seed)?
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
            DiscoveryOutput::Dial { peer, addrs, .. } => Some((*peer, addrs.clone())),
            DiscoveryOutput::Announce { .. } => None,
        })
        .collect()
}

fn dials_on(outputs: &[DiscoveryOutput]) -> Vec<(NodeId, SegmentId, AddrList)> {
    outputs
        .iter()
        .filter_map(|o| match o {
            DiscoveryOutput::Dial {
                peer,
                segment,
                addrs,
            } => Some((*peer, *segment, addrs.clone())),
            DiscoveryOutput::Announce { .. } => None,
        })
        .collect()
}

#[test]
fn first_announcement_is_sent_at_start_and_verifies() -> TestResult {
    let mut d = started(
        key(1)?,
        trusted(&[1])?,
        CONFIG,
        addrs("here")?,
        1_000,
        0,
        Time::ZERO,
    )?;
    let outputs = drain(&mut d);
    let [DiscoveryOutput::Announce { bytes, .. }] = outputs.as_slice() else {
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

    lower.receive(Time::ZERO, SEG, &announcement(high, 5, "where-high-is")?);
    higher.receive(Time::ZERO, SEG, &announcement(low, 5, "where-low-is")?);

    assert_eq!(
        dials(&drain(&mut lower)),
        vec![(id(high), addrs("where-high-is")?)]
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
    lower.receive(Time::ZERO, SEG, &forged.encode());
    assert_eq!(drain(&mut lower), vec![]);
    assert_eq!(lower.known().count(), 0);
    Ok(())
}

#[test]
fn untrusted_own_and_garbage_announcements_are_ignored() -> TestResult {
    let mut d = discovery(1, &[1, 2])?;
    d.receive(Time::ZERO, SEG, &announcement(3, 5, "stranger")?);
    d.receive(Time::ZERO, SEG, &announcement(1, 5, "myself")?);
    d.receive(Time::ZERO, SEG, b"not an announcement");
    assert_eq!(drain(&mut d), vec![]);
    assert_eq!(d.known().count(), 0);
    Ok(())
}

#[test]
fn stale_seq_is_dropped_and_a_restart_with_a_higher_start_seq_is_accepted() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = discovery(low, &[1, 2])?;
    d.receive(Time::ZERO, SEG, &announcement(high, 10, "first")?);
    assert_eq!(dials(&drain(&mut d)), vec![(peer, addrs("first")?)]);
    d.dial_failed(Time::ZERO, peer, SEG);

    d.receive(
        Time::from_millis(200),
        SEG,
        &announcement(high, 10, "replayed")?,
    );
    d.receive(
        Time::from_millis(400),
        SEG,
        &announcement(high, 9, "older")?,
    );
    assert_eq!(
        drain(&mut d),
        vec![],
        "a stale announcement triggered a dial"
    );

    d.receive(
        Time::from_millis(600),
        SEG,
        &announcement(high, 50_000, "restarted")?,
    );
    assert_eq!(dials(&drain(&mut d)), vec![(peer, addrs("restarted")?)]);
    Ok(())
}

#[test]
fn failed_dials_back_off_with_jitter_up_to_the_limit_and_a_link_resets_it() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = discovery(low, &[1, 2])?;
    let mut now = Time::ZERO;
    d.receive(now, SEG, &announcement(high, 1, "a")?);
    drain(&mut d);

    let mut base = CONFIG.backoff_min_ms;
    for _ in 0..6 {
        d.dial_failed(now, peer, SEG);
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

    assert!(d.link_up(now, peer, LinkKind::Dialed(SEG)));
    now = now.plus_millis(CONFIG.stable_link_ms);
    d.link_down(now, peer, LinkKind::Dialed(SEG));
    assert_eq!(
        dials(&drain(&mut d)).len(),
        1,
        "lost stable link not re-dialed at once"
    );
    d.dial_failed(now, peer, SEG);
    assert!(d.poll_timeout().millis_since(now) < CONFIG.backoff_min_ms);
    Ok(())
}

#[test]
fn an_announcement_after_a_failed_dial_retries_once_without_waiting() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = discovery(low, &[1, 2])?;
    d.receive(Time::ZERO, SEG, &announcement(high, 1, "a")?);
    drain(&mut d);
    for _ in 0..4 {
        d.dial_failed(Time::ZERO, peer, SEG);
    }
    d.receive(Time::from_millis(200), SEG, &announcement(high, 2, "a")?);
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    d.receive(Time::from_millis(400), SEG, &announcement(high, 3, "a")?);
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
    let peer = id(high);
    let mut d = discovery(low, &[1, 2])?;
    assert!(d.link_up(Time::ZERO, peer, LinkKind::Accepted));
    d.receive(Time::ZERO, SEG, &announcement(high, 1, "a")?);
    assert_eq!(dials(&drain(&mut d)), vec![]);
    Ok(())
}

#[test]
fn announcements_repeat_at_the_jittered_interval_with_rising_seq() -> TestResult {
    let mut d = started(
        key(1)?,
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
            if let DiscoveryOutput::Announce { bytes, .. } = output {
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

const HELD: DiscoveryConfig = DiscoveryConfig {
    select_hold_ms: 1_000,
    ..CONFIG
};

fn held_discovery(seed: u8, trust: &[u8]) -> TestResult<Discovery> {
    let mut d = started(
        key(seed)?,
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
    d.receive(Time::ZERO, SEG, &announcement(high, 1, "a")?);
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

#[test]
fn hearing_an_unlinked_chosen_peer_brings_the_next_announcement_forward() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut higher = discovery(high, &[1, 2])?;
    let t = Time::from_millis(100);
    higher.handle_timeout(t);
    drain(&mut higher);
    assert!(higher.poll_timeout().millis_since(t) >= CONFIG.announce_interval_ms / 2 - 100);

    higher.receive(t, SEG, &announcement(low, 1, "low")?);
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
    assert!(linked.link_up(t, id(low), LinkKind::Accepted));
    linked.receive(t, SEG, &announcement(low, 1, "low")?);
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
        higher.receive(now, SEG, &announcement(low, seq, "unreachable")?);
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
fn a_peer_heard_for_the_first_time_is_answered_early_after_another_peer_was() -> TestResult {
    let [low, later_low, high] = seeds_by_id([1, 2, 3]);
    let mut higher = discovery(high, &[1, 2, 3])?;
    higher.segment_up(Time::ZERO, SEG2, KIND, addrs("high-on-2")?);
    let start = Time::from_millis(100);
    higher.handle_timeout(start);
    drain(&mut higher);

    higher.receive(start, SEG, &announcement(low, 1, "low")?);
    let first = higher.poll_timeout();
    assert!(first.millis_since(start) < CONFIG.startup_interval_ms);
    higher.handle_timeout(first);
    assert!(!announces(&drain(&mut higher)).is_empty());

    let heard = first.plus_millis(CONFIG.announce_interval_ms / 4);
    higher.handle_timeout(heard);
    assert_eq!(drain(&mut higher), vec![]);
    higher.receive(heard, SEG2, &announcement(later_low, 1, "later-low")?);
    let answer = higher.poll_timeout();
    assert!(
        answer.millis_since(heard) < CONFIG.startup_interval_ms,
        "a peer whose interface came up after the first answer waited {} ms for one",
        answer.millis_since(heard)
    );
    higher.handle_timeout(answer);
    let answered = drain(&mut higher);
    assert!(
        answered
            .iter()
            .any(|o| matches!(o, DiscoveryOutput::Announce { segment, .. } if *segment == SEG2)),
        "no announcement on the segment the peer was heard on: {answered:?}"
    );
    Ok(())
}

#[test]
fn a_peer_heard_for_the_first_time_does_not_announce_before_a_jump_settles() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut higher = discovery(high, &[1, 2])?;
    let jumped = Time::from_millis(CONFIG.announce_interval_ms);
    higher.handle_timeout(jumped);
    drain(&mut higher);
    higher.receive(jumped, SEG, &announcement(high, 5_000, "old-run")?);
    higher.receive(
        jumped.plus_millis(1),
        SEG,
        &announcement(low, 1, "newcomer")?,
    );
    let settled = jumped.plus_millis(CONFIG.startup_interval_ms);
    assert!(higher.poll_timeout() >= settled);
    assert_eq!(
        own_seqs(&run(&mut higher, jumped, settled, 1))?,
        vec![5_001]
    );
    Ok(())
}

#[test]
fn newcomers_heard_in_a_stream_are_answered_within_two_startup_intervals_by_announcements_one_apart()
-> TestResult {
    let seeds: Vec<u8> = (1..=40).collect();
    let high = *seeds.iter().max_by_key(|s| id(**s)).ok_or("no seed")?;
    let mut d = discovery(high, &seeds)?;
    let start = Time::from_millis(100);
    d.handle_timeout(start);
    drain(&mut d);
    let mut newcomers = seeds.iter().copied().filter(|s| *s != high);
    let (mut heard, mut own) = (Vec::new(), Vec::new());
    let mut now = start;
    let end = start.plus_millis(5_000);
    while now <= end {
        if heard
            .last()
            .is_none_or(|at: &Time| now.millis_since(*at) >= 130)
            && let Some(s) = newcomers.next()
        {
            d.receive(now, SEG, &announcement(s, 1, &format!("n{s}"))?);
            heard.push(now);
        }
        d.handle_timeout(now);
        own.extend(announces_of(&drain(&mut d), high).iter().map(|_| now));
        now = now.plus_millis(1);
    }
    let gaps: Vec<u64> = own.windows(2).map(|w| w[1].millis_since(w[0])).collect();
    assert!(
        gaps.iter().all(|g| *g >= CONFIG.startup_interval_ms),
        "{} announcements in 5 s for {} newcomers, gaps {gaps:?} ms",
        own.len(),
        heard.len()
    );
    let answer_ms = 2 * CONFIG.startup_interval_ms;
    for at in heard.iter().filter(|at| end.millis_since(**at) > answer_ms) {
        assert!(
            own.iter()
                .any(|a| *a > *at && a.millis_since(*at) <= answer_ms),
            "a newcomer heard at {at:?} was not answered within {answer_ms} ms: {own:?}"
        );
    }
    Ok(())
}

#[test]
fn a_replayed_announcement_never_readmits_a_forgotten_node() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = discovery(low, &[1, 2])?;
    let captured = announcement(high, 5_000, "genuine")?;
    d.receive(Time::ZERO, SEG, &captured);
    drain(&mut d);
    let mut now = Time::ZERO;
    for _ in 0..3 {
        now = now.plus_millis(CONFIG.expiry_ms);
        d.handle_timeout(now);
        assert_eq!(d.known().count(), 0, "silent node not forgotten");
        d.receive(now, SEG, &captured);
        assert_eq!(d.known().count(), 0, "replay readmitted a silent node");
        drain(&mut d);
    }
    d.receive(now, SEG, &announcement(high, 5_001, "restarted")?);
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
    let peer = id(high);
    let mut d = discovery(low, &[1, 2])?;
    d.receive(Time::ZERO, SEG, &announcement(high, 10, "high")?);
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    assert!(d.link_up(Time::from_millis(1), peer, LinkKind::Accepted));
    d.link_down(Time::from_millis(2), peer, LinkKind::Accepted);
    assert_eq!(
        dials(&drain(&mut d)),
        vec![],
        "second dial while the first runs"
    );
    assert!(d.link_up(Time::from_millis(3), peer, LinkKind::Dialed(SEG)));
    d.link_down(
        Time::from_millis(3 + CONFIG.stable_link_ms),
        peer,
        LinkKind::Dialed(SEG),
    );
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
    let mut forged = Announce::decode(&announcement(high, messaging_proto::MAX_SEQ, "x")?)?;
    forged.body.addrs = addrs("y")?;
    let forged = forged.encode();
    let mut over = Announce::decode(&announcement(high, u64::MAX, "x")?)?;
    over.body.addrs = addrs("y")?;
    let over = over.encode();
    let before = d.signature_checks();
    let mut now = Time::ZERO;
    for _ in 0..1_000 {
        d.receive(now, SEG, &forged);
        d.receive(now, SEG, &over);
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
    let refused = Discovery::new(key(1)?, trusted(&[1])?, CONFIG, u64::MAX - 1, 0, Time::ZERO);
    assert!(refused.is_err());
    let (low, high) = two_seeds_low_first();
    let mut d = discovery(low, &[1, 2])?;
    let before = d.signature_checks();
    d.receive(
        Time::ZERO,
        SEG,
        &announcement(high, messaging_proto::MAX_SEQ + 1, "x")?,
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
    let peer = id(high);
    let mut d = discovery(low, &[1, 2])?;
    d.receive(Time::ZERO, SEG, &announcement(high, 10, "high")?);
    drain(&mut d);
    assert!(d.link_up(Time::ZERO, peer, LinkKind::Dialed(SEG)));
    let later = Time::from_millis(3 * CONFIG.expiry_ms);
    d.handle_timeout(later);
    assert_eq!(
        dials(&drain(&mut d)),
        vec![],
        "dialed a peer that is linked"
    );
    assert_eq!(d.known().count(), 1);
    assert!(
        d.poll_timeout() > later,
        "a linked peer keeps the timer due"
    );

    d.link_down(later, peer, LinkKind::Dialed(SEG));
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
            DiscoveryOutput::Announce { bytes, .. } => Some(bytes.clone()),
            DiscoveryOutput::Dial { .. } => None,
        })
        .collect()
}

fn announces_of(outputs: &[DiscoveryOutput], seed: u8) -> Vec<Vec<u8>> {
    let origin = id(seed);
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
    d.receive(Time::ZERO, SEG, &held);
    drain(&mut d);

    let stale_at = Time::from_millis(100);
    d.receive(stale_at, SEG, &announcement(high, 10, "after-restart")?);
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
    d.receive(Time::ZERO, SEG, &held);
    drain(&mut d);
    d.receive(
        Time::from_millis(100),
        SEG,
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
    d.receive(Time::ZERO, SEG, &held);
    drain(&mut d);
    d.receive(Time::from_millis(100), SEG, &announcement(high, 10, "y")?);
    d.receive(Time::from_millis(110), SEG, &held);
    let out = run(&mut d, Time::from_millis(110), Time::from_millis(1_000), 10);
    assert_eq!(announces_of(&out, high), Vec::<Vec<u8>>::new());
    Ok(())
}

#[test]
fn copies_are_given_back_at_most_once_per_origin_per_announce_interval() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = discovery(low, &[1, 2])?;
    let held = announcement(high, 5_000, "x")?;
    d.receive(Time::ZERO, SEG, &held);
    drain(&mut d);
    let stale = announcement(high, 10, "replayed")?;
    let mut given_back = 0;
    let mut now = Time::ZERO;
    let span_ms = 3 * CONFIG.announce_interval_ms;
    while now.millis_since(Time::ZERO) < span_ms {
        d.receive(now, SEG, &stale);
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
    d.receive(heard, SEG, &announcement(1, 5_000, "old-run")?);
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
    d.receive(heard, SEG, &announcement(1, current, "restored-vm")?);
    let settle = heard.plus_millis(CONFIG.startup_interval_ms);
    assert_eq!(own_seqs(&run(&mut d, heard, settle, 1))?, vec![current + 1]);
    Ok(())
}

#[test]
fn own_current_forged_and_over_ceiling_copies_change_nothing() -> TestResult {
    let mut d = discovery(1, &[1, 2])?;
    let now = Time::from_millis(10);
    d.receive(now, SEG, &announcement(1, 1_001, "addr-1")?);
    d.receive(now.plus_millis(200), SEG, &announcement(1, 500, "older")?);
    let mut forged = Announce::decode(&announcement(1, 9_000, "x")?)?;
    forged.body.addrs = addrs("forged")?;
    d.receive(now.plus_millis(400), SEG, &forged.encode());
    d.receive(
        now.plus_millis(600),
        SEG,
        &announcement(1, messaging_proto::MAX_SEQ + 1, "x")?,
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
        d.receive(now, SEG, &announcement(1, seq, "twin")?);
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
    peer.receive(Time::ZERO, SEG, &announcement(high, 5_000, "before")?);
    drain(&mut peer);
    peer.dial_failed(Time::ZERO, id(high), SEG);

    let mut restarted = started(
        key(high)?,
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
            peer.receive(now, SEG, &bytes);
        }
        let out = drain(&mut peer);
        for (to, at) in dials(&out) {
            peer.dial_failed(now, to, SEG);
            dialed.push((to, at));
        }
        for bytes in announces(&out) {
            restarted.receive(now, SEG, &bytes);
        }
        restarted.handle_timeout(now);
        peer.handle_timeout(now);
        now = now.plus_millis(10);
    }
    assert!(
        dialed.contains(&(id(high), addrs("after")?)),
        "the restarted node was never dialed at its new address: {dialed:?}"
    );
    Ok(())
}

fn seeds_by_id(seeds: [u8; 3]) -> [u8; 3] {
    let mut sorted = seeds;
    sorted.sort_by_key(|s| id(*s));
    sorted
}

#[test]
fn two_holders_at_different_seqs_are_both_overtaken_within_two_startup_intervals() -> TestResult {
    let [p2_seed, p1_seed, r_seed] = seeds_by_id([1, 2, 3]);
    let r_id = id(r_seed);
    for rng in 0..40 {
        let mut p1 = started(
            key(p1_seed)?,
            trusted(&[1, 2, 3])?,
            CONFIG,
            addrs("p1")?,
            1_000,
            rng,
            Time::ZERO,
        )?;
        let mut p2 = started(
            key(p2_seed)?,
            trusted(&[1, 2, 3])?,
            CONFIG,
            addrs("p2")?,
            1_000,
            rng + 100,
            Time::ZERO,
        )?;
        p1.receive(Time::ZERO, SEG, &announcement(r_seed, 5_000, "before")?);
        p2.receive(Time::ZERO, SEG, &announcement(r_seed, 5_010, "before")?);
        let start = Time::from_millis(100);
        let r = started(
            key(r_seed)?,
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
                        DiscoveryOutput::Announce { bytes, .. } => sent.push((i, bytes)),
                        DiscoveryOutput::Dial {
                            peer,
                            segment,
                            addrs: at,
                        } if peer == r_id && i == 1 => {
                            p2_has_new_addrs |= at == addrs("after")?;
                            node.dial_failed(now, peer, segment);
                        }
                        DiscoveryOutput::Dial { peer, segment, .. } => {
                            node.dial_failed(now, peer, segment);
                        }
                    }
                }
            }
            for (from, bytes) in sent {
                for (to, node) in nodes.iter_mut().enumerate() {
                    if to != from {
                        node.receive(now, SEG, &bytes);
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
    d.receive(Time::ZERO, SEG, &announcement(high, 5_000, "x")?);
    drain(&mut d);
    d.receive(Time::from_millis(100), SEG, &announcement(high, 10, "y")?);
    d.receive(
        Time::from_millis(130),
        SEG,
        &announcement(high, 5_001, "z")?,
    );
    let out = run(&mut d, Time::from_millis(130), Time::from_millis(1_000), 10);
    assert_eq!(announces_of(&out, high), Vec::<Vec<u8>>::new());
    Ok(())
}

#[test]
fn a_cancelled_copy_counts_toward_the_rate() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = discovery(low, &[1, 2])?;
    let held = announcement(high, 5_000, "x")?;
    d.receive(Time::ZERO, SEG, &held);
    drain(&mut d);
    d.receive(Time::from_millis(100), SEG, &announcement(high, 10, "y")?);
    d.receive(Time::from_millis(110), SEG, &held);
    d.receive(Time::from_millis(120), SEG, &announcement(high, 11, "y")?);
    let before_allowed = Time::from_millis(110 + CONFIG.announce_interval_ms - 1);
    let out = run(&mut d, Time::from_millis(120), before_allowed, 10);
    assert_eq!(announces_of(&out, high), Vec::<Vec<u8>>::new());
    Ok(())
}

#[test]
fn a_scheduled_copy_keeps_the_timer_due() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = discovery(low, &[1, 2])?;
    d.receive(Time::ZERO, SEG, &announcement(high, 5_000, "x")?);
    drain(&mut d);
    let stale_at = Time::from_millis(100);
    d.receive(stale_at, SEG, &announcement(high, 10, "y")?);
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
        d.receive(now, SEG, &forged.encode());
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
        d.receive(now, SEG, &copy);
        now = now.plus_millis(CONFIG.startup_interval_ms);
    }
    assert_eq!(d.signature_checks() - before, 1);
    Ok(())
}

// Neighbour limit, short-lived links and segments (docs/adr/0007).

const SEG2: SegmentId = SegmentId::from_raw(2);

fn seeds_ascending(n: u8) -> Vec<u8> {
    let mut seeds: Vec<u8> = (1..=n).collect();
    seeds.sort_by_key(|s| id(*s));
    seeds
}

fn limited(seed: u8, trust: &[u8], max_neighbors: usize) -> TestResult<Discovery> {
    let config = DiscoveryConfig {
        max_neighbors,
        ..CONFIG
    };
    let mut d = started(
        key(seed)?,
        trusted(trust)?,
        config,
        addrs(&format!("addr-{seed}"))?,
        1_000,
        u64::from(seed),
        Time::ZERO,
    )?;
    drain(&mut d);
    Ok(d)
}

fn announced_addrs(outputs: &[DiscoveryOutput]) -> TestResult<Vec<AddrList>> {
    announces(outputs)
        .iter()
        .map(|bytes| Ok(Announce::decode(bytes)?.body.addrs))
        .collect()
}

#[test]
fn links_beyond_the_limit_are_refused_first_come_first_served_but_static_ones_are_not() -> TestResult
{
    let seeds = seeds_ascending(5);
    let ids: Vec<NodeId> = seeds.iter().map(|s| id(*s)).collect();
    let mut d = limited(seeds[0], &seeds, 2)?;
    let now = Time::from_millis(10);
    assert!(d.link_up(now, ids[1], LinkKind::Accepted));
    assert!(!d.is_full());
    assert!(d.link_up(now, ids[2], LinkKind::Accepted));
    assert!(d.is_full());
    assert!(
        !d.link_up(now, ids[3], LinkKind::Accepted),
        "third neighbour admitted"
    );
    assert!(
        !d.link_up(now, ids[3], LinkKind::Dialed(SEG)),
        "own dial beyond the limit admitted"
    );
    assert!(
        d.link_up(now, ids[1], LinkKind::Accepted),
        "second link to a neighbour refused"
    );
    assert!(
        d.link_up(now, ids[4], LinkKind::Static),
        "static link refused"
    );

    d.link_down(now, ids[2], LinkKind::Accepted);
    d.link_down(now, ids[4], LinkKind::Static);
    assert!(!d.is_full());
    assert!(
        d.link_up(now, ids[3], LinkKind::Accepted),
        "free slot not reused"
    );
    Ok(())
}

#[test]
fn a_full_node_does_not_dial_and_dials_no_more_than_its_free_slots() -> TestResult {
    let seeds = seeds_ascending(4);
    let ids: Vec<NodeId> = seeds.iter().map(|s| id(*s)).collect();
    let mut d = limited(seeds[0], &seeds, 2)?;
    for (i, seed) in seeds.iter().enumerate().skip(1) {
        d.receive(Time::ZERO, SEG, &announcement(*seed, 10, &format!("p{i}"))?);
    }
    let first = dials(&drain(&mut d));
    assert_eq!(first.len(), 2, "dialed {first:?} with two free slots");
    for (peer, _) in &first {
        assert!(d.link_up(Time::ZERO, *peer, LinkKind::Dialed(SEG)));
    }
    let later = Time::from_millis(CONFIG.announce_interval_ms);
    d.handle_timeout(later);
    assert_eq!(dials(&drain(&mut d)), vec![], "a full node dialed");
    let unlinked: Vec<&NodeId> = ids
        .iter()
        .skip(1)
        .filter(|id| !first.iter().any(|(p, _)| p == *id))
        .collect();
    assert_eq!(unlinked.len(), 1);
    Ok(())
}

#[test]
fn a_full_node_announces_no_addresses_and_announces_them_again_soon_after_a_slot_frees()
-> TestResult {
    let seeds = seeds_ascending(2);
    let peer = id(seeds[1]);
    let mut d = limited(seeds[0], &seeds, 1)?;
    let up = Time::from_millis(10);
    assert!(d.link_up(up, peer, LinkKind::Accepted));
    let full_by = up.plus_millis(CONFIG.startup_interval_ms);
    let out = run(&mut d, up, full_by, 1);
    assert_eq!(
        announced_addrs(&out)?,
        vec![AddrList::default()],
        "reaching the limit was not announced within a startup interval"
    );

    let down = Time::from_millis(CONFIG.announce_interval_ms + 100);
    d.handle_timeout(down);
    drain(&mut d);
    d.link_down(down, peer, LinkKind::Accepted);
    let free_by = down.plus_millis(CONFIG.startup_interval_ms);
    let out = run(&mut d, down, free_by, 1);
    assert_eq!(
        announced_addrs(&out)?,
        vec![addrs(&format!("addr-{}", seeds[0]))?],
        "a freed slot was not announced within a startup interval"
    );
    Ok(())
}

#[test]
fn a_peer_that_announces_addresses_again_is_dialed_without_waiting_for_the_backoff() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = discovery(low, &[1, 2])?;
    d.receive(Time::ZERO, SEG, &announcement(high, 10, "a")?);
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    assert!(d.link_up(Time::ZERO, peer, LinkKind::Dialed(SEG)));
    d.link_down(Time::from_millis(1), peer, LinkKind::Dialed(SEG));
    let mut now = Time::from_millis(1);
    for _ in 0..4 {
        d.dial_failed(now, peer, SEG);
        now = now.plus_millis(1);
    }
    d.receive(
        now,
        SEG,
        &key(high)?
            .sign_announce(11, AddrList::default())
            .as_announce()
            .encode(),
    );
    assert_eq!(
        dials(&drain(&mut d)),
        vec![],
        "dialed a full peer with no addresses"
    );
    now = now.plus_millis(CONFIG.startup_interval_ms);
    d.receive(now, SEG, &announcement(high, 12, "a")?);
    assert_eq!(
        dials(&drain(&mut d)),
        vec![(peer, addrs("a")?)],
        "a peer with a free slot again was not dialed at once"
    );
    Ok(())
}

#[test]
fn a_short_lived_dialed_link_backs_off_and_is_not_retried_on_the_next_announcement() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = discovery(low, &[1, 2])?;
    let mut now = Time::ZERO;
    d.receive(now, SEG, &announcement(high, 1, "a")?);
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    let mut base = CONFIG.backoff_min_ms;
    let mut seq = 2;
    for round in 0..5u64 {
        assert!(d.link_up(now, peer, LinkKind::Dialed(SEG)));
        now = now.plus_millis(CONFIG.stable_link_ms - 1);
        d.link_down(now, peer, LinkKind::Dialed(SEG));
        assert_eq!(
            dials(&drain(&mut d)),
            vec![],
            "round {round}: re-dialed at once"
        );
        let down_at = now;
        let redialed_at = loop {
            now = d
                .poll_timeout()
                .min(now.plus_millis(CONFIG.startup_interval_ms));
            d.receive(now, SEG, &announcement(high, seq, "a")?);
            seq += 1;
            d.handle_timeout(now);
            if !dials(&drain(&mut d)).is_empty() {
                break now;
            }
            assert!(
                now.millis_since(down_at) < base,
                "round {round}: no re-dial within {base} ms"
            );
        };
        let wait = redialed_at.millis_since(down_at);
        assert!(
            (base / 2..base).contains(&wait),
            "round {round}: re-dialed after {wait} ms with base {base}; announcements must not bypass it"
        );
        base = (base * 2).min(CONFIG.backoff_max_ms);
    }
    Ok(())
}

#[test]
fn honest_announcements_on_two_segments_are_both_accepted_even_when_sent_together() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = discovery(low, &[1, 2])?;
    d.segment_up(Time::ZERO, SEG2, KIND, addrs("mine-on-2")?);
    drain(&mut d);
    let t = Time::from_millis(10);
    let checks = d.signature_checks();
    d.receive(t, SEG, &announcement(high, 20, "high-on-1")?);
    d.receive(t, SEG2, &announcement(high, 21, "high-on-2")?);
    assert_eq!(
        d.signature_checks() - checks,
        2,
        "the second segment's announcement was not checked"
    );
    assert_eq!(
        dials_on(&drain(&mut d)),
        vec![(peer, SEG, addrs("high-on-1")?)],
        "one dial on the bearer the two segments share, on the first of equal cost"
    );
    d.dial_failed(t, peer, SEG);
    assert_eq!(
        dials_on(&drain(&mut d)),
        vec![(peer, SEG2, addrs("high-on-2")?)],
        "the other segment of the bearer was not tried once the first failed"
    );
    Ok(())
}

#[test]
fn an_older_announcement_on_another_segment_is_not_stale() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = discovery(low, &[1, 2])?;
    d.segment_up(Time::ZERO, SEG2, KIND, addrs("mine-on-2")?);
    drain(&mut d);
    d.receive(
        Time::from_millis(10),
        SEG,
        &announcement(high, 21, "high-on-1")?,
    );
    d.receive(
        Time::from_millis(10),
        SEG2,
        &announcement(high, 20, "high-on-2")?,
    );
    let out = run(&mut d, Time::from_millis(10), Time::from_millis(600), 1);
    assert_eq!(
        announces_of(&out, high),
        Vec::<Vec<u8>>::new(),
        "an older copy on another segment was answered as stale"
    );
    Ok(())
}

#[test]
fn a_copy_is_given_back_on_the_segment_the_stale_one_arrived_on() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = discovery(low, &[1, 2])?;
    d.segment_up(Time::ZERO, SEG2, KIND, addrs("mine-on-2")?);
    drain(&mut d);
    let held = announcement(high, 5_000, "on-2")?;
    d.receive(Time::ZERO, SEG2, &held);
    d.receive(Time::ZERO, SEG, &announcement(high, 5_001, "on-1")?);
    drain(&mut d);
    d.receive(
        Time::from_millis(100),
        SEG2,
        &announcement(high, 10, "restarted")?,
    );
    let out = run(&mut d, Time::from_millis(100), Time::from_millis(400), 1);
    let given: Vec<(SegmentId, Vec<u8>)> = out
        .into_iter()
        .filter_map(|o| match o {
            DiscoveryOutput::Announce { segment, bytes } if bytes == held => Some((segment, bytes)),
            _ => None,
        })
        .collect();
    assert_eq!(given, vec![(SEG2, held)]);
    Ok(())
}

#[test]
fn each_segment_gets_its_own_addresses_and_rising_seqs() -> TestResult {
    let mut d = discovery(1, &[1])?;
    d.segment_up(Time::ZERO, SEG2, KIND, addrs("on-2")?);
    let out = drain(&mut d);
    let mut seen = Vec::new();
    for o in &out {
        if let DiscoveryOutput::Announce { segment, bytes } = o {
            let a = Announce::decode(bytes)?;
            seen.push((*segment, a.body.addrs, a.body.seq));
        }
    }
    assert_eq!(seen.len(), 2, "{seen:?}");
    assert!(
        seen.iter()
            .any(|(s, a, _)| *s == SEG && *a == addrs("addr-1").unwrap_or_default())
    );
    assert!(
        seen.iter()
            .any(|(s, a, _)| *s == SEG2 && *a == addrs("on-2").unwrap_or_default())
    );
    assert_ne!(seen[0].2, seen[1].2, "two segments shared one seq");
    Ok(())
}

#[test]
fn a_segment_going_down_forgets_only_what_was_heard_there() -> TestResult {
    let seeds = seeds_ascending(3);
    let mut d = discovery(seeds[0], &seeds)?;
    d.segment_up(Time::ZERO, SEG2, KIND, addrs("mine-on-2")?);
    drain(&mut d);
    let (both, only2) = (id(seeds[1]), id(seeds[2]));
    d.receive(Time::ZERO, SEG, &announcement(seeds[1], 10, "b1")?);
    d.receive(Time::ZERO, SEG2, &announcement(seeds[1], 11, "b2")?);
    d.receive(Time::ZERO, SEG2, &announcement(seeds[2], 10, "c2")?);
    loop {
        let out = dials_on(&drain(&mut d));
        if out.is_empty() {
            break;
        }
        for (peer, segment, _) in out {
            d.dial_failed(Time::ZERO, peer, segment);
        }
    }
    d.segment_down(Time::from_millis(5), SEG2);
    assert_eq!(d.known().copied().collect::<Vec<_>>(), vec![both]);
    assert!(!d.known().any(|p| *p == only2));
    let later = Time::from_millis(CONFIG.backoff_max_ms);
    d.handle_timeout(later);
    let redial = dials(&drain(&mut d));
    assert_eq!(
        redial,
        vec![(both, addrs("b1")?)],
        "re-dialed at a forgotten segment's address"
    );
    d.receive(later, SEG2, &announcement(seeds[2], 20, "c2")?);
    assert_eq!(d.known().count(), 1, "heard on a segment that is down");
    let out = run(
        &mut d,
        later,
        later.plus_millis(CONFIG.announce_interval_ms),
        10,
    );
    assert!(
        out.iter()
            .all(|o| !matches!(o, DiscoveryOutput::Announce { segment, .. } if *segment == SEG2)),
        "announced on a segment that is down"
    );
    Ok(())
}

#[test]
fn reaching_the_limit_is_announced_soon_even_after_an_early_announcement_at_start() -> TestResult {
    let seeds = seeds_ascending(3);
    let mut d = limited(seeds[2], &seeds, 1)?;
    let heard = Time::from_millis(10);
    d.receive(heard, SEG, &announcement(seeds[0], 10, "low")?);
    d.receive(heard, SEG, &announcement(seeds[1], 10, "mid")?);
    let up = Time::from_millis(1_000);
    let early = run(&mut d, heard, up, 1);
    assert!(
        !announces(&early).is_empty(),
        "hearing peers announced nothing early"
    );
    assert!(d.link_up(up, id(seeds[0]), LinkKind::Accepted));
    let full_by = up.plus_millis(CONFIG.startup_interval_ms);
    assert_eq!(
        announced_addrs(&run(&mut d, up, full_by, 1))?,
        vec![AddrList::default()],
        "reaching the limit waited for the regular schedule"
    );
    Ok(())
}

#[test]
fn a_due_target_that_cannot_be_dialed_does_not_keep_the_timer_due() -> TestResult {
    let seeds = seeds_ascending(4);
    let mut d = limited(seeds[0], &seeds, 1)?;
    let now = Time::from_millis(10);
    d.receive(now, SEG, &announcement(seeds[1], 10, "one")?);
    d.receive(now, SEG, &announcement(seeds[2], 10, "two")?);
    let full = key(seeds[3])?
        .sign_announce(10, AddrList::default())
        .as_announce()
        .encode();
    d.receive(now, SEG, &full);
    let dialed = dials(&drain(&mut d));
    assert_eq!(dialed.len(), 1, "dialed beyond the free slot: {dialed:?}");
    d.handle_timeout(now);
    drain(&mut d);
    assert!(
        d.poll_timeout() > now,
        "a target blocked by the limit or without addresses keeps the timer at {:?}",
        d.poll_timeout()
    );
    d.dial_failed(now.plus_millis(5), dialed[0].0, SEG);
    assert_eq!(
        dials(&drain(&mut d)).len(),
        1,
        "the slot freed by a failed dial was not used for the waiting target"
    );
    Ok(())
}

#[test]
fn a_peer_linked_statically_is_left_to_the_static_dialer_when_its_link_drops() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = discovery(low, &[1, 2])?;
    assert!(d.link_up(Time::ZERO, peer, LinkKind::Static));
    d.receive(Time::ZERO, SEG, &announcement(high, 10, "a")?);
    assert_eq!(dials(&drain(&mut d)), vec![]);
    d.link_down(Time::from_millis(20_000), peer, LinkKind::Static);
    let later = Time::from_millis(20_000 + CONFIG.backoff_max_ms);
    let out = run(&mut d, Time::from_millis(20_000), later, 100);
    assert_eq!(
        dials(&out),
        vec![],
        "discovery dialed a peer the static dialer owns"
    );
    Ok(())
}

#[test]
fn own_current_announcement_heard_on_another_segment_of_the_same_link_is_ignored() -> TestResult {
    let mut d = discovery(1, &[1])?;
    d.segment_up(Time::ZERO, SEG2, KIND, addrs("on-2")?);
    let out = drain(&mut d);
    let on2 = out
        .iter()
        .rev()
        .find_map(|o| match o {
            DiscoveryOutput::Announce { segment, bytes } if *segment == SEG2 => Some(bytes.clone()),
            _ => None,
        })
        .ok_or("no announcement on segment 2")?;
    let checks = d.signature_checks();
    let next = d.poll_timeout();
    d.receive(Time::from_millis(1), SEG, &on2);
    assert_eq!(
        d.signature_checks(),
        checks,
        "own current announcement was checked again"
    );
    assert_eq!(
        d.poll_timeout(),
        next,
        "own current announcement moved the schedule"
    );
    Ok(())
}

// Links per peer and segment (docs/adr/0048, ADR 0019 L14 reworded).

/// A segment of a second bearer, a radio of higher cost, numbered below `SEG`.
const RADIO_SEG: SegmentId = SegmentId::from_raw(0);
const RADIO: SegmentKind = SegmentKind {
    bearer: 1,
    cost: Cost::of_rate(9_600),
};

fn on_two_bearers(max_links_per_peer: usize) -> TestResult<(Discovery, NodeId)> {
    let (low, high) = two_seeds_low_first();
    let config = DiscoveryConfig {
        max_links_per_peer,
        select_hold_ms: 100,
        ..CONFIG
    };
    let mut d = started(
        key(low)?,
        trusted(&[1, 2])?,
        config,
        addrs("mine-on-wire")?,
        1_000,
        u64::from(low),
        Time::ZERO,
    )?;
    d.segment_up(Time::ZERO, RADIO_SEG, RADIO, addrs("mine-on-radio")?);
    drain(&mut d);
    d.receive(Time::ZERO, RADIO_SEG, &announcement(high, 20, "radio")?);
    d.receive(Time::ZERO, SEG, &announcement(high, 21, "wire")?);
    d.handle_timeout(Time::from_millis(100));
    Ok((d, id(high)))
}

/// L14: a peer heard on segments of two bearers is dialed once on each, the cheaper
/// first; a second link on a segment is refused, and so is a link past the set
/// number per peer. A lost link is dialed again on its own segment.
#[test]
fn a_peer_heard_on_two_bearers_is_dialed_once_on_each_and_never_twice_on_one_segment() -> TestResult
{
    let (mut d, peer) = on_two_bearers(2)?;
    assert_eq!(
        dials_on(&drain(&mut d)),
        vec![
            (peer, SEG, addrs("wire")?),
            (peer, RADIO_SEG, addrs("radio")?)
        ]
    );
    let now = Time::from_millis(5);
    assert!(d.link_up(now, peer, LinkKind::Dialed(SEG)));
    assert!(d.link_up(now, peer, LinkKind::Dialed(RADIO_SEG)));
    assert!(
        !d.link_up(now, peer, LinkKind::Dialed(SEG)),
        "a second link on one segment"
    );
    assert!(
        !d.link_up(now, peer, LinkKind::Accepted),
        "a link past the set number per peer"
    );
    let later = now.plus_millis(CONFIG.stable_link_ms);
    d.link_down(later, peer, LinkKind::Dialed(SEG));
    assert_eq!(
        dials_on(&drain(&mut d)),
        vec![(peer, SEG, addrs("wire")?)],
        "the lost link is dialed again on its own segment, and only it"
    );
    Ok(())
}

/// L14: with one link per peer, the peer is dialed on the bearer of its cheapest
/// segment only, whatever the order of the segments' numbers, once both were heard
/// within the select hold.
#[test]
fn the_links_to_a_peer_are_at_most_the_set_number_the_cheapest_first() -> TestResult {
    let (mut d, peer) = on_two_bearers(1)?;
    assert_eq!(dials_on(&drain(&mut d)), vec![(peer, SEG, addrs("wire")?)]);
    d.dial_failed(Time::from_millis(1), peer, SEG);
    assert_eq!(
        dials_on(&drain(&mut d)),
        vec![],
        "the radio was dialed although the wire is the one chosen"
    );
    Ok(())
}

/// The end that accepts links cannot tell their segments: it admits links of a peer
/// up to the set number, refuses the next, and dials no further link to a peer it
/// accepted one from.
#[test]
fn an_accepting_end_counts_the_links_of_a_peer_and_dials_none_beside_them() -> TestResult {
    let (mut d, peer) = on_two_bearers(2)?;
    drain(&mut d);
    let mut d2 = on_two_bearers(2)?.0;
    let now = Time::from_millis(5);
    assert!(d2.link_up(now, peer, LinkKind::Accepted));
    d2.handle_timeout(now.plus_millis(CONFIG.backoff_max_ms));
    for (_, segment, _) in dials_on(&drain(&mut d2)) {
        d2.dial_failed(now, peer, segment);
    }
    let later = now.plus_millis(2 * CONFIG.backoff_max_ms);
    d2.handle_timeout(later);
    assert_eq!(
        dials_on(&drain(&mut d2)),
        vec![],
        "dialed beside an accepted link"
    );
    assert!(d.link_up(now, peer, LinkKind::Accepted));
    assert!(d.link_up(now, peer, LinkKind::Accepted));
    assert!(!d.link_up(now, peer, LinkKind::Accepted));
    Ok(())
}

#[test]
fn a_config_that_cannot_work_is_refused_with_the_rule_it_breaks() {
    let default = DiscoveryConfig::default();
    assert_eq!(default.validate(), Ok(()));
    assert_eq!(CONFIG.validate(), Ok(()));
    for (broken, reason) in [
        (
            DiscoveryConfig {
                announce_interval_ms: 0,
                ..default
            },
            "announce_interval_ms must be positive",
        ),
        (
            DiscoveryConfig {
                startup_interval_ms: 0,
                ..default
            },
            "startup_interval_ms must be positive",
        ),
        (
            DiscoveryConfig {
                expiry_ms: 2 * default.announce_interval_ms - 1,
                ..default
            },
            "expiry_ms must be at least two announce intervals",
        ),
        (
            DiscoveryConfig {
                backoff_min_ms: 0,
                ..default
            },
            "backoff_min_ms must be positive",
        ),
        (
            DiscoveryConfig {
                backoff_max_ms: default.backoff_min_ms - 1,
                ..default
            },
            "backoff_max_ms must be at least backoff_min_ms",
        ),
        (
            DiscoveryConfig {
                select_hold_ms: default.expiry_ms,
                ..default
            },
            "select_hold_ms must be shorter than expiry_ms",
        ),
        (
            DiscoveryConfig {
                max_neighbors: 0,
                ..default
            },
            "max_neighbors must be positive",
        ),
    ] {
        assert_eq!(
            broken.validate().map_err(|e| e.reason()),
            Err(reason),
            "{broken:?}"
        );
    }
    let at_the_limit = DiscoveryConfig {
        expiry_ms: 2 * default.announce_interval_ms,
        ..default
    };
    assert_eq!(at_the_limit.validate(), Ok(()));
}

//! What a node announces on each attachment and when, and which announcements it
//! accepts, answers with the copy it holds, or forgets.

use crate::{
    ATTACHMENT, ATTACHMENT2, CONFIG, PeeringOutput, PeeringSide, TestResult, addrs, announcement,
    dialed_at, dials, drain, elsewhere, id, key, limited, link, on, peering_side,
    peering_side_with, run, seeds_ascending, started, trusted, two_seeds_low_first, wakes_at,
};
use messaging_proto::{AttachmentId, Dial, DialTarget, LinkKind, Time};
use messaging_wire::{AddrList, Announce};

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
    let [PeeringOutput::Announce { bytes, .. }] = outputs.as_slice() else {
        return Err(format!("expected one announcement, got {outputs:?}").into());
    };
    let verified = trusted(&[1])?.verify_announce(Announce::decode(bytes)?)?;
    assert_eq!(verified.body().addrs, addrs("here")?);
    assert!(verified.body().seq > 1_000);
    Ok(())
}

#[test]
fn announcement_with_altered_addresses_is_ignored() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut lower = peering_side(low, &[1, 2])?;
    let mut forged = Announce::decode(&announcement(high, 5, "real")?)?;
    forged.body.addrs = addrs("attacker")?;
    lower.receive(Time::ZERO, ATTACHMENT, &forged.encode());
    assert_eq!(drain(&mut lower), vec![]);
    assert_eq!(lower.known().count(), 0);
    Ok(())
}

#[test]
fn untrusted_own_and_garbage_announcements_are_ignored() -> TestResult {
    let mut d = peering_side(1, &[1, 2])?;
    d.receive(Time::ZERO, ATTACHMENT, &announcement(3, 5, "stranger")?);
    d.receive(Time::ZERO, ATTACHMENT, &announcement(1, 5, "myself")?);
    d.receive(Time::ZERO, ATTACHMENT, b"not an announcement");
    assert_eq!(drain(&mut d), vec![]);
    assert_eq!(d.known().count(), 0);
    Ok(())
}

#[test]
fn stale_seq_is_dropped_and_a_restart_with_a_higher_start_seq_is_accepted() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    d.receive(Time::ZERO, ATTACHMENT, &announcement(high, 10, "first")?);
    assert_eq!(dials(&drain(&mut d)), vec![(peer, addrs("first")?)]);
    d.dial_failed(Time::ZERO, DialTarget::Peer(on(peer)));

    d.receive(
        Time::from_millis(200),
        ATTACHMENT,
        &announcement(high, 10, "replayed")?,
    );
    d.receive(
        Time::from_millis(400),
        ATTACHMENT,
        &announcement(high, 9, "older")?,
    );
    assert_eq!(
        drain(&mut d),
        vec![],
        "a stale announcement triggered a dial"
    );

    d.receive(
        Time::from_millis(600),
        ATTACHMENT,
        &announcement(high, 50_000, "restarted")?,
    );
    assert_eq!(dials(&drain(&mut d)), vec![(peer, addrs("restarted")?)]);
    Ok(())
}

fn announced_at(d: &mut PeeringSide, from: Time, to: Time) -> Vec<Time> {
    let mut at = Vec::new();
    let mut now = from;
    while now <= to {
        d.handle_timeout(now);
        if !announces(&drain(d)).is_empty() {
            at.push(now);
        }
        now = now.plus_millis(1);
    }
    at
}

#[test]
fn when_a_node_announces_does_not_depend_on_how_often_its_dials_failed() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut quiet = peering_side(low, &[1, 2])?;
    let mut failing = peering_side(low, &[1, 2])?;
    for d in [&mut quiet, &mut failing] {
        d.receive(Time::ZERO, ATTACHMENT, &announcement(high, 1, "a")?);
        assert_eq!(dials(&drain(d)).len(), 1);
    }
    for _ in 0..5 {
        failing.dial_failed(Time::ZERO, DialTarget::Peer(on(peer)));
    }
    let end = Time::from_millis(4 * CONFIG.announce_interval_ms);
    let quiet_at = announced_at(&mut quiet, Time::ZERO, end);
    assert!(quiet_at.len() >= 4, "announced only at {quiet_at:?}");
    assert_eq!(
        announced_at(&mut failing, Time::ZERO, end),
        quiet_at,
        "five failed dials moved the announcements"
    );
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
            if let PeeringOutput::Announce { bytes, .. } = output {
                let seq = Announce::decode(&bytes)?.body.seq;
                assert!(seq > last_seq);
                last_seq = seq;
            }
        }
        let next = wakes_at(&d);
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

#[test]
fn hearing_an_unlinked_chosen_peer_brings_the_next_announcement_forward() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut higher = peering_side(high, &[1, 2])?;
    let t = Time::from_millis(100);
    higher.handle_timeout(t);
    drain(&mut higher);
    assert!(wakes_at(&higher).millis_since(t) >= CONFIG.announce_interval_ms / 2 - 100);

    higher.receive(t, ATTACHMENT, &announcement(low, 1, "low")?);
    let soon = wakes_at(&higher);
    assert!(
        soon.millis_since(t) < CONFIG.startup_interval_ms,
        "next announcement still {} ms away",
        soon.millis_since(t)
    );
    higher.handle_timeout(soon);
    let announced = drain(&mut higher)
        .iter()
        .any(|o| matches!(o, PeeringOutput::Announce { .. }));
    assert!(announced);

    let mut linked = peering_side(high, &[1, 2])?;
    linked.handle_timeout(t);
    drain(&mut linked);
    assert!(linked.link_up(t, link(1), id(low), ATTACHMENT, LinkKind::Accepted));
    linked.receive(t, ATTACHMENT, &announcement(low, 1, "low")?);
    assert!(
        wakes_at(&linked).millis_since(t) >= CONFIG.announce_interval_ms / 2 - 100,
        "announced early for a peer it is already linked to"
    );
    Ok(())
}

#[test]
fn early_announcements_are_limited_to_one_per_interval() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut higher = peering_side(high, &[1, 2])?;
    let mut now = Time::from_millis(100);
    higher.handle_timeout(now);
    drain(&mut higher);
    let mut announcements = 0;
    for seq in 1..=40 {
        higher.receive(now, ATTACHMENT, &announcement(low, seq, "unreachable")?);
        now = now.plus_millis(100);
        higher.handle_timeout(now);
        announcements += drain(&mut higher)
            .iter()
            .filter(|o| matches!(o, PeeringOutput::Announce { .. }))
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
    let mut higher = peering_side(high, &[1, 2, 3])?;
    higher.attachment_up(Time::ZERO, ATTACHMENT2, addrs("high-on-2")?);
    let start = Time::from_millis(100);
    higher.handle_timeout(start);
    drain(&mut higher);

    higher.receive(start, ATTACHMENT, &announcement(low, 1, "low")?);
    let first = wakes_at(&higher);
    assert!(first.millis_since(start) < CONFIG.startup_interval_ms);
    higher.handle_timeout(first);
    assert!(!announces(&drain(&mut higher)).is_empty());

    let heard = first.plus_millis(CONFIG.announce_interval_ms / 4);
    higher.handle_timeout(heard);
    assert_eq!(drain(&mut higher), vec![]);
    higher.receive(
        heard,
        ATTACHMENT2,
        &announcement(later_low, 1, "later-low")?,
    );
    let answer = wakes_at(&higher);
    assert!(
        answer.millis_since(heard) < CONFIG.startup_interval_ms,
        "a peer whose attachment came up after the first answer waited {} ms for one",
        answer.millis_since(heard)
    );
    higher.handle_timeout(answer);
    let answered = drain(&mut higher);
    assert!(
        answered
            .iter()
            .any(|o| matches!(o, PeeringOutput::Announce { attachment, .. } if *attachment == ATTACHMENT2)),
        "no announcement on the attachment the peer was heard on: {answered:?}"
    );
    Ok(())
}

#[test]
fn a_peer_heard_for_the_first_time_does_not_announce_before_a_jump_settles() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut higher = peering_side(high, &[1, 2])?;
    let jumped = Time::from_millis(CONFIG.announce_interval_ms);
    higher.handle_timeout(jumped);
    drain(&mut higher);
    higher.receive(jumped, ATTACHMENT, &announcement(high, 5_000, "old-run")?);
    higher.receive(
        jumped.plus_millis(1),
        ATTACHMENT,
        &announcement(low, 1, "newcomer")?,
    );
    let settled = jumped.plus_millis(CONFIG.startup_interval_ms);
    assert!(wakes_at(&higher) >= settled);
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
    let mut d = peering_side(high, &seeds)?;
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
            d.receive(now, ATTACHMENT, &announcement(s, 1, &format!("n{s}"))?);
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
    let mut d = peering_side(low, &[1, 2])?;
    let captured = announcement(high, 5_000, "genuine")?;
    d.receive(Time::ZERO, ATTACHMENT, &captured);
    drain(&mut d);
    let mut now = Time::ZERO;
    for _ in 0..3 {
        now = now.plus_millis(CONFIG.expiry_ms);
        d.handle_timeout(now);
        assert_eq!(d.known().count(), 0, "silent node not forgotten");
        d.receive(now, ATTACHMENT, &captured);
        assert_eq!(d.known().count(), 0, "replay readmitted a silent node");
        drain(&mut d);
    }
    d.receive(now, ATTACHMENT, &announcement(high, 5_001, "restarted")?);
    assert_eq!(
        d.known().count(),
        1,
        "a genuinely newer announcement was refused"
    );
    Ok(())
}

#[test]
fn a_linked_peer_is_not_forgotten_while_the_link_is_up() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    d.receive(Time::ZERO, ATTACHMENT, &announcement(high, 10, "high")?);
    drain(&mut d);
    assert!(d.link_up(
        Time::ZERO,
        link(1),
        peer,
        ATTACHMENT,
        LinkKind::Dialed(DialTarget::Peer(on(peer)))
    ));
    let later = Time::from_millis(3 * CONFIG.expiry_ms);
    d.handle_timeout(later);
    assert_eq!(
        dials(&drain(&mut d)),
        vec![],
        "dialed a peer that is linked"
    );
    assert_eq!(d.known().count(), 1);
    assert!(wakes_at(&d) > later, "a linked peer keeps the timer due");

    d.link_down(later, link(1));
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

// Sequence numbers that heal from copies held by peers.

fn announces(outputs: &[PeeringOutput]) -> Vec<Vec<u8>> {
    outputs
        .iter()
        .filter_map(|o| match o {
            PeeringOutput::Announce { bytes, .. } => Some(bytes.clone()),
            PeeringOutput::Dial(_) | PeeringOutput::Close { .. } => None,
        })
        .collect()
}

fn announces_of(outputs: &[PeeringOutput], seed: u8) -> Vec<Vec<u8>> {
    let origin = id(seed);
    announces(outputs)
        .into_iter()
        .filter(|bytes| Announce::decode(bytes).is_ok_and(|a| a.body.origin == origin))
        .collect()
}

fn own_seqs(outputs: &[PeeringOutput]) -> TestResult<Vec<u64>> {
    announces(outputs)
        .iter()
        .map(|bytes| Ok(Announce::decode(bytes)?.body.seq))
        .collect()
}

#[test]
fn a_peer_gives_back_the_copy_it_holds_when_an_origin_announces_below_it() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = peering_side(low, &[1, 2])?;
    let held = announcement(high, 5_000, "before-restart")?;
    d.receive(Time::ZERO, ATTACHMENT, &held);
    drain(&mut d);

    let stale_at = Time::from_millis(100);
    d.receive(
        stale_at,
        ATTACHMENT,
        &announcement(high, 10, "after-restart")?,
    );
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
    let mut d = peering_side(low, &[1, 2])?;
    let held = announcement(high, 5_000, "before-restore")?;
    d.receive(Time::ZERO, ATTACHMENT, &held);
    drain(&mut d);
    d.receive(
        Time::from_millis(100),
        ATTACHMENT,
        &announcement(high, 5_000, "restored-vm")?,
    );
    let out = run(&mut d, Time::from_millis(100), Time::from_millis(400), 10);
    assert_eq!(announces_of(&out, high), vec![held]);
    Ok(())
}

#[test]
fn an_identical_copy_heard_first_cancels_giving_it_back() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = peering_side(low, &[1, 2])?;
    let held = announcement(high, 5_000, "x")?;
    d.receive(Time::ZERO, ATTACHMENT, &held);
    drain(&mut d);
    d.receive(
        Time::from_millis(100),
        ATTACHMENT,
        &announcement(high, 10, "y")?,
    );
    d.receive(Time::from_millis(110), ATTACHMENT, &held);
    let out = run(&mut d, Time::from_millis(110), Time::from_millis(1_000), 10);
    assert_eq!(announces_of(&out, high), Vec::<Vec<u8>>::new());
    Ok(())
}

#[test]
fn copies_are_given_back_at_most_once_per_origin_per_announce_interval() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = peering_side(low, &[1, 2])?;
    let held = announcement(high, 5_000, "x")?;
    d.receive(Time::ZERO, ATTACHMENT, &held);
    drain(&mut d);
    let stale = announcement(high, 10, "replayed")?;
    let mut given_back = 0;
    let mut now = Time::ZERO;
    let span_ms = 3 * CONFIG.announce_interval_ms;
    while now.millis_since(Time::ZERO) < span_ms {
        d.receive(now, ATTACHMENT, &stale);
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
    let mut d = peering_side(1, &[1, 2])?;
    let heard = Time::from_millis(10);
    d.receive(heard, ATTACHMENT, &announcement(1, 5_000, "old-run")?);
    let settle = heard.plus_millis(CONFIG.startup_interval_ms);
    let early = run(&mut d, heard, settle, 1);
    assert_eq!(own_seqs(&early)?, vec![5_001]);
    Ok(())
}

#[test]
fn an_origin_that_hears_its_seq_with_other_addresses_announces_one_above_it() -> TestResult {
    let mut d = peering_side(1, &[1, 2])?;
    let current = 1_001;
    let heard = Time::from_millis(10);
    d.receive(heard, ATTACHMENT, &announcement(1, current, "restored-vm")?);
    let settle = heard.plus_millis(CONFIG.startup_interval_ms);
    assert_eq!(own_seqs(&run(&mut d, heard, settle, 1))?, vec![current + 1]);
    Ok(())
}

#[test]
fn own_current_forged_and_over_ceiling_copies_change_nothing() -> TestResult {
    let mut d = peering_side(1, &[1, 2])?;
    let now = Time::from_millis(10);
    d.receive(now, ATTACHMENT, &announcement(1, 1_001, "addr-1")?);
    d.receive(
        now.plus_millis(200),
        ATTACHMENT,
        &announcement(1, 500, "older")?,
    );
    let mut forged = Announce::decode(&announcement(1, 9_000, "x")?)?;
    forged.body.addrs = addrs("forged")?;
    d.receive(now.plus_millis(400), ATTACHMENT, &forged.encode());
    d.receive(
        now.plus_millis(600),
        ATTACHMENT,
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
    let mut d = peering_side(1, &[1, 2])?;
    let mut now = Time::from_millis(10);
    let mut seq = 5_000;
    let mut announced = 0;
    let span_ms = 3 * CONFIG.announce_interval_ms;
    while now.millis_since(Time::ZERO) < span_ms {
        d.receive(now, ATTACHMENT, &announcement(1, seq, "twin")?);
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
    let mut peer = peering_side(low, &[1, 2])?;
    peer.receive(
        Time::ZERO,
        ATTACHMENT,
        &announcement(high, 5_000, "before")?,
    );
    drain(&mut peer);
    peer.dial_failed(Time::ZERO, DialTarget::Peer(on(id(high))));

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
            peer.receive(now, ATTACHMENT, &bytes);
        }
        let out = drain(&mut peer);
        for (to, at) in dials(&out) {
            peer.dial_failed(now, DialTarget::Peer(on(to)));
            dialed.push((to, at));
        }
        for bytes in announces(&out) {
            restarted.receive(now, ATTACHMENT, &bytes);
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
        p1.receive(
            Time::ZERO,
            ATTACHMENT,
            &announcement(r_seed, 5_000, "before")?,
        );
        p2.receive(
            Time::ZERO,
            ATTACHMENT,
            &announcement(r_seed, 5_010, "before")?,
        );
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
                        PeeringOutput::Announce { bytes, .. } => sent.push((i, bytes)),
                        PeeringOutput::Dial(Dial::Peer { peer, addr, .. })
                            if peer == r_id && i == 1 =>
                        {
                            p2_has_new_addrs |= addr == b"after";
                            node.dial_failed(now, DialTarget::Peer(on(peer)));
                        }
                        PeeringOutput::Dial(dial) => node.dial_failed(now, dial.target()),
                        PeeringOutput::Close { .. } => {}
                    }
                }
            }
            for (from, bytes) in sent {
                for (to, node) in nodes.iter_mut().enumerate() {
                    if to != from {
                        node.receive(now, ATTACHMENT, &bytes);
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
    let mut d = peering_side(low, &[1, 2])?;
    d.receive(Time::ZERO, ATTACHMENT, &announcement(high, 5_000, "x")?);
    drain(&mut d);
    d.receive(
        Time::from_millis(100),
        ATTACHMENT,
        &announcement(high, 10, "y")?,
    );
    d.receive(
        Time::from_millis(130),
        ATTACHMENT,
        &announcement(high, 5_001, "z")?,
    );
    let out = run(&mut d, Time::from_millis(130), Time::from_millis(1_000), 10);
    assert_eq!(announces_of(&out, high), Vec::<Vec<u8>>::new());
    Ok(())
}

#[test]
fn a_cancelled_copy_counts_toward_the_rate() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = peering_side(low, &[1, 2])?;
    let held = announcement(high, 5_000, "x")?;
    d.receive(Time::ZERO, ATTACHMENT, &held);
    drain(&mut d);
    d.receive(
        Time::from_millis(100),
        ATTACHMENT,
        &announcement(high, 10, "y")?,
    );
    d.receive(Time::from_millis(110), ATTACHMENT, &held);
    d.receive(
        Time::from_millis(120),
        ATTACHMENT,
        &announcement(high, 11, "y")?,
    );
    let before_allowed = Time::from_millis(110 + CONFIG.announce_interval_ms - 1);
    let out = run(&mut d, Time::from_millis(120), before_allowed, 10);
    assert_eq!(announces_of(&out, high), Vec::<Vec<u8>>::new());
    Ok(())
}

#[test]
fn a_scheduled_copy_keeps_the_timer_due() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = peering_side(low, &[1, 2])?;
    d.receive(Time::ZERO, ATTACHMENT, &announcement(high, 5_000, "x")?);
    drain(&mut d);
    let stale_at = Time::from_millis(100);
    d.receive(stale_at, ATTACHMENT, &announcement(high, 10, "y")?);
    assert!(wakes_at(&d) <= stale_at.plus_millis(CONFIG.startup_interval_ms));
    Ok(())
}

// The neighbour limit and attachments.

fn announced_addrs(outputs: &[PeeringOutput]) -> TestResult<Vec<AddrList>> {
    announces(outputs)
        .iter()
        .map(|bytes| Ok(Announce::decode(bytes)?.body.addrs))
        .collect()
}

#[test]
fn a_full_node_announces_no_addresses_and_announces_them_again_soon_after_a_slot_frees()
-> TestResult {
    let seeds = seeds_ascending(2);
    let peer = id(seeds[1]);
    let mut d = limited(seeds[0], &seeds, 1)?;
    let up = Time::from_millis(10);
    assert!(d.link_up(up, link(1), peer, ATTACHMENT, LinkKind::Accepted));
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
    d.link_down(down, link(1));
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
fn an_older_announcement_on_another_attachment_is_not_stale() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = peering_side(low, &[1, 2])?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("mine-on-2")?);
    drain(&mut d);
    d.receive(
        Time::from_millis(10),
        ATTACHMENT,
        &announcement(high, 21, "high-on-1")?,
    );
    d.receive(
        Time::from_millis(10),
        ATTACHMENT2,
        &announcement(high, 20, "high-on-2")?,
    );
    let out = run(&mut d, Time::from_millis(10), Time::from_millis(600), 1);
    assert_eq!(
        announces_of(&out, high),
        Vec::<Vec<u8>>::new(),
        "an older copy on another attachment was answered as stale"
    );
    Ok(())
}

#[test]
fn honest_announcements_on_two_attachments_are_both_accepted_even_when_sent_together() -> TestResult
{
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("mine-on-2")?);
    drain(&mut d);
    let t = Time::from_millis(10);
    d.receive(t, ATTACHMENT, &announcement(high, 20, "high-on-1")?);
    d.receive(t, ATTACHMENT2, &announcement(high, 21, "high-on-2")?);
    let later = t.plus_millis(CONFIG.backoff_min_ms);
    for now in [t, later] {
        d.handle_timeout(now);
        let mut dialed = dialed_at(&drain(&mut d), peer);
        dialed.sort();
        assert_eq!(
            dialed,
            [
                (ATTACHMENT, b"high-on-1".to_vec()),
                (ATTACHMENT2, b"high-on-2".to_vec())
            ],
            "the address heard on each attachment, at {now:?}"
        );
        for target in [on(peer), elsewhere(peer)] {
            d.dial_failed(now, DialTarget::Peer(target));
            assert_eq!(
                dialed_at(&drain(&mut d), peer),
                [],
                "went on to the address of the other attachment"
            );
        }
    }
    Ok(())
}

#[test]
fn a_copy_is_given_back_on_the_attachment_the_stale_one_arrived_on() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = peering_side(low, &[1, 2])?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("mine-on-2")?);
    drain(&mut d);
    let held = announcement(high, 5_000, "on-2")?;
    d.receive(Time::ZERO, ATTACHMENT2, &held);
    d.receive(Time::ZERO, ATTACHMENT, &announcement(high, 5_001, "on-1")?);
    drain(&mut d);
    d.receive(
        Time::from_millis(100),
        ATTACHMENT2,
        &announcement(high, 10, "restarted")?,
    );
    let out = run(&mut d, Time::from_millis(100), Time::from_millis(400), 1);
    let given: Vec<(AttachmentId, Vec<u8>)> = out
        .into_iter()
        .filter_map(|o| match o {
            PeeringOutput::Announce { attachment, bytes } if bytes == held => {
                Some((attachment, bytes))
            }
            _ => None,
        })
        .collect();
    assert_eq!(given, vec![(ATTACHMENT2, held)]);
    Ok(())
}

#[test]
fn each_attachment_gets_its_own_addresses_and_rising_seqs() -> TestResult {
    let mut d = peering_side(1, &[1])?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("on-2")?);
    let out = drain(&mut d);
    let mut seen = Vec::new();
    for o in &out {
        if let PeeringOutput::Announce { attachment, bytes } = o {
            let a = Announce::decode(bytes)?;
            seen.push((*attachment, a.body.addrs, a.body.seq));
        }
    }
    assert_eq!(seen.len(), 2, "{seen:?}");
    assert!(
        seen.iter()
            .any(|(s, a, _)| *s == ATTACHMENT && *a == addrs("addr-1").unwrap_or_default())
    );
    assert!(
        seen.iter()
            .any(|(s, a, _)| *s == ATTACHMENT2 && *a == addrs("on-2").unwrap_or_default())
    );
    assert_ne!(seen[0].2, seen[1].2, "two attachments shared one seq");
    Ok(())
}

#[test]
fn an_attachment_going_down_forgets_only_what_was_heard_there() -> TestResult {
    let seeds = seeds_ascending(3);
    let mut d = peering_side(seeds[0], &seeds)?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("mine-on-2")?);
    drain(&mut d);
    let (both, only2) = (id(seeds[1]), id(seeds[2]));
    d.receive(Time::ZERO, ATTACHMENT, &announcement(seeds[1], 10, "b1")?);
    d.receive(Time::ZERO, ATTACHMENT2, &announcement(seeds[1], 11, "b2")?);
    d.receive(Time::ZERO, ATTACHMENT2, &announcement(seeds[2], 10, "c2")?);
    for (peer, _) in dials(&drain(&mut d)) {
        d.dial_failed(Time::ZERO, DialTarget::Peer(on(peer)));
    }
    d.attachment_down(Time::from_millis(5), ATTACHMENT2);
    assert_eq!(d.known().copied().collect::<Vec<_>>(), vec![both]);
    assert!(!d.known().any(|p| *p == only2));
    let later = Time::from_millis(CONFIG.backoff_max_ms);
    d.handle_timeout(later);
    let redial = dials(&drain(&mut d));
    assert_eq!(
        redial,
        vec![(both, addrs("b1")?)],
        "re-dialed at a forgotten attachment's address"
    );
    d.receive(later, ATTACHMENT2, &announcement(seeds[2], 20, "c2")?);
    assert_eq!(d.known().count(), 1, "heard on an attachment that is down");
    let out = run(
        &mut d,
        later,
        later.plus_millis(CONFIG.announce_interval_ms),
        10,
    );
    assert!(
        out.iter()
            .all(|o| !matches!(o, PeeringOutput::Announce { attachment, .. } if *attachment == ATTACHMENT2)),
        "announced on an attachment that is down"
    );
    Ok(())
}

#[test]
fn reaching_the_limit_is_announced_soon_even_after_an_early_announcement_at_start() -> TestResult {
    let seeds = seeds_ascending(3);
    let mut d = limited(seeds[2], &seeds, 1)?;
    let heard = Time::from_millis(10);
    d.receive(heard, ATTACHMENT, &announcement(seeds[0], 10, "low")?);
    d.receive(heard, ATTACHMENT, &announcement(seeds[1], 10, "mid")?);
    let up = Time::from_millis(1_000);
    let early = run(&mut d, heard, up, 1);
    assert!(
        !announces(&early).is_empty(),
        "hearing peers announced nothing early"
    );
    assert!(d.link_up(up, link(1), id(seeds[0]), ATTACHMENT, LinkKind::Accepted));
    let full_by = up.plus_millis(CONFIG.startup_interval_ms);
    assert_eq!(
        announced_addrs(&run(&mut d, up, full_by, 1))?,
        vec![AddrList::default()],
        "reaching the limit waited for the regular schedule"
    );
    Ok(())
}

#[test]
fn an_adaptive_node_that_first_hears_a_peer_wakes_no_earlier_than_now() -> TestResult {
    let config = messaging_proto::PeeringConfig {
        topology: messaging_proto::Topology::Adaptive,
        ..CONFIG
    };
    let mut d = started(
        key(1)?,
        trusted(&[1, 2])?,
        config,
        addrs("here")?,
        0,
        0,
        Time::ZERO,
    )?;
    let now = Time::from_millis(50);
    d.receive(now, ATTACHMENT, &announcement(2, 5, "remote")?);
    assert!(wakes_at(&d) >= now);
    Ok(())
}

#[test]
fn either_id_dials_an_announced_peer_on_the_adaptive_topology() -> TestResult {
    let config = messaging_proto::PeeringConfig {
        topology: messaging_proto::Topology::Adaptive,
        ..CONFIG
    };
    let (low, high) = two_seeds_low_first();
    for (me, other) in [(low, high), (high, low)] {
        let mut d = peering_side_with(me, &[1, 2], config)?;
        let heard = Time::from_millis(100);
        d.receive(heard, ATTACHMENT, &announcement(other, 5, "remote")?);
        let dialed = dials(&run(&mut d, heard, Time::from_millis(2_100), 10));
        assert_eq!(dialed, vec![(id(other), addrs("remote")?)], "node {me}");
    }
    Ok(())
}

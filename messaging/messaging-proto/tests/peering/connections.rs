//! Whom a node dials, on which attachment, at which address and when, and which
//! links it admits and keeps.

use crate::{
    ATTACHMENT, ATTACHMENT2, CONFIG, PeeringOutput, PeeringSide, TestResult, addrs, announcement,
    at_seed, dialed_at, dials, drain, elsewhere, greeting, id, key, limited, link, on,
    peering_side, peering_side_with, run, seeds_ascending, trusted, two_seeds_low_first, wakes_at,
};
use messaging_identity::public_key;
use messaging_proto::{
    AttachmentId, Dial, DialTarget, LinkId, LinkKind, PeeringConfig, Refused, StaticId, Time,
};
use messaging_testkit::linked_on;
use messaging_wire::{AddrList, NodeId, Origin};

#[test]
fn lower_id_dials_the_higher_at_its_signed_addresses_and_the_higher_never_dials() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut lower = peering_side(low, &[1, 2])?;
    let mut higher = peering_side(high, &[1, 2])?;

    lower.receive(
        Time::ZERO,
        ATTACHMENT,
        &announcement(high, 5, "where-high-is")?,
    );
    higher.receive(
        Time::ZERO,
        ATTACHMENT,
        &announcement(low, 5, "where-low-is")?,
    );

    assert_eq!(
        dials(&drain(&mut lower)),
        vec![(id(high), addrs("where-high-is")?)]
    );
    assert_eq!(dials(&drain(&mut higher)), vec![]);
    Ok(())
}

fn announcement_at(seed: u8, seq: u64, at: &[&str]) -> TestResult<Vec<u8>> {
    let addrs = AddrList::new(at.iter().map(|addr| addr.as_bytes().to_vec()))?;
    Ok(key(seed)?.sign_announce(seq, addrs).as_announce().encode())
}

#[test]
fn a_dial_names_one_address_and_a_failed_one_moves_on_to_the_next_at_once() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    let now = Time::ZERO;
    d.receive(
        now,
        ATTACHMENT,
        &announcement_at(high, 5, &["first", "second"])?,
    );
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [(ATTACHMENT, b"first".to_vec())]
    );

    d.dial_failed(now, DialTarget::Peer(on(peer)));
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [(ATTACHMENT, b"second".to_vec())],
        "the next address waited"
    );

    d.dial_failed(now, DialTarget::Peer(on(peer)));
    assert_eq!(dialed_at(&drain(&mut d), peer), []);
    assert!(
        wakes_at(&d) >= now.plus_millis(CONFIG.backoff_min_ms / 2),
        "the dial of the peer came round again without a backoff"
    );
    Ok(())
}

#[test]
fn a_dial_that_reaches_another_peer_is_refused_and_the_next_address_is_dialed_at_once() -> TestResult
{
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2, 3])?;
    let now = Time::ZERO;
    d.receive(
        now,
        ATTACHMENT,
        &announcement_at(high, 5, &["stale", "fresh"])?,
    );
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [(ATTACHMENT, b"stale".to_vec())]
    );

    let taken = d.link_up(
        now,
        link(1),
        id(3),
        ATTACHMENT,
        LinkKind::Dialed(DialTarget::Peer(on(peer))),
    );
    assert!(
        !taken,
        "a link to another peer was taken for the dial of {peer:?}"
    );
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [(ATTACHMENT, b"fresh".to_vec())],
        "the next address waited"
    );
    Ok(())
}

#[test]
fn a_failed_dial_of_a_peer_linked_meanwhile_ends_and_backs_off_instead_of_moving_on() -> TestResult
{
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    let now = Time::ZERO;
    d.receive(
        now,
        ATTACHMENT,
        &announcement_at(high, 5, &["first", "second"])?,
    );
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [(ATTACHMENT, b"first".to_vec())]
    );
    assert!(d.link_up(now, link(1), peer, ATTACHMENT, LinkKind::Accepted));

    d.dial_failed(now, DialTarget::Peer(on(peer)));
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [],
        "dialed a peer a link is already up to"
    );

    d.link_down(now, link(1));
    d.handle_timeout(now.plus_millis(CONFIG.backoff_min_ms / 2 - 1));
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [],
        "the dial of the peer came round again without a backoff"
    );
    d.handle_timeout(now.plus_millis(CONFIG.backoff_min_ms));
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [(ATTACHMENT, b"first".to_vec())],
        "the dial of the peer stayed in flight"
    );
    Ok(())
}

#[test]
fn failed_dials_back_off_with_jitter_up_to_the_limit_and_a_link_resets_it() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    let mut now = Time::ZERO;
    d.receive(now, ATTACHMENT, &announcement(high, 1, "a")?);
    drain(&mut d);

    let mut base = CONFIG.backoff_min_ms;
    for _ in 0..6 {
        d.dial_failed(now, DialTarget::Peer(on(peer)));
        let failed_at = now;
        let redialed_at = loop {
            now = wakes_at(&d);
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

    assert!(d.link_up(
        now,
        link(1),
        peer,
        ATTACHMENT,
        LinkKind::Dialed(DialTarget::Peer(on(peer)))
    ));
    d.link_adjacent(now, link(1));
    now = now.plus_millis(CONFIG.stable_link_ms);
    d.link_down(now, link(1));
    assert_eq!(
        dials(&drain(&mut d)).len(),
        1,
        "lost stable link not re-dialed at once"
    );
    d.dial_failed(now, DialTarget::Peer(on(peer)));
    assert!(wakes_at(&d).millis_since(now) < CONFIG.backoff_min_ms);
    Ok(())
}

/// The two kinds of target a node dials.
#[derive(Debug, Clone, Copy)]
enum Kind {
    Discovered,
    Static,
}

/// The node with the lower id of two, whose one target is the other, of `kind`.
struct Dialing {
    d: PeeringSide,
    peer: NodeId,
    target: DialTarget,
}

impl Dialing {
    /// The node right after its first dial of the target, which it makes at once.
    fn new(kind: Kind) -> TestResult<Self> {
        let (low, high) = two_seeds_low_first();
        let mut d = peering_side(low, &[1, 2])?;
        let target = match kind {
            Kind::Discovered => {
                d.receive(Time::ZERO, ATTACHMENT, &announcement(high, 1, "a")?);
                DialTarget::Peer(on(id(high)))
            }
            Kind::Static => at_seed(d.add_static(Time::ZERO)),
        };
        let mut dialing = Self {
            d,
            peer: id(high),
            target,
        };
        dialing.redialed(Time::ZERO, 1)?;
        Ok(dialing)
    }

    fn failed(&mut self, now: Time) {
        self.d.dial_failed(now, self.target);
    }

    fn dials_target(&self, outputs: &[PeeringOutput]) -> bool {
        outputs.iter().any(
            |output| matches!(output, PeeringOutput::Dial(dial) if dial.target() == self.target),
        )
    }

    /// Steps the node from `from` until it dials its target, and returns when; fails
    /// when that is not within `within_ms`.
    fn redialed(&mut self, from: Time, within_ms: u64) -> TestResult<Time> {
        let mut now = from;
        loop {
            let outputs = drain(&mut self.d);
            if self.dials_target(&outputs) {
                return Ok(now);
            }
            now = wakes_at(&self.d);
            if now.millis_since(from) >= within_ms {
                return Err(format!("{:?} not dialed within {within_ms} ms", self.target).into());
            }
            self.d.handle_timeout(now);
        }
    }

    /// Brings `link` up as the node's dial of its target at `now`, adjacent at once,
    /// and takes it down after `lasted_ms`; returns when.
    fn linked_for(&mut self, now: Time, link: LinkId, lasted_ms: u64) -> TestResult<Time> {
        let kind = LinkKind::Dialed(self.target);
        if !self.d.link_up(now, link, self.peer, ATTACHMENT, kind) {
            return Err(format!("{kind:?}: link refused").into());
        }
        self.d.link_adjacent(now, link);
        let down = now.plus_millis(lasted_ms);
        self.d.link_down(down, link);
        Ok(down)
    }
}

/// B: a static address that cannot be reached costs a bounded number of dials: each
/// failure doubles the backoff, jittered, from the shortest up to `probe_max_ms`.
#[test]
fn a_static_address_that_cannot_be_reached_is_dialed_ever_more_rarely_up_to_the_probe_cap()
-> TestResult {
    let window_ms = 60_000;
    let mut t = Dialing::new(Kind::Static)?;
    let mut now = Time::ZERO;
    let mut made = 1u64;
    loop {
        t.failed(now);
        now = t.redialed(now, CONFIG.backoff_max_ms)?;
        if now.millis_since(Time::ZERO) >= window_ms {
            break;
        }
        made += 1;
    }
    let doublings = u64::from((CONFIG.probe_max_ms / CONFIG.backoff_min_ms).ilog2());
    let most = window_ms / (CONFIG.probe_max_ms / 2) + doublings + 1;
    assert!(
        made <= most,
        "{made} dials of a dead static address in {window_ms} ms, more than {most}"
    );

    let mut t = Dialing::new(Kind::Static)?;
    let mut now = Time::ZERO;
    let mut base = CONFIG.backoff_min_ms;
    for attempt in 0..8 {
        t.failed(now);
        let failed_at = now;
        now = t.redialed(now, base)?;
        let wait = now.millis_since(failed_at);
        assert!(
            (base / 2..base).contains(&wait),
            "attempt {attempt}: dialed again after {wait} ms with base {base}"
        );
        base = (base * 2).min(CONFIG.probe_max_ms);
    }
    Ok(())
}

/// B, C: a static dial that could not connect also says why the link before it was
/// lost young: the address went away. It caps the backoff that flapping grew at
/// `probe_max_ms`, so a link that comes and goes with range is dialed again within
/// that in every contact.
#[test]
fn a_failed_static_dial_caps_the_backoff_that_flapping_grew() -> TestResult {
    let short = CONFIG.stable_link_ms - 1;
    let mut t = Dialing::new(Kind::Static)?;
    let mut now = Time::ZERO;
    for flap in 0..3u64 {
        let lost = t.linked_for(now, link(flap), short)?;
        now = t.redialed(lost, CONFIG.backoff_max_ms)?;
    }
    t.failed(now);
    now = t.redialed(now, CONFIG.probe_max_ms)?;
    let lost = t.linked_for(now, link(3), short)?;
    let wait = t.redialed(lost, CONFIG.probe_max_ms)?.millis_since(lost);
    assert!(
        wait >= CONFIG.probe_max_ms / 2,
        "dialed again {wait} ms after a flap that followed a failed dial"
    );
    Ok(())
}

/// B: a static address that answered with a key the node does not trust waits the
/// longest backoff, jittered, from the first such answer: only a change of
/// configuration mends it, so neither repeating the dial nor an attachment does.
#[test]
fn a_static_address_that_answers_with_an_untrusted_key_is_dialed_again_after_the_longest_backoff()
-> TestResult {
    let stranger = public_key([0xaa; 32]);
    for by_link_layer in [true, false] {
        let mut t = Dialing::new(Kind::Static)?;
        let mut now = Time::ZERO;
        for attempt in 0..3 {
            if by_link_layer {
                t.d.dial_untrusted(now, t.target);
            } else {
                let reached =
                    t.d.core
                        .link_up(now, &stranger, ATTACHMENT, LinkKind::Dialed(t.target));
                assert_eq!(reached, Err(Refused::Untrusted));
            }
            if attempt == 1 {
                t.d.attachment_up(now, ATTACHMENT2, addrs("another")?);
            }
            let answered = now;
            now = t.redialed(now, CONFIG.backoff_max_ms)?;
            let wait = now.millis_since(answered);
            assert!(
                wait >= CONFIG.backoff_max_ms / 2,
                "link layer {by_link_layer}, attempt {attempt}: dialed again after {wait} ms"
            );
        }
    }
    Ok(())
}

/// B: an attachment that comes up, or whose addresses change, may bring back a static
/// address that could not be reached: it is dialed at once and its backoff starts
/// over, from that attachment and from no other. One announced again unchanged brings
/// nothing.
#[test]
fn a_new_or_changed_attachment_dials_a_static_address_that_could_not_be_reached_at_once()
-> TestResult {
    let mut t = Dialing::new(Kind::Static)?;
    let mut now = Time::ZERO;
    for _ in 0..4 {
        t.failed(now);
        now = t.redialed(now, CONFIG.probe_max_ms)?;
    }
    let DialTarget::Static { id, .. } = t.target else {
        return Err("not a static address".into());
    };
    let from = |attachment| DialTarget::Static { id, attachment };
    let (low, _) = two_seeds_low_first();
    for (attachment, addrs, changed) in [
        (ATTACHMENT, addrs(&format!("addr-{low}"))?, false),
        (ATTACHMENT2, addrs("new")?, true),
        (ATTACHMENT, addrs("changed")?, true),
        (ATTACHMENT2, addrs("changed too")?, true),
    ] {
        for target in [ATTACHMENT, ATTACHMENT2].map(from) {
            t.d.dial_failed(now, target);
        }
        t.target = from(attachment);
        t.d.attachment_up(now, attachment, addrs);
        let outputs = drain(&mut t.d);
        let expected: Vec<_> = changed.then_some(t.target).into_iter().collect();
        let dialed = outputs.iter().filter_map(|output| match output {
            PeeringOutput::Dial(dial) => Some(dial.target()),
            _ => None,
        });
        assert_eq!(
            dialed.collect::<Vec<_>>(),
            expected,
            "{attachment:?}, changed {changed}: dialed at once, from there only"
        );
        if !changed {
            now = t.redialed(now, CONFIG.probe_max_ms)?;
            continue;
        }
        t.failed(now);
        let failed_at = now;
        now = t.redialed(now, CONFIG.backoff_min_ms)?;
        assert!(
            now.millis_since(failed_at) >= CONFIG.backoff_min_ms / 2,
            "{attachment:?}: the backoff did not start over"
        );
    }
    Ok(())
}

/// B: a stable link to a static address that ends may mean the address comes back
/// soon: it is dialed at once, and the backoff its earlier failures grew starts over.
#[test]
fn a_stable_static_link_that_ends_starts_the_backoff_of_its_address_over() -> TestResult {
    let mut t = Dialing::new(Kind::Static)?;
    let mut now = Time::ZERO;
    for _ in 0..4 {
        t.failed(now);
        now = t.redialed(now, CONFIG.probe_max_ms)?;
    }
    let lost = t.linked_for(now, link(1), CONFIG.stable_link_ms)?;
    now = t.redialed(lost, 1)?;
    t.failed(now);
    let wait = t.redialed(now, CONFIG.backoff_min_ms)?.millis_since(now);
    assert!(
        wait >= CONFIG.backoff_min_ms / 2,
        "dialed again after {wait} ms"
    );
    Ok(())
}

/// A dial of a peer that reached a key its target does not name took no link: a key
/// no member holds, or another member's. The node refuses it as untrusted and dials
/// the peer again, at the backoff of a peer that could not be reached.
#[test]
fn a_dial_that_reaches_a_key_its_target_does_not_name_is_refused_and_dialed_again() -> TestResult {
    let stranger = public_key([0xaa; 32]);
    let mut t = Dialing::new(Kind::Discovered)?;
    let reached = t.d.core.link_up(
        Time::ZERO,
        &stranger,
        ATTACHMENT,
        LinkKind::Dialed(t.target),
    );
    assert_eq!(reached, Err(Refused::Untrusted));
    t.redialed(Time::ZERO, CONFIG.backoff_min_ms)?;

    let (low, high) = two_seeds_low_first();
    let mut d = peering_side(low, &[1, 2, 3])?;
    d.receive(Time::ZERO, ATTACHMENT, &announcement(high, 1, "a")?);
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    let target = DialTarget::Peer(on(id(high)));
    assert!(
        !d.link_up(
            Time::ZERO,
            link(1),
            id(3),
            ATTACHMENT,
            LinkKind::Dialed(target)
        ),
        "a dial for {high} took a link to 3"
    );
    let redialed = loop {
        let now = wakes_at(&d);
        if now.millis_since(Time::ZERO) >= CONFIG.backoff_min_ms {
            break false;
        }
        d.handle_timeout(now);
        if dials(&drain(&mut d))
            .iter()
            .any(|(peer, _)| *peer == id(high))
        {
            break true;
        }
    };
    assert!(redialed, "{high} not dialed again after its dial reached 3");
    Ok(())
}

/// C: a link that came up and was lost before it proved stable is flapping: each such
/// loss doubles the backoff, jittered, up to the longest, for a discovered peer and a
/// static address alike, and a link that proved stable resets it.
#[test]
fn flapping_links_double_the_backoff_up_to_the_longest_and_a_stable_link_resets_it() -> TestResult {
    let short = CONFIG.stable_link_ms - 1;
    for kind in [Kind::Discovered, Kind::Static] {
        let mut t = Dialing::new(kind)?;
        let mut now = Time::ZERO;
        let mut base = CONFIG.backoff_min_ms;
        for flap in 0..6u64 {
            let lost = t.linked_for(now, link(flap), short)?;
            now = t.redialed(lost, base)?;
            let wait = now.millis_since(lost);
            assert!(
                (base / 2..base).contains(&wait),
                "{kind:?}, flap {flap}: dialed again after {wait} ms with base {base}"
            );
            base = (base * 2).min(CONFIG.backoff_max_ms);
        }

        let lost = t.linked_for(now, link(10), CONFIG.stable_link_ms)?;
        now = t.redialed(lost, 1)?;
        let lost = t.linked_for(now, link(11), short)?;
        let wait = t.redialed(lost, CONFIG.backoff_min_ms)?.millis_since(lost);
        assert!(
            wait >= CONFIG.backoff_min_ms / 2,
            "{kind:?}: dialed again {wait} ms after a stable link and a flap"
        );
    }
    Ok(())
}

/// C: a link proves stable by being adjacent for `stable_link_ms`; one that never
/// became adjacent backs off however long it was up.
#[test]
fn a_dialed_link_that_never_became_adjacent_is_short_lived_however_long_it_lasted() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    d.receive(Time::ZERO, ATTACHMENT, &announcement(high, 1, "a")?);
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    assert!(d.link_up(
        Time::ZERO,
        link(1),
        peer,
        ATTACHMENT,
        LinkKind::Dialed(DialTarget::Peer(on(peer)))
    ));
    let down_at = Time::from_millis(3 * CONFIG.stable_link_ms);
    d.link_down(down_at, link(1));
    assert_eq!(
        dials(&drain(&mut d)),
        vec![],
        "a link that never became adjacent was taken as stable"
    );
    let redialed_at = loop {
        let now = wakes_at(&d);
        d.handle_timeout(now);
        if !dials(&drain(&mut d)).is_empty() {
            break now;
        }
        assert!(now.millis_since(down_at) < CONFIG.backoff_min_ms);
    };
    let wait = redialed_at.millis_since(down_at);
    assert!(
        (CONFIG.backoff_min_ms / 2..CONFIG.backoff_min_ms).contains(&wait),
        "re-dialed after {wait} ms"
    );
    Ok(())
}

#[test]
fn an_announcement_after_a_failed_dial_retries_once_without_waiting() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    d.receive(Time::ZERO, ATTACHMENT, &announcement(high, 1, "a")?);
    drain(&mut d);
    for _ in 0..4 {
        d.dial_failed(Time::ZERO, DialTarget::Peer(on(peer)));
    }
    d.receive(
        Time::from_millis(200),
        ATTACHMENT,
        &announcement(high, 2, "a")?,
    );
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    d.receive(
        Time::from_millis(400),
        ATTACHMENT,
        &announcement(high, 3, "a")?,
    );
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
    let mut d = peering_side(low, &[1, 2])?;
    assert!(d.link_up(Time::ZERO, link(1), peer, ATTACHMENT, LinkKind::Accepted));
    d.receive(Time::ZERO, ATTACHMENT, &announcement(high, 1, "a")?);
    assert_eq!(dials(&drain(&mut d)), vec![]);
    Ok(())
}

// Several attachments.

/// The node of `seed` on ATTACHMENT, eth0 in these tests, and on ATTACHMENT2, wlan0.
fn two_attachments(seed: u8, trust: &[u8], config: PeeringConfig) -> TestResult<PeeringSide> {
    let mut d = PeeringSide::new(
        key(seed)?,
        trusted(trust)?,
        config,
        1_000,
        u64::from(seed),
        Time::ZERO,
    )?;
    d.attachment_up(Time::ZERO, ATTACHMENT, addrs(&format!("eth0-{seed}"))?);
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs(&format!("wlan0-{seed}"))?);
    drain(&mut d);
    Ok(d)
}

/// Runs `d` from `from` to `to` a startup interval at a time, hearing `seed` at each
/// step on each attachment of `on` with the address beside it; what `d` decided.
fn hearing(
    d: &mut PeeringSide,
    seed: u8,
    on: &[(AttachmentId, &str)],
    from: Time,
    to: Time,
) -> TestResult<Vec<PeeringOutput>> {
    let mut outputs = Vec::new();
    let mut now = from;
    while now <= to {
        let seq = 1_000_000 + now.as_millis();
        for (attachment, addr) in on {
            d.receive(now, *attachment, &announcement(seed, seq, addr)?);
        }
        d.handle_timeout(now);
        outputs.extend(drain(d));
        now = now.plus_millis(CONFIG.startup_interval_ms);
    }
    Ok(outputs)
}

const TWO_MINUTES: u64 = 120_000;

/// A peer linked over one attachment is not dialed there again, though it is heard for two
/// minutes, whether the link is accepted or dialed. It is dialed on the other attachment it is
/// heard on, once, as that dial goes on.
#[test]
fn a_linked_peer_is_dialed_on_the_other_attachment_it_is_heard_on_and_not_again_where_it_is_linked()
-> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    for kind in [
        LinkKind::Accepted,
        LinkKind::Dialed(DialTarget::Peer(elsewhere(peer))),
    ] {
        let mut d = two_attachments(low, &[1, 2], CONFIG)?;
        assert!(d.link_up(Time::ZERO, link(1), peer, ATTACHMENT2, kind));
        let both = [(ATTACHMENT, "eth0"), (ATTACHMENT2, "wlan0")];
        let until = Time::from_millis(TWO_MINUTES);
        let out = hearing(&mut d, high, &both, Time::ZERO, until)?;
        let there = [(ATTACHMENT, b"eth0".to_vec())];
        assert_eq!(dialed_at(&out, peer), there, "{kind:?}");
    }
    Ok(())
}

#[test]
fn a_failed_dial_of_an_unlinked_peer_does_not_move_on_to_an_attachment_a_link_to_it_came_up_on()
-> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    for accepted_on in [ATTACHMENT2, ATTACHMENT] {
        let mut d = two_attachments(low, &[1, 2], HELD)?;
        d.receive(Time::ZERO, ATTACHMENT2, &announcement(high, 1, "wlan0")?);
        d.receive(Time::ZERO, ATTACHMENT, &announcement(high, 1, "eth0")?);
        drain(&mut d);
        let now = Time::from_millis(HELD.select_hold_ms);
        d.handle_timeout(now);
        assert_eq!(
            dialed_at(&drain(&mut d), peer),
            [
                (ATTACHMENT, b"eth0".to_vec()),
                (ATTACHMENT2, b"wlan0".to_vec())
            ]
        );
        assert!(d.link_up(now, link(1), peer, accepted_on, LinkKind::Accepted));
        d.link_adjacent(now, link(1));
        drain(&mut d);
        d.dial_failed(now, DialTarget::Peer(on(peer)));
        assert_eq!(
            dialed_at(&drain(&mut d), peer),
            [],
            "accepted on {accepted_on:?}"
        );
    }
    Ok(())
}

/// A peer heard on two attachments is a target of each: it is dialed on both once the hold is
/// over, each at the address heard there, and a dial that fails does not move on to the other.
#[test]
fn an_unlinked_peer_is_dialed_on_each_attachment_at_the_address_heard_there() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let [eth0, wlan0] = [(ATTACHMENT, "eth0"), (ATTACHMENT2, "wlan0")];
    for (earlier, later) in [(eth0, wlan0), (wlan0, eth0)] {
        let mut d = two_attachments(low, &[1, 2], HELD)?;
        for (ms, (attachment, addr)) in [(0, earlier), (10, later)] {
            let heard = announcement(high, 1, addr)?;
            d.receive(Time::from_millis(ms), attachment, &heard);
        }
        let due = Time::from_millis(HELD.select_hold_ms + 10);
        let mut dialed = dialed_at(&run(&mut d, Time::ZERO, due, 10), peer);
        dialed.sort();
        assert_eq!(
            dialed,
            [eth0, wlan0].map(|(attachment, addr)| (attachment, addr.as_bytes().to_vec()))
        );
        for target in [on(peer), elsewhere(peer)] {
            d.dial_failed(due, DialTarget::Peer(target));
            assert_eq!(dialed_at(&drain(&mut d), peer), []);
        }
    }
    Ok(())
}

/// A link that a dial brings up is on the attachment dialed from: it ends with that attachment
/// and with no other.
#[test]
fn a_dialed_link_ends_with_the_attachment_it_was_dialed_on() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = two_attachments(low, &[1, 2], CONFIG)?;
    let kind = LinkKind::Dialed(DialTarget::Peer(elsewhere(peer)));
    d.receive(Time::ZERO, ATTACHMENT2, &announcement(high, 1, "wlan0")?);
    assert_eq!(dialed_at(&drain(&mut d), peer).len(), 1);
    assert!(d.link_up(Time::ZERO, link(1), peer, ATTACHMENT2, kind));
    d.attachment_down(Time::ZERO, ATTACHMENT);
    assert_eq!(drain(&mut d), []);
    d.attachment_down(Time::ZERO, ATTACHMENT2);
    assert_eq!(drain(&mut d), [PeeringOutput::Close { link: link(1) }]);
    Ok(())
}

const HELD: PeeringConfig = PeeringConfig {
    select_hold_ms: 1_000,
    ..CONFIG
};

#[test]
fn a_newly_chosen_peer_is_dialed_only_after_the_hold() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = peering_side_with(low, &[1, 2], HELD)?;
    d.receive(Time::ZERO, ATTACHMENT, &announcement(high, 1, "a")?);
    assert_eq!(dials(&drain(&mut d)), vec![]);
    let almost = Time::from_millis(HELD.select_hold_ms - 1);
    d.handle_timeout(almost);
    assert_eq!(dials(&drain(&mut d)), vec![]);
    let due = Time::from_millis(HELD.select_hold_ms);
    assert!(wakes_at(&d) <= due);
    d.handle_timeout(due);
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    Ok(())
}

#[test]
fn an_inbound_link_during_a_dial_does_not_allow_a_second_dial() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    d.receive(Time::ZERO, ATTACHMENT, &announcement(high, 10, "high")?);
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    assert!(d.link_up(
        Time::from_millis(1),
        link(1),
        peer,
        ATTACHMENT,
        LinkKind::Accepted
    ));
    d.link_down(Time::from_millis(2), link(1));
    assert_eq!(
        dials(&drain(&mut d)),
        vec![],
        "second dial while the first runs"
    );
    assert!(d.link_up(
        Time::from_millis(3),
        link(2),
        peer,
        ATTACHMENT,
        LinkKind::Dialed(DialTarget::Peer(on(peer)))
    ));
    d.link_adjacent(Time::from_millis(3), link(2));
    d.link_down(Time::from_millis(3 + CONFIG.stable_link_ms), link(2));
    assert_eq!(
        dials(&drain(&mut d)).len(),
        1,
        "lost dialed link not re-dialed"
    );
    Ok(())
}

// The neighbour limit and short-lived links.

#[test]
fn links_beyond_the_limit_are_refused_first_come_first_served_but_static_ones_are_not() -> TestResult
{
    let seeds = seeds_ascending(5);
    let ids: Vec<NodeId> = seeds.iter().map(|s| id(*s)).collect();
    let mut d = limited(seeds[0], &seeds, 2)?;
    let now = Time::from_millis(10);
    assert!(d.link_up(now, link(1), ids[1], ATTACHMENT, LinkKind::Accepted));
    assert!(d.link_up(now, link(2), ids[2], ATTACHMENT, LinkKind::Accepted));
    assert!(
        !d.link_up(now, link(3), ids[3], ATTACHMENT, LinkKind::Accepted),
        "third neighbour admitted"
    );
    assert!(
        !d.link_up(
            now,
            link(4),
            ids[3],
            ATTACHMENT,
            LinkKind::Dialed(DialTarget::Peer(on(ids[3])))
        ),
        "own dial beyond the limit admitted"
    );
    assert!(
        d.link_up(now, link(5), ids[1], ATTACHMENT, LinkKind::Accepted),
        "second link to a neighbour refused"
    );
    let index = d.add_static(now);
    assert!(
        d.link_up(
            now,
            link(6),
            ids[4],
            ATTACHMENT,
            LinkKind::Dialed(at_seed(index))
        ),
        "static link refused"
    );

    d.link_down(now, link(2));
    d.link_down(now, link(6));
    assert!(
        d.link_up(now, link(7), ids[3], ATTACHMENT, LinkKind::Accepted),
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
        d.receive(
            Time::ZERO,
            ATTACHMENT,
            &announcement(*seed, 10, &format!("p{i}"))?,
        );
    }
    let first = dials(&drain(&mut d));
    assert_eq!(first.len(), 2, "dialed {first:?} with two free slots");
    for (raw, (peer, _)) in (1..).zip(&first) {
        assert!(d.link_up(
            Time::ZERO,
            link(raw),
            *peer,
            ATTACHMENT,
            LinkKind::Dialed(DialTarget::Peer(on(*peer)))
        ));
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
fn a_failed_dial_of_a_node_filled_meanwhile_ends_and_backs_off_instead_of_moving_on() -> TestResult
{
    let seeds = seeds_ascending(3);
    let (peer, other) = (id(seeds[1]), id(seeds[2]));
    let mut d = limited(seeds[0], &seeds, 1)?;
    let now = Time::ZERO;
    d.receive(
        now,
        ATTACHMENT,
        &announcement_at(seeds[1], 5, &["first", "second"])?,
    );
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [(ATTACHMENT, b"first".to_vec())]
    );
    assert!(d.link_up(now, link(1), other, ATTACHMENT, LinkKind::Accepted));

    d.dial_failed(now, DialTarget::Peer(on(peer)));
    assert_eq!(dialed_at(&drain(&mut d), peer), [], "a full node dialed");

    d.link_down(now, link(1));
    d.handle_timeout(now.plus_millis(CONFIG.backoff_min_ms / 2 - 1));
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [],
        "the dial of the peer came round again without a backoff"
    );
    d.handle_timeout(now.plus_millis(CONFIG.backoff_min_ms));
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [(ATTACHMENT, b"first".to_vec())],
        "the dial of the peer stayed in flight"
    );
    Ok(())
}

#[test]
fn a_peer_that_announces_addresses_again_is_dialed_without_waiting_for_the_backoff() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    d.receive(Time::ZERO, ATTACHMENT, &announcement(high, 10, "a")?);
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    assert!(d.link_up(
        Time::ZERO,
        link(1),
        peer,
        ATTACHMENT,
        LinkKind::Dialed(DialTarget::Peer(on(peer)))
    ));
    d.link_down(Time::from_millis(1), link(1));
    let mut now = Time::from_millis(1);
    for _ in 0..4 {
        d.dial_failed(now, DialTarget::Peer(on(peer)));
        now = now.plus_millis(1);
    }
    d.receive(
        now,
        ATTACHMENT,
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
    d.receive(now, ATTACHMENT, &announcement(high, 12, "a")?);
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
    let mut d = peering_side(low, &[1, 2])?;
    let mut now = Time::ZERO;
    d.receive(now, ATTACHMENT, &announcement(high, 1, "a")?);
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    let mut base = CONFIG.backoff_min_ms;
    let mut seq = 2;
    for round in 0..5u64 {
        assert!(d.link_up(
            now,
            link(round),
            peer,
            ATTACHMENT,
            LinkKind::Dialed(DialTarget::Peer(on(peer)))
        ));
        d.link_adjacent(now, link(round));
        now = now.plus_millis(CONFIG.stable_link_ms - 1);
        d.link_down(now, link(round));
        assert_eq!(
            dials(&drain(&mut d)),
            vec![],
            "round {round}: re-dialed at once"
        );
        let down_at = now;
        let redialed_at = loop {
            now = wakes_at(&d).min(now.plus_millis(CONFIG.startup_interval_ms));
            d.receive(now, ATTACHMENT, &announcement(high, seq, "a")?);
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
fn a_due_target_that_cannot_be_dialed_does_not_keep_the_timer_due() -> TestResult {
    let seeds = seeds_ascending(4);
    let mut d = limited(seeds[0], &seeds, 1)?;
    let now = Time::from_millis(10);
    d.receive(now, ATTACHMENT, &announcement(seeds[1], 10, "one")?);
    d.receive(now, ATTACHMENT, &announcement(seeds[2], 10, "two")?);
    let full = key(seeds[3])?
        .sign_announce(10, AddrList::default())
        .as_announce()
        .encode();
    d.receive(now, ATTACHMENT, &full);
    let dialed = dials(&drain(&mut d));
    assert_eq!(dialed.len(), 1, "dialed beyond the free slot: {dialed:?}");
    d.handle_timeout(now);
    drain(&mut d);
    assert!(
        wakes_at(&d) > now,
        "a target blocked by the limit or without addresses keeps the timer at {:?}",
        wakes_at(&d)
    );
    d.dial_failed(now.plus_millis(5), DialTarget::Peer(on(dialed[0].0)));
    assert_eq!(
        dials(&drain(&mut d)).len(),
        1,
        "the slot freed by a failed dial was not used for the waiting target"
    );
    Ok(())
}

fn static_dials(outputs: &[PeeringOutput]) -> Vec<StaticId> {
    outputs
        .iter()
        .filter_map(|o| match o {
            PeeringOutput::Dial(Dial::Static { id, .. }) => Some(*id),
            PeeringOutput::Announce { .. }
            | PeeringOutput::Dial(Dial::Peer { .. })
            | PeeringOutput::Close { .. } => None,
        })
        .collect()
}

/// Steps `d` from `from` until it dials static target `index`, and returns when.
fn static_redial(
    d: &mut PeeringSide,
    from: Time,
    index: StaticId,
    within_ms: u64,
) -> TestResult<Time> {
    let mut now = from;
    loop {
        if static_dials(&drain(d)).contains(&index) {
            return Ok(now);
        }
        now = wakes_at(d);
        if now.millis_since(from) >= within_ms {
            return Err(format!("static target {index:?} not dialed within {within_ms} ms").into());
        }
        d.handle_timeout(now);
    }
}

/// C: a static link that is lost before it proved stable is flapping and doubles the
/// backoff.
#[test]
fn a_short_lived_static_link_backs_off() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    let index = d.add_static(Time::ZERO);
    drain(&mut d);
    let mut now = Time::ZERO;
    let mut base = CONFIG.backoff_min_ms;
    for round in 0..4u64 {
        assert!(d.link_up(
            now,
            link(round),
            peer,
            ATTACHMENT,
            LinkKind::Dialed(at_seed(index))
        ));
        d.link_adjacent(now, link(round));
        now = now.plus_millis(CONFIG.stable_link_ms - 1);
        d.link_down(now, link(round));
        assert_eq!(static_dials(&drain(&mut d)), vec![], "round {round}");
        let down_at = now;
        now = static_redial(&mut d, now, index, base)?;
        let wait = now.millis_since(down_at);
        assert!(
            (base / 2..base).contains(&wait),
            "round {round}: dialed again after {wait} ms with base {base}"
        );
        base = (base * 2).min(CONFIG.backoff_max_ms);
    }
    Ok(())
}

/// A peer linked on wlan0 that never answers on eth0 is dialed there ever more
/// rarely, however often it is heard on both.

#[test]
fn a_failed_dial_of_another_attachment_backs_off_through_announcements() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = two_attachments(low, &[1, 2], CONFIG)?;
    assert!(d.link_up(Time::ZERO, link(1), peer, ATTACHMENT2, LinkKind::Accepted));
    d.link_adjacent(Time::ZERO, link(1));
    drain(&mut d);
    let mut now = Time::from_millis(100);
    d.receive(now, ATTACHMENT, &announcement(high, 2, "eth0")?);
    assert_eq!(dialed_at(&drain(&mut d), peer).len(), 1);
    let mut waits = Vec::new();
    let mut seq = 3;
    for _ in 0..8 {
        d.dial_failed(now, DialTarget::Peer(on(peer)));
        assert_eq!(dialed_at(&drain(&mut d), peer), []);
        let failed_at = now;
        loop {
            now = wakes_at(&d).min(now.plus_millis(CONFIG.startup_interval_ms));
            d.receive(now, ATTACHMENT, &announcement(high, seq, "eth0")?);
            d.receive(now, ATTACHMENT2, &announcement(high, seq, "wlan0")?);
            seq += 1;
            d.handle_timeout(now);
            if !dialed_at(&drain(&mut d), peer).is_empty() {
                break;
            }
            assert!(now.millis_since(failed_at) < 60_000, "never again");
        }
        waits.push(now.millis_since(failed_at));
    }
    let mut base = CONFIG.backoff_min_ms;
    for wait in &waits {
        assert!((base / 2..=base).contains(wait), "waited {waits:?} ms");
        base = (base * 2).min(CONFIG.backoff_max_ms);
    }
    Ok(())
}

/// A node with no room for a neighbour on one attachment still dials that neighbour
/// again on the other, no later than its backoff allows.
#[test]
fn a_node_full_on_one_attachment_dials_the_other_again_when_its_backoff_ends() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let config = PeeringConfig {
        max_neighbors: 1,
        ..CONFIG
    };
    let mut d = two_attachments(low, &[1, 2], config)?;
    assert!(d.link_up(Time::ZERO, link(1), peer, ATTACHMENT2, LinkKind::Accepted));
    let failed = Time::from_millis(100);
    d.receive(failed, ATTACHMENT, &announcement(high, 2, "eth0")?);
    assert_eq!(dialed_at(&drain(&mut d), peer).len(), 1);
    d.dial_failed(failed, DialTarget::Peer(on(peer)));
    drain(&mut d);
    let redialed = loop {
        let now = wakes_at(&d);
        if now.millis_since(failed) >= CONFIG.backoff_min_ms {
            return Err(format!("not dialed again {now:?}, past the backoff").into());
        }
        d.handle_timeout(now);
        if !dialed_at(&drain(&mut d), peer).is_empty() {
            break now;
        }
    };
    assert!(redialed.millis_since(failed) >= CONFIG.backoff_min_ms / 2);
    Ok(())
}

/// D: static targets are dialed whatever the neighbour limit, as their links are
/// admitted whatever it.
#[test]
fn a_full_node_still_dials_its_static_targets() -> TestResult {
    let seeds = seeds_ascending(3);
    let ids: Vec<NodeId> = seeds.iter().map(|s| id(*s)).collect();
    let mut d = limited(seeds[0], &seeds, 1)?;
    assert!(d.link_up(Time::ZERO, link(1), ids[1], ATTACHMENT, LinkKind::Accepted));
    assert_eq!(
        d.offer(Time::ZERO, ids[2], ATTACHMENT),
        Err(Refused::NeighbourLimit { peer: ids[2] }),
        "not full"
    );
    let index = d.add_static(Time::ZERO);
    assert_eq!(static_dials(&drain(&mut d)), vec![index]);
    assert!(d.link_up(
        Time::ZERO,
        link(2),
        ids[2],
        ATTACHMENT,
        LinkKind::Dialed(at_seed(index))
    ));
    Ok(())
}

/// F: a second link to a peer with the ends of a first replaces it, so losing the second
/// leaves no link to the peer.
#[test]
fn a_second_link_to_a_peer_on_the_same_attachment_replaces_the_first() -> TestResult {
    let seeds = seeds_ascending(3);
    let (peer, other) = (id(seeds[1]), id(seeds[2]));
    let mut d = limited(seeds[0], &seeds, 1)?;
    for raw in [1, 2] {
        assert!(d.link_up(Time::ZERO, link(raw), peer, ATTACHMENT, LinkKind::Accepted));
        d.link_met(Time::ZERO, link(raw));
        assert_eq!(drain(&mut d), vec![]);
    }
    d.hand_over(Time::ZERO, peer, link(1), link(2))?;
    assert_eq!(drain(&mut d), vec![PeeringOutput::Close { link: link(1) }]);
    d.link_down(Time::from_millis(1), link(1));
    assert_eq!(
        d.offer(Time::from_millis(1), other, ATTACHMENT),
        Err(Refused::NeighbourLimit { peer: other }),
        "closing the replaced link ended the new one"
    );
    d.link_down(Time::from_millis(1), link(2));
    assert_eq!(
        d.offer(Time::from_millis(1), other, ATTACHMENT),
        Ok(()),
        "the replaced link still counts"
    );
    Ok(())
}

/// F: of two links to a peer with the same ends that each end dialed, both ends keep
/// the one the node with the lower id dialed and let go of the other, whichever arrived
/// first, so they never close different links. When the other is the later one the lower id
/// closes it at its first Hello, and the higher sends nothing on it and leaves it to the
/// lower. When it is the earlier it goes after a handover. Either end's own dial may be a static
/// address or a discovered peer, as the higher id dials one whose address it found.
#[test]
fn links_dialed_from_both_ends_on_one_attachment_leave_the_one_the_lower_id_dialed() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let (by_low, by_high) = (link(1), link(2));
    for (me, peer, own, theirs) in [(low, high, by_low, by_high), (high, low, by_high, by_low)] {
        for discovered in [false, true] {
            for own_first in [true, false] {
                let mut d = peering_side(me, &[1, 2])?;
                let index = d.add_static(Time::ZERO);
                drain(&mut d);
                let own_kind = LinkKind::Dialed(if discovered {
                    DialTarget::Peer(on(id(peer)))
                } else {
                    at_seed(index)
                });
                let mut arrivals = [(own, own_kind), (theirs, LinkKind::Accepted)];
                if !own_first {
                    arrivals.reverse();
                }
                let case = format!("at {me}, discovered {discovered}, own first {own_first}");
                for (link, kind) in arrivals {
                    assert!(
                        d.link_up(Time::ZERO, link, id(peer), ATTACHMENT, kind),
                        "{case}: {link:?} refused"
                    );
                    d.link_met(Time::ZERO, link);
                }
                let closed = vec![PeeringOutput::Close { link: by_high }];
                let is_later = (me == high) != own_first;
                if is_later && me == low {
                    assert_eq!(drain(&mut d), closed, "{case}");
                } else {
                    assert_eq!(drain(&mut d), vec![], "{case}");
                    d.link_adjacent(Time::ZERO, by_high);
                    d.link_adjacent(Time::ZERO, by_low);
                    let to_me = linked_on(ATTACHMENT, [id(me)])?;
                    d.states(Time::ZERO, by_low, (peer, 1, u32::MAX), to_me)?;
                    assert_eq!(d.sends_on(id(peer)), Some(by_low), "{case}");
                    if is_later {
                        d.link_down(Time::ZERO, by_high);
                    } else {
                        d.hand_over(Time::ZERO, id(peer), by_high, by_low)?;
                    }
                    let by_me = if me == low { closed } else { vec![] };
                    assert_eq!(drain(&mut d), by_me, "{case}");
                }
                assert_eq!(d.left(Time::ZERO), [by_low], "{case}");
            }
        }
    }
    Ok(())
}

/// F: when the end with the higher id gives up the link it dialed for the one the
/// lower id dialed, the kept link serves its static target, which is not dialed while
/// that link is up, and the link it gave up counts as no flap: losing the kept one
/// young is the first flap.
#[test]
fn a_link_given_up_for_the_one_the_peer_dialed_leaves_the_target_served_and_backed_off_by_nothing()
-> TestResult {
    let (low, high) = two_seeds_low_first();
    let (mine, theirs) = (link(1), link(2));
    for own_first in [true, false] {
        let mut d = peering_side(high, &[1, 2])?;
        let index = d.add_static(Time::ZERO);
        assert_eq!(static_dials(&drain(&mut d)), vec![index]);
        let mut arrivals = [
            (mine, LinkKind::Dialed(at_seed(index))),
            (theirs, LinkKind::Accepted),
        ];
        if !own_first {
            arrivals.reverse();
        }
        for (link, kind) in arrivals {
            assert!(d.link_up(Time::ZERO, link, id(low), ATTACHMENT, kind));
            d.link_met(Time::ZERO, link);
        }
        let closed = Time::from_millis(1);
        assert_eq!(drain(&mut d), vec![], "own first {own_first}");
        if own_first {
            d.hand_over(closed, id(low), mine, theirs)?;
        } else {
            d.link_down(closed, mine);
        }
        assert_eq!(drain(&mut d), vec![], "own first {own_first}");
        assert_eq!(d.left(closed), [theirs], "own first {own_first}");
        d.link_adjacent(closed, theirs);
        let lost = closed.plus_millis(CONFIG.stable_link_ms - 1);
        assert_eq!(
            static_dials(&run(&mut d, closed, lost, 50)),
            vec![],
            "own first {own_first}: dialed a target the kept link serves"
        );
        d.link_down(lost, theirs);
        let wait = static_redial(&mut d, lost, index, CONFIG.backoff_min_ms)?.millis_since(lost);
        assert!(
            wait >= CONFIG.backoff_min_ms / 2,
            "own first {own_first}: dialed again {wait} ms after the kept link was lost"
        );
    }
    Ok(())
}

/// F: a peer has as many links as it has pairs of ends. A link whose other end no Hello has
/// named yet is the rival of none either.
#[test]
fn links_to_a_peer_without_an_attachment_or_on_different_ones_are_all_kept() -> TestResult {
    let seeds = seeds_ascending(2);
    let peer = id(seeds[1]);
    let (here, there) = (Some(ATTACHMENT), Some(ATTACHMENT2));
    for (first, second) in [
        ((ATTACHMENT, None), (ATTACHMENT, None)),
        ((ATTACHMENT, here), (ATTACHMENT2, there)),
        ((ATTACHMENT, here), (ATTACHMENT2, here)),
        ((ATTACHMENT, here), (ATTACHMENT, there)),
        ((ATTACHMENT, here), (ATTACHMENT, None)),
        ((ATTACHMENT, None), (ATTACHMENT, there)),
    ] {
        let mut d = two_attachments(seeds[0], &seeds, CONFIG)?;
        for (raw, (attachment, far)) in [(1, first), (2, second)] {
            let accepted = LinkKind::Accepted;
            assert!(d.link_up(Time::ZERO, link(raw), peer, attachment, accepted));
            let origin = far.map(|attachment| Origin { run: 1, attachment });
            d.hears(Time::ZERO, link(raw), &greeting(true, origin));
        }
        d.handle_timeout(Time::from_millis(300_000));
        let case = format!("{first:?} then {second:?}");
        let outputs = drain(&mut d).into_iter();
        let closes = outputs.filter(|o| matches!(o, PeeringOutput::Close { .. }));
        assert_eq!(closes.collect::<Vec<_>>(), [], "{case}");
        assert_eq!(d.left(Time::ZERO), [link(1), link(2)], "{case}");
    }
    Ok(())
}

#[test]
fn a_peer_linked_statically_is_left_to_the_static_dialer_when_its_link_drops() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    let index = d.add_static(Time::ZERO);
    assert!(d.link_up(
        Time::ZERO,
        link(1),
        peer,
        ATTACHMENT,
        LinkKind::Dialed(at_seed(index))
    ));
    d.receive(Time::ZERO, ATTACHMENT, &announcement(high, 10, "a")?);
    assert_eq!(dials(&drain(&mut d)), vec![]);
    d.link_down(Time::from_millis(20_000), link(1));
    let later = Time::from_millis(20_000 + CONFIG.backoff_max_ms);
    let out = run(&mut d, Time::from_millis(20_000), later, 100);
    assert_eq!(
        dials(&out),
        vec![],
        "discovery dialed a peer the static dialer owns"
    );
    Ok(())
}

/// A static address leaves to its dialer only the peer it reached last: once it
/// answers as another, discovery dials the first again when it hears it.
#[test]
fn a_peer_a_static_address_no_longer_reaches_is_dialed_when_discovered() -> TestResult {
    let (me, first, second) = (1, 2, 3);
    let mut d = peering_side(me, &[me, first, second])?;
    let index = d.add_static(Time::ZERO);
    assert_eq!(static_dials(&drain(&mut d)), vec![index]);
    let kind = LinkKind::Dialed(at_seed(index));
    assert!(d.link_up(Time::ZERO, link(1), id(first), ATTACHMENT, kind));
    let lost = Time::from_millis(100);
    d.link_down(lost, link(1));
    let redialed = static_redial(&mut d, lost, index, CONFIG.backoff_min_ms)?;
    assert!(d.link_up(redialed, link(2), id(second), ATTACHMENT, kind));

    let heard = redialed.plus_millis(1);
    d.receive(heard, ATTACHMENT, &announcement(first, 10, "moved")?);
    let out = run(&mut d, heard, heard.plus_millis(CONFIG.backoff_max_ms), 100);
    assert_eq!(
        dials(&out),
        vec![(id(first), addrs("moved")?)],
        "{first}, which the static address no longer reaches, was not dialed"
    );
    Ok(())
}

/// A static address that could not be reached no longer holds the peer it reached
/// last: discovery dials that peer when it hears it. Once the address reaches the
/// peer again it holds it again, and discovery leaves it alone.
#[test]
fn a_peer_a_dead_static_address_reached_is_dialed_when_discovered_until_the_address_reaches_it_again()
-> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = peering_side(low, &[1, 2])?;
    let index = d.add_static(Time::ZERO);
    let target = at_seed(index);
    assert_eq!(static_dials(&drain(&mut d)), vec![index]);
    assert!(d.link_up(
        Time::ZERO,
        link(1),
        peer,
        ATTACHMENT,
        LinkKind::Dialed(target)
    ));
    let lost = Time::from_millis(100);
    d.link_down(lost, link(1));
    let redialed = static_redial(&mut d, lost, index, CONFIG.backoff_min_ms)?;
    d.dial_failed(redialed, target);

    let heard = redialed.plus_millis(1);
    d.receive(heard, ATTACHMENT, &announcement(high, 10, "a")?);
    let out = run(&mut d, heard, heard.plus_millis(CONFIG.backoff_max_ms), 100);
    assert_eq!(
        dials(&out),
        vec![(peer, addrs("a")?)],
        "{high}, which the dead static address reached last, was not dialed"
    );

    let reached = heard.plus_millis(CONFIG.backoff_max_ms + 100);
    d.dial_failed(reached, DialTarget::Peer(on(peer)));
    assert!(d.link_up(reached, link(2), peer, ATTACHMENT, LinkKind::Dialed(target)));
    let lost = reached.plus_millis(CONFIG.stable_link_ms);
    d.link_down(lost, link(2));
    d.receive(lost, ATTACHMENT, &announcement(high, 11, "a")?);
    let out = run(&mut d, lost, lost.plus_millis(CONFIG.backoff_max_ms), 100);
    assert_eq!(
        dials(&out),
        vec![],
        "discovery dialed {high} while the static address held it again"
    );
    Ok(())
}

/// An upgrade is the link the higher id dials to a linked peer on another attachment. That
/// it failed is forgotten there once the peer is heard there again.
#[test]
fn the_higher_id_forgets_the_failure_of_an_upgrade_once_it_hears_the_peer_again() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(low);
    let at = Time::from_millis;
    let mut d = peering_side_with(high, &[1, 2], adaptive())?;
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs("me")?);
    d.receive(at(10), ATTACHMENT2, &announcement(low, 5, "signed")?);
    assert!(d.link_up(at(20), link(1), peer, ATTACHMENT, LinkKind::Accepted));
    d.handle_timeout(at(20));
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [(ATTACHMENT2, b"signed".to_vec())]
    );
    d.dial_failed(at(30), DialTarget::Peer(elsewhere(peer)));
    d.link_down(at(40), link(1));
    let failed = |d: &PeeringSide, now| {
        let candidates = d.core.peering(now);
        let failed = candidates.iter().filter(|on| on.last_failure.is_some());
        failed.map(|on| on.attachment).collect::<Vec<_>>()
    };
    assert_eq!(failed(&d, at(40)), [ATTACHMENT2]);
    d.receive(at(3_000), ATTACHMENT2, &announcement(low, 6, "signed")?);
    assert_eq!(failed(&d, at(3_000)), []);
    Ok(())
}

/// The links `d` is told to close, each of which then ends, and what else it does until `to`.
fn closing(d: &mut PeeringSide, from: Time, to: Time) -> (Vec<LinkId>, Vec<PeeringOutput>) {
    let (mut closed, mut others) = (Vec::new(), Vec::new());
    let mut now = from;
    while now < to {
        d.handle_timeout(now);
        for output in drain(d) {
            if let PeeringOutput::Close { link } = output {
                closed.push(link);
                d.link_down(now, link);
            } else {
                others.push(output);
            }
        }
        now = now.plus_millis(10);
    }
    (closed, others)
}

fn adaptive() -> PeeringConfig {
    PeeringConfig {
        topology: messaging_proto::Topology::Adaptive,
        ..CONFIG
    }
}

/// On the adaptive topology both ends may dial at once. Of two links with the same ends the one
/// the lower id dialed stays at both, in whatever order the two came up, so the ends never close
/// different links. Neither the peer nor a static address the other was dialed to is dialed again.
#[test]
fn of_two_links_dialed_at_once_with_the_same_ends_the_one_of_the_higher_id_goes() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let (own, theirs) = (link(1), link(2));
    for (me, other, goes, stays) in [(high, low, own, theirs), (low, high, theirs, own)] {
        for by_static in [false, true] {
            for own_first in [true, false] {
                let peer = id(other);
                let mut d = peering_side_with(me, &[1, 2], adaptive())?;
                let target = if by_static {
                    at_seed(d.add_static(Time::ZERO))
                } else {
                    DialTarget::Peer(on(peer))
                };
                drain(&mut d);
                let mut arrivals = [
                    (own, LinkKind::Dialed(target)),
                    (theirs, LinkKind::Accepted),
                ];
                if !own_first {
                    arrivals.reverse();
                }
                for (link, kind) in arrivals {
                    assert!(d.link_up(Time::ZERO, link, peer, ATTACHMENT, kind));
                    d.link_met(Time::ZERO, link);
                }
                if arrivals[0].0 == goes {
                    d.hand_over(Time::ZERO, peer, goes, stays)?;
                } else if me == high {
                    d.link_down(Time::ZERO, goes);
                }
                let (_, after) = closing(&mut d, Time::ZERO, Time::from_millis(2_500));
                let case = format!("at {me}, static {by_static}, own first {own_first}");
                assert_eq!(d.left(Time::ZERO), [stays], "{case}");
                assert_eq!(static_dials(&after), vec![], "{case}");
                assert_eq!(dialed_at(&after, peer), [], "{case}");
            }
        }
    }
    Ok(())
}

/// On two attachments the two are different links, whoever dialed them, and both stay.
#[test]
fn of_two_links_dialed_at_once_on_two_attachments_both_stay() -> TestResult {
    let (low, high) = two_seeds_low_first();
    for (me, other) in [(high, low), (low, high)] {
        let mut d = two_attachments(me, &[1, 2], adaptive())?;
        let dialed = LinkKind::Dialed(DialTarget::Peer(on(id(other))));
        for (link, on, kind) in [
            (link(1), ATTACHMENT, dialed),
            (link(2), ATTACHMENT2, LinkKind::Accepted),
        ] {
            assert!(d.link_up(Time::ZERO, link, id(other), on, kind));
            d.link_met(Time::ZERO, link);
            d.link_adjacent(Time::ZERO, link);
        }
        let (closed, _) = closing(&mut d, Time::ZERO, Time::from_millis(300_000));
        assert_eq!(closed, [], "at {me}");
        assert_eq!(d.left(Time::ZERO), [link(1), link(2)], "at {me}");
    }
    Ok(())
}

/// The link dialed on an attachment that went down closes at once, and the one on the other
/// attachment goes on alone.
#[test]
fn a_link_dialed_at_once_on_an_attachment_that_went_down_is_closed_too() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(low);
    let mut d = two_attachments(high, &[1, 2], adaptive())?;
    let dialed = LinkKind::Dialed(DialTarget::Peer(on(peer)));
    for (link, on, kind) in [
        (link(1), ATTACHMENT, dialed),
        (link(2), ATTACHMENT2, LinkKind::Accepted),
    ] {
        assert!(d.link_up(Time::ZERO, link, peer, on, kind));
        d.link_adjacent(Time::ZERO, link);
    }
    d.attachment_down(Time::ZERO, ATTACHMENT);
    let (closed, _) = closing(&mut d, Time::ZERO, Time::from_millis(1_000));
    assert_eq!(closed, [link(1)]);
    assert_eq!(d.left(Time::ZERO), [link(2)]);
    Ok(())
}

/// A static address and discovery may dial one peer at once, and the peer dials too. The
/// link the lower id dialed stays and serves the static address, which is not dialed again.
#[test]
fn a_static_address_is_not_dialed_again_when_the_link_to_it_gives_way_to_the_one_of_the_lower_id()
-> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(low);
    let mut d = peering_side_with(high, &[1, 2], adaptive())?;
    let index = d.add_static(Time::ZERO);
    d.receive(Time::ZERO, ATTACHMENT, &announcement(low, 1, "eth0")?);
    let up = Time::from_millis(2_000);
    let dialed = run(&mut d, Time::ZERO, up, 10);
    assert_eq!(static_dials(&dialed), vec![index]);
    assert_eq!(dialed_at(&dialed, peer), [(ATTACHMENT, b"eth0".to_vec())]);

    let (by_static, by_peer, theirs) = (link(1), link(2), link(3));
    let by_dial = LinkKind::Dialed(DialTarget::Peer(on(peer)));
    let mut before = None;
    for (link, kind) in [
        (by_static, LinkKind::Dialed(at_seed(index))),
        (by_peer, by_dial),
        (theirs, LinkKind::Accepted),
    ] {
        assert!(d.link_up(up, link, peer, ATTACHMENT, kind));
        d.link_met(up, link);
        if let Some(before) = before.replace(link) {
            d.hand_over(up, peer, before, link)?;
        }
        let (now_closed, after) = closing(&mut d, up, up.plus_millis(10));
        assert_eq!(now_closed, []);
        assert_eq!(static_dials(&after), vec![]);
        assert_eq!(d.left(up), [link]);
    }
    let (closed, after) = closing(&mut d, up, up.plus_millis(5_000));
    assert_eq!(closed, []);
    assert_eq!(static_dials(&after), vec![]);
    assert_eq!(dialed_at(&after, peer), []);
    Ok(())
}

/// The higher id gives up a crossed link of a discovered dial it really made, which
/// serves that peer, and does not dial the peer again while the other link is up.
#[test]
fn a_crossed_link_of_a_discovered_dial_the_node_made_is_closed_and_not_dialed_again() -> TestResult
{
    let (low, high) = two_seeds_low_first();
    let peer = id(low);
    let mut d = peering_side_with(high, &[1, 2], adaptive())?;
    d.receive(Time::ZERO, ATTACHMENT, &announcement(low, 1, "eth0")?);
    let up = Time::from_millis(2_000);
    let dialed = run(&mut d, Time::ZERO, up, 10);
    assert_eq!(dialed_at(&dialed, peer), [(ATTACHMENT, b"eth0".to_vec())]);

    let (own, theirs) = (link(1), link(2));
    let kind = LinkKind::Dialed(DialTarget::Peer(on(peer)));
    assert!(d.link_up(up, own, peer, ATTACHMENT, kind));
    d.link_met(up, own);
    assert!(d.link_up(up, theirs, peer, ATTACHMENT, LinkKind::Accepted));
    d.link_met(up, theirs);
    d.hand_over(up, peer, own, theirs)?;
    let (closed, after) = closing(&mut d, up, up.plus_millis(5_000));
    assert_eq!(closed, []);
    assert_eq!(d.left(up), [theirs]);
    assert_eq!(dialed_at(&after, peer), []);
    Ok(())
}

/// Adaptive on the default timers, as a node runs.
fn as_a_node_runs() -> PeeringConfig {
    PeeringConfig {
        topology: messaging_proto::Topology::Adaptive,
        ..PeeringConfig::default()
    }
}

#[test]
fn an_asked_review_does_not_outlive_its_attachment() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let at = Time::from_millis;
    for (me, other) in [(low, high), (high, low)] {
        let mut d = peering_side_with(me, &[1, 2], as_a_node_runs())?;
        d.receive(at(100), ATTACHMENT, &announcement(other, 5, "a")?);
        d.attachment_down(at(200), ATTACHMENT);
        d.attachment_up(at(60_000), ATTACHMENT2, addrs("me")?);
        d.receive(at(60_100), ATTACHMENT2, &announcement(other, 6, "b")?);
        assert!(wakes_at(&d) >= at(60_100), "node {me}: {:?}", wakes_at(&d));
    }
    Ok(())
}

/// Alone with a peer, the higher id leaves the first dial to the lower for two seconds, and
/// where a dial has begun to come in, for an announce interval. Once it hears another node
/// there it dials either, since the lower may be busy.
#[test]
fn the_higher_id_waits_for_the_lower_only_while_it_hears_no_other() -> TestResult {
    let at = Time::from_millis;
    for (hears_another, knocked_at, first) in [
        (false, None, 3_000..3_200),
        (false, Some(2_500), 6_000..6_200),
        (false, Some(900), 5_800..6_000),
        (true, None, 1_000..2_800),
        (true, Some(900), 1_000..2_800),
    ] {
        let mut d = peering_side_with(2, &[1, 2, 3], as_a_node_runs())?;
        d.receive(at(100), ATTACHMENT, &announcement(1, 5, "a")?);
        if hears_another {
            d.receive(at(700), ATTACHMENT, &announcement(3, 5, "c")?);
        }
        let mut dialed = Vec::new();
        for ms in (700..8_000).step_by(10) {
            if knocked_at == Some(ms) {
                d.core.knocked(at(ms), ATTACHMENT);
            }
            d.handle_timeout(at(ms));
            dialed.extend(dials(&drain(&mut d)).into_iter().map(|_| ms));
        }
        assert_eq!(dialed.len(), 1 + usize::from(hears_another), "{dialed:?}");
        assert!(dialed.iter().all(|ms| first.contains(ms)), "{dialed:?}");
    }
    Ok(())
}

/// Who makes a dial begin to come in on an attachment, and when.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Knocks {
    None,
    /// Every 100 ms, without end.
    On(AttachmentId),
    /// Once, before the attachment came up.
    Before,
    /// Once, before the attachment went and came back.
    BeforeItWent,
}

/// When node 2 first dials node 1, which it hears on [`ATTACHMENT`] at 100 ms and no other
/// there. The two may be linked on [`ATTACHMENT2`].
fn first_dial_of_one_heard(knocks: Knocks, linked: bool, rng: u64) -> TestResult<u64> {
    let at = Time::from_millis;
    let members = trusted(&[1, 2])?;
    let mut d = PeeringSide::new(key(2)?, members, as_a_node_runs(), 1_000, rng, at(0))?;
    if knocks == Knocks::Before {
        d.core.knocked(at(0), ATTACHMENT);
    }
    d.attachment_up(at(0), ATTACHMENT, addrs("eth0")?);
    d.attachment_up(at(0), ATTACHMENT2, addrs("wlan0")?);
    if knocks == Knocks::BeforeItWent {
        d.core.knocked(at(10), ATTACHMENT);
        d.attachment_down(at(20), ATTACHMENT);
        d.attachment_up(at(30), ATTACHMENT, addrs("eth0")?);
    }
    if linked {
        assert!(d.link_up(at(50), link(1), id(1), ATTACHMENT2, LinkKind::Accepted));
        d.link_adjacent(at(50), link(1));
    }
    drain(&mut d);
    d.receive(at(100), ATTACHMENT, &announcement(1, 5, "a")?);
    for ms in (100..10_000).step_by(10) {
        if let Knocks::On(attachment) = knocks
            && ms % 100 == 0
        {
            d.core.knocked(at(ms), attachment);
        }
        d.handle_timeout(at(ms));
        if !dialed_at(&drain(&mut d), id(1)).is_empty() {
            return Ok(ms);
        }
    }
    Err("no dial".into())
}

/// Anybody can make a dial begin. That puts the first dial off to the announce interval and
/// no longer, and only where nothing links the two yet and on the attachment it came in on.
#[test]
fn whoever_knocks_puts_a_dial_off_to_the_announce_interval_at_most() -> TestResult {
    for rng in 0..50 {
        for (knocks, linked, first) in [
            (Knocks::None, false, 3_100..3_111),
            (Knocks::On(ATTACHMENT), false, 6_100..6_111),
            (Knocks::On(ATTACHMENT), true, 1_100..2_300),
            (Knocks::On(ATTACHMENT2), false, 3_100..3_111),
            (Knocks::Before, false, 3_100..3_111),
            (Knocks::BeforeItWent, false, 3_100..3_111),
        ] {
            let ms = first_dial_of_one_heard(knocks, linked, rng)?;
            assert!(
                first.contains(&ms),
                "{knocks:?}, linked {linked}, rng {rng}: {ms}"
            );
        }
    }
    Ok(())
}

/// A dial that began to come in long before the peer was heard does not cut the two seconds
/// short, and those are never more than the announce interval.
#[test]
fn the_quiet_time_is_neither_cut_by_an_old_knock_nor_longer_than_the_interval() -> TestResult {
    let at = Time::from_millis;
    for rng in 0..50 {
        for (announce_interval_ms, knocked_at, first) in
            [(5_000, Some(5_500), 13_000), (500, None, 11_500)]
        {
            let config = PeeringConfig {
                announce_interval_ms,
                ..as_a_node_runs()
            };
            let members = trusted(&[1, 2])?;
            let mut d = PeeringSide::new(key(2)?, members, config, 1_000, rng, at(0))?;
            d.attachment_up(at(0), ATTACHMENT, addrs("eth0")?);
            let mut dialed = None;
            for ms in (0..20_000).step_by(10) {
                if knocked_at == Some(ms) {
                    d.core.knocked(at(ms), ATTACHMENT);
                }
                if ms == 10_000 {
                    d.receive(at(ms), ATTACHMENT, &announcement(1, 5, "a")?);
                }
                d.handle_timeout(at(ms));
                if !dialed_at(&drain(&mut d), id(1)).is_empty() {
                    dialed = Some(ms);
                    break;
                }
            }
            assert_eq!(
                dialed,
                Some(first),
                "interval {announce_interval_ms}, rng {rng}"
            );
        }
    }
    Ok(())
}

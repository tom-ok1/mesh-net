//! Whom a node dials, on which attachment, at which address and when, and which
//! links it admits and keeps.

use crate::{
    ATTACHMENT, ATTACHMENT2, CONFIG, PeeringOutput, PeeringSide, TestResult, addrs, announcement,
    dialed_at, dials, drain, id, key, limited, link, peering_side, peering_side_with, run,
    seeds_ascending, trusted, two_seeds_low_first, wakes_at,
};
use messaging_identity::public_key;
use messaging_proto::{
    AttachmentId, Dial, DialTarget, LinkId, LinkKind, PeeringConfig, Preference, Refused, StaticId,
    Time,
};
use messaging_wire::{AddrList, NodeId};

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

    d.dial_failed(now, DialTarget::Peer(peer));
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [(ATTACHMENT, b"second".to_vec())],
        "the next address waited"
    );

    d.dial_failed(now, DialTarget::Peer(peer));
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
        Some(ATTACHMENT),
        LinkKind::Dialed(DialTarget::Peer(peer)),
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
    assert!(d.link_up(now, link(1), peer, None, LinkKind::Accepted));

    d.dial_failed(now, DialTarget::Peer(peer));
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
        d.dial_failed(now, DialTarget::Peer(peer));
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
        None,
        LinkKind::Dialed(DialTarget::Peer(peer))
    ));
    d.link_adjacent(now, link(1));
    now = now.plus_millis(CONFIG.stable_link_ms);
    d.link_down(now, link(1));
    assert_eq!(
        dials(&drain(&mut d)).len(),
        1,
        "lost stable link not re-dialed at once"
    );
    d.dial_failed(now, DialTarget::Peer(peer));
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
                DialTarget::Peer(id(high))
            }
            Kind::Static => DialTarget::Static(d.add_static(Time::ZERO)),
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
        if !self.d.link_up(now, link, self.peer, None, kind) {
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
                let reached = t.d.core.link_up(
                    now,
                    &stranger,
                    None,
                    Preference::default(),
                    LinkKind::Dialed(t.target),
                );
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
/// over. An attachment announced again unchanged brings nothing.
#[test]
fn a_new_or_changed_attachment_dials_a_static_address_that_could_not_be_reached_at_once()
-> TestResult {
    let mut t = Dialing::new(Kind::Static)?;
    let mut now = Time::ZERO;
    for _ in 0..4 {
        t.failed(now);
        now = t.redialed(now, CONFIG.probe_max_ms)?;
    }
    let (low, _) = two_seeds_low_first();
    for (attachment, addrs, changed) in [
        (ATTACHMENT, addrs(&format!("addr-{low}"))?, false),
        (ATTACHMENT2, addrs("new")?, true),
        (ATTACHMENT, addrs("changed")?, true),
    ] {
        t.failed(now);
        t.d.attachment_up(now, attachment, addrs);
        let outputs = drain(&mut t.d);
        assert_eq!(
            t.dials_target(&outputs),
            changed,
            "{attachment:?}, changed {changed}: dialed at once"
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
        None,
        Preference::default(),
        LinkKind::Dialed(t.target),
    );
    assert_eq!(reached, Err(Refused::Untrusted));
    t.redialed(Time::ZERO, CONFIG.backoff_min_ms)?;

    let (low, high) = two_seeds_low_first();
    let mut d = peering_side(low, &[1, 2, 3])?;
    d.receive(Time::ZERO, ATTACHMENT, &announcement(high, 1, "a")?);
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    let target = DialTarget::Peer(id(high));
    assert!(
        !d.link_up(Time::ZERO, link(1), id(3), None, LinkKind::Dialed(target)),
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
        None,
        LinkKind::Dialed(DialTarget::Peer(peer))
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
        d.dial_failed(Time::ZERO, DialTarget::Peer(peer));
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
    assert!(d.link_up(Time::ZERO, link(1), peer, None, LinkKind::Accepted));
    d.receive(Time::ZERO, ATTACHMENT, &announcement(high, 1, "a")?);
    assert_eq!(dials(&drain(&mut d)), vec![]);
    Ok(())
}

// A more preferred attachment of a peer a link is up to.

/// The preference of ATTACHMENT, eth0 in these tests, over ATTACHMENT2, wlan0, whose
/// preference is the default.
const ETH0: Preference = Preference::from_raw(10);

/// The node of `seed` on ATTACHMENT at `eth0` and on ATTACHMENT2 at the default.
fn two_attachments(
    seed: u8,
    trust: &[u8],
    config: PeeringConfig,
    eth0: Preference,
) -> TestResult<PeeringSide> {
    let mut d = PeeringSide::new(
        key(seed)?,
        trusted(trust)?,
        config,
        1_000,
        u64::from(seed),
        Time::ZERO,
    )?;
    d.attachment_up_with(
        Time::ZERO,
        ATTACHMENT,
        eth0,
        addrs(&format!("eth0-{seed}"))?,
    );
    d.attachment_up(Time::ZERO, ATTACHMENT2, addrs(&format!("wlan0-{seed}"))?);
    drain(&mut d);
    Ok(d)
}

/// The node of the lower of two ids, of [`two_attachments`], that heard the other on
/// ATTACHMENT2 only, dialed it there, and whose link 1 to it there is two-way.
fn linked_on_attachment2(eth0: Preference) -> TestResult<(PeeringSide, NodeId, u8)> {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = two_attachments(low, &[1, 2], CONFIG, eth0)?;
    d.receive(Time::ZERO, ATTACHMENT2, &announcement(high, 1, "wlan0")?);
    let dialed = dialed_at(&drain(&mut d), peer);
    if dialed != [(ATTACHMENT2, b"wlan0".to_vec())] {
        return Err(format!("the first dial named {dialed:?}").into());
    }
    let kind = LinkKind::Dialed(DialTarget::Peer(peer));
    if !d.link_up(Time::ZERO, link(1), peer, Some(ATTACHMENT2), kind) {
        return Err("the first link was refused".into());
    }
    d.link_adjacent(Time::ZERO, link(1));
    drain(&mut d);
    Ok((d, peer, high))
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

/// A peer linked over a less preferred attachment and then heard on a more preferred
/// one is dialed there at once, though a link to it is up; once that link is up too
/// it is dialed no more, and the link over the less preferred attachment stays.
#[test]
fn a_linked_peer_heard_on_a_more_preferred_attachment_is_dialed_there_once() -> TestResult {
    let (mut d, peer, high) = linked_on_attachment2(ETH0)?;
    let heard = Time::from_millis(100);
    d.receive(heard, ATTACHMENT, &announcement(high, 2, "eth0")?);
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [(ATTACHMENT, b"eth0".to_vec())],
        "the peer was not dialed on the preferred attachment"
    );

    let kind = LinkKind::Dialed(DialTarget::Peer(peer));
    assert!(d.link_up_with(heard, link(2), peer, Some(ATTACHMENT), ETH0, kind));
    d.link_adjacent(heard, link(2));
    let both = [(ATTACHMENT, "eth0"), (ATTACHMENT2, "wlan0")];
    let later = hearing(&mut d, high, &both, heard, heard.plus_millis(TWO_MINUTES))?;
    assert_eq!(
        dialed_at(&later, peer),
        [],
        "dialed again with both links up"
    );
    assert!(
        !later
            .iter()
            .any(|o| matches!(o, PeeringOutput::Close { .. })),
        "a link was closed: {later:?}"
    );
    Ok(())
}

/// A peer linked over one attachment is not dialed on another heard for two minutes
/// whose preference is no higher than that of the link: equal, lower, or below the
/// link's own preference, which wins over that of the attachment it runs over.
#[test]
fn a_linked_peer_is_not_dialed_on_an_attachment_of_no_higher_preference() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    for (link_preference, eth0) in [
        (Preference::default(), Preference::default()),
        (Preference::default(), Preference::from_raw(-5)),
        (ETH0, ETH0),
    ] {
        let mut d = two_attachments(low, &[1, 2], CONFIG, eth0)?;
        assert!(d.link_up_with(
            Time::ZERO,
            link(1),
            peer,
            Some(ATTACHMENT2),
            link_preference,
            LinkKind::Accepted
        ));
        let both = [(ATTACHMENT, "eth0"), (ATTACHMENT2, "wlan0")];
        let out = hearing(
            &mut d,
            high,
            &both,
            Time::ZERO,
            Time::from_millis(TWO_MINUTES),
        )?;
        assert_eq!(
            dialed_at(&out, peer),
            [],
            "a link of {link_preference:?}, ATTACHMENT at {eth0:?}"
        );
    }
    Ok(())
}

/// A dial of a more preferred attachment that fails backs off as every dial does:
/// the peer's announcements, heard every startup interval on both attachments, do
/// not bring it forward, and each failure doubles the wait.
#[test]
fn a_failed_dial_of_a_more_preferred_attachment_backs_off_through_announcements() -> TestResult {
    let (mut d, peer, high) = linked_on_attachment2(ETH0)?;
    let mut now = Time::from_millis(100);
    d.receive(now, ATTACHMENT, &announcement(high, 2, "eth0")?);
    assert_eq!(dialed_at(&drain(&mut d), peer).len(), 1);
    let mut base = CONFIG.backoff_min_ms;
    let mut seq = 3;
    for round in 0..4 {
        d.dial_failed(now, DialTarget::Peer(peer));
        assert_eq!(
            dialed_at(&drain(&mut d), peer),
            [],
            "round {round}: dialed again at once"
        );
        let failed_at = now;
        let redialed_at = loop {
            now = wakes_at(&d).min(now.plus_millis(CONFIG.startup_interval_ms));
            d.receive(now, ATTACHMENT, &announcement(high, seq, "eth0")?);
            d.receive(now, ATTACHMENT2, &announcement(high, seq, "wlan0")?);
            seq += 1;
            d.handle_timeout(now);
            let dialed = dialed_at(&drain(&mut d), peer);
            if !dialed.is_empty() {
                assert_eq!(dialed, [(ATTACHMENT, b"eth0".to_vec())]);
                break now;
            }
            assert!(
                now.millis_since(failed_at) < base,
                "round {round}: not dialed again within {base} ms"
            );
        };
        let wait = redialed_at.millis_since(failed_at);
        assert!(
            (base / 2..base).contains(&wait),
            "round {round}: dialed again after {wait} ms with base {base}"
        );
        base = (base * 2).min(CONFIG.backoff_max_ms);
    }
    Ok(())
}

#[test]
fn a_failed_dial_of_an_unlinked_peer_does_not_move_on_to_an_attachment_a_link_to_it_came_up_on()
-> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    for accepted_on in [Some(ATTACHMENT2), None] {
        let mut d = two_attachments(low, &[1, 2], HELD, ETH0)?;
        d.receive(Time::ZERO, ATTACHMENT2, &announcement(high, 1, "wlan0")?);
        d.receive(Time::ZERO, ATTACHMENT, &announcement(high, 1, "eth0")?);
        drain(&mut d);
        let now = Time::from_millis(HELD.select_hold_ms);
        d.handle_timeout(now);
        assert_eq!(
            dialed_at(&drain(&mut d), peer),
            [(ATTACHMENT, b"eth0".to_vec())]
        );
        assert!(d.link_up(now, link(1), peer, accepted_on, LinkKind::Accepted));
        d.link_adjacent(now, link(1));
        drain(&mut d);
        d.dial_failed(now, DialTarget::Peer(peer));
        assert_eq!(
            dialed_at(&drain(&mut d), peer),
            [],
            "accepted on {accepted_on:?}"
        );
    }
    Ok(())
}

/// A node at its neighbour limit still dials a more preferred attachment of a peer it
/// is linked to, admits the link, and closes none: links count by peer, so the two
/// links to that peer take one slot. A stranger is refused while another peer holds
/// the second slot, and admitted once it has gone, both links to the first peer up.
#[test]
fn a_node_at_its_neighbour_limit_dials_and_admits_a_more_preferred_link_to_a_linked_peer()
-> TestResult {
    let seeds = seeds_ascending(4);
    let ids: Vec<NodeId> = seeds.iter().map(|s| id(*s)).collect();
    let (peer, other, stranger) = (ids[1], ids[2], ids[3]);
    let config = PeeringConfig {
        max_neighbors: 2,
        ..CONFIG
    };
    let mut d = two_attachments(seeds[0], &seeds, config, ETH0)?;
    assert!(d.link_up(
        Time::ZERO,
        link(1),
        peer,
        Some(ATTACHMENT2),
        LinkKind::Accepted
    ));
    assert!(d.link_up(Time::ZERO, link(2), other, None, LinkKind::Accepted));
    drain(&mut d);

    let heard = Time::from_millis(100);
    d.receive(heard, ATTACHMENT, &announcement(seeds[1], 2, "eth0")?);
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [(ATTACHMENT, b"eth0".to_vec())],
        "a full node did not dial the more preferred attachment"
    );
    let kind = LinkKind::Dialed(DialTarget::Peer(peer));
    assert!(
        d.link_up_with(heard, link(3), peer, Some(ATTACHMENT), ETH0, kind),
        "the more preferred link was refused at the limit"
    );
    let out = drain(&mut d);
    assert!(
        !out.iter().any(|o| matches!(o, PeeringOutput::Close { .. })),
        "a link was closed: {out:?}"
    );
    assert_eq!(
        d.offer(heard, stranger),
        Err(Refused::NeighbourLimit { peer: stranger })
    );
    d.link_down(heard, link(2));
    assert_eq!(
        d.offer(heard, stranger),
        Ok(()),
        "the second link to {peer:?} took a slot"
    );
    Ok(())
}

/// A dial of a more preferred attachment of a linked peer, while it is in flight,
/// takes no slot from a peer not linked yet: with one slot free, a new peer is
/// dialed beside it.
#[test]
fn a_dial_of_a_more_preferred_attachment_in_flight_takes_no_slot_from_a_new_peer() -> TestResult {
    let seeds = seeds_ascending(3);
    let (peer, newcomer) = (id(seeds[1]), id(seeds[2]));
    let config = PeeringConfig {
        max_neighbors: 2,
        ..CONFIG
    };
    let mut d = two_attachments(seeds[0], &seeds, config, ETH0)?;
    assert!(d.link_up(
        Time::ZERO,
        link(1),
        peer,
        Some(ATTACHMENT2),
        LinkKind::Accepted
    ));
    let heard = Time::from_millis(100);
    d.receive(heard, ATTACHMENT, &announcement(seeds[1], 2, "eth0")?);
    assert_eq!(dialed_at(&drain(&mut d), peer).len(), 1);
    d.receive(heard, ATTACHMENT2, &announcement(seeds[2], 1, "new")?);
    assert_eq!(
        dialed_at(&drain(&mut d), newcomer),
        [(ATTACHMENT2, b"new".to_vec())],
        "the dial in flight to {peer:?} took the free slot"
    );
    Ok(())
}

/// A node at its neighbour limit whose dial of a more preferred attachment failed
/// dials it again when its backoff ends, woken by its timer alone.
#[test]
fn a_full_node_dials_a_more_preferred_attachment_again_when_its_backoff_ends() -> TestResult {
    let seeds = seeds_ascending(2);
    let peer = id(seeds[1]);
    let config = PeeringConfig {
        max_neighbors: 1,
        ..CONFIG
    };
    let mut d = two_attachments(seeds[0], &seeds, config, ETH0)?;
    assert!(d.link_up(
        Time::ZERO,
        link(1),
        peer,
        Some(ATTACHMENT2),
        LinkKind::Accepted
    ));
    let failed = Time::from_millis(100);
    d.receive(failed, ATTACHMENT, &announcement(seeds[1], 2, "eth0")?);
    assert_eq!(dialed_at(&drain(&mut d), peer).len(), 1);
    d.dial_failed(failed, DialTarget::Peer(peer));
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

/// The node with the higher id dials no peer it is not linked to, but once the lower
/// id's link is up it dials, as soon as its timer fires, which is at once, a more
/// preferred attachment its own table names, as the lower id would.
#[test]
fn the_higher_id_dials_a_more_preferred_attachment_of_a_peer_that_linked_to_it() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(low);
    let mut d = two_attachments(high, &[1, 2], CONFIG, ETH0)?;
    let both = [(ATTACHMENT, "eth0"), (ATTACHMENT2, "wlan0")];
    let out = hearing(
        &mut d,
        low,
        &both,
        Time::ZERO,
        Time::from_millis(TWO_MINUTES),
    )?;
    assert_eq!(dialed_at(&out, peer), [], "dialed the lower id");

    let up = Time::from_millis(TWO_MINUTES + 1);
    assert!(d.link_up(up, link(1), peer, Some(ATTACHMENT2), LinkKind::Accepted));
    assert!(wakes_at(&d) <= up, "the dial waits for a later timer");
    d.handle_timeout(up);
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [(ATTACHMENT, b"eth0".to_vec())]
    );
    Ok(())
}

/// A peer heard on attachments of different preferences is dialed on the most
/// preferred first, though it was heard on the others since; when that dial fails,
/// on the next most preferred. With one preference, it is dialed where it was heard
/// last.
#[test]
fn an_unlinked_peer_is_dialed_on_its_most_preferred_attachment_first() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    for (eth0, first, second) in [
        (ETH0, (ATTACHMENT, "eth0"), (ATTACHMENT2, "wlan0")),
        (
            Preference::default(),
            (ATTACHMENT2, "wlan0"),
            (ATTACHMENT, "eth0"),
        ),
    ] {
        let mut d = two_attachments(low, &[1, 2], HELD, eth0)?;
        d.receive(Time::ZERO, ATTACHMENT, &announcement(high, 1, "eth0")?);
        d.receive(
            Time::from_millis(10),
            ATTACHMENT2,
            &announcement(high, 1, "wlan0")?,
        );
        let due = Time::from_millis(HELD.select_hold_ms);
        d.handle_timeout(due);
        assert_eq!(
            dialed_at(&drain(&mut d), peer),
            [(first.0, first.1.as_bytes().to_vec())],
            "ATTACHMENT at {eth0:?}"
        );
        d.dial_failed(due, DialTarget::Peer(peer));
        assert_eq!(
            dialed_at(&drain(&mut d), peer),
            [(second.0, second.1.as_bytes().to_vec())],
            "ATTACHMENT at {eth0:?}"
        );
    }
    Ok(())
}

/// A link that a dial of a discovered address brings up runs over the attachment the
/// address was heard on, when its transport names none: such a link over ATTACHMENT
/// keeps a node from dialing the peer there again, though the link has the default
/// preference.
#[test]
fn a_dialed_link_whose_transport_names_no_attachment_runs_over_the_one_dialed() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = two_attachments(low, &[1, 2], CONFIG, ETH0)?;
    let kind = LinkKind::Dialed(DialTarget::Peer(peer));
    d.receive(Time::ZERO, ATTACHMENT2, &announcement(high, 1, "wlan0")?);
    assert_eq!(dialed_at(&drain(&mut d), peer).len(), 1);
    assert!(d.link_up(Time::ZERO, link(1), peer, None, kind));
    let heard = Time::from_millis(100);
    d.receive(heard, ATTACHMENT, &announcement(high, 2, "eth0")?);
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [(ATTACHMENT, b"eth0".to_vec())]
    );
    assert!(d.link_up(heard, link(2), peer, None, kind));
    let both = [(ATTACHMENT, "eth0"), (ATTACHMENT2, "wlan0")];
    let later = hearing(&mut d, high, &both, heard, heard.plus_millis(TWO_MINUTES))?;
    assert_eq!(dialed_at(&later, peer), [], "dialed ATTACHMENT again");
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
        None,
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
        None,
        LinkKind::Dialed(DialTarget::Peer(peer))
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
    assert!(d.link_up(now, link(1), ids[1], None, LinkKind::Accepted));
    assert!(d.link_up(now, link(2), ids[2], None, LinkKind::Accepted));
    assert!(
        !d.link_up(now, link(3), ids[3], None, LinkKind::Accepted),
        "third neighbour admitted"
    );
    assert!(
        !d.link_up(
            now,
            link(4),
            ids[3],
            None,
            LinkKind::Dialed(DialTarget::Peer(ids[3]))
        ),
        "own dial beyond the limit admitted"
    );
    assert!(
        d.link_up(now, link(5), ids[1], None, LinkKind::Accepted),
        "second link to a neighbour refused"
    );
    let index = d.add_static(now);
    assert!(
        d.link_up(
            now,
            link(6),
            ids[4],
            None,
            LinkKind::Dialed(DialTarget::Static(index))
        ),
        "static link refused"
    );

    d.link_down(now, link(2));
    d.link_down(now, link(6));
    assert!(
        d.link_up(now, link(7), ids[3], None, LinkKind::Accepted),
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
            None,
            LinkKind::Dialed(DialTarget::Peer(*peer))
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
    assert!(d.link_up(now, link(1), other, None, LinkKind::Accepted));

    d.dial_failed(now, DialTarget::Peer(peer));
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
        None,
        LinkKind::Dialed(DialTarget::Peer(peer))
    ));
    d.link_down(Time::from_millis(1), link(1));
    let mut now = Time::from_millis(1);
    for _ in 0..4 {
        d.dial_failed(now, DialTarget::Peer(peer));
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
            None,
            LinkKind::Dialed(DialTarget::Peer(peer))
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
    d.dial_failed(now.plus_millis(5), DialTarget::Peer(dialed[0].0));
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
            PeeringOutput::Dial(Dial::Static(id)) => Some(*id),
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
            None,
            LinkKind::Dialed(DialTarget::Static(index))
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

/// D: static targets are dialed whatever the neighbour limit, as their links are
/// admitted whatever it.
#[test]
fn a_full_node_still_dials_its_static_targets() -> TestResult {
    let seeds = seeds_ascending(3);
    let ids: Vec<NodeId> = seeds.iter().map(|s| id(*s)).collect();
    let mut d = limited(seeds[0], &seeds, 1)?;
    assert!(d.link_up(Time::ZERO, link(1), ids[1], None, LinkKind::Accepted));
    assert_eq!(
        d.offer(Time::ZERO, ids[2]),
        Err(Refused::NeighbourLimit { peer: ids[2] }),
        "not full"
    );
    let index = d.add_static(Time::ZERO);
    assert_eq!(static_dials(&drain(&mut d)), vec![index]);
    assert!(d.link_up(
        Time::ZERO,
        link(2),
        ids[2],
        None,
        LinkKind::Dialed(DialTarget::Static(index))
    ));
    Ok(())
}

/// F: a second link to a peer on the attachment of a first replaces it, so losing
/// the second leaves no link to the peer.
#[test]
fn a_second_link_to_a_peer_on_the_same_attachment_replaces_the_first() -> TestResult {
    let seeds = seeds_ascending(3);
    let (peer, other) = (id(seeds[1]), id(seeds[2]));
    let mut d = limited(seeds[0], &seeds, 1)?;
    let on = Some(ATTACHMENT);
    assert!(d.link_up(Time::ZERO, link(1), peer, on, LinkKind::Accepted));
    drain(&mut d);
    assert!(d.link_up(Time::ZERO, link(2), peer, on, LinkKind::Accepted));
    assert_eq!(drain(&mut d), vec![PeeringOutput::Close { link: link(1) }]);
    d.link_down(Time::from_millis(1), link(1));
    assert_eq!(
        d.offer(Time::from_millis(1), other),
        Err(Refused::NeighbourLimit { peer: other }),
        "closing the replaced link ended the new one"
    );
    d.link_down(Time::from_millis(1), link(2));
    assert_eq!(
        d.offer(Time::from_millis(1), other),
        Ok(()),
        "the replaced link still counts"
    );
    Ok(())
}

/// F: of two links to a peer on one attachment that each end dialed, both ends keep
/// the one the node with the lower id dialed and close the other, whichever arrived
/// first, so they never close different links. Either end's own dial may be a static
/// address or a discovered peer, as the higher id dials one it is linked to on a more
/// preferred attachment.
#[test]
fn links_dialed_from_both_ends_on_one_attachment_leave_the_one_the_lower_id_dialed() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let (by_low, by_high) = (link(1), link(2));
    let on = Some(ATTACHMENT);
    for (me, peer, own, theirs) in [(low, high, by_low, by_high), (high, low, by_high, by_low)] {
        for discovered in [false, true] {
            for own_first in [true, false] {
                let mut d = peering_side(me, &[1, 2])?;
                let index = d.add_static(Time::ZERO);
                drain(&mut d);
                let own_kind = LinkKind::Dialed(if discovered {
                    DialTarget::Peer(id(peer))
                } else {
                    DialTarget::Static(index)
                });
                let mut arrivals = [(own, own_kind), (theirs, LinkKind::Accepted)];
                if !own_first {
                    arrivals.reverse();
                }
                let case = format!("at {me}, discovered {discovered}, own first {own_first}");
                for (link, kind) in arrivals {
                    assert!(
                        d.link_up(Time::ZERO, link, id(peer), on, kind),
                        "{case}: {link:?} refused"
                    );
                }
                assert_eq!(
                    drain(&mut d),
                    vec![PeeringOutput::Close { link: by_high }],
                    "{case}"
                );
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
    let on = Some(ATTACHMENT);
    let (mine, theirs) = (link(1), link(2));
    for own_first in [true, false] {
        let mut d = peering_side(high, &[1, 2])?;
        let index = d.add_static(Time::ZERO);
        assert_eq!(static_dials(&drain(&mut d)), vec![index]);
        let mut arrivals = [
            (mine, LinkKind::Dialed(DialTarget::Static(index))),
            (theirs, LinkKind::Accepted),
        ];
        if !own_first {
            arrivals.reverse();
        }
        for (link, kind) in arrivals {
            assert!(d.link_up(Time::ZERO, link, id(low), on, kind));
        }
        assert_eq!(
            drain(&mut d),
            vec![PeeringOutput::Close { link: mine }],
            "own first {own_first}"
        );
        let closed = Time::from_millis(1);
        d.link_down(closed, mine);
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

/// F: links to one peer that name no attachment, or different ones, are all kept.
#[test]
fn links_to_a_peer_without_an_attachment_or_on_different_ones_are_all_kept() -> TestResult {
    let seeds = seeds_ascending(3);
    let (peer, stranger) = (id(seeds[1]), id(seeds[2]));
    let other = Some(AttachmentId::from_raw(2));
    for (first, second) in [(None, None), (Some(ATTACHMENT), other)] {
        let mut d = limited(seeds[0], &seeds, 1)?;
        assert!(d.link_up(Time::ZERO, link(1), peer, first, LinkKind::Accepted));
        assert!(d.link_up(Time::ZERO, link(2), peer, second, LinkKind::Accepted));
        assert_eq!(drain(&mut d), vec![], "{first:?} then {second:?}");
        d.link_down(Time::from_millis(1), link(2));
        assert_eq!(
            d.offer(Time::from_millis(1), stranger),
            Err(Refused::NeighbourLimit { peer: stranger }),
            "{first:?} then {second:?}: the first link was dropped"
        );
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
        None,
        LinkKind::Dialed(DialTarget::Static(index))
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
    let kind = LinkKind::Dialed(DialTarget::Static(index));
    assert!(d.link_up(Time::ZERO, link(1), id(first), None, kind));
    let lost = Time::from_millis(100);
    d.link_down(lost, link(1));
    let redialed = static_redial(&mut d, lost, index, CONFIG.backoff_min_ms)?;
    assert!(d.link_up(redialed, link(2), id(second), None, kind));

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
    let target = DialTarget::Static(index);
    assert_eq!(static_dials(&drain(&mut d)), vec![index]);
    assert!(d.link_up(Time::ZERO, link(1), peer, None, LinkKind::Dialed(target)));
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
    d.dial_failed(reached, DialTarget::Peer(peer));
    assert!(d.link_up(reached, link(2), peer, None, LinkKind::Dialed(target)));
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

#[test]
fn the_higher_id_forgets_the_failure_of_an_upgrade_once_it_hears_the_peer_again() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let peer = id(low);
    let at = Time::from_millis;
    let mut d = peering_side(high, &[1, 2])?;
    d.attachment_up_with(
        Time::ZERO,
        ATTACHMENT2,
        Preference::from_raw(1),
        addrs("me")?,
    );
    d.receive(at(10), ATTACHMENT2, &announcement(low, 5, "signed")?);
    assert!(d.link_up(at(20), link(1), peer, Some(ATTACHMENT), LinkKind::Accepted));
    d.handle_timeout(at(20));
    assert_eq!(dials(&drain(&mut d)).len(), 1);
    d.dial_failed(at(30), DialTarget::Peer(peer));
    d.link_down(at(40), link(1));
    let failed = |d: &PeeringSide, now| {
        d.core
            .peering(now)
            .iter()
            .any(|candidate| candidate.last_failure.is_some())
    };
    assert!(failed(&d, at(40)));
    d.receive(at(3_000), ATTACHMENT2, &announcement(low, 6, "signed")?);
    assert!(!failed(&d, at(3_000)));
    Ok(())
}

/// On the adaptive topology both ends may dial at once, each on an attachment of its
/// own. The higher id alone gives up the link it dialed, once the one the lower id
/// dialed is two-way, so the ends never close different links. It keeps a link it
/// dialed on an attachment it prefers, also when the link itself reports no preference, or
/// to a static address. Closing that one would only have it dialed again.
#[test]
fn of_two_links_dialed_at_once_on_two_attachments_the_higher_id_closes_its_own() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let config = PeeringConfig {
        topology: messaging_proto::Topology::Adaptive,
        ..CONFIG
    };
    let (own, theirs) = (link(1), link(2));
    let plain = Preference::default();
    for (me, other, (on_own, of_own, of_theirs), by_static, two_way, closes) in [
        (high, low, (plain, plain, plain), false, true, true),
        (high, low, (plain, plain, ETH0), false, true, true),
        (high, low, (ETH0, ETH0, plain), false, true, false),
        (high, low, (ETH0, plain, plain), false, true, false),
        (high, low, (plain, ETH0, plain), false, true, false),
        (high, low, (plain, plain, plain), true, true, false),
        (high, low, (plain, plain, plain), false, false, false),
        (low, high, (plain, plain, plain), false, true, false),
    ] {
        for own_first in [true, false] {
            let peer = id(other);
            let mut d = two_attachments(me, &[1, 2], config, on_own)?;
            let target = if by_static {
                DialTarget::Static(d.add_static(Time::ZERO))
            } else {
                DialTarget::Peer(peer)
            };
            let mut arrivals = [
                (own, ATTACHMENT, of_own, LinkKind::Dialed(target)),
                (theirs, ATTACHMENT2, of_theirs, LinkKind::Accepted),
            ];
            if !own_first {
                arrivals.reverse();
            }
            for (link, on, preference, kind) in arrivals {
                assert!(d.link_up_with(Time::ZERO, link, peer, Some(on), preference, kind));
            }
            d.link_adjacent(Time::ZERO, own);
            if two_way {
                d.link_adjacent(Time::ZERO, theirs);
            }
            let mut closed = Vec::new();
            for ms in (0..2_500).step_by(10) {
                let now = Time::from_millis(ms);
                d.handle_timeout(now);
                for output in drain(&mut d) {
                    if let PeeringOutput::Close { link } = output {
                        closed.push(link);
                        d.link_down(now, link);
                    }
                }
            }
            let expected = if closes { vec![own] } else { vec![] };
            assert_eq!(
                closed, expected,
                "at {me}, {on_own:?} {of_own:?} {of_theirs:?}, static {by_static}, two-way {two_way}, own first {own_first}"
            );
        }
    }
    Ok(())
}

/// An attachment that went down is not dialed, so it is no reason for the higher id to
/// keep the link it dialed there, also when every preference is below the default.
#[test]
fn a_link_dialed_at_once_on_an_attachment_that_went_down_is_closed_too() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let config = PeeringConfig {
        topology: messaging_proto::Topology::Adaptive,
        ..CONFIG
    };
    let below = Preference::from_raw(-5);
    let peer = id(low);
    let mut d = two_attachments(high, &[1, 2], config, below)?;
    for (link, on, kind) in [
        (
            link(1),
            ATTACHMENT,
            LinkKind::Dialed(DialTarget::Peer(peer)),
        ),
        (link(2), ATTACHMENT2, LinkKind::Accepted),
    ] {
        assert!(d.link_up_with(Time::ZERO, link, peer, Some(on), below, kind));
        d.link_adjacent(Time::ZERO, link);
    }
    d.attachment_down(Time::ZERO, ATTACHMENT);
    let outputs = run(&mut d, Time::ZERO, Time::from_millis(1_000), 10);
    assert!(
        outputs.contains(&PeeringOutput::Close { link: link(1) }),
        "{outputs:?}"
    );
    Ok(())
}

/// A static address and discovery may dial one peer at once. When the link of the
/// discovered dial replaces that of the static one, it serves the static address too, so
/// the higher id keeps it. Closing it would only have the address dialed again.
#[test]
fn a_link_that_took_over_a_static_address_is_kept_beside_the_one_the_lower_id_dialed() -> TestResult
{
    let (low, high) = two_seeds_low_first();
    let config = PeeringConfig {
        topology: messaging_proto::Topology::Adaptive,
        ..CONFIG
    };
    let peer = id(low);
    let mut d = two_attachments(high, &[1, 2], config, Preference::default())?;
    let index = d.add_static(Time::ZERO);
    d.receive(Time::ZERO, ATTACHMENT, &announcement(low, 1, "eth0")?);
    let up = Time::from_millis(2_000);
    let dialed = run(&mut d, Time::ZERO, up, 10);
    assert_eq!(static_dials(&dialed), vec![index]);
    assert_eq!(dialed_at(&dialed, peer), [(ATTACHMENT, b"eth0".to_vec())]);

    let (by_static, by_peer, theirs) = (link(1), link(2), link(3));
    for (link, on, target) in [
        (by_static, ATTACHMENT, Some(DialTarget::Static(index))),
        (by_peer, ATTACHMENT, Some(DialTarget::Peer(peer))),
        (theirs, ATTACHMENT2, None),
    ] {
        let kind = target.map_or(LinkKind::Accepted, LinkKind::Dialed);
        assert!(d.link_up(up, link, peer, Some(on), kind));
    }
    d.link_adjacent(up, by_peer);
    d.link_adjacent(up, theirs);
    let after = run(&mut d, up, up.plus_millis(5_000), 10);
    let closed: Vec<_> = after
        .iter()
        .filter(|output| matches!(output, PeeringOutput::Close { .. }))
        .collect();
    assert_eq!(closed, [&PeeringOutput::Close { link: by_static }]);
    assert_eq!(static_dials(&after), vec![]);
    Ok(())
}

/// The higher id gives up a crossed link of a discovered dial it really made, which
/// serves that peer, and does not dial the peer again while the other link is up.
#[test]
fn a_crossed_link_of_a_discovered_dial_the_node_made_is_closed_and_not_dialed_again() -> TestResult
{
    let (low, high) = two_seeds_low_first();
    let config = PeeringConfig {
        topology: messaging_proto::Topology::Adaptive,
        ..CONFIG
    };
    let peer = id(low);
    let mut d = two_attachments(high, &[1, 2], config, Preference::default())?;
    d.receive(Time::ZERO, ATTACHMENT, &announcement(low, 1, "eth0")?);
    let up = Time::from_millis(2_000);
    let dialed = run(&mut d, Time::ZERO, up, 10);
    assert_eq!(dialed_at(&dialed, peer), [(ATTACHMENT, b"eth0".to_vec())]);

    let (own, theirs) = (link(1), link(2));
    let kind = LinkKind::Dialed(DialTarget::Peer(peer));
    assert!(d.link_up(up, own, peer, Some(ATTACHMENT), kind));
    assert!(d.link_up(up, theirs, peer, Some(ATTACHMENT2), LinkKind::Accepted));
    d.link_adjacent(up, own);
    d.link_adjacent(up, theirs);
    let after = run(&mut d, up, up.plus_millis(5_000), 10);
    let closed: Vec<_> = after
        .iter()
        .filter(|output| matches!(output, PeeringOutput::Close { .. }))
        .collect();
    assert_eq!(closed, [&PeeringOutput::Close { link: own }]);
    assert_eq!(dialed_at(&after, peer), []);
    Ok(())
}

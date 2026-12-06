use std::sync::Arc;

use messaging_identity::{Issuer, Membership, NodeKey, public_key};
use messaging_wire::{AddrList, Announce, MeshId, NodeId};

use super::{AttachmentId, DialFailure, DialTarget, Peering, PeeringConfig, PeeringOutput};
use crate::node::{Links, Preference};
use crate::seq::MAX_SEQ;
use crate::time::Time;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const CONFIG: PeeringConfig = PeeringConfig {
    announce_interval_ms: 2_000,
    startup_announces: 0,
    startup_interval_ms: 250,
    expiry_ms: 30_000,
    backoff_min_ms: 500,
    backoff_max_ms: 4_000,
    probe_max_ms: 2_000,
    select_hold_ms: 0,
    max_neighbors: 10,
    stable_link_ms: 10_000,
};

const ATTACHMENT: AttachmentId = AttachmentId::from_raw(1);
const ATTACHMENT2: AttachmentId = AttachmentId::from_raw(2);
const MESH: MeshId = MeshId::from_bytes([0x4d; 16]);

fn trusted(seeds: &[u8]) -> TestResult<Membership> {
    let issuer = Issuer::from_seed([0xee; 32]);
    let records = seeds
        .iter()
        .map(|&s| issuer.issue(MESH, id(s), public_key([s; 32]), 1))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Membership::new(issuer.public_key(), MESH, records)?)
}

fn key(seed: u8) -> TestResult<Arc<NodeKey>> {
    Ok(Arc::new(NodeKey::new([seed; 32], &trusted(&[seed])?)?))
}

fn id(seed: u8) -> NodeId {
    NodeId::from_raw(u16::from(seed))
}

fn addrs(tag: &str) -> TestResult<AddrList> {
    Ok(AddrList::new([tag.as_bytes().to_vec()])?)
}

fn two_seeds_low_first() -> (u8, u8) {
    if id(1) < id(2) { (1, 2) } else { (2, 1) }
}

fn discovery(seed: u8, trust: &[u8]) -> TestResult<Peering> {
    let mut d = Peering::new(
        key(seed)?,
        trusted(trust)?,
        CONFIG,
        1_000,
        u64::from(seed),
        Time::ZERO,
    )?;
    d.attachment_up(
        Time::ZERO,
        ATTACHMENT,
        Preference::default(),
        addrs(&format!("addr-{seed}"))?,
        &Links::default(),
    );
    drain(&mut d);
    Ok(d)
}

fn announcement(seed: u8, seq: u64, tag: &str) -> TestResult<Vec<u8>> {
    Ok(key(seed)?
        .sign_announce(seq, addrs(tag)?)
        .as_announce()
        .encode())
}

fn wakes_at(d: &Peering) -> Time {
    d.poll_timeout(&Links::default())
        .unwrap_or(Time::from_millis(u64::MAX))
}

fn drain(d: &mut Peering) -> Vec<PeeringOutput> {
    std::iter::from_fn(|| d.poll_output()).collect()
}

fn dials(outputs: &[PeeringOutput]) -> Vec<(NodeId, AddrList)> {
    outputs
        .iter()
        .filter_map(|o| match o {
            PeeringOutput::Dial {
                target: DialTarget::Peer(peer),
                addr,
                ..
            } => addr
                .clone()
                .and_then(|addr| AddrList::new([addr]).ok())
                .map(|list| (*peer, list)),
            PeeringOutput::Announce { .. }
            | PeeringOutput::Dial {
                target: DialTarget::Static(_),
                ..
            }
            | PeeringOutput::Close { .. } => None,
        })
        .collect()
}

fn dialed_at(outputs: &[PeeringOutput], peer: NodeId) -> Vec<(AttachmentId, Vec<u8>)> {
    outputs
        .iter()
        .filter_map(|o| match o {
            PeeringOutput::Dial {
                target: DialTarget::Peer(dialed),
                attachment: Some(attachment),
                addr: Some(addr),
            } if *dialed == peer => Some((*attachment, addr.clone())),
            _ => None,
        })
        .collect()
}

#[test]
fn a_flood_of_forged_announcements_costs_few_signature_checks() -> TestResult {
    let (low, high) = two_seeds_low_first();
    let mut d = discovery(low, &[1, 2])?;
    let mut forged = Announce::decode(&announcement(high, MAX_SEQ, "x")?)?;
    forged.body.addrs = addrs("y")?;
    let forged = forged.encode();
    let mut over = Announce::decode(&announcement(high, u64::MAX, "x")?)?;
    over.body.addrs = addrs("y")?;
    let over = over.encode();
    let before = d.signature_checks();
    let mut now = Time::ZERO;
    for _ in 0..1_000 {
        d.receive(now, ATTACHMENT, &forged, &Links::default());
        d.receive(now, ATTACHMENT, &over, &Links::default());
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
    let refused = Peering::new(key(1)?, trusted(&[1])?, CONFIG, u64::MAX - 1, 0, Time::ZERO);
    assert!(refused.is_err());
    let (low, high) = two_seeds_low_first();
    let mut d = discovery(low, &[1, 2])?;
    let before = d.signature_checks();
    d.receive(
        Time::ZERO,
        ATTACHMENT,
        &announcement(high, MAX_SEQ + 1, "x")?,
        &Links::default(),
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
fn a_flood_of_forged_own_copies_costs_few_signature_checks() -> TestResult {
    let mut d = discovery(1, &[1, 2])?;
    let before = d.signature_checks();
    let mut now = Time::ZERO;
    for seq in 0..1_000 {
        let mut forged = Announce::decode(&announcement(1, 9_000 + seq, "x")?)?;
        forged.body.addrs = addrs("forged")?;
        d.receive(now, ATTACHMENT, &forged.encode(), &Links::default());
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
        d.receive(now, ATTACHMENT, &copy, &Links::default());
        now = now.plus_millis(CONFIG.startup_interval_ms);
    }
    assert_eq!(d.signature_checks() - before, 1);
    Ok(())
}

#[test]
fn honest_announcements_on_two_attachments_are_both_accepted_even_when_sent_together() -> TestResult
{
    let (low, high) = two_seeds_low_first();
    let peer = id(high);
    let mut d = discovery(low, &[1, 2])?;
    d.attachment_up(
        Time::ZERO,
        ATTACHMENT2,
        Preference::default(),
        addrs("mine-on-2")?,
        &Links::default(),
    );
    drain(&mut d);
    let t = Time::from_millis(10);
    let checks = d.signature_checks();
    d.receive(
        t,
        ATTACHMENT,
        &announcement(high, 20, "high-on-1")?,
        &Links::default(),
    );
    d.receive(
        t,
        ATTACHMENT2,
        &announcement(high, 21, "high-on-2")?,
        &Links::default(),
    );
    assert_eq!(
        d.signature_checks() - checks,
        2,
        "the second attachment's announcement was not checked"
    );
    for (dialed, _) in dials(&drain(&mut d)) {
        d.dial_failed(
            t,
            DialTarget::Peer(dialed),
            DialFailure::Unreachable,
            &Links::default(),
        );
    }
    let later = t.plus_millis(CONFIG.backoff_min_ms);
    d.handle_timeout(later, &Links::default());
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [(ATTACHMENT, b"high-on-1".to_vec())],
        "the address heard most recently first, then by attachment"
    );
    d.dial_failed(
        later,
        DialTarget::Peer(peer),
        DialFailure::Unreachable,
        &Links::default(),
    );
    assert_eq!(
        dialed_at(&drain(&mut d), peer),
        [(ATTACHMENT2, b"high-on-2".to_vec())],
        "the other attachment's address at once"
    );
    Ok(())
}

#[test]
fn own_current_announcement_heard_on_another_attachment_of_the_same_link_is_ignored() -> TestResult
{
    let mut d = discovery(1, &[1])?;
    d.attachment_up(
        Time::ZERO,
        ATTACHMENT2,
        Preference::default(),
        addrs("on-2")?,
        &Links::default(),
    );
    let out = drain(&mut d);
    let on2 = out
        .iter()
        .rev()
        .find_map(|o| match o {
            PeeringOutput::Announce { attachment, bytes } if *attachment == ATTACHMENT2 => {
                Some(bytes.clone())
            }
            _ => None,
        })
        .ok_or("no announcement on attachment 2")?;
    let checks = d.signature_checks();
    let next = wakes_at(&d);
    d.receive(Time::from_millis(1), ATTACHMENT, &on2, &Links::default());
    assert_eq!(
        d.signature_checks(),
        checks,
        "own current announcement was checked again"
    );
    assert_eq!(
        wakes_at(&d),
        next,
        "own current announcement moved the schedule"
    );
    Ok(())
}

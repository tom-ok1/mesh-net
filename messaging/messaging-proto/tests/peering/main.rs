//! The rules of the coordinator of a node's links, checked by feeding one `Core`
//! hand-made announcements and links and inspecting what its peering decides: what it
//! announces and which announcements it accepts in `announcements`, whom it dials and
//! which links it keeps in `connections`, and here the side of a `Core` they drive and
//! the rules of its config.

mod announcements;
mod connections;
#[path = "../members/mod.rs"]
mod members;

use std::collections::BTreeMap;

use messaging_identity::{Membership, NodeKey};
use messaging_proto::{
    AttachmentId, Config, Core, CoreConfig, CoreConfigError, CoreOutput, DialFailure, DialTarget,
    LINK_MESSAGE_BYTES, LINK_PUBLISH_BYTES, LinkId, LinkKind, PeeringConfig, Preference, Refused,
    Run, StaticId, Time,
};
use messaging_wire::{AddrList, Frame, Hello, NodeId};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// What the peering of the node decided.
#[derive(Debug, Clone, PartialEq, Eq)]
enum PeeringOutput {
    Announce {
        attachment: AttachmentId,
        bytes: Vec<u8>,
    },
    Dial {
        target: DialTarget,
        attachment: Option<AttachmentId>,
        addr: Option<Vec<u8>>,
    },
    Close {
        link: LinkId,
    },
}

/// A node side that never wakes before [`QUIET_UNTIL`]: no Hello falls due, no link
/// dies and the node's own LSA is refreshed only then.
const QUIET_NODE: Config = Config {
    hello_interval_ms: 1_000_000_000_000,
    dead_interval_ms: 2_000_000_000_000,
    lsa_refresh_ms: 4_000_000_000,
    lsa_lifetime_ms: u32::MAX,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 0,
    default_ttl: 64,
    link_message_bytes: LINK_MESSAGE_BYTES,
    link_publish_bytes: LINK_PUBLISH_BYTES,
};

/// The first time the node side of a [`PeeringSide`] wakes at.
const QUIET_UNTIL: Time = Time::from_millis(4_000_000_000);

/// A `Core` driven through its peering: its node side stays quiet, its links carry
/// the numbers the test gave them, and of its outputs only what peering decided is
/// read.
#[derive(Debug)]
struct PeeringSide {
    core: Core,
    given: BTreeMap<LinkId, LinkId>,
    named: BTreeMap<LinkId, LinkId>,
}

impl PeeringSide {
    fn new(
        key: NodeKey,
        members: Membership,
        peering: PeeringConfig,
        start_seq: u64,
        rng_seed: u64,
        now: Time,
    ) -> Result<Self, CoreConfigError> {
        let core = Core::new(
            CoreConfig {
                key,
                members,
                protocol: QUIET_NODE,
                peering,
                started_ms: start_seq,
                run: Run::from_raw(1),
                rng_seed,
            },
            now,
        )?;
        Ok(Self {
            core,
            given: BTreeMap::new(),
            named: BTreeMap::new(),
        })
    }

    fn add_static(&mut self, now: Time) -> StaticId {
        self.core.add_static(now)
    }

    fn attachment_up(&mut self, now: Time, attachment: AttachmentId, addrs: AddrList) {
        self.attachment_up_with(now, attachment, Preference::default(), addrs);
    }

    fn attachment_up_with(
        &mut self,
        now: Time,
        attachment: AttachmentId,
        preference: Preference,
        addrs: AddrList,
    ) {
        self.core.attachment_up(now, attachment, preference, addrs);
    }

    fn attachment_down(&mut self, now: Time, attachment: AttachmentId) {
        self.core.attachment_down(now, attachment);
    }

    fn receive(&mut self, now: Time, attachment: AttachmentId, bytes: &[u8]) {
        self.core.receive_announcement(now, attachment, bytes);
    }

    /// Brings up a link to `peer` and names it `link`; whether the node took it.
    fn link_up(
        &mut self,
        now: Time,
        link: LinkId,
        peer: NodeId,
        attachment: Option<AttachmentId>,
        kind: LinkKind,
    ) -> bool {
        self.link_up_with(now, link, peer, attachment, Preference::default(), kind)
    }

    /// Like [`link_up`](Self::link_up), for a link of `preference`.
    fn link_up_with(
        &mut self,
        now: Time,
        link: LinkId,
        peer: NodeId,
        attachment: Option<AttachmentId>,
        preference: Preference,
        kind: LinkKind,
    ) -> bool {
        let Some(key) = self.core.membership().key_of(peer) else {
            return false;
        };
        let Ok((given, _)) = self.core.link_up(now, &key, attachment, preference, kind) else {
            return false;
        };
        self.given.insert(link, given);
        self.named.insert(given, link);
        true
    }

    /// The peer hears this node on `link`, which makes the link two-way.
    fn link_adjacent(&mut self, now: Time, link: LinkId) {
        if let Some(given) = self.given.get(&link).copied() {
            let hello = Frame::Hello(Hello { heard: true });
            self.core.receive(now, given, &hello.encode());
        }
    }

    fn link_down(&mut self, now: Time, link: LinkId) {
        if let Some(given) = self.given.get(&link).copied() {
            self.core.link_down(now, given);
        }
    }

    /// The dial of `target` reached no one.
    fn dial_failed(&mut self, now: Time, target: DialTarget) {
        self.core.dial_failed(now, target, DialFailure::Unreachable);
    }

    /// The dial of `target` reached a key the link layer did not trust.
    fn dial_untrusted(&mut self, now: Time, target: DialTarget) {
        self.core.dial_failed(now, target, DialFailure::Untrusted);
    }

    fn handle_timeout(&mut self, now: Time) {
        self.core.handle_timeout(now);
    }

    /// When peering wakes next, if it does before the node side.
    fn poll_timeout(&self) -> Option<Time> {
        let at = self.core.poll_timeout();
        (at < QUIET_UNTIL).then_some(at)
    }

    fn poll_output(&mut self) -> Option<PeeringOutput> {
        loop {
            let decided = match self.core.poll_output()? {
                CoreOutput::Announce { attachment, bytes } => {
                    PeeringOutput::Announce { attachment, bytes }
                }
                CoreOutput::Dial {
                    target,
                    attachment,
                    addr,
                } => PeeringOutput::Dial {
                    target,
                    attachment,
                    addr,
                },
                CoreOutput::Close { link, .. } => PeeringOutput::Close {
                    link: self
                        .named
                        .get(&link)
                        .copied()
                        .unwrap_or(LinkId::from_raw(u64::MAX)),
                },
                CoreOutput::Diagnostic(_) => continue,
            };
            return Some(decided);
        }
    }

    fn known(&self) -> impl Iterator<Item = &NodeId> {
        self.core.known()
    }

    /// Offers the node a link from `peer`, under no number, and returns its answer.
    /// A link it takes stays up.
    fn offer(&mut self, now: Time, peer: NodeId) -> Result<(), Refused> {
        let key = self
            .core
            .membership()
            .key_of(peer)
            .ok_or(Refused::Untrusted)?;
        self.core
            .link_up(now, &key, None, Preference::default(), LinkKind::Accepted)
            .map(|_| ())
    }
}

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

fn key(seed: u8) -> TestResult<NodeKey> {
    Ok(NodeKey::new([seed; 32], &members::members(&[seed])?)?)
}

fn id(seed: u8) -> NodeId {
    NodeId::from_raw(u16::from(seed))
}

fn link(raw: u64) -> LinkId {
    LinkId::from_raw(raw)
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
    config: PeeringConfig,
    addrs: AddrList,
    start_seq: u64,
    rng: u64,
    now: Time,
) -> TestResult<PeeringSide> {
    let mut d = PeeringSide::new(key, trusted, config, start_seq, rng, now)?;
    d.attachment_up(now, ATTACHMENT, addrs);
    Ok(d)
}

/// The peering side of node `seed` among the members `trust`, up on [`ATTACHMENT`]
/// at `addr-{seed}`, with the outputs of its start drained.
fn peering_side(seed: u8, trust: &[u8]) -> TestResult<PeeringSide> {
    peering_side_with(seed, trust, CONFIG)
}

/// Like [`peering_side`], with `config`.
fn peering_side_with(seed: u8, trust: &[u8], config: PeeringConfig) -> TestResult<PeeringSide> {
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

fn announcement(seed: u8, seq: u64, tag: &str) -> TestResult<Vec<u8>> {
    Ok(key(seed)?
        .sign_announce(seq, addrs(tag)?)
        .as_announce()
        .encode())
}

fn wakes_at(d: &PeeringSide) -> Time {
    d.poll_timeout().unwrap_or(Time::from_millis(u64::MAX))
}

fn drain(d: &mut PeeringSide) -> Vec<PeeringOutput> {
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

/// The dials of `peer` in `outputs`, each as the attachment and address it names.
fn dialed_at(outputs: &[PeeringOutput], peer: NodeId) -> Vec<(Option<AttachmentId>, Vec<u8>)> {
    outputs
        .iter()
        .filter_map(|o| match o {
            PeeringOutput::Dial {
                target: DialTarget::Peer(dialed),
                attachment,
                addr: Some(addr),
            } if *dialed == peer => Some((*attachment, addr.clone())),
            _ => None,
        })
        .collect()
}

fn run(d: &mut PeeringSide, from: Time, to: Time, step_ms: u64) -> Vec<PeeringOutput> {
    let mut outputs = Vec::new();
    let mut now = from;
    while now <= to {
        d.handle_timeout(now);
        outputs.extend(drain(d));
        now = now.plus_millis(step_ms);
    }
    outputs
}

fn seeds_ascending(n: u8) -> Vec<u8> {
    let mut seeds: Vec<u8> = (1..=n).collect();
    seeds.sort_by_key(|s| id(*s));
    seeds
}

/// Like [`peering_side`], with room for `max_neighbors` neighbours.
fn limited(seed: u8, trust: &[u8], max_neighbors: usize) -> TestResult<PeeringSide> {
    let config = PeeringConfig {
        max_neighbors,
        ..CONFIG
    };
    peering_side_with(seed, trust, config)
}

#[test]
fn a_config_that_cannot_work_is_refused_with_the_rule_it_breaks() {
    let default = PeeringConfig::default();
    assert_eq!(default.validate(), Ok(()));
    assert_eq!(CONFIG.validate(), Ok(()));
    for (broken, reason) in [
        (
            PeeringConfig {
                announce_interval_ms: 0,
                ..default
            },
            "announce_interval_ms must be positive",
        ),
        (
            PeeringConfig {
                startup_interval_ms: 0,
                ..default
            },
            "startup_interval_ms must be positive",
        ),
        (
            PeeringConfig {
                expiry_ms: 2 * default.announce_interval_ms - 1,
                ..default
            },
            "expiry_ms must be at least two announce intervals",
        ),
        (
            PeeringConfig {
                backoff_min_ms: 0,
                ..default
            },
            "backoff_min_ms must be positive",
        ),
        (
            PeeringConfig {
                backoff_max_ms: default.backoff_min_ms - 1,
                ..default
            },
            "backoff_max_ms must be at least backoff_min_ms",
        ),
        (
            PeeringConfig {
                probe_max_ms: default.backoff_min_ms - 1,
                ..default
            },
            "probe_max_ms must lie between backoff_min_ms and backoff_max_ms",
        ),
        (
            PeeringConfig {
                probe_max_ms: default.backoff_max_ms + 1,
                ..default
            },
            "probe_max_ms must lie between backoff_min_ms and backoff_max_ms",
        ),
        (
            PeeringConfig {
                select_hold_ms: default.expiry_ms,
                ..default
            },
            "select_hold_ms must be shorter than expiry_ms",
        ),
        (
            PeeringConfig {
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
    for at_the_limit in [
        PeeringConfig {
            expiry_ms: 2 * default.announce_interval_ms,
            ..default
        },
        PeeringConfig {
            probe_max_ms: default.backoff_min_ms,
            ..default
        },
        PeeringConfig {
            probe_max_ms: default.backoff_max_ms,
            ..default
        },
    ] {
        assert_eq!(at_the_limit.validate(), Ok(()), "{at_the_limit:?}");
    }
}

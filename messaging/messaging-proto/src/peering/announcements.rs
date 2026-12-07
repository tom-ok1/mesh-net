use std::cmp::Reverse;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use messaging_identity::{Membership, NodeKey};
use messaging_wire::{AddrList, Announce, NodeId};

use super::{AttachmentId, PeeringConfig, PeeringOutput};
use crate::rng::SplitMix64;
use crate::seq::{MAX_SEQ, OwnSeq};
use crate::time::Time;

type PerAttachment = (NodeId, AttachmentId);

#[derive(Debug, Clone)]
struct Heard {
    addrs: AddrList,
    last_heard: Time,
}

#[derive(Debug, Clone)]
struct Held {
    seq: u64,
    bytes: Vec<u8>,
}

#[derive(Debug, Default)]
pub(super) struct Known {
    by_peer: BTreeMap<NodeId, BTreeMap<AttachmentId, Heard>>,
}

impl Known {
    pub(super) fn peers(&self) -> impl Iterator<Item = &NodeId> {
        self.by_peer.keys()
    }

    pub(super) fn addresses(
        &self,
        peer: NodeId,
    ) -> impl Iterator<Item = (AttachmentId, &AddrList, Time)> {
        self.by_peer
            .get(&peer)
            .into_iter()
            .flatten()
            .filter(|(_, heard)| !heard.addrs.as_slice().is_empty())
            .map(|(attachment, heard)| (*attachment, &heard.addrs, heard.last_heard))
    }

    pub(super) fn is_addressed(&self, peer: NodeId) -> bool {
        self.addresses(peer).next().is_some()
    }

    pub(super) fn latest_attachment(&self, peer: NodeId) -> Option<AttachmentId> {
        self.by_peer
            .get(&peer)?
            .iter()
            .min_by_key(|(attachment, heard)| (Reverse(heard.last_heard), **attachment))
            .map(|(attachment, _)| *attachment)
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) enum Accepted {
    NewPeer,
    GainedAddrs(NodeId),
    KnownPeer(NodeId),
}

#[derive(Debug)]
pub(super) struct Announcements {
    key: Arc<NodeKey>,
    members: Membership,
    config: PeeringConfig,
    attachments: BTreeMap<AttachmentId, AddrList>,
    seq: OwnSeq,
    sent: BTreeMap<AttachmentId, Vec<u8>>,
    announced_full: bool,
    jump_announce_allowed_at: Time,
    known: Known,
    held: BTreeMap<PerAttachment, Held>,
    give_back_due: BTreeMap<PerAttachment, Time>,
    give_back_allowed_at: BTreeMap<PerAttachment, Time>,
    last_check: BTreeMap<PerAttachment, Time>,
    next_announce: Time,
    early_allowed_at: Time,
    jump_settles_at: Time,
    last_announced_at: Option<Time>,
    capacity_announce_allowed_at: Time,
    startup_left: u8,
    signature_checks: u64,
    rng: SplitMix64,
}

impl Announcements {
    pub(super) fn new(
        key: Arc<NodeKey>,
        members: Membership,
        config: PeeringConfig,
        start_seq: u64,
        rng: SplitMix64,
        now: Time,
    ) -> Self {
        Self {
            key,
            members,
            config,
            attachments: BTreeMap::new(),
            seq: OwnSeq::starting_at(start_seq),
            sent: BTreeMap::new(),
            announced_full: false,
            jump_announce_allowed_at: now,
            known: Known::default(),
            held: BTreeMap::new(),
            give_back_due: BTreeMap::new(),
            give_back_allowed_at: BTreeMap::new(),
            last_check: BTreeMap::new(),
            next_announce: now,
            early_allowed_at: now,
            jump_settles_at: now,
            last_announced_at: None,
            capacity_announce_allowed_at: now,
            startup_left: 0,
            signature_checks: 0,
            rng,
        }
    }

    pub(super) fn known(&self) -> &Known {
        &self.known
    }

    #[cfg(test)]
    pub(super) fn signature_checks(&self) -> u64 {
        self.signature_checks
    }

    #[must_use]
    pub(super) fn attachment_up(
        &mut self,
        now: Time,
        attachment: AttachmentId,
        addrs: AddrList,
    ) -> bool {
        if self.attachments.get(&attachment) == Some(&addrs) {
            return false;
        }
        self.attachments.insert(attachment, addrs);
        self.next_announce = now;
        self.startup_left = self.config.startup_announces;
        true
    }

    #[must_use]
    pub(super) fn attachment_down(
        &mut self,
        attachment: AttachmentId,
        linked: impl Fn(NodeId) -> bool,
    ) -> bool {
        if self.attachments.remove(&attachment).is_none() {
            return false;
        }
        self.sent.remove(&attachment);
        self.give_back_due.retain(|(_, s), _| *s != attachment);
        for heard in self.known.by_peer.values_mut() {
            heard.remove(&attachment);
        }
        self.known
            .by_peer
            .retain(|peer, heard| !heard.is_empty() || linked(*peer));
        true
    }

    #[must_use]
    pub(super) fn receive(
        &mut self,
        now: Time,
        attachment: AttachmentId,
        bytes: &[u8],
        could_link: impl Fn(NodeId) -> bool,
    ) -> Option<Accepted> {
        if !self.attachments.contains_key(&attachment) {
            return None;
        }
        let announce = Announce::decode(bytes).ok()?;
        let origin = announce.body.origin;
        let seq = announce.body.seq;
        if seq > MAX_SEQ {
            return None;
        }
        if origin == self.key.node_id() {
            self.receive_own(now, attachment, announce, bytes);
            return None;
        }
        if !self.members.contains(&origin) {
            return None;
        }
        if let Some(held) = self.held.get(&(origin, attachment))
            && held.seq >= seq
        {
            let identical = held.seq == seq && held.bytes == bytes;
            self.on_stale(now, (origin, attachment), identical);
            return None;
        }
        if !self.may_check(now, (origin, attachment)) {
            return None;
        }
        let verified = self.members.verify_announce(announce).ok()?;
        let addrs = verified.into_announce().body.addrs;
        self.held.insert(
            (origin, attachment),
            Held {
                seq,
                bytes: bytes.to_vec(),
            },
        );
        self.give_back_due.remove(&(origin, attachment));
        let was_known = self.known.by_peer.contains_key(&origin);
        let addressed_before = self.known.is_addressed(origin);
        self.known.by_peer.entry(origin).or_default().insert(
            attachment,
            Heard {
                addrs,
                last_heard: now,
            },
        );
        let addressed = self.known.is_addressed(origin);
        if addressed && could_link(origin) {
            self.bring_announcement_forward(now, !was_known);
        }
        Some(if !was_known {
            Accepted::NewPeer
        } else if addressed && !addressed_before {
            Accepted::GainedAddrs(origin)
        } else {
            Accepted::KnownPeer(origin)
        })
    }

    #[must_use]
    pub(super) fn expire_unlinked(&mut self, now: Time, peer: NodeId) -> bool {
        match self.known.by_peer.get_mut(&peer) {
            Some(heard) if heard.is_empty() => {
                self.known.by_peer.remove(&peer);
                true
            }
            Some(heard) => {
                for h in heard.values_mut() {
                    h.last_heard = h.last_heard.max(now);
                }
                false
            }
            None => false,
        }
    }

    pub(super) fn capacity_changed(&mut self, now: Time, full: bool) {
        if full == self.announced_full || now < self.capacity_announce_allowed_at {
            return;
        }
        let soon = now.plus_millis(self.rng.jittered(self.config.startup_interval_ms));
        if soon < self.next_announce {
            self.next_announce = soon;
            self.capacity_announce_allowed_at = now.plus_millis(self.config.announce_interval_ms);
        }
    }

    pub(super) fn handle_timeout(
        &mut self,
        now: Time,
        full: bool,
        outputs: &mut VecDeque<PeeringOutput>,
    ) {
        let due: Vec<PerAttachment> = self
            .give_back_due
            .iter()
            .filter(|(_, at)| **at <= now)
            .map(|(key, _)| *key)
            .collect();
        for key in due {
            self.give_back_due.remove(&key);
            if let Some(held) = self.held.get(&key) {
                outputs.push_back(PeeringOutput::Announce {
                    attachment: key.1,
                    bytes: held.bytes.clone(),
                });
            }
            self.give_back_allowed_at
                .insert(key, now.plus_millis(self.config.announce_interval_ms));
        }
        if !self.attachments.is_empty() && now >= self.next_announce {
            self.announce(now, full, outputs);
            let interval = if self.startup_left > 0 {
                self.startup_left -= 1;
                self.config.startup_interval_ms
            } else {
                self.config.announce_interval_ms
            };
            self.next_announce = now.plus_millis(self.rng.jittered(interval));
        }
    }

    #[must_use]
    pub(super) fn expire(&mut self, now: Time, linked: impl Fn(NodeId) -> bool) -> bool {
        let expiry = self.config.expiry_ms;
        let before = self.known.by_peer.len();
        self.known.by_peer.retain(|peer, heard| {
            if linked(*peer) {
                return true;
            }
            heard.retain(|_, h| now.millis_since(h.last_heard) < expiry);
            !heard.is_empty()
        });
        self.known.by_peer.len() != before
    }

    pub(super) fn poll_timeout(&self, linked: impl Fn(NodeId) -> bool) -> Option<Time> {
        let announce = (!self.attachments.is_empty()).then_some(self.next_announce);
        self.known
            .by_peer
            .iter()
            .filter(|(peer, _)| !linked(**peer))
            .flat_map(|(_, heard)| heard.values())
            .map(|h| h.last_heard.plus_millis(self.config.expiry_ms))
            .chain(self.give_back_due.values().copied())
            .chain(announce)
            .min()
    }

    fn may_check(&mut self, now: Time, key: PerAttachment) -> bool {
        let check_gap = self.config.startup_interval_ms / 2;
        if self
            .last_check
            .get(&key)
            .is_some_and(|at| now.millis_since(*at) < check_gap)
        {
            return false;
        }
        self.last_check.insert(key, now);
        self.signature_checks += 1;
        true
    }

    fn on_stale(&mut self, now: Time, key: PerAttachment, identical: bool) {
        let interval = self.config.announce_interval_ms;
        if identical {
            if self.give_back_due.remove(&key).is_some() {
                self.give_back_allowed_at
                    .insert(key, now.plus_millis(interval));
            }
            return;
        }
        let allowed = self
            .give_back_allowed_at
            .get(&key)
            .is_none_or(|at| now >= *at);
        if allowed && !self.give_back_due.contains_key(&key) {
            let delay = self.rng.jittered(self.config.startup_interval_ms);
            self.give_back_due.insert(key, now.plus_millis(delay));
        }
    }

    fn receive_own(
        &mut self,
        now: Time,
        attachment: AttachmentId,
        announce: Announce,
        bytes: &[u8],
    ) {
        let me = self.key.node_id();
        let seq = announce.body.seq;
        if self.sent.values().any(|sent| sent == bytes)
            || !self.seq.could_jump(seq)
            || !self.may_check(now, (me, attachment))
        {
            return;
        }
        if self.members.verify_announce(announce).is_err() || !self.seq.observe(seq, false) {
            return;
        }
        self.sent.insert(attachment, bytes.to_vec());
        self.last_check.remove(&(me, attachment));
        if now >= self.jump_announce_allowed_at {
            self.jump_announce_allowed_at = now.plus_millis(self.config.announce_interval_ms);
            let settled = now.plus_millis(self.config.startup_interval_ms);
            self.next_announce = settled;
            self.early_allowed_at = self.early_allowed_at.max(settled);
            self.jump_settles_at = settled;
        }
    }

    fn bring_announcement_forward(&mut self, now: Time, new_peer: bool) {
        let allowed = if new_peer {
            now >= self.jump_settles_at
        } else {
            now >= self.early_allowed_at
        };
        if !allowed {
            return;
        }
        let jittered_soon = now.plus_millis(self.rng.jittered(self.config.startup_interval_ms));
        let floor = self
            .last_announced_at
            .map_or(now, |at| at.plus_millis(self.config.startup_interval_ms));
        let soon = jittered_soon.max(floor);
        if soon < self.next_announce {
            self.next_announce = soon;
            self.early_allowed_at = now.plus_millis(self.config.announce_interval_ms);
        }
    }

    fn announce(&mut self, now: Time, full: bool, outputs: &mut VecDeque<PeeringOutput>) {
        self.last_announced_at = Some(now);
        for (attachment, addrs) in &self.attachments {
            let seq = self.seq.advance();
            let addrs = if full {
                AddrList::default()
            } else {
                addrs.clone()
            };
            let bytes = self.key.sign_announce(seq, addrs).as_announce().encode();
            self.sent.insert(*attachment, bytes.clone());
            outputs.push_back(PeeringOutput::Announce {
                attachment: *attachment,
                bytes,
            });
        }
        self.announced_full = full;
    }
}

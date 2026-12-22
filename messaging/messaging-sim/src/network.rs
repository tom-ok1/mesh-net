use std::collections::BTreeMap;

use super::{Cost, DIAL_MS, Dial, Medium, MediumKind, NetworkName, Origin, Sim, StaticId, WireId};
use crate::{LinkId, attachment_of, medium_of};

const HANDSHAKE_CROSSINGS: u64 = 3;

impl Sim {
    pub fn add_routed(&mut self, latency_ms: u64) -> usize {
        let medium = self.add_medium(MediumKind::Routed);
        self.set_medium_latency(medium, latency_ms);
        medium
    }

    pub fn set_medium_latency(&mut self, medium: usize, latency_ms: u64) {
        if let Some(m) = self.media.get_mut(medium) {
            m.latency_ms = Some(latency_ms);
        }
    }

    pub fn silence_medium(&mut self, medium: usize, silent: bool) {
        if let Some(m) = self.media.get_mut(medium) {
            m.silent = silent;
        }
    }

    pub fn connect_over(&mut self, a: usize, b: usize, medium: usize) -> LinkId {
        let now = self.now;
        let network = self
            .media
            .get(medium)
            .map_or(NetworkName::DEFAULT, |m| m.network);
        let statics =
            [a, b].map(|end| self.core_mut(end).map(|core| core.add_static(now, network)));
        let origin = Origin::Fixture {
            statics,
            cut: false,
        };
        let link = self.new_link(a, b, origin, Some(medium), network);
        if self.links.get(&link).is_some_and(|l| self.reaches(l)) {
            self.set_up(link);
        }
        for end in [a, b] {
            self.drain(end);
        }
        link.0
    }

    pub(super) fn cost(&self, network: NetworkName) -> Cost {
        self.networks.get(&network).copied().unwrap_or_default()
    }

    #[must_use]
    pub fn data_frames_over(&self) -> &BTreeMap<Option<usize>, u64> {
        &self.data_over
    }

    pub(super) fn medium_latency(&self, medium: Option<usize>) -> Option<u64> {
        self.media.get(medium?)?.latency_ms
    }

    pub(super) fn dial_ms(&self, from: usize, dial: &Dial) -> u64 {
        let medium = match dial {
            Dial::Peer { attachment, .. } => medium_of(*attachment),
            Dial::Static(index) => self.medium_of_fixture(from, *index),
        };
        self.medium_latency(medium)
            .map_or(DIAL_MS, |one_way| one_way * HANDSHAKE_CROSSINGS)
    }

    pub(super) fn fixture_attachment(&self, link: WireId) -> Option<super::AttachmentId> {
        self.links.get(&link)?.medium.and_then(attachment_of)
    }

    fn medium_of_fixture(&self, from: usize, index: StaticId) -> Option<usize> {
        let link = self.fixture_of(from, index)?;
        self.links.get(&link)?.medium
    }
}

impl Medium {
    pub(super) fn carries_unicast(&self, in_range: bool) -> bool {
        !self.silent
            && match self.kind {
                MediumKind::Switched | MediumKind::Routed => true,
                MediumKind::Radio => in_range,
            }
    }

    pub(super) fn carries_multicast(&self) -> bool {
        self.kind != MediumKind::Routed
    }
}

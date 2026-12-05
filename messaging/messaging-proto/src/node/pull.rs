use messaging_wire::{LsaRequest, NodeId};

use super::{LinkId, Node, aged};
use crate::diagnostic::{Diagnostic, LsaRequestDrop};
use crate::time::Time;

impl Node {
    pub(super) fn pull_lsa(&mut self, origin: NodeId, link: LinkId) {
        if origin == self.node_id() {
            return;
        }
        let Some(peer) = self.adjacencies.peer(link) else {
            return;
        };
        let (held_seq, held_run) = self.held(origin);
        let request = LsaRequest {
            origin,
            held_seq,
            held_run,
            ttl: self.config.default_ttl,
        };
        if self.place_lsa_request(peer, request) {
            self.diagnose(Diagnostic::LsaRequested {
                origin,
                held_seq,
                link,
            });
        }
    }

    pub(super) fn on_lsa_request(&mut self, now: Time, link: LinkId, request: LsaRequest) {
        let LsaRequest {
            origin,
            held_seq,
            held_run,
            ..
        } = request;
        let dropped = |reason| Diagnostic::LsaRequestDropped {
            origin,
            held_seq,
            link,
            reason,
        };
        let Some(asking) = self.adjacencies.peer(link) else {
            return;
        };
        let me = self.node_id();
        if origin != me && !self.members.contains(&origin) {
            self.diagnose(dropped(LsaRequestDrop::Untrusted));
            return;
        }
        let hop_decrement_ms = self.config.hop_decrement_ms;
        let newer = self.lsdb.get(&origin).filter(|entry| {
            let body = entry.lsa.body();
            body.seq > held_seq
                && (held_seq == 0 || body.run != held_run)
                && aged(entry, now, hop_decrement_ms).is_some()
        });
        if let Some(entry) = newer.cloned() {
            let seq = entry.lsa.body().seq;
            self.queue_lsa(asking, entry);
            self.diagnose(Diagnostic::LsaRequestAnswered {
                origin,
                held_seq,
                seq,
                link,
            });
            return;
        }
        if origin == me {
            self.diagnose(dropped(LsaRequestDrop::NotNewer));
            return;
        }
        let Some((peer, to)) = self.next_step(origin) else {
            self.diagnose(dropped(LsaRequestDrop::NoRoute));
            return;
        };
        if request.ttl <= 1 {
            self.diagnose(dropped(LsaRequestDrop::NoTtl));
            return;
        }
        let onward = LsaRequest {
            ttl: request.ttl - 1,
            ..request
        };
        if self.place_lsa_request(peer, onward) {
            self.diagnose(Diagnostic::LsaRequestForwarded {
                origin,
                held_seq,
                from: link,
                to,
            });
        } else {
            self.diagnose(dropped(LsaRequestDrop::Pending));
        }
    }

    fn held(&self, origin: NodeId) -> (u64, u64) {
        self.lsdb.get(&origin).map_or((0, 0), |entry| {
            let body = entry.lsa.body();
            (body.seq, body.run)
        })
    }

    fn place_lsa_request(&mut self, peer: NodeId, request: LsaRequest) -> bool {
        let now = self.latest;
        let interval_ms = self.config.hello_interval_ms;
        let Some(adjacency) = self.adjacencies.adjacency_mut(peer) else {
            return false;
        };
        adjacency
            .asked
            .retain(|_, at| now.millis_since(*at) < interval_ms);
        if adjacency.asked.contains_key(&request.origin)
            || adjacency.queue.has_lsa_request(request.origin)
        {
            return false;
        }
        adjacency.asked.insert(request.origin, now);
        adjacency.queue.queue_lsa_request(request);
        true
    }
}

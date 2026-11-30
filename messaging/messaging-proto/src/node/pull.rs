use messaging_wire::{LsaRequest, NodeId};

use super::{LinkId, Node, aged};
use crate::diagnostic::{Diagnostic, LsaRequestDrop};
use crate::time::Time;

impl Node {
    /// Asks on `link` for the LSA of `origin`, whose message stamped with a run other
    /// than the one kept for it arrived on `link` (docs/adr/0030, P1), unless a
    /// request for it waits for that link or left on it less than a Hello interval
    /// ago (P2).
    pub(super) fn pull_lsa(&mut self, origin: NodeId, link: LinkId) {
        if origin == self.node_id() {
            return;
        }
        let (held_seq, held_run) = self.held(origin);
        let request = LsaRequest {
            origin,
            held_seq,
            held_run,
            ttl: self.config.default_ttl,
        };
        if self.place_lsa_request(link, request) {
            self.diagnose(Diagnostic::LsaRequested {
                origin,
                held_seq,
                link,
            });
        }
    }

    /// A request for the LSA of its origin arrived on `link`: answered with the
    /// LSA this node holds if it is newer than the one the asking node holds and of
    /// another run, else sent on toward the origin (docs/adr/0030, P3). An LSA of
    /// the run the asking node holds would teach it nothing it asked for.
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
        let me = self.node_id();
        if origin != me && !self.trusted.contains(&origin) {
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
            self.queue_lsa(link, entry);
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
        let Some(to) = self.routes.get(&origin).copied() else {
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
        if self.place_lsa_request(to, onward) {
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

    /// The seq and the run of the LSA of `origin` this node holds, both 0 if it
    /// holds none.
    fn held(&self, origin: NodeId) -> (u64, u64) {
        self.lsdb.get(&origin).map_or((0, 0), |entry| {
            let body = entry.lsa.body();
            (body.seq, body.run)
        })
    }

    /// Places `request` in the schedule of `link` and returns true, unless a request
    /// for the same origin waits for it or was placed on it less than a Hello
    /// interval ago (P2).
    fn place_lsa_request(&mut self, link: LinkId, request: LsaRequest) -> bool {
        let now = self.latest;
        let interval_ms = self.config.hello_interval_ms;
        let Some(state) = self.links.get_mut(&link) else {
            return false;
        };
        state
            .asked
            .retain(|_, at| now.millis_since(*at) < interval_ms);
        if state.asked.contains_key(&request.origin)
            || state.schedule.has_lsa_request(&request.origin)
        {
            return false;
        }
        state.asked.insert(request.origin, now);
        state.schedule.queue_lsa_request(request);
        true
    }
}

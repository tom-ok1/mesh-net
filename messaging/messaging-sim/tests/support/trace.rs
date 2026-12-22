use messaging_sim::Sim;
use std::collections::BTreeMap;

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(super) enum Path {
    Via { first: usize, hops: usize },
    NoRoute,
    StaleSource,
    StaleRelay,
    Cycle,
}
impl Path {
    pub(super) fn first(self) -> Option<usize> {
        if let Self::Via { first, .. } = self {
            Some(first)
        } else {
            None
        }
    }
}

#[derive(Default, Debug)]
pub(super) struct Counts {
    pub(super) usable: u64,
    pub(super) absent: u64,
    pub(super) stale_source: u64,
    pub(super) stale_relay: u64,
    pub(super) cycle: u64,
}

impl Counts {
    pub(super) fn record(&mut self, path: Path) {
        match path {
            Path::Via { .. } => self.usable += 1,
            Path::NoRoute => self.absent += 1,
            Path::StaleSource => self.stale_source += 1,
            Path::StaleRelay => self.stale_relay += 1,
            Path::Cycle => self.cycle += 1,
        }
    }
    pub(super) fn total(&self) -> u64 {
        self.usable + self.absent + self.stale_source + self.stale_relay + self.cycle
    }
}

// Observe exactly the links selected by the running cores. The simulator
// knows which of these can still carry a frame. The protocol never does.
pub(super) fn paths(s: &Sim, mut visit: impl FnMut(usize, usize, Path)) {
    let mut peers = BTreeMap::new();
    for (wire, a, b) in s.up_links() {
        peers.insert((a, wire), b);
        peers.insert((b, wire), a);
    }
    for dst in 0..s.len() {
        let Some(id) = s.id(dst) else { continue };
        let hops: Vec<_> = (0..s.len())
            .map(|a| s.next_hop(a, &id).map(|l| peers.get(&(a, l)).copied()))
            .collect();
        for src in 0..s.len() {
            if src == dst {
                continue;
            }
            let mut at = src;
            let mut first = src;
            let mut result = Path::Cycle;
            for hop in 1..s.len() {
                match hops.get(at) {
                    Some(Some(Some(next))) => {
                        if hop == 1 {
                            first = *next;
                        }
                        at = *next;
                        if at == dst {
                            result = Path::Via { first, hops: hop };
                            break;
                        }
                    }
                    Some(Some(None)) => {
                        result = if at == src {
                            Path::StaleSource
                        } else {
                            Path::StaleRelay
                        };
                        break;
                    }
                    _ => {
                        result = Path::NoRoute;
                        break;
                    }
                }
            }
            visit(src, dst, result);
        }
    }
}

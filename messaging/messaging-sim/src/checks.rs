use std::collections::{BTreeMap, BTreeSet, VecDeque};

use messaging_wire::NodeId;

use super::link::{SimLink, WireId};
use super::network::MediumKind;
use super::{NetworkName, Sim, Violation, pair};

const DEGRADED_COST: u64 = 5;

impl Sim {
    pub fn check_links_maximal(&self) -> Result<(), Violation> {
        let networks: BTreeSet<NetworkName> = self.media.iter().map(|m| m.network).collect();
        networks
            .into_iter()
            .try_for_each(|network| self.check_network_maximal(network))
    }

    fn check_network_maximal(&self, network: NetworkName) -> Result<(), Violation> {
        let n = self.nodes.len();
        let mut linked: BTreeMap<(usize, usize), &SimLink> = BTreeMap::new();
        let mut peers = vec![0_usize; n];
        let mut by_hand = vec![0_usize; n];
        let on_network = self
            .links
            .values()
            .filter(|l| l.is_open() && !l.silent && self.network_of(l.medium) == Some(network));
        for l in on_network {
            let (a, b) = (l.a, l.b);
            if let Some(other) = linked.insert(pair(a, b), l) {
                return Err(Violation::new(format!(
                    "two links between {a} and {b} on network {network}, over media {} and {}",
                    other.medium, l.medium
                )));
            }
            if !l.is_by_hand() && !self.hears(l.medium, a, b) {
                return Err(Violation::new(format!(
                    "link between {a} and {b} on medium {} ({network}), where they do not hear \
                     each other",
                    l.medium
                )));
            }
            if !l.is_by_hand() && self.blocked.contains(&pair(a, b)) {
                return Err(Violation::new(format!(
                    "link between {a} and {b} whose unicast is blocked"
                )));
            }
            for end in [a, b] {
                for counted in [Some(&mut peers), l.is_by_hand().then_some(&mut by_hand)] {
                    if let Some(count) = counted.and_then(|counts| counts.get_mut(end)) {
                        *count += 1;
                    }
                }
            }
        }
        let max = self.peering_config.max_neighbors;
        let count = |i: usize| peers.get(i).copied().unwrap_or_default();
        for i in (0..n).filter(|i| self.is_running(*i)) {
            let fixed = by_hand.get(i).copied().unwrap_or_default();
            if count(i) > max + fixed {
                return Err(Violation::new(format!(
                    "node {i} links to {} peers on network {network}, limit {max} plus {fixed} \
                     by hand",
                    count(i)
                )));
            }
        }
        let has_room = |i: &usize| self.is_running(*i) && count(*i) < max;
        let components = self.components();
        for a in (0..n).filter(has_room) {
            for b in (a + 1..n).filter(has_room) {
                if linked.contains_key(&(a, b))
                    || self.blocked.contains(&(a, b))
                    || self.lifetimes.contains_key(&(a, b))
                {
                    continue;
                }
                if let Some(m) = self.medium_that_introduces(network, a, b, &components) {
                    return Err(Violation::new(format!(
                        "{a} ({} peers) and {b} ({} peers) hear each other on medium {m} \
                         ({network}) at {:?}, are below the limit {max} and unlinked on it",
                        count(a),
                        count(b),
                        self.now
                    )));
                }
            }
        }
        Ok(())
    }

    fn medium_that_introduces(
        &self,
        network: NetworkName,
        a: usize,
        b: usize,
        components: &[BTreeSet<usize>],
    ) -> Option<usize> {
        self.media.iter().position(|m| {
            m.network == network
                && m.carries(a, b)
                && match m.kind {
                    MediumKind::Switched | MediumKind::Radio => true,
                    MediumKind::Routed => {
                        components.iter().any(|c| c.contains(&a) && c.contains(&b))
                    }
                    MediumKind::Cable => false,
                }
        })
    }

    pub fn check_converged(&self) -> Result<(), Violation> {
        for component in self.components() {
            let expected: BTreeSet<NodeId> = component.iter().filter_map(|i| self.id(*i)).collect();
            let mut reference: Option<(usize, BTreeMap<NodeId, u64>)> = None;
            for &i in &component {
                let Some(node) = self.node(i) else {
                    continue;
                };
                let view: BTreeMap<NodeId, u64> =
                    node.lsdb().map(|body| (body.origin, body.seq)).collect();
                let origins: BTreeSet<NodeId> = view.keys().copied().collect();
                if origins != expected {
                    return Err(Violation(format!(
                        "node {i} at {:?} knows {} origins, its component has {}",
                        self.now,
                        origins.len(),
                        expected.len()
                    )));
                }
                match &reference {
                    None => reference = Some((i, view)),
                    Some((j, other)) if *other != view => {
                        return Err(Violation(format!(
                            "nodes {j} and {i} hold different LSA seqs at {:?}",
                            self.now
                        )));
                    }
                    Some(_) => {}
                }
            }
        }
        Ok(())
    }

    fn edge_cost(&self, l: &SimLink) -> u64 {
        let Some(network) = self.network_of(l.medium) else {
            return u64::MAX;
        };
        let [a, b] = [l.a, l.b].map(|end| self.cost_of(end, network));
        let cost = u64::from(a.max(b).as_raw());
        if self.marks_degraded(l.a, l.b, network) || self.marks_degraded(l.b, l.a, network) {
            cost * DEGRADED_COST
        } else {
            cost
        }
    }

    fn marks_degraded(&self, at: usize, peer: usize, network: NetworkName) -> bool {
        let (Some(own), Some(peer), Some(node)) = (self.id(at), self.id(peer), self.node(at))
        else {
            return false;
        };
        node.lsdb()
            .find(|body| body.origin == own)
            .and_then(|body| body.networks.get(network))
            .is_some_and(|stated| stated.neighbors.degraded(peer))
    }

    pub fn check_routes(&self) -> Result<(), Violation> {
        let n = self.nodes.len();
        for src in (0..n).filter(|i| self.is_running(*i)) {
            let cheapest = self.cheapest_paths(src);
            for dst in (0..n).filter(|d| *d != src && self.is_running(*d)) {
                let Some(dst_id) = self.id(dst) else {
                    continue;
                };
                let Some(&expected) = cheapest.get(&dst) else {
                    if self.node(src).and_then(|s| s.next_hop(&dst_id)).is_some() {
                        return Err(Violation(format!("{src} has a route to unreachable {dst}")));
                    }
                    continue;
                };
                let mut at = src;
                let (mut hops, mut cost) = (0_usize, 0_u64);
                while at != dst {
                    if hops > n {
                        return Err(Violation(format!("loop routing {src} -> {dst}")));
                    }
                    let link = self.next_hop(at, &dst_id).ok_or_else(|| {
                        Violation(format!("{at} has no route to {dst} (from {src})"))
                    })?;
                    let over = self
                        .links
                        .get(&WireId(link))
                        .filter(|l| self.carries(l))
                        .ok_or_else(|| Violation(format!("{at} routes {dst} over a down link")))?;
                    cost += self.edge_cost(over);
                    at = over
                        .other(at)
                        .ok_or_else(|| Violation(format!("{at} routes {dst} over a down link")))?;
                    hops += 1;
                }
                if cost != expected {
                    return Err(Violation(format!(
                        "{src} -> {dst} costs {cost} over {hops} hops, the cheapest path costs \
                         {expected}"
                    )));
                }
            }
        }
        Ok(())
    }

    fn cheapest_paths(&self, start: usize) -> BTreeMap<usize, u64> {
        let edges: Vec<(&SimLink, u64)> = self
            .links
            .values()
            .filter(|l| self.carries(l))
            .map(|l| (l, self.edge_cost(l)))
            .collect();
        let mut settled = BTreeMap::new();
        let mut frontier = BTreeSet::from([(0_u64, start)]);
        while let Some((cost, at)) = frontier.pop_first() {
            if settled.contains_key(&at) {
                continue;
            }
            settled.insert(at, cost);
            for (l, more) in &edges {
                if let Some(next) = l.other(at).filter(|next| !settled.contains_key(next)) {
                    frontier.insert((cost + more, next));
                }
            }
        }
        settled
    }

    #[must_use]
    pub fn components(&self) -> Vec<BTreeSet<usize>> {
        self.components_over(|_| true)
    }

    #[must_use]
    pub fn components_on(&self, network: NetworkName) -> Vec<BTreeSet<usize>> {
        self.components_over(|l| self.network_of(l.medium) == Some(network))
    }

    fn components_over(&self, on: impl Fn(&SimLink) -> bool) -> Vec<BTreeSet<usize>> {
        let mut neighbours: BTreeMap<usize, BTreeSet<usize>> = BTreeMap::new();
        for l in self.links.values().filter(|l| self.carries(l) && on(l)) {
            neighbours.entry(l.a).or_default().insert(l.b);
            neighbours.entry(l.b).or_default().insert(l.a);
        }
        let mut seen = BTreeSet::new();
        let mut components = Vec::new();
        for start in (0..self.nodes.len()).filter(|i| self.is_running(*i)) {
            if !seen.insert(start) {
                continue;
            }
            let mut component = BTreeSet::from([start]);
            let mut queue = VecDeque::from([start]);
            while let Some(at) = queue.pop_front() {
                for next in neighbours.get(&at).into_iter().flatten() {
                    if component.insert(*next) {
                        queue.push_back(*next);
                    }
                }
            }
            seen.extend(component.iter().copied());
            components.push(component);
        }
        components
    }
}

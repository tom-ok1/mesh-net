use std::collections::{BTreeMap, BTreeSet, VecDeque};

use messaging_proto::Topology;
use messaging_wire::NodeId;

use super::link::{SimLink, WireId};
use super::network::{Medium, MediumKind, Port};
use super::{Cost, Sim, Violation, pair};

impl Sim {
    pub fn check_links_maximal(&self) -> Result<(), Violation> {
        let max = self.peering_config.max_neighbors;
        let mut met: BTreeSet<[Port; 2]> = BTreeSet::new();
        let mut peers: BTreeMap<Port, BTreeSet<usize>> = BTreeMap::new();
        let mut by_hand: BTreeMap<Port, usize> = BTreeMap::new();
        for l in self.links.values().filter(|l| l.is_open() && !l.silent) {
            let (a, b) = (l.a, l.b);
            if !met.insert([a.min(b), a.max(b)]) {
                return Err(Violation::new(format!(
                    "two links between {} and {} over the same ends {a:?} and {b:?}",
                    a.node, b.node
                )));
            }
            if !l.is_by_hand() && !self.carried(a, b) {
                return Err(Violation::new(format!(
                    "link between {a:?} and {b:?}, where they do not hear each other or whose \
                     unicast is blocked"
                )));
            }
            for (near, far) in [(a, b), (b, a)] {
                peers.entry(near).or_default().insert(far.node);
                *by_hand.entry(near).or_default() += usize::from(l.is_by_hand());
            }
        }
        for (port, linked) in &peers {
            let fixed = by_hand.get(port).copied().unwrap_or_default();
            if linked.len() > max + fixed {
                return Err(Violation::new(format!(
                    "{port:?} links to {} peers, limit {max} plus {fixed} by hand",
                    linked.len()
                )));
            }
        }
        let linked_to = |port: Port, peer: usize| {
            let linked = peers.get(&port);
            linked.is_some_and(|linked| linked.contains(&peer))
        };
        let has_room = |port: &Port| {
            let linked = peers.get(port).map_or(0, BTreeSet::len);
            self.is_running(port.node) && linked < max
        };
        let components = self.components();
        for m in &self.media {
            for a in m.attached.iter().copied().filter(has_room) {
                for b in m.attached.iter().copied().filter(has_room) {
                    let ends = pair(a.node, b.node);
                    if a.node != b.node
                        && !self.lifetimes.contains_key(&ends)
                        && self.is_introduced(m, a, b, &components)
                        && !linked_to(a, b.node)
                    {
                        return Err(Violation::new(format!(
                            "{a:?} hears {b:?} at {:?}, both are below the limit {max}, and it \
                             has no link to it",
                            self.now
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    fn is_introduced(
        &self,
        medium: &Medium,
        a: Port,
        b: Port,
        components: &[BTreeSet<usize>],
    ) -> bool {
        let dials_first =
            self.peering_config.topology == Topology::Adaptive || self.id(a.node) < self.id(b.node);
        let has_two = medium.ports_of(a.node).count() > 1;
        self.carried(a, b)
            && match medium.kind {
                MediumKind::Switched | MediumKind::Radio => dials_first || !has_two,
                MediumKind::Routed => components
                    .iter()
                    .any(|c| c.contains(&a.node) && c.contains(&b.node)),
                MediumKind::Cable => false,
            }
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
        let of_ends = l.ends().into_iter().filter_map(|end| {
            let stated = self.stated_cost(l, end.node);
            stated.or_else(|| self.measured_cost(l, end.node))
        });
        of_ends
            .max()
            .map_or(u64::MAX, |cost| u64::from(cost.as_raw()))
    }

    fn stated_cost(&self, l: &SimLink, at: usize) -> Option<Cost> {
        let (own, near) = (self.id(at)?, l.port_at(at)?);
        let far = l.port_facing(at)?;
        let mut statements = self.node(at)?.lsdb();
        let statement = statements.find(|body| body.origin == own)?;
        let on = statement.attachments.get(near.attachment())?;
        let end = (self.id(far.node)?, far.attachment());
        on.links.get(&end).copied()
    }

    fn measured_cost(&self, l: &SimLink, at: usize) -> Option<Cost> {
        let local = l.local_at(at)?.as_raw();
        let links = self.node(at)?.links(self.clock(at));
        let link = links.into_iter().find(|link| link.link == local)?;
        Some(link.cost)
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
        let mut edges = Vec::new();
        for l in self.links.values().filter(|l| self.carries(l)) {
            edges.push((l.a.node, l.b.node));
        }
        joined((0..self.len()).filter(|i| self.is_running(*i)), &edges)
    }

    #[must_use]
    pub fn planes_on(&self, medium: usize) -> Vec<BTreeSet<Port>> {
        let on_it = self.links.values().filter(|l| l.medium() == medium);
        let edges: Vec<(Port, Port)> = on_it
            .filter(|l| self.carries(l))
            .map(|l| (l.a, l.b))
            .collect();
        joined(self.running_ports(medium), &edges)
    }

    fn running_ports(&self, medium: usize) -> impl Iterator<Item = Port> {
        let attached = self.media.get(medium).into_iter();
        let ports = attached.flat_map(|m| m.attached.iter().copied());
        ports.filter(|port| self.is_running(port.node))
    }

    pub fn check_planes(&self) -> Result<(), Violation> {
        for medium in 0..self.media.len() {
            let ports: Vec<Port> = self.running_ports(medium).collect();
            let mut in_reach = Vec::new();
            for (k, a) in ports.iter().enumerate() {
                let others = ports.iter().take(k);
                in_reach.extend(others.filter(|b| self.carried(*a, **b)).map(|b| (*a, *b)));
            }
            let reachable = joined(ports.iter().copied(), &in_reach);
            let planes = self.planes_on(medium);
            if planes != reachable {
                return Err(Violation(format!(
                    "at {:?} the links on medium {medium} alone join {planes:?}, those in reach \
                     of each other are {reachable:?}",
                    self.now
                )));
            }
        }
        Ok(())
    }
}

fn joined<T: Copy + Ord>(all: impl Iterator<Item = T>, edges: &[(T, T)]) -> Vec<BTreeSet<T>> {
    let mut neighbours: BTreeMap<T, BTreeSet<T>> = BTreeMap::new();
    for (a, b) in edges {
        neighbours.entry(*a).or_default().insert(*b);
        neighbours.entry(*b).or_default().insert(*a);
    }
    let mut seen = BTreeSet::new();
    let mut components = Vec::new();
    for start in all {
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

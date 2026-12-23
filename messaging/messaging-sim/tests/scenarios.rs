//! Phase 1 done criteria, as seeded simulations.
//! A failure message names the seed; rerun that seed alone to reproduce it exactly.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use messaging_identity::NodeKey;
use messaging_proto::{Config, LinkId};
use messaging_sim::{Event, Path, PeeringConfig, Sim, SplitMix64, Violation};
use messaging_wire::{AttachmentTable, Frame, NodeId, Pattern, Subscriptions};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const FAST: Config = Config {
    hello_interval_ms: 100,
    dead_interval_ms: 400,
    lsa_refresh_ms: 2_000,
    lsa_lifetime_ms: 6_000,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 200,
    default_ttl: 32,
    link_message_bytes: messaging_sim::LINK_MESSAGE_BYTES,
    link_publish_bytes: messaging_sim::LINK_PUBLISH_BYTES,
    fast_contacts: false,
};
const SETTLE_MS: u64 = 3_000;
const OUTLIVE_LSAS_MS: u64 = 8_000;
const SEEDS: std::ops::Range<u64> = 0..20;

/// Payloads node `i` was handed as notifications that name no channel, with their
/// claimed sender.
fn delivered(sim: &Sim, i: usize) -> Vec<(NodeId, Vec<u8>)> {
    sim.events(i)
        .iter()
        .filter_map(|(_, e)| match e {
            Event::Notification {
                claimed,
                channel: None,
                payload,
            } => Some((*claimed, payload.clone())),
            _ => None,
        })
        .collect()
}

fn line(seed: u64, n: usize) -> TestResult<(Sim, Vec<LinkId>)> {
    let mut sim = Sim::new(seed, n, FAST)?;
    let links = (1..n).map(|i| sim.connect(i - 1, i)).collect();
    Ok((sim, links))
}

fn settled_ok(sim: &mut Sim, ms: u64) -> Result<(), Violation> {
    sim.run_for(ms)?;
    sim.run_until_lsa_quiet(1_000)?;
    sim.check_converged()?;
    sim.check_routes()
}

fn at<T>(seed: u64, r: Result<T, impl std::fmt::Display>) -> Result<T, String> {
    r.map_err(|e| format!("seed {seed}: {e}"))
}

#[test]
fn converges_on_line_ring_and_full_mesh() -> Result<(), String> {
    for seed in SEEDS {
        let n = 6;
        let (mut line, _) = at(seed, line(seed, n))?;
        at(seed, settled_ok(&mut line, SETTLE_MS))?;

        let mut ring = at(seed, Sim::new(seed, n, FAST))?;
        for i in 0..n {
            ring.connect(i, (i + 1) % n);
        }
        at(seed, settled_ok(&mut ring, SETTLE_MS))?;

        let mut mesh = at(seed, Sim::new(seed, n, FAST))?;
        for a in 0..n {
            for b in a + 1..n {
                mesh.connect(a, b);
            }
        }
        at(seed, settled_ok(&mut mesh, SETTLE_MS))?;
    }
    Ok(())
}

#[test]
fn payload_is_relayed_across_a_line_and_only_delivered_at_the_destination() -> Result<(), String> {
    for seed in SEEDS {
        let (mut sim, _) = at(seed, line(seed, 5))?;
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        at(seed, sim.notify(0, 4, None, b"over three relays"))?;
        at(seed, sim.run_for(500))?;
        let src = sim.id(0).unwrap();
        assert_eq!(
            delivered(&sim, 4),
            &[(src, b"over three relays".to_vec())],
            "seed {seed}"
        );
        for relay in 0..4 {
            assert!(
                delivered(&sim, relay).is_empty(),
                "seed {seed}: {relay} got a copy"
            );
        }
    }
    Ok(())
}

#[test]
fn partition_drops_routes_at_once_then_heal_restores_delivery() -> Result<(), String> {
    for seed in SEEDS {
        let (mut sim, links) = at(seed, line(seed, 6))?;
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        let bridge = links[2];

        sim.disconnect(bridge);
        at(seed, sim.run_for(200))?;
        at(seed, sim.check_routes())?;
        assert!(
            sim.notify(0, 5, None, b"x").is_err(),
            "seed {seed}: route survived the cut"
        );

        at(seed, settled_ok(&mut sim, OUTLIVE_LSAS_MS))?;

        sim.reconnect(bridge);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        at(seed, sim.notify(0, 5, None, b"healed"))?;
        at(seed, sim.notify(5, 0, None, b"both ways"))?;
        at(seed, sim.run_for(500))?;
        assert_eq!(delivered(&sim, 5).len(), 1, "seed {seed}");
        assert_eq!(delivered(&sim, 0).len(), 1, "seed {seed}");
    }
    Ok(())
}

#[test]
fn heal_before_expiry_also_converges() -> Result<(), String> {
    for seed in SEEDS {
        let (mut sim, links) = at(seed, line(seed, 6))?;
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        sim.disconnect(links[2]);
        at(seed, sim.run_for(1_000))?;
        sim.reconnect(links[2]);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
    }
    Ok(())
}

#[test]
fn random_link_flaps_quiesce_to_loop_free_shortest_paths() -> Result<(), String> {
    for seed in SEEDS {
        let n = 10;
        let mut sim = at(seed, Sim::new(seed, n, FAST))?;
        let mut rng = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut next = |bound: u64| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng % bound
        };
        let mut links = Vec::new();
        for i in 1..n {
            let parent = usize::try_from(next(u64::try_from(i).unwrap())).unwrap();
            links.push(sim.connect(parent, i));
        }
        for _ in 0..n {
            let a = usize::try_from(next(10)).unwrap();
            let b = usize::try_from(next(10)).unwrap();
            if a != b {
                links.push(sim.connect(a, b));
            }
        }
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;

        for _ in 0..60 {
            let link = links[usize::try_from(next(u64::try_from(links.len()).unwrap())).unwrap()];
            if next(2) == 0 {
                sim.disconnect(link);
            } else {
                sim.reconnect(link);
            }
            at(seed, sim.run_for(next(300)))?;
        }
        at(seed, settled_ok(&mut sim, OUTLIVE_LSAS_MS))?;
    }
    Ok(())
}

#[test]
fn restarted_node_jumps_above_its_old_seq_and_mesh_reconverges() -> Result<(), String> {
    for seed in SEEDS {
        let (mut sim, _) = at(seed, line(seed, 3))?;
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        let id1 = sim.id(1).unwrap();
        let seq_of_1_seen_by_0 = |sim: &Sim| {
            sim.node(0)
                .unwrap()
                .lsdb()
                .find(|b| b.origin == id1)
                .map(|b| b.seq)
        };
        let before = seq_of_1_seen_by_0(&sim).unwrap();

        at(seed, sim.restart(1))?;
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        assert!(seq_of_1_seen_by_0(&sim).unwrap() > before, "seed {seed}");
        at(seed, sim.notify(0, 2, None, b"after restart"))?;
        at(seed, sim.run_for(500))?;
        assert_eq!(delivered(&sim, 2).len(), 1, "seed {seed}");
    }
    Ok(())
}

#[test]
fn same_seed_gives_the_same_run() {
    let run = |seed| -> TestResult<Vec<String>> {
        let (mut sim, links) = line(seed, 5)?;
        sim.run_for(1_000)?;
        sim.disconnect(links[1]);
        sim.run_for(1_000)?;
        Ok((0..5)
            .map(|i| {
                format!(
                    "{:?}",
                    sim.node(i).map(|n| n.lsdb().cloned().collect::<Vec<_>>())
                )
            })
            .collect())
    };
    assert_eq!(run(42).unwrap(), run(42).unwrap());
}

fn run_of_seen_by(sim: &Sim, at: usize, origin: usize) -> Option<u64> {
    let id = sim.id(origin)?;
    sim.node(at)?.lsdb().find(|b| b.origin == id).map(|b| b.run)
}

#[test]
fn every_start_takes_a_run_that_its_lsa_carries_to_the_mesh() -> Result<(), String> {
    for seed in SEEDS {
        let (mut sim, links) = at(seed, line(seed, 3))?;
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        let first = sim.run(1).unwrap();
        assert_eq!(
            run_of_seen_by(&sim, 0, 1),
            Some(first.as_raw()),
            "seed {seed}"
        );
        assert_eq!(sim.node(1).unwrap().run(), first, "seed {seed}");

        at(seed, sim.restart(1))?;
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        let second = sim.run(1).unwrap();
        assert_ne!(second, first, "seed {seed}");
        assert_eq!(
            run_of_seen_by(&sim, 0, 1),
            Some(second.as_raw()),
            "seed {seed}"
        );

        sim.crash(1);
        at(seed, sim.revive(1))?;
        for link in &links {
            sim.reconnect(*link);
        }
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        let third = sim.run(1).unwrap();
        assert!(third != first && third != second, "seed {seed}");
        assert_eq!(
            run_of_seen_by(&sim, 2, 1),
            Some(third.as_raw()),
            "seed {seed}"
        );

        let chosen = messaging_sim::Run::from_raw(seed);
        at(seed, sim.restart_with_run(1, chosen))?;
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        assert_eq!(run_of_seen_by(&sim, 0, 1), Some(seed), "seed {seed}");
        sim.crash(1);
        at(seed, sim.revive_with_run(1, first))?;
        for link in &links {
            sim.reconnect(*link);
        }
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        assert_eq!(sim.run(1), Some(first), "seed {seed}");
        assert_eq!(
            run_of_seen_by(&sim, 2, 1),
            Some(first.as_raw()),
            "seed {seed}"
        );
    }
    Ok(())
}

#[test]
fn same_seed_gives_the_same_runs_and_events() {
    let run = |seed| -> TestResult<String> {
        let (mut sim, _) = line(seed, 4)?;
        sim.run_for(SETTLE_MS)?;
        sim.notify(0, 3, None, b"before")?;
        sim.restart(2)?;
        sim.run_for(SETTLE_MS)?;
        sim.notify(3, 0, None, b"after")?;
        sim.run_for(1_000)?;
        let runs: Vec<_> = (0..4).map(|i| sim.run(i)).collect();
        let events: Vec<_> = (0..4).map(|i| sim.events(i).to_vec()).collect();
        assert!(events.iter().any(|e| !e.is_empty()));
        Ok(format!("{runs:?} {events:?}"))
    };
    assert_eq!(run(42).unwrap(), run(42).unwrap());
    assert_ne!(run(42).unwrap(), run(43).unwrap());
}

#[test]
fn settled_mesh_does_not_reoriginate_between_refreshes() -> Result<(), String> {
    for seed in SEEDS {
        let n = 6;
        let mut sim = at(seed, Sim::new(seed, n, FAST))?;
        for a in 0..n {
            for b in a + 1..n {
                sim.connect(a, b);
            }
        }
        at(seed, sim.run_for(1_000))?;
        let seqs = |sim: &Sim| -> Vec<u64> { sim.node(0).unwrap().lsdb().map(|b| b.seq).collect() };
        let before = seqs(&sim);
        at(seed, sim.run_for(FAST.lsa_refresh_ms / 2))?;
        assert_eq!(
            seqs(&sim),
            before,
            "seed {seed}: re-originated without a change"
        );
    }
    Ok(())
}

/// Of the links `first` and `second` of node 0, the one its route to `dst` goes over, and
/// the other.
fn carrying_and_other(
    sim: &Sim,
    seed: u64,
    dst: NodeId,
    first: LinkId,
    second: LinkId,
) -> Result<(LinkId, LinkId), String> {
    match sim.next_hop(0, &dst) {
        Some(link) if link == first => Ok((first, second)),
        Some(link) if link == second => Ok((second, first)),
        hop => Err(format!(
            "seed {seed}: the route goes over {hop:?}, neither link"
        )),
    }
}

#[test]
fn losing_one_of_two_parallel_links_moves_the_route_to_the_other() -> Result<(), String> {
    for seed in SEEDS {
        let mut sim = at(seed, Sim::new(seed, 3, FAST))?;
        let first = sim.connect(0, 1);
        let second = sim.connect(0, 1);
        sim.connect(1, 2);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        let id2 = sim.id(2).unwrap();
        let (carrying, other) = carrying_and_other(&sim, seed, id2, first, second)?;

        sim.disconnect(carrying);
        at(seed, sim.run_for(200))?;
        at(seed, sim.check_routes())?;
        assert_eq!(sim.next_hop(0, &id2), Some(other), "seed {seed}");
        at(seed, sim.notify(0, 2, None, b"x"))?;
        at(seed, sim.run_for(200))?;
        assert_eq!(delivered(&sim, 2).len(), 1, "seed {seed}");
    }
    Ok(())
}

/// [`FAST`] with refreshes far apart, so that every LSA a short window shows was
/// caused by a change.
const NO_REFRESH: Config = Config {
    lsa_refresh_ms: 60_000,
    lsa_lifetime_ms: 120_000,
    ..FAST
};

/// L13: of two links to one peer, each between attachments of its own, when the one that
/// carries the traffic ends, the other takes over at once and each end states the loss once,
/// since a statement says on which attachments its origin reaches the peer.
#[test]
fn losing_the_parallel_link_that_carries_traffic_is_stated_once_by_each_end() -> Result<(), String>
{
    for seed in SEEDS {
        let mut sim = at(seed, Sim::new(seed, 3, NO_REFRESH))?;
        let first = sim.connect(0, 1);
        let second = sim.connect(0, 1);
        sim.connect(1, 2);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        let id2 = sim.id(2).unwrap();
        let (carrying, other) = carrying_and_other(&sim, seed, id2, first, second)?;
        let originated = |sim: &Sim| [sim.lsa_originations_of(0), sim.lsa_originations_of(1)];
        let before = originated(&sim);

        sim.disconnect(carrying);
        assert_eq!(sim.next_hop(0, &id2), Some(other), "seed {seed}");
        at(seed, sim.run_for(5 * NO_REFRESH.lsa_holddown_ms))?;
        assert_eq!(sim.next_hop(0, &id2), Some(other), "seed {seed}");
        assert_eq!(
            originated(&sim),
            before.map(|count| count + 1),
            "seed {seed}: LSAs of the ends of the lost link"
        );
    }
    Ok(())
}

#[test]
fn an_lsa_the_first_of_two_parallel_links_took_reaches_the_peer_when_that_link_is_cut()
-> Result<(), String> {
    for seed in SEEDS {
        let mut sim = at(seed, Sim::new(seed, 2, NO_REFRESH))?;
        let first = sim.connect(0, 1);
        sim.connect(0, 1);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;

        at(seed, sim.subscribe(0, "t".parse().unwrap()))?;
        sim.disconnect(first);
        at(seed, sim.run_for(2 * NO_REFRESH.lsa_holddown_ms))?;
        at(seed, sim.check_converged())?;
    }
    Ok(())
}

#[test]
fn an_lsa_the_first_of_two_parallel_links_took_reaches_the_peer_once_that_link_is_found_dead()
-> Result<(), String> {
    for seed in SEEDS {
        let mut sim = at(seed, Sim::new(seed, 2, NO_REFRESH))?;
        let first = sim.connect(0, 1);
        sim.connect(0, 1);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;

        sim.silence(first);
        at(seed, sim.subscribe(0, "t".parse().unwrap()))?;
        at(
            seed,
            sim.run_for(NO_REFRESH.dead_interval_ms + 2 * NO_REFRESH.hello_interval_ms),
        )?;
        at(seed, sim.check_converged())?;
    }
    Ok(())
}

#[test]
fn a_peer_that_restarts_and_links_again_before_its_old_link_is_found_dead_learns_the_lsdb()
-> Result<(), String> {
    for seed in SEEDS {
        let mut sim = at(seed, Sim::new(seed, 3, NO_REFRESH))?;
        sim.connect(0, 2);
        let old = sim.connect(0, 1);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;

        sim.silence(old);
        at(seed, sim.restart(1))?;
        at(seed, sim.run_for(NO_REFRESH.hello_interval_ms))?;
        sim.connect(0, 1);
        at(
            seed,
            settled_ok(
                &mut sim,
                NO_REFRESH.dead_interval_ms + 2 * NO_REFRESH.hello_interval_ms,
            ),
        )?;
    }
    Ok(())
}

/// How long a silenced link can stay up: until an end has gone a dead interval
/// without hearing the other, which it finds within two hellos.
const FOUND_DEAD_MS: u64 = NO_REFRESH.dead_interval_ms + 2 * NO_REFRESH.hello_interval_ms;

/// How long after the last fault of [`faults_on_parallel_links`] every node holds
/// the newest LSA of every node of its component. The last link to end, a silenced
/// one, ends within [`FOUND_DEAD_MS`]; the LSA that each change of an adjacency
/// calls for waits out the hold-down; and that LSA crosses the at most four hops of
/// five nodes, of at most 10 ms each, within a hello interval. A refresh comes only
/// after 60 s, so none hides an LSA a link lost.
const HEALED_MS: u64 = FOUND_DEAD_MS + NO_REFRESH.lsa_holddown_ms + NO_REFRESH.hello_interval_ms;

const FAULT_SEEDS: u64 = 500;
const FAULTS: usize = 12;

/// A seeded draw for [`faults_on_parallel_links`].
struct Draw(SplitMix64);

impl Draw {
    fn below(&mut self, bound: usize) -> usize {
        let z = self.0.next_u64();
        usize::try_from(z % u64::try_from(bound.max(1)).unwrap_or(1)).unwrap_or(0)
    }

    fn pair(&mut self, n: usize) -> (usize, usize) {
        let a = self.below(n);
        (a, (a + 1 + self.below(n - 1)) % n)
    }
}

fn lsa_of(sim: &Sim, at: usize, of: usize) -> Option<(u64, u64)> {
    let id = sim.id(of)?;
    let body = sim.node(at)?.lsdb().find(|body| body.origin == id)?;
    Some((body.seq, body.run))
}

/// Which node of `nodes` misses the LSA another of them holds of itself, if any.
fn missing_lsa(sim: &Sim, nodes: &BTreeSet<usize>) -> Option<String> {
    for &of in nodes {
        let own = lsa_of(sim, of, of);
        for &at in nodes {
            let held = lsa_of(sim, at, of);
            if own.is_none() || held != own {
                return Some(format!(
                    "node {at} holds {held:?} of node {of}, which holds {own:?} of itself"
                ));
            }
        }
    }
    None
}

/// Every node holds, of every node of its component, the LSA that node holds of
/// itself, and reaches every peer it is adjacent to.
fn holds_the_newest_lsas(sim: &Sim) -> Result<(), String> {
    if let Some(missing) = sim
        .components()
        .iter()
        .find_map(|component| missing_lsa(sim, component))
    {
        return Err(missing);
    }
    for i in (0..sim.len()).filter(|i| sim.is_running(*i)) {
        let Some(core) = sim.node(i) else {
            continue;
        };
        let reachable: BTreeSet<NodeId> = core.reachable().collect();
        let unreached: Vec<NodeId> = core
            .adjacent_peers()
            .difference(&reachable)
            .copied()
            .collect();
        if !unreached.is_empty() {
            return Err(format!(
                "node {i} is adjacent to {unreached:?} and does not reach them"
            ));
        }
    }
    Ok(())
}

/// A run of [`faults_on_parallel_links`]: its simulator, each link it made with the
/// two nodes the link joins, and when each silenced link has surely been found dead.
struct Faulted {
    seed: u64,
    sim: Sim,
    links: Vec<(LinkId, usize, usize)>,
    silenced: BTreeMap<LinkId, u64>,
    topic: Pattern,
}

impl Faulted {
    fn fault(&mut self, draw: &mut Draw) -> Result<String, String> {
        let n = self.sim.len();
        let now = self.sim.now().as_millis();
        let (link, ..) = self
            .links
            .get(draw.below(self.links.len()))
            .copied()
            .ok_or("no link")?;
        let i = draw.below(n);
        Ok(match draw.below(10) {
            0 | 1 => {
                let (a, b) = draw.pair(n);
                self.links.push((self.sim.connect(a, b), a, b));
                format!("connect {a} {b}")
            }
            2 => {
                self.sim.disconnect(link);
                format!("cut {link:?}")
            }
            3 => {
                self.sim.reconnect(link);
                if let Some(dead_by) = self.silenced.get_mut(&link) {
                    *dead_by = now + FOUND_DEAD_MS;
                }
                format!("mend {link:?}")
            }
            4 => {
                self.sim.silence(link);
                self.silenced.entry(link).or_insert(now + FOUND_DEAD_MS);
                format!("silence {link:?}")
            }
            5 => self.hear_again(link, now),
            6 => {
                let rates = [None, NonZeroU64::new(1_200), NonZeroU64::new(20_000)];
                let rate = rates.get(draw.below(rates.len())).copied().flatten();
                self.sim.set_link_rate(link, rate);
                format!("rate {link:?} {rate:?}")
            }
            7 => self.restart(i, now)?,
            8 => self.change_subscription(i)?,
            _ => {
                let (a, b) = draw.pair(n);
                let len = 1 + draw.below(900);
                let sent = self.sim.notify(a, b, None, &vec![7; len]).is_ok();
                format!("notify {a} -> {b}, {len} bytes, sent: {sent}")
            }
        })
    }

    fn hear_again(&mut self, link: LinkId, now: u64) -> String {
        if self
            .silenced
            .get(&link)
            .is_none_or(|dead_by| *dead_by > now)
        {
            return format!("leave {link:?}");
        }
        self.sim.unsilence(link);
        self.silenced.remove(&link);
        format!("hear {link:?} again")
    }

    fn restart(&mut self, i: usize, now: u64) -> Result<String, String> {
        if let Some(missing) = missing_lsa(&self.sim, &(0..self.sim.len()).collect()) {
            return Ok(format!("no restart while {missing}"));
        }
        for (end, ..) in self.links.iter().filter(|(_, a, b)| *a == i || *b == i) {
            self.sim.silence(*end);
            self.silenced.insert(*end, now + FOUND_DEAD_MS);
        }
        at(self.seed, self.sim.restart(i))?;
        Ok(format!("restart {i}, its links silenced"))
    }

    fn change_subscription(&mut self, i: usize) -> Result<String, String> {
        let subscribed = self
            .sim
            .node(i)
            .is_some_and(|core| core.subscriptions().next().is_some());
        if subscribed {
            self.sim.unsubscribe(i, &self.topic);
        } else {
            at(self.seed, self.sim.subscribe(i, self.topic.clone()))?;
        }
        Ok(format!("node {i} subscribed: {}", !subscribed))
    }

    fn last_fault(&mut self) {
        for (link, ..) in &self.links {
            self.sim.set_link_rate(*link, None);
        }
        let up: BTreeSet<LinkId> = self
            .sim
            .up_links()
            .into_iter()
            .map(|(link, ..)| link)
            .collect();
        for (link, ..) in &self.links {
            if !up.contains(link) && !self.silenced.contains_key(link) {
                self.sim.disconnect(*link);
            }
        }
    }
}

/// One run of seed `seed`: two to five nodes on fixture links, often several between
/// one pair, then `faults` faults, each followed by a pause from none to past the dead
/// interval: a link added, cut, mended, silenced, heard again or slowed, a node
/// restarted, a subscription changed, a notification sent. A link stays silenced until
/// it has surely been found dead, since a link that loses what it took and carries on
/// breaks the contract of a link. A node restarts as a process does, its old links
/// falling silent, and only while every node holds the newest LSA of every node, so
/// that no LSA of an earlier run that part of the mesh still holds can share its seq
/// with one of the new run. The last fault puts every link back at full rate and keeps
/// down each link that is down, so that no link comes back after it; then every node
/// must hold the newest LSAs within [`HEALED_MS`].
fn faults_on_parallel_links(seed: u64, faults: usize) -> Result<(), String> {
    let mut draw = Draw(SplitMix64::new(seed));
    let n = 2 + draw.below(4);
    let mut sim = at(seed, Sim::new(seed, n, NO_REFRESH))?;
    let mut links: Vec<(LinkId, usize, usize)> =
        (1..n).map(|b| (sim.connect(b - 1, b), b - 1, b)).collect();
    for _ in 0..=draw.below(n) {
        let (a, b) = draw.pair(n);
        links.push((sim.connect(a, b), a, b));
    }
    at(seed, sim.run_for(SETTLE_MS))?;
    let topic = "t".parse().map_err(|e| format!("{e:?}"))?;
    let mut run = Faulted {
        seed,
        sim,
        links,
        silenced: BTreeMap::new(),
        topic,
    };
    let mut log = Vec::new();
    for _ in 0..faults {
        let now = run.sim.now().as_millis();
        let what = run.fault(&mut draw)?;
        log.push(format!("{now} ms: {what}"));
        let pauses = [0, 5, 50, 200, 700, 2_000];
        let pause = pauses.get(draw.below(pauses.len())).copied().unwrap_or(0);
        at(seed, run.sim.run_for(pause))?;
    }
    run.last_fault();
    log.push(format!("{} ms: the last fault", run.sim.now().as_millis()));
    at(seed, run.sim.run_for(HEALED_MS))?;
    holds_the_newest_lsas(&run.sim).map_err(|e| {
        format!(
            "seed {seed}: {e} at {:?}, after\n{}",
            run.sim.now(),
            log.join("\n")
        )
    })
}

/// Within [`HEALED_MS`] of the last of random faults on parallel links, every node
/// holds the newest LSA of every node of its component and reaches every peer it is
/// adjacent to: what a link took before it ended reaches the peer over the links that
/// stay, and a peer that restarted learns the LSDB.
#[test]
fn soon_after_faults_on_parallel_links_every_node_holds_the_newest_lsas() -> Result<(), String> {
    let failed: Vec<String> = (0..FAULT_SEEDS)
        .filter_map(|seed| faults_on_parallel_links(seed, FAULTS).err())
        .collect();
    match failed.first() {
        None => Ok(()),
        Some(first) => Err(format!(
            "{} of {FAULT_SEEDS} seeds failed, the first {first}",
            failed.len()
        )),
    }
}

/// L12: two links between each pair of a line are one adjacency, so a
/// notification, a request and its response that cross them are each handed over
/// once.
#[test]
fn messages_across_parallel_links_are_handed_over_once() -> Result<(), String> {
    let count = |sim: &Sim, i: usize, wanted: fn(&Event) -> bool| {
        sim.events(i).iter().filter(|(_, e)| wanted(e)).count()
    };
    for seed in SEEDS {
        let mut sim = at(seed, Sim::new(seed, 3, FAST))?;
        for (a, b) in [(0, 1), (0, 1), (1, 2), (1, 2)] {
            sim.connect(a, b);
        }
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        at(seed, sim.notify(0, 2, None, b"n"))?;
        let id = at(seed, sim.request(0, 2, None, b"q", 10_000))?;
        at(seed, sim.run_for(200))?;
        assert_eq!(
            count(&sim, 2, |e| matches!(e, Event::Notification { .. })),
            1,
            "seed {seed}"
        );
        let tokens: Vec<_> = std::iter::from_fn(|| sim.poll_event(2))
            .filter_map(|e| match e {
                Event::Request { token, .. } => Some(token),
                _ => None,
            })
            .collect();
        assert_eq!(tokens.len(), 1, "seed {seed}");
        let handle = tokens.into_iter().next().ok_or("missing request")?;
        at(seed, sim.respond(2, handle, b"r"))?;
        at(seed, sim.run_for(200))?;
        let answered = sim
            .events(0)
            .iter()
            .filter(|(_, e)| matches!(e, Event::Answered { request, .. } if *request == id))
            .count();
        assert_eq!(answered, 1, "seed {seed}");
        assert_eq!(sim.counters(0).responses_unmatched, 0, "seed {seed}");
    }
    Ok(())
}

/// N3: while one adjacency of a triangle goes down and up every 100 ms
/// for 20 s, each of its ends originates at most two LSAs per hold-down, one when it
/// begins and one for the first loss within it, plus its refreshes.
#[test]
fn a_flapping_adjacency_originates_at_most_two_lsas_per_holddown() -> Result<(), String> {
    let config = Config::default();
    let flap_ms = 100;
    let flaps = 200;
    for seed in 0..5 {
        let mut sim = at(seed, Sim::new(seed, 3, config))?;
        let flapping = sim.connect(0, 1);
        sim.connect(0, 2);
        sim.connect(1, 2);
        at(seed, sim.run_for(10_000))?;
        let originated = |sim: &Sim| [sim.lsa_originations_of(0), sim.lsa_originations_of(1)];
        let before = originated(&sim);
        let start = sim.now();
        for k in 0..flaps {
            if k % 2 == 0 {
                sim.disconnect(flapping);
            } else {
                sim.reconnect(flapping);
            }
            at(seed, sim.run_for(flap_ms))?;
        }
        at(seed, sim.run_for(config.lsa_holddown_ms))?;
        let window = sim.now().millis_since(start);
        let bound = 2 * (window / config.lsa_holddown_ms + 1) + window / config.lsa_refresh_ms;
        let after = originated(&sim);
        for end in 0..2 {
            let made = after[end] - before[end];
            assert!(
                made <= bound,
                "seed {seed}: node {end} originated {made} LSAs in {window} ms (bound {bound})"
            );
            assert!(made >= 2, "seed {seed}: node {end} never saw the flaps");
        }
    }
    Ok(())
}

#[test]
fn silent_link_is_detected_by_the_dead_interval_and_routed_around() -> Result<(), String> {
    for seed in SEEDS {
        let mut sim = at(seed, Sim::new(seed, 3, FAST))?;
        let direct = sim.connect(0, 1);
        sim.connect(1, 2);
        sim.connect(2, 0);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        sim.silence(direct);
        at(
            seed,
            settled_ok(&mut sim, FAST.dead_interval_ms + 2 * FAST.hello_interval_ms),
        )?;
        assert!(
            !sim.node(0)
                .unwrap()
                .adjacent_peers()
                .contains(&sim.id(1).unwrap()),
            "seed {seed}"
        );
        sim.unsilence(direct);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
    }
    Ok(())
}

#[test]
fn ttl_equal_to_hop_count_delivers_and_one_less_drops() -> Result<(), String> {
    for seed in SEEDS {
        for (ttl, expected) in [(4u8, 1usize), (3, 0)] {
            let config = Config {
                default_ttl: ttl,
                ..FAST
            };
            let mut sim = at(seed, Sim::new(seed, 5, config))?;
            for i in 1..5 {
                sim.connect(i - 1, i);
            }
            at(seed, settled_ok(&mut sim, SETTLE_MS))?;
            at(seed, sim.notify(0, 4, None, b"x"))?;
            at(seed, sim.run_for(500))?;
            assert_eq!(delivered(&sim, 4).len(), expected, "seed {seed} ttl {ttl}");
        }
    }
    Ok(())
}

#[test]
fn equal_cost_paths_prefer_the_lowest_next_hop_id() -> Result<(), String> {
    for seed in SEEDS {
        let mut sim = at(seed, Sim::new(seed, 4, FAST))?;
        sim.add_cable(at(seed, Path::new(3, 0, 0))?);
        let via1 = sim.connect(0, 1);
        let via2 = sim.connect(0, 2);
        sim.connect(1, 3);
        sim.connect(2, 3);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        let expected = if sim.id(1) < sim.id(2) { via1 } else { via2 };
        assert_eq!(
            sim.next_hop(0, &sim.id(3).unwrap()),
            Some(expected),
            "seed {seed}"
        );
    }
    Ok(())
}

/// Two nodes and two cables, the first of 12 ms one way and the second, which is given, of
/// 1 ms: their links cost 16 and 10.
fn beside_a_faster_cable(seed: u64) -> TestResult<(Sim, usize)> {
    let mut sim = Sim::with_peering(seed, 2, FAST, PeeringConfig::default())?;
    sim.add_cable(Path::new(12, 0, 0)?);
    let faster = sim.add_cable(Path::new(1, 0, 0)?);
    Ok((sim, faster))
}

/// Of two links between the same two nodes, the one on the faster cable carries
/// what each node sends the other, though it was connected second; when it is cut,
/// the other carries it at once.
#[test]
fn of_two_links_between_two_nodes_the_one_on_the_cheaper_network_is_their_next_hop()
-> Result<(), String> {
    for seed in SEEDS {
        let (mut sim, faster) = at(seed, beside_a_faster_cable(seed))?;
        let plain = sim.connect(0, 1);
        let preferred = sim.connect_on(0, 1, faster);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        let zero = sim.id(0).ok_or("no node 0")?;
        let one = sim.id(1).ok_or("no node 1")?;
        assert_eq!(
            (sim.next_hop(0, &one), sim.next_hop(1, &zero)),
            (Some(preferred), Some(preferred)),
            "seed {seed}"
        );
        sim.disconnect(preferred);
        assert_eq!(
            (sim.next_hop(0, &one), sim.next_hop(1, &zero)),
            (Some(plain), Some(plain)),
            "seed {seed}"
        );
    }
    Ok(())
}

/// A node revived while both its links to its peer stay up, as one that restarts in
/// place, dials each again: the link on the faster cable carries what it sends,
/// though it dials the other first.
#[test]
fn a_node_revived_while_its_links_are_up_takes_them_back_at_their_costs() -> Result<(), String> {
    for seed in SEEDS {
        let (mut sim, faster) = at(seed, beside_a_faster_cable(seed))?;
        sim.connect(0, 1);
        let preferred = sim.connect_on(0, 1, faster);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        at(seed, sim.revive(1))?;
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        let zero = sim.id(0).ok_or("no node 0")?;
        assert_eq!(sim.next_hop(1, &zero), Some(preferred), "seed {seed}");
    }
    Ok(())
}

#[test]
fn line_as_long_as_the_ttl_stays_reachable_across_refreshes() -> Result<(), String> {
    let seed = 0;
    let n = usize::from(FAST.default_ttl) + 1;
    let (mut sim, _) = at(seed, line(seed, n))?;
    at(seed, settled_ok(&mut sim, SETTLE_MS))?;
    for _ in 0..40 {
        at(seed, sim.run_for(250))?;
        at(seed, sim.check_routes())?;
    }
    Ok(())
}

#[test]
fn config_rejects_a_ttl_the_lsa_lifetime_cannot_reach() {
    let too_far = Config {
        default_ttl: 45,
        ..FAST
    };
    assert!(too_far.validate().is_err());
    assert!(FAST.validate().is_ok());
    assert!(Config::default().validate().is_ok());
}

#[test]
fn restart_reclaims_a_seq_peers_hold_with_different_content() -> Result<(), String> {
    for seed in SEEDS {
        let mut sim = at(seed, Sim::new(seed, 3, FAST))?;
        sim.connect(1, 2);
        let a = sim.connect(0, 1);
        at(seed, sim.run_for(300))?;
        sim.disconnect(a);
        at(seed, sim.restart(0))?;
        sim.connect(0, 2);
        at(seed, sim.run_for(300))?;
        at(seed, sim.check_routes())?;
    }
    Ok(())
}

#[test]
fn own_lsa_with_an_exhausted_seq_cannot_freeze_updates() -> Result<(), String> {
    for seed in SEEDS {
        let mut sim = at(seed, Sim::new(seed, 3, FAST))?;
        let a = sim.connect(0, 1);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
        let key: NodeKey = sim.node_key(0).unwrap();
        let poisoned = key.sign_lsa(
            u64::MAX,
            0,
            AttachmentTable::default(),
            Subscriptions::default(),
            FAST.lsa_lifetime_ms,
        );
        sim.inject(0, a, &Frame::Lsa(poisoned.into_lsa()).encode());
        sim.connect(0, 2);
        at(seed, settled_ok(&mut sim, SETTLE_MS))?;
    }
    Ok(())
}

#[test]
fn link_disconnected_while_silent_stays_down_after_unsilence() {
    let mut sim = Sim::new(0, 2, FAST).unwrap();
    let link = sim.connect(0, 1);
    sim.run_for(1_000).unwrap();
    sim.silence(link);
    sim.run_for(1_000).unwrap();
    sim.disconnect(link);
    sim.unsilence(link);
    sim.run_for(1_000).unwrap();
    let peer = sim.id(1).unwrap();
    assert!(
        !sim.node(0).unwrap().adjacent_peers().contains(&peer),
        "a disconnected link came back up on unsilence"
    );
}

/// Longer than the 3 s after which a dial into silence sends its first packet again.
const DIAL_REPEATED_WITHIN_MS: u64 = 3_500;

#[test]
fn link_closed_while_silent_is_redialed_after_unsilence() {
    let mut sim = Sim::new(0, 2, FAST).unwrap();
    let link = sim.connect(0, 1);
    sim.run_for(1_000).unwrap();
    sim.silence(link);
    sim.run_for(1_000).unwrap();
    assert!(sim.node(0).unwrap().adjacent_peers().is_empty());
    sim.unsilence(link);
    sim.run_for(DIAL_REPEATED_WITHIN_MS).unwrap();
    assert!(
        sim.node(0)
            .unwrap()
            .adjacent_peers()
            .contains(&sim.id(1).unwrap())
    );
}

fn finger_pairs(n: usize) -> std::collections::BTreeSet<(usize, usize)> {
    let mut pairs = std::collections::BTreeSet::new();
    for a in 0..n {
        let mut distance = 1;
        while distance < n {
            let b = (a + distance) % n;
            pairs.insert((a.min(b), a.max(b)));
            distance *= 2;
        }
    }
    pairs
}

#[test]
fn hundred_nodes_linking_at_once_converge_within_the_storm_budget() -> Result<(), String> {
    for seed in SEEDS {
        let n = 100;
        let mut sim = at(seed, Sim::new(seed, n, Config::default()))?;
        for (a, b) in finger_pairs(n) {
            sim.connect(a, b);
        }
        at(seed, settled_ok(&mut sim, 10_000))?;
    }
    Ok(())
}

/// Nodes 0 and 1 are joined by a link at 1 200 B/s, the selected one, and by a second
/// link that is cut and mended every 2 s and never carries a frame of the queue; node 1
/// heads a line of 28 more nodes, so the LSDB holds 30 LSAs. A link that carried no LSA
/// lost none, so its end sends none again: every request node 0 makes of node 1, one a
/// second for a minute with 5 s to live, is answered.
#[test]
fn requests_over_the_selected_link_are_answered_while_a_second_link_to_the_peer_flaps() -> TestResult
{
    for seed in 0..3 {
        let mut sim = Sim::new(seed, 30, Config::default())?;
        let slow = sim.connect(0, 1);
        let flapping = sim.connect(0, 1);
        for i in 2..30 {
            sim.connect(i - 1, i);
        }
        sim.run_for(10_000)?;
        sim.check_converged()?;
        sim.set_link_rate(slow, NonZeroU64::new(1_200));
        let start = sim.now();
        let answer = |sim: &mut Sim, until| -> TestResult {
            while let Some(arrival) = sim.next_delivery(until)? {
                if let Event::Request { token, .. } = arrival.event {
                    let _ = sim.respond(arrival.node, token, b"done");
                }
            }
            Ok(())
        };
        for step in 0..120u64 {
            let at_ms = step * 500;
            if at_ms % 2_000 == 0 {
                sim.disconnect(flapping);
            }
            if at_ms % 2_000 == 1_000 {
                sim.reconnect(flapping);
            }
            if at_ms % 1_000 == 0 {
                sim.request(0, 1, None, b"ask", 5_000)?;
            }
            answer(&mut sim, start.plus_millis(at_ms + 500))?;
        }
        sim.disconnect(flapping);
        let until = sim.now().plus_millis(10_000);
        answer(&mut sim, until)?;
        let count = |wanted: fn(&Event) -> bool| {
            sim.events(0)
                .iter()
                .filter(|(_, event)| wanted(event))
                .count()
        };
        let answered = count(|event| {
            matches!(
                event,
                Event::Answered {
                    payload: Some(_),
                    ..
                }
            )
        });
        let timed_out = count(|event| matches!(event, Event::TimedOut { .. }));
        assert_eq!((answered, timed_out), (60, 0), "seed {seed}");
    }
    Ok(())
}

//! Nodes link to the neighbours they hear, up to the limit,
//! when crowded, when some pairs cannot reach each other by unicast, when links die
//! young and when nodes move, as seeded simulations over 20 seeds each.
//! A failure message names the seed; rerun that seed alone to reproduce it exactly.

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use messaging_proto::{Config, LinkId, PeeringConfig, Topology};
use messaging_sim::{Event, ExtraCost, MediumKind, Path, Port, Sim, SplitMix64, Violation};
use messaging_wire::NodeId;

const SETTLE_MS: u64 = 10_000;
const DISCOVERY: PeeringConfig = PeeringConfig {
    announce_interval_ms: 5_000,
    startup_announces: 3,
    startup_interval_ms: 250,
    expiry_ms: 15_000,
    backoff_min_ms: 500,
    backoff_max_ms: 30_000,
    probe_max_ms: 2_000,
    select_hold_ms: 1_000,
    topology: messaging_proto::Topology::Fixed,
    max_neighbors: 10,
    stable_link_ms: 10_000,
};

fn at<T>(seed: u64, r: Result<T, impl std::fmt::Display>) -> Result<T, String> {
    r.map_err(|e| format!("seed {seed}: {e}"))
}

fn settled(sim: &mut Sim, ms: u64) -> Result<(), Violation> {
    sim.run_for(ms)?;
    sim.run_until_lsa_quiet(1_000)?;
    sim.check_links_maximal()?;
    sim.check_converged()?;
    sim.check_routes()
}

struct Rng(SplitMix64);

impl Rng {
    fn below(&mut self, bound: usize) -> usize {
        let z = self.0.next_u64();
        usize::try_from(z % u64::try_from(bound).unwrap_or(u64::MAX)).unwrap_or(0)
    }

    fn distinct_pairs(&mut self, n: usize, count: usize) -> BTreeSet<(usize, usize)> {
        let mut pairs = BTreeSet::new();
        while pairs.len() < count {
            let (a, b) = (self.below(n), self.below(n));
            if a != b {
                pairs.insert((a.min(b), a.max(b)));
            }
        }
        pairs
    }
}

fn running(sim: &Sim) -> impl Iterator<Item = usize> + '_ {
    (0..sim.len()).filter(|i| sim.is_running(*i))
}

/// Every running node is at the limit, or every other running node is at the limit or
/// already linked to it.
fn full_or_surrounded_by_full(sim: &Sim, seed: u64) {
    let max = DISCOVERY.max_neighbors;
    for i in running(sim) {
        let peers = sim.linked_peers(i);
        assert!(
            peers.len() <= max,
            "seed {seed}: node {i} has {}",
            peers.len()
        );
        if peers.len() < max {
            for j in running(sim).filter(|j| *j != i && !peers.contains(j)) {
                assert_eq!(
                    sim.linked_peers(j).len(),
                    max,
                    "seed {seed}: {i} and {j} are below the limit and unlinked"
                );
            }
        }
    }
}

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

fn delivers(sim: &mut Sim, from: usize, to: usize) -> Result<(), Box<dyn std::error::Error>> {
    let payload = format!("{from}->{to}").into_bytes();
    sim.notify(from, to, None, &payload)?;
    sim.run_for(1_000)?;
    let got = delivered(sim, to).last().map(|(_, p)| p.clone());
    if got == Some(payload) {
        Ok(())
    } else {
        Err(format!("{from} -> {to} was not delivered").into())
    }
}

fn hundred_nodes_fill_their_slots(seeds: std::ops::Range<u64>) -> Result<(), String> {
    let n = 100;
    for seed in seeds {
        let mut sim = at(seed, Sim::on_segment(seed, n, Config::default(), DISCOVERY))?;
        at(seed, settled(&mut sim, SETTLE_MS))?;
        full_or_surrounded_by_full(&sim, seed);

        let victim = usize::try_from(seed).unwrap_or(0) % n;
        let neighbours = sim.linked_peers(victim);
        sim.crash(victim);
        at(seed, sim.run_for(DISCOVERY.expiry_ms + SETTLE_MS))?;
        at(seed, sim.check_links_maximal())?;
        at(seed, sim.check_routes())?;
        full_or_surrounded_by_full(&sim, seed);
        for nb in neighbours {
            assert!(
                !sim.linked_peers(nb).contains(&victim),
                "seed {seed}: {nb} still linked to the crashed {victim}"
            );
        }

        at(seed, sim.revive(victim))?;
        at(seed, sim.run_for(SETTLE_MS))?;
        at(seed, sim.run_until_lsa_quiet(1_000))?;
        at(seed, sim.check_links_maximal())?;
        at(seed, sim.check_routes())?;
        full_or_surrounded_by_full(&sim, seed);
        if sim.linked_peers(victim).is_empty() {
            assert!(
                running(&sim)
                    .filter(|j| *j != victim)
                    .all(|j| sim.linked_peers(j).len() == DISCOVERY.max_neighbors),
                "seed {seed}: revived {victim} did not rejoin although a node has a free slot"
            );
        } else {
            at(seed, sim.check_converged())?;
            let far = (victim + n / 2) % n;
            at(seed, delivers(&mut sim, victim, far))?;
        }
    }
    Ok(())
}

#[test]
fn hundred_nodes_on_one_segment_link_up_to_the_limit_refill_after_a_crash_and_rejoin_0()
-> Result<(), String> {
    hundred_nodes_fill_their_slots(0..4)
}

#[test]
fn hundred_nodes_on_one_segment_link_up_to_the_limit_refill_after_a_crash_and_rejoin_1()
-> Result<(), String> {
    hundred_nodes_fill_their_slots(4..8)
}

#[test]
fn hundred_nodes_on_one_segment_link_up_to_the_limit_refill_after_a_crash_and_rejoin_2()
-> Result<(), String> {
    hundred_nodes_fill_their_slots(8..12)
}

#[test]
fn hundred_nodes_on_one_segment_link_up_to_the_limit_refill_after_a_crash_and_rejoin_3()
-> Result<(), String> {
    hundred_nodes_fill_their_slots(12..16)
}

#[test]
fn hundred_nodes_on_one_segment_link_up_to_the_limit_refill_after_a_crash_and_rejoin_4()
-> Result<(), String> {
    hundred_nodes_fill_their_slots(16..20)
}

/// Dials a peer that is heard but never reachable can cost in `duration_ms`: one per
/// announcement it sends on the segment (startup ones, at most one per half announce
/// interval after that, and at most one early announcement per announce interval),
/// plus the backoff timers that can fire before the next announcement: those whose
/// shortest jittered delay (half the backoff) is below the announce interval.
fn heard_but_unreachable_dial_bound(duration_ms: u64) -> u64 {
    let c = DISCOVERY;
    let announcements = u64::from(c.startup_announces)
        + 1
        + duration_ms / (c.announce_interval_ms / 2)
        + duration_ms / c.announce_interval_ms
        + 1;
    let mut early_timers = 0;
    let mut backoff = c.backoff_min_ms;
    while backoff / 2 < c.announce_interval_ms {
        early_timers += 1;
        backoff = (backoff * 2).min(c.backoff_max_ms);
    }
    announcements + early_timers
}

#[test]
fn pairs_heard_but_not_dialable_stay_unlinked_and_cost_at_most_a_dial_per_announcement()
-> Result<(), String> {
    let n = 20;
    let duration_ms = 60_000;
    let bound = heard_but_unreachable_dial_bound(duration_ms + SETTLE_MS);
    for seed in 0..20 {
        let mut sim = at(seed, Sim::on_segment(seed, n, Config::default(), DISCOVERY))?;
        let blocked = Rng(SplitMix64::new(seed)).distinct_pairs(n, 15);
        for &(a, b) in &blocked {
            sim.block_unicast(a, b);
        }
        at(seed, sim.run_for(duration_ms))?;
        at(seed, settled(&mut sim, SETTLE_MS))?;
        for &(a, b) in &blocked {
            assert!(
                !sim.linked_peers(a).contains(&b),
                "seed {seed}: blocked {a}-{b} linked"
            );
            let attempts = sim.dial_attempts(a, b);
            assert!(
                attempts <= bound,
                "seed {seed}: {attempts} dials for blocked {a}-{b}, bound {bound}"
            );
        }
    }
    Ok(())
}

/// The most dials a pair whose links always die `lifetime_ms` after coming up can cost
/// in `duration_ms`, if every re-dial waits only the shortest delay the doubling
/// backoff allows (half the current backoff), plus one for a dial in flight at the end.
fn short_lived_dial_bound(duration_ms: u64, lifetime_ms: u64) -> u64 {
    let c = DISCOVERY;
    let mut t = 0;
    let mut attempts = 0;
    let mut backoff = c.backoff_min_ms;
    while t <= duration_ms {
        attempts += 1;
        t += lifetime_ms + backoff / 2;
        backoff = (backoff * 2).min(c.backoff_max_ms);
    }
    attempts + 1
}

#[test]
fn links_that_die_young_are_redialed_no_faster_than_the_backoff_and_lsas_stay_bounded()
-> Result<(), String> {
    let n = 10;
    let duration_ms = 180_000;
    let lifetime_ms = 2_000;
    assert!(lifetime_ms < DISCOVERY.stable_link_ms);
    let config = Config::default();
    let bound = short_lived_dial_bound(duration_ms, lifetime_ms);
    for seed in 0..20 {
        let mut sim = at(seed, Sim::on_segment(seed, n, config, DISCOVERY))?;
        let flapping = Rng(SplitMix64::new(seed)).distinct_pairs(n, 5);
        for &(a, b) in &flapping {
            sim.set_link_lifetime(a, b, Some(lifetime_ms));
        }
        at(seed, sim.run_for(duration_ms))?;
        let mut flaps = 0;
        for &(a, b) in &flapping {
            let attempts = sim.dial_attempts(a, b);
            flaps += attempts;
            assert!(
                attempts <= bound,
                "seed {seed}: {attempts} dials for short-lived {a}-{b}, bound {bound}"
            );
        }
        let refreshes = u64::try_from(n).unwrap() * (duration_ms / config.lsa_refresh_ms + 3);
        let lsa_bound = refreshes + 4 * flaps;
        assert!(
            sim.lsa_originations() <= lsa_bound,
            "seed {seed}: {} LSA originations, bound {lsa_bound}",
            sim.lsa_originations()
        );
        for &(a, b) in &flapping {
            sim.set_link_lifetime(a, b, None);
        }
        at(
            seed,
            settled(&mut sim, DISCOVERY.backoff_max_ms + SETTLE_MS),
        )?;
    }
    Ok(())
}

fn churn_on_a_radio_medium(seeds: std::ops::Range<u64>) -> Result<(), String> {
    let n = 30;
    let step_ms = 3_000;
    let churn_ms = 120_000;
    for seed in seeds {
        let mut rng = Rng(SplitMix64::new(seed));
        let mut sim = at(
            seed,
            Sim::with_peering(seed, n, Config::default(), DISCOVERY),
        )?;
        let air = sim.add_medium(MediumKind::Radio);
        for i in 0..n {
            sim.attach(i, air);
        }
        for (a, b) in rng.distinct_pairs(n, 100) {
            sim.set_in_range(air, a, b, true);
        }
        let mut elapsed = 0;
        while elapsed < churn_ms {
            for (a, b) in rng.distinct_pairs(n, 6) {
                let now_in_range = sim.hears(air, a, b);
                sim.set_in_range(air, a, b, !now_in_range);
            }
            at(seed, sim.run_for(step_ms))?;
            elapsed += step_ms;
        }
        at(
            seed,
            settled(&mut sim, DISCOVERY.backoff_max_ms + DISCOVERY.expiry_ms),
        )?;
    }
    Ok(())
}

#[test]
fn nodes_moving_in_and_out_of_radio_range_stay_within_the_storm_budget_then_settle_0()
-> Result<(), String> {
    churn_on_a_radio_medium(0..10)
}

#[test]
fn nodes_moving_in_and_out_of_radio_range_stay_within_the_storm_budget_then_settle_1()
-> Result<(), String> {
    churn_on_a_radio_medium(10..20)
}

/// Out of range for this long, every link has died and every peer is forgotten.
const OUT_OF_RANGE_MS: u64 = 25_000;
/// How much later than its neighbours a node notices that its attachment is back: the
/// runtime reads the interfaces every 2 s.
const NOTICED_LATE_MS: u64 = 2_000;

/// A line `left - middle - right` where `middle` has the highest id, so both others
/// dial it, each pair on a switched medium of its own.
fn line_whose_middle_is_dialed(seed: u64) -> Result<(Sim, [usize; 3], [usize; 2]), String> {
    let mut sim = at(
        seed,
        Sim::with_peering(seed, 3, Config::default(), DISCOVERY),
    )?;
    let middle = (0..3).max_by_key(|i| sim.id(*i)).unwrap_or(0);
    let [left, right] = [(middle + 1) % 3, (middle + 2) % 3];
    let media = [
        sim.add_medium(MediumKind::Switched),
        sim.add_medium(MediumKind::Switched),
    ];
    Ok((sim, [left, middle, right], media))
}

#[test]
fn a_node_that_notices_its_attachment_back_late_is_linked_within_a_fresh_dial() -> Result<(), String>
{
    for seed in 0..20 {
        let (mut sim, [left, middle, right], [m_left, m_right]) =
            line_whose_middle_is_dialed(seed)?;
        let attach_all = |sim: &mut Sim| {
            sim.attach(left, m_left);
            sim.attach(middle, m_left);
            sim.attach(middle, m_right);
        };
        attach_all(&mut sim);
        sim.attach(right, m_right);
        at(seed, settled(&mut sim, SETTLE_MS))?;
        for (node, medium) in [
            (left, m_left),
            (middle, m_left),
            (middle, m_right),
            (right, m_right),
        ] {
            sim.detach(node, medium);
        }
        at(seed, sim.run_for(OUT_OF_RANGE_MS))?;
        assert!(
            sim.up_links().is_empty(),
            "seed {seed}: a link outlived the range"
        );

        attach_all(&mut sim);
        at(seed, sim.run_for(NOTICED_LATE_MS))?;
        sim.attach(right, m_right);
        let noticed = sim.now();
        let bound_ms = DISCOVERY.select_hold_ms + 2 * DISCOVERY.startup_interval_ms;
        while !sim.linked_peers(right).contains(&middle) {
            let waited = sim.now().millis_since(noticed);
            assert!(
                waited <= bound_ms,
                "seed {seed}: no link {right}-{middle} {waited} ms after {right} noticed its attachment back"
            );
            at(seed, sim.run_for(10))?;
        }
        assert!(sim.linked_peers(left).contains(&middle), "seed {seed}");
    }
    Ok(())
}

/// A static address whose handshake fails for a key one end does not trust is dialed
/// again, from either end, no sooner than half the longest backoff, where one that
/// reaches no one is probed within `probe_max_ms`; once the key is trusted again the
/// link comes back within the longest backoff.
#[test]
fn a_static_link_refused_for_its_key_is_redialed_only_at_the_longest_backoff() -> Result<(), String>
{
    let peering = PeeringConfig {
        backoff_max_ms: 8_000,
        probe_max_ms: 1_000,
        ..DISCOVERY
    };
    let config = Config::default();
    let window_ms = 40_000;
    let bound = 2 * (window_ms / (peering.backoff_max_ms / 2) + 2);
    for seed in 0..20 {
        let mut sim = at(seed, Sim::with_peering(seed, 2, config, peering))?;
        let link = sim.connect(0, 1);
        at(seed, sim.run_for(2_000))?;
        sim.silence(link);
        at(seed, sim.run_for(2 * config.dead_interval_ms))?;
        assert!(
            !sim.linked_peers(0).contains(&1),
            "seed {seed}: a silent link outlived the dead interval"
        );

        sim.distrust(0, 1);
        sim.unsilence(link);
        let before = sim.dial_attempts(0, 1);
        at(seed, sim.run_for(window_ms))?;
        let attempts = sim.dial_attempts(0, 1) - before;
        assert!(
            attempts <= bound,
            "seed {seed}: {attempts} dials of an untrusted static address in {window_ms} ms, bound {bound}"
        );
        assert!(
            !sim.linked_peers(0).contains(&1),
            "seed {seed}: linked over a handshake that failed"
        );

        sim.trust(0, 1);
        at(seed, sim.run_for(peering.backoff_max_ms + 1_000))?;
        assert!(
            sim.linked_peers(0).contains(&1),
            "seed {seed}: the link did not come back within the longest backoff"
        );
    }
    Ok(())
}

/// How long a crossing takes on eth0 and on wlan0, in milliseconds.
const ETH0_MS: u64 = 1;
const WLAN0_MS: u64 = 10;

/// Two nodes on wlan0 alone and linked over it; then attached to eth0 too and settled again. Gives the sim, wlan0, eth0 and how
/// many dials the attachment to eth0 led to.
fn heard_on_eth0_last(seed: u64) -> Result<(Sim, usize, usize, u64), String> {
    let mut sim = at(
        seed,
        Sim::with_peering(seed, 2, Config::default(), DISCOVERY),
    )?;
    let [wlan0, eth0] = [MediumKind::Switched; 2].map(|kind| sim.add_medium(kind));
    for (medium, latency_ms) in [(wlan0, WLAN0_MS), (eth0, ETH0_MS)] {
        sim.set_path(medium, at(seed, Path::new(latency_ms, 0, 0))?);
    }
    sim.attach(0, wlan0);
    sim.attach(1, wlan0);
    at(seed, settled(&mut sim, SETTLE_MS))?;
    let media: Vec<usize> = sim.links_between(0, 1).iter().map(|(_, m)| *m).collect();
    assert_eq!(media, [wlan0], "seed {seed}: linked over wlan0 alone");
    let before = sim.dial_attempts(0, 1);
    for node in [0, 1] {
        sim.attach(node, eth0);
    }
    at(seed, settled(&mut sim, SETTLE_MS))?;
    let dials = sim.dial_attempts(0, 1) - before;
    Ok((sim, wlan0, eth0, dials))
}

/// The link between nodes 0 and 1 over `medium`, if one is up.
fn link_over(sim: &Sim, medium: usize) -> Option<LinkId> {
    sim.links_between(0, 1)
        .into_iter()
        .find(|(_, on)| *on == medium)
        .map(|(link, _)| link)
}

/// The links each of nodes 0 and 1 sends the other what waits for it over.
fn next_hops(sim: &Sim) -> [Option<LinkId>; 2] {
    [(0, 1), (1, 0)].map(|(from, to)| sim.id(to).and_then(|to| sim.next_hop(from, &to)))
}

/// The most dials of a peer whose every dial fails in `window_ms`, each waiting at
/// least half its base, the base doubling from `backoff_min_ms` up to
/// `backoff_max_ms`, with one dial at once besides.
fn backed_off_dial_bound(window_ms: u64) -> u64 {
    let mut base = DISCOVERY.backoff_min_ms;
    let (mut waited, mut dials) = (0, 1);
    while waited + base / 2 <= window_ms {
        waited += base / 2;
        dials += 1;
        base = (base * 2).min(DISCOVERY.backoff_max_ms);
    }
    dials
}

/// Two nodes linked over wlan0, slower than eth0, attached to eth0 at the
/// same moment: the first to hear the other there dials it, and they end with one link
/// over each medium, eth0's the next hop both ways. Once eth0 is cut at node 1,
/// the next hop both ways is the link over wlan0 after the dead interval, delivery goes
/// on, and node 0's dials of node 1 over eth0, which it still holds for its linked
/// peer, back off: over 20 seeds.
#[test]
fn two_nodes_heard_on_a_cheaper_network_last_link_over_it_and_fall_back_when_it_is_cut()
-> Result<(), String> {
    let window_ms = 60_000;
    for seed in 0..20 {
        let (mut sim, wlan0, eth0, _) = heard_on_eth0_last(seed)?;
        let over_eth0 = link_over(&sim, eth0);
        assert!(over_eth0.is_some(), "seed {seed}: no link over eth0");
        assert_eq!(sim.links_between(0, 1).len(), 2, "seed {seed}");
        assert_eq!(next_hops(&sim), [over_eth0; 2], "seed {seed}");

        sim.detach(1, eth0);
        let before = sim.dial_attempts(0, 1);
        at(seed, sim.run_for(2 * Config::default().dead_interval_ms))?;
        let over_wlan0 = link_over(&sim, wlan0);
        assert!(
            over_wlan0.is_some(),
            "seed {seed}: the link over wlan0 was lost"
        );
        assert_eq!(sim.links_between(0, 1).len(), 1, "seed {seed}");
        assert_eq!(next_hops(&sim), [over_wlan0; 2], "seed {seed}");
        at(seed, delivers(&mut sim, 0, 1))?;
        at(seed, delivers(&mut sim, 1, 0))?;
        at(seed, sim.run_for(window_ms))?;
        let redials = sim.dial_attempts(0, 1) - before;
        let bound = backed_off_dial_bound(window_ms + 2 * Config::default().dead_interval_ms);
        assert!(
            redials <= bound,
            "seed {seed}: {redials} dials over a cut eth0, bound {bound}"
        );
        at(seed, sim.check_links_maximal())?;
    }
    Ok(())
}

/// Two nodes whose corrections of a cost disagree while a new one is rolled out: node
/// `ahead`, the lower id or the higher, restarted with a correction that makes eth0 dearer
/// than wlan0, the other still has none. The cost of a link is the larger of its ends', so
/// both send over wlan0, the same link, and once the other restarts too nothing changes:
/// over 20 seeds.
#[test]
fn two_nodes_that_disagree_on_a_cost_send_over_the_same_link() -> Result<(), String> {
    for seed in 0..20 {
        for ahead in [0, 1] {
            let case = format!("seed {seed}, node {ahead} restarted first");
            let (mut sim, wlan0, eth0, dials) = heard_on_eth0_last(seed)?;
            assert_eq!(dials, 1, "{case}");
            let over_eth0 = link_over(&sim, eth0);
            assert!(over_eth0.is_some(), "{case}: no link over eth0");
            assert_eq!(next_hops(&sim), [over_eth0; 2], "{case}");
            let dearer = at(seed, ExtraCost::new(90))?;
            for restarted in [ahead, 1 - ahead] {
                sim.crash(restarted);
                sim.set_extra_cost(Port::new(restarted, eth0), dearer);
                at(seed, sim.run_for(DISCOVERY.expiry_ms + SETTLE_MS))?;
                at(seed, sim.revive(restarted))?;
                at(seed, settled(&mut sim, 2 * SETTLE_MS))?;
                let over_wlan0 = link_over(&sim, wlan0);
                assert!(over_wlan0.is_some(), "{case}: no link over wlan0");
                assert_eq!(next_hops(&sim), [over_wlan0; 2], "{case}: {restarted} back");
            }
        }
    }
    Ok(())
}

/// A node crashed, forgotten and revived is attached to both media again: it ends
/// linked over the faster one and both ends send over it, whichever medium the first
/// link after the restart took: over 20 seeds, the lower id restarted and the higher.
#[test]
fn a_node_links_over_the_cheaper_network_again_after_a_restart() -> Result<(), String> {
    for seed in 0..20 {
        for restarted in [0, 1] {
            let (mut sim, _, eth0, _) = heard_on_eth0_last(seed)?;
            sim.crash(restarted);
            at(seed, sim.run_for(DISCOVERY.expiry_ms + SETTLE_MS))?;
            at(seed, sim.revive(restarted))?;
            at(seed, settled(&mut sim, SETTLE_MS))?;
            let case = format!("seed {seed}, node {restarted} restarted");
            let over_eth0 = link_over(&sim, eth0);
            assert!(over_eth0.is_some(), "{case}: no link over eth0");
            assert_eq!(next_hops(&sim), [over_eth0; 2], "{case}");
        }
    }
    Ok(())
}

/// The check that links are maximal flags two links between a pair on one cable, as while
/// one gives way to the other, and no longer once one is left. A link on each of two cables
/// is no violation.
#[test]
fn two_links_between_a_pair_on_one_network_violate_the_check() -> Result<(), String> {
    let seed = 0;
    for (on_the_same, flagged, left) in [(true, true, 1), (false, false, 2)] {
        let mut sim = at(
            seed,
            Sim::with_peering(seed, 2, Config::default(), DISCOVERY),
        )?;
        let cable = at(seed, Path::new(5, 0, 0))?;
        let [first, other] = [cable; 2].map(|path| sim.add_cable(path));
        sim.connect_on(0, 1, first);
        at(seed, sim.run_for(1_000))?;
        let second = if on_the_same { first } else { other };
        sim.connect_on(0, 1, second);
        assert_eq!(sim.links_between(0, 1).len(), 2, "{on_the_same}");
        let said = sim.check_links_maximal().map_err(|e| e.to_string());
        let two = |said: &String| said.contains("two links between 0 and 1");
        assert_eq!(
            said.as_ref().is_err_and(two),
            flagged,
            "{on_the_same}: {said:?}"
        );
        assert_eq!(said.is_err(), flagged, "{on_the_same}: {said:?}");
        at(seed, sim.run_for(1_000))?;
        assert_eq!(sim.links_between(0, 1).len(), left, "{on_the_same}");
        at(seed, sim.check_links_maximal())?;
    }
    Ok(())
}

/// Five nodes in a line start at once and hear each other by multicast, at 64 and at 9.6
/// kbit/s. Each pair makes one link: of two that cross, one would have cost the start its
/// handshake. So all have their routes as soon as where only the lower id dials.
#[test]
fn a_line_on_slow_links_starts_with_one_link_for_each_pair() -> Result<(), String> {
    for (rate, within_ms) in [(8_000, 3_000), (1_200, 6_500)] {
        for topology in [Topology::Fixed, Topology::Adaptive] {
            for seed in 0..20 {
                let peering = PeeringConfig {
                    topology,
                    ..PeeringConfig::default()
                };
                let mut sim = at(seed, Sim::with_peering(seed, 5, Config::default(), peering))?;
                let rate = NonZeroU64::new(rate).ok_or("no rate")?;
                for node in 0..4 {
                    let wire = sim.add_medium(MediumKind::Switched);
                    sim.set_path(wire, at(seed, Path::new(10, 0, 0))?.at_rate(rate));
                    sim.attach(node, wire);
                    sim.attach(node + 1, wire);
                }
                at(seed, sim.run_for(within_ms))?;
                let case = format!("{rate} B/s, {topology:?}, seed {seed}");
                for node in 0..5 {
                    for to in 0..5 {
                        let to = sim.id(to).ok_or("no such node")?;
                        let reached = sim.id(node) == Some(to) || sim.next_hop(node, &to).is_some();
                        assert!(reached, "{case}: {node} has no route to {to:?}");
                    }
                }
                at(seed, sim.run_for(20_000 - within_ms))?;
                assert_eq!(sim.links_created(), 4, "{case}");
            }
        }
    }
    Ok(())
}

/// Eight nodes hear only a ninth, which has the lowest id and dials one a second. Each hears
/// no dial come in and makes its own, so all are linked soon.
#[test]
fn the_leaves_of_a_hub_do_not_wait_for_it_long() -> Result<(), String> {
    for seed in 0..20 {
        let mut sim = at(
            seed,
            Sim::with_peering(seed, 9, Config::default(), PeeringConfig::default()),
        )?;
        let hub = (0..9)
            .min_by_key(|node| sim.id(*node))
            .ok_or("no such node")?;
        let air = sim.add_medium(MediumKind::Radio);
        sim.set_path(air, at(seed, Path::new(5, 0, 0))?);
        for node in 0..9 {
            sim.attach(node, air);
        }
        for leaf in (0..9).filter(|node| *node != hub) {
            sim.set_in_range(air, hub, leaf, true);
            for other in (0..9).filter(|node| *node != hub && *node != leaf) {
                sim.set_in_range(air, leaf, other, false);
            }
        }
        at(seed, sim.run_for(3_500))?;
        assert_eq!(sim.linked_peers(hub).len(), 8, "seed {seed}");
    }
    Ok(())
}

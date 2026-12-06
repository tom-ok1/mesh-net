//! Nodes link to the neighbours they hear, up to the limit,
//! when crowded, when some pairs cannot reach each other by unicast, when links die
//! young and when nodes move, as seeded simulations over 20 seeds each.
//! A failure message names the seed; rerun that seed alone to reproduce it exactly.

use std::collections::BTreeSet;

use messaging_proto::{Config, LinkId, PeeringConfig};
use messaging_sim::{Event, MediumKind, Preference, Sim, Violation};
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

struct Rng(u64);

impl Rng {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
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
        let blocked = Rng(seed).distinct_pairs(n, 15);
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
        let flapping = Rng(seed).distinct_pairs(n, 5);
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
        let mut rng = Rng(seed);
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

/// The preference of medium eth0 at a node that ranks it above wlan0, whose
/// preference is the default.
const ETH0: Preference = Preference::from_raw(10);

/// Two nodes on medium wlan0 alone, linked over it; then attached to medium eth0 too,
/// at the preference `ranks` gives each, and settled again. Gives the sim, wlan0, eth0
/// and how many dials the attachment to eth0 led to.
fn heard_on_eth0_last(
    seed: u64,
    ranks: [Preference; 2],
) -> Result<(Sim, usize, usize, u64), String> {
    let mut sim = at(
        seed,
        Sim::with_peering(seed, 2, Config::default(), DISCOVERY),
    )?;
    let wlan0 = sim.add_medium(MediumKind::Switched);
    let eth0 = sim.add_medium(MediumKind::Switched);
    sim.attach(0, wlan0);
    sim.attach(1, wlan0);
    at(seed, settled(&mut sim, SETTLE_MS))?;
    let media: Vec<Option<usize>> = sim.links_between(0, 1).iter().map(|(_, m)| *m).collect();
    assert_eq!(media, [Some(wlan0)], "seed {seed}: linked over wlan0 alone");
    let before = sim.dial_attempts(0, 1);
    for (node, rank) in ranks.into_iter().enumerate() {
        sim.attach_with_preference(node, eth0, rank);
    }
    at(seed, settled(&mut sim, SETTLE_MS))?;
    let dials = sim.dial_attempts(0, 1) - before;
    Ok((sim, wlan0, eth0, dials))
}

/// The link between nodes 0 and 1 over `medium`, if one is up.
fn link_over(sim: &Sim, medium: usize) -> Option<LinkId> {
    sim.links_between(0, 1)
        .into_iter()
        .find(|(_, on)| *on == Some(medium))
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

/// Two nodes linked over wlan0 that both rank eth0 above it, attached to eth0 at the
/// same moment: the first to hear the other there dials it, and they end with one link
/// over each medium, eth0's the next hop both ways. Once eth0 is cut at node 1,
/// the next hop both ways is the link over wlan0 after the dead interval, delivery goes
/// on, and node 0's dials of node 1 over eth0, which it still holds for its linked
/// peer, back off: over 20 seeds.
#[test]
fn two_nodes_heard_on_a_more_preferred_medium_last_link_over_it_and_fall_back_when_it_is_cut()
-> Result<(), String> {
    let window_ms = 60_000;
    for seed in 0..20 {
        let (mut sim, wlan0, eth0, _) = heard_on_eth0_last(seed, [ETH0, ETH0])?;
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

/// Of two nodes linked over wlan0 only one ranks eth0 above it, the one with the lower
/// id or the one with the higher: that one dials the other over eth0 when it hears it
/// there, whichever its id, and sends over the new link, while the other, to which
/// both links have one preference, keeps sending over wlan0, the link selected first:
/// over 20 seeds.
#[test]
fn of_two_nodes_only_the_one_that_ranks_a_medium_higher_dials_over_it_and_sends_over_it()
-> Result<(), String> {
    for seed in 0..20 {
        for ranking_lower in [true, false] {
            let probe = at(
                seed,
                Sim::with_peering(seed, 2, Config::default(), DISCOVERY),
            )?;
            let lower = usize::from(probe.id(1) < probe.id(0));
            let ranking = if ranking_lower { lower } else { 1 - lower };
            let mut ranks = [Preference::default(); 2];
            if let Some(rank) = ranks.get_mut(ranking) {
                *rank = ETH0;
            }
            let (sim, wlan0, eth0, dials) = heard_on_eth0_last(seed, ranks)?;
            let case = format!("seed {seed}, node {ranking} ranks eth0, lower id {lower}");
            assert_eq!(dials, 1, "{case}");
            let mut expected = [link_over(&sim, wlan0); 2];
            if let Some(hop) = expected.get_mut(ranking) {
                *hop = link_over(&sim, eth0);
            }
            assert!(expected.iter().all(Option::is_some), "{case}: {expected:?}");
            assert_eq!(next_hops(&sim), expected, "{case}");
        }
    }
    Ok(())
}

/// A node that alone ranks eth0, crashed, forgotten and revived, is attached to both
/// media again at their preferences: it ends linked over eth0 and sending over it,
/// whichever medium its first link after the restart took: over 20 seeds, the ranking
/// node the lower id and the higher.
#[test]
fn a_node_that_ranks_a_medium_higher_links_over_it_again_after_a_restart() -> Result<(), String> {
    for seed in 0..20 {
        for ranking in [0, 1] {
            let mut ranks = [Preference::default(); 2];
            if let Some(rank) = ranks.get_mut(ranking) {
                *rank = ETH0;
            }
            let (mut sim, _, eth0, _) = heard_on_eth0_last(seed, ranks)?;
            sim.crash(ranking);
            at(seed, sim.run_for(DISCOVERY.expiry_ms + SETTLE_MS))?;
            at(seed, sim.revive(ranking))?;
            at(seed, settled(&mut sim, SETTLE_MS))?;
            let case = format!("seed {seed}, node {ranking} ranks eth0");
            let over_eth0 = link_over(&sim, eth0);
            assert!(over_eth0.is_some(), "{case}: no link over eth0");
            let hops = next_hops(&sim);
            assert_eq!(hops.get(ranking).copied().flatten(), over_eth0, "{case}");
        }
    }
    Ok(())
}

/// The check that links are maximal flags two links between a pair over one medium, or
/// over two of which neither end prefers one, as with one preference everywhere it
/// flags any two links between a pair; a static link both ends prefer beside a
/// discovered one is no violation.
#[test]
fn two_links_between_a_pair_violate_the_check_unless_an_end_prefers_one() -> Result<(), String> {
    let seed = 0;
    for (fixtures, preference, flagged) in [
        (false, Preference::default(), true),
        (false, ETH0, false),
        (true, ETH0, true),
    ] {
        let mut sim = at(
            seed,
            Sim::with_peering(seed, 2, Config::default(), DISCOVERY),
        )?;
        if fixtures {
            sim.connect(0, 1);
        } else {
            let wlan0 = sim.add_medium(MediumKind::Switched);
            sim.attach(0, wlan0);
            sim.attach(1, wlan0);
            at(seed, settled(&mut sim, SETTLE_MS))?;
        }
        sim.connect_with_preference(0, 1, preference);
        at(seed, sim.run_for(1_000))?;
        assert_eq!(sim.links_between(0, 1).len(), 2);
        assert_eq!(
            sim.check_links_maximal().is_err(),
            flagged,
            "a static link of {preference:?} beside a {} one",
            if fixtures { "static" } else { "discovered" }
        );
    }
    Ok(())
}

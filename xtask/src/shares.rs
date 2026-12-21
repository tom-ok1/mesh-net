//! The shares of the 100-node simulations that CI plays in jobs of their own. A share
//! holds simulations by how long they take, not by how many there are, so the shares
//! end together.

use crate::run::Partition;

/// How long each simulation took on a GitHub runner (ubuntu-latest, four at once), in
/// seconds: the longer of two runs. A simulation this table does not name still runs,
/// in the share with the fewest seconds; name it here once a run shows how long it
/// takes.
const SECONDS: &[(&str, &str, u32)] = &[
    ("messaging-sim::field", "hundred_nodes_compare_deploy", 1200),
    (
        "messaging-sim::field",
        "hundred_nodes_compare_failure",
        1200,
    ),
    ("messaging-sim::field", "hundred_nodes_compare_field", 1200),
    ("messaging-sim::field", "hundred_nodes_compare_groups", 1200),
    ("messaging-sim::field", "hundred_nodes_compare_scan", 1200),
    ("messaging-sim::field", "hundred_nodes_compare_sparse", 1200),
    (
        "messaging-sim::field",
        "hundred_nodes_compare_waypoint",
        1200,
    ),
    (
        "messaging-sim::neighbours",
        "hundred_nodes_on_one_segment_link_up_to_the_limit_refill_after_a_crash_and_rejoin_1",
        199,
    ),
    (
        "messaging-sim::publish",
        "hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_1",
        181,
    ),
    (
        "messaging-sim::publish",
        "hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_5",
        171,
    ),
    (
        "messaging-sim::neighbours",
        "hundred_nodes_on_one_segment_link_up_to_the_limit_refill_after_a_crash_and_rejoin_0",
        165,
    ),
    (
        "messaging-sim::neighbours",
        "hundred_nodes_on_one_segment_link_up_to_the_limit_refill_after_a_crash_and_rejoin_4",
        164,
    ),
    (
        "messaging-sim::publish",
        "hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_0",
        161,
    ),
    (
        "messaging-sim::publish",
        "hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_4",
        146,
    ),
    (
        "messaging-sim::publish",
        "hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_8",
        142,
    ),
    (
        "messaging-sim::publish",
        "hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_9",
        141,
    ),
    (
        "messaging-sim::neighbours",
        "hundred_nodes_on_one_segment_link_up_to_the_limit_refill_after_a_crash_and_rejoin_3",
        136,
    ),
    (
        "messaging-sim::publish",
        "hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_7",
        119,
    ),
    (
        "messaging-sim::publish",
        "hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_3",
        119,
    ),
    (
        "messaging-sim::neighbours",
        "hundred_nodes_on_one_segment_link_up_to_the_limit_refill_after_a_crash_and_rejoin_2",
        112,
    ),
    (
        "messaging-sim::publish",
        "hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_2",
        111,
    ),
    (
        "messaging-sim::scenarios",
        "hundred_nodes_linking_at_once_converge_within_the_storm_budget",
        110,
    ),
    (
        "messaging-sim::publish",
        "hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_6",
        82,
    ),
];

/// A simulation by its nextest binary id and its name.
type Simulation = (&'static str, &'static str);

/// The simulations of [`SECONDS`] dealt into shares, and the share that also plays
/// every simulation the table does not name.
#[derive(Debug)]
struct Deal {
    named: Vec<Vec<Simulation>>,
    unnamed: usize,
}

/// Deals the simulations of [`SECONDS`] into `n` shares, the longest first, each into
/// the share with the fewest seconds so far. The share with the fewest seconds at the
/// end takes the simulations the table does not name.
fn deal(n: usize) -> Deal {
    let mut longest_first = SECONDS.to_vec();
    longest_first.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| (a.0, a.1).cmp(&(b.0, b.1))));
    let mut seconds = vec![0; n];
    let mut named = vec![Vec::new(); n];
    for (binary, name, secs) in longest_first {
        let share = lightest(&seconds);
        seconds[share] += secs;
        named[share].push((binary, name));
    }
    Deal {
        named,
        unnamed: lightest(&seconds),
    }
}

fn lightest(seconds: &[u32]) -> usize {
    seconds
        .iter()
        .enumerate()
        .min_by_key(|&(share, secs)| (*secs, share))
        .map_or(0, |(share, _)| share)
}

fn exactly((binary, name): Simulation) -> String {
    format!("(binary_id(={binary}) & test(={name}))")
}

/// The nextest filter of share `part` of the simulations, to be joined with `&` to
/// the filter that selects them all.
pub(crate) fn filter(part: Partition) -> String {
    let deal = deal(part.count());
    let mut terms: Vec<String> = deal
        .named
        .get(part.index())
        .into_iter()
        .flatten()
        .copied()
        .map(exactly)
        .collect();
    if deal.unnamed == part.index() {
        let every_named: Vec<String> = SECONDS
            .iter()
            .map(|&(binary, name, _)| exactly((binary, name)))
            .collect();
        terms.push(format!("not ({})", every_named.join(" | ")));
    }
    if terms.is_empty() {
        "none()".to_owned()
    } else {
        terms.join(" | ")
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{SECONDS, Simulation, deal, filter};
    use crate::run::parse_partition;

    fn seconds() -> BTreeMap<Simulation, u32> {
        SECONDS
            .iter()
            .map(|&(binary, name, secs)| ((binary, name), secs))
            .collect()
    }

    #[test]
    fn every_simulation_the_table_names_is_in_exactly_one_share() {
        let named: Vec<_> = seconds().into_keys().collect();
        assert_eq!(named.len(), SECONDS.len(), "a simulation named twice");
        for n in 1..=8 {
            let shares = deal(n).named;
            assert_eq!(shares.len(), n);
            let mut dealt: Vec<_> = shares.into_iter().flatten().collect();
            dealt.sort_unstable();
            assert_eq!(dealt, named, "{n} shares");
        }
    }

    #[test]
    fn exactly_one_share_plays_the_simulations_the_table_does_not_name() {
        for n in 1..=8 {
            let takers = (1..=n)
                .filter_map(|k| parse_partition(&format!("{k}/{n}")).ok())
                .filter(|&part| filter(part).contains("not ("))
                .count();
            assert_eq!(takers, 1, "{n} shares");
        }
    }

    #[test]
    fn the_shares_differ_by_no_more_than_the_longest_simulation() {
        let seconds = seconds();
        let longest = seconds.values().copied().max().unwrap_or(0);
        for n in 1..=8 {
            let loads: Vec<u32> = deal(n)
                .named
                .iter()
                .map(|share| share.iter().filter_map(|test| seconds.get(test)).sum())
                .collect();
            let spread = loads.iter().max().zip(loads.iter().min());
            assert!(
                spread.is_some_and(|(max, min)| max - min <= longest),
                "{n} shares: {loads:?}"
            );
        }
    }
}

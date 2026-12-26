//! The shares of the 100-node simulations that CI plays in jobs of their own. A share
//! holds simulations by how long they take, not by how many there are, so the shares
//! end together.

use crate::Failure;
use crate::run::Partition;

/// How long each simulation took on a GitHub runner (ubuntu-latest, four at once), in
/// seconds: the longer of two runs. A simulation this table does not name is dealt as
/// one of mean length, and an entry whose simulation is gone counts for nothing, so a
/// stale table costs balance and never a simulation. To write the entries again from
/// two successful runs of the workflow ci, `A` and `B`, and then `cargo xtask fmt` (the
/// override with a `priority` in .config/nextest.toml names those of 300 s or more, which
/// start first in their share):
///
/// ```text
/// for run in A B; do gh run view $run --log; done | perl -ne '
///   s/(\e|\^\[)\[[\d;]*m//g;
///   next unless /PASS \[\s*([\d.]+)s\].* (messaging-sim\S*) (\S*(?:hundred_nodes|100_node)\S*)/;
///   $s{qq("$2", "$3")} = $1 if $1 > ($s{qq("$2", "$3")} // 0);
///   END { printf "(%s, %.0f),\n", $_, $s{$_} for sort { $s{$b} <=> $s{$a} || $a cmp $b } keys %s }'
/// ```
const SECONDS: &[(&str, &str, u32)] = &[
    (
        "messaging-sim::interfaces",
        "hundred_nodes_whose_networks_narrow_restate_their_costs_and_come_to_rest_again",
        693,
    ),
    ("messaging-sim::field", "hundred_nodes_waypoint", 578),
    (
        "messaging-sim::interfaces",
        "hundred_nodes_at_rest_say_hello_on_each_link_and_restate_only_to_refresh",
        518,
    ),
    (
        "messaging-sim::field",
        "hundred_nodes_correlated_with_the_adaptive_topology",
        454,
    ),
    ("messaging-sim::field", "hundred_nodes_failure", 431),
    ("messaging-sim::field", "hundred_nodes_deploy", 415),
    (
        "messaging-sim::field",
        "hundred_nodes_groups_part_and_reunite_with_the_adaptive_topology",
        366,
    ),
    ("messaging-sim::field", "hundred_nodes_correlated", 360),
    (
        "messaging-sim::field",
        "two_hundred_nodes_stabilize_after_sparse_roaming",
        351,
    ),
    (
        "messaging-sim::networks",
        "hundred_nodes_on_two_networks_pay_for_each_what_it_costs_alone",
        328,
    ),
    ("messaging-sim::mobility", "hundred_nodes_roam_seed_00", 318),
    ("messaging-sim::mobility", "hundred_nodes_roam_seed_18", 314),
    ("messaging-sim::mobility", "hundred_nodes_roam_seed_07", 290),
    ("messaging-sim::mobility", "hundred_nodes_roam_seed_05", 286),
    ("messaging-sim::mobility", "hundred_nodes_roam_seed_19", 284),
    ("messaging-sim::mobility", "hundred_nodes_roam_seed_06", 284),
    ("messaging-sim::field", "hundred_nodes_scan", 281),
    ("messaging-sim::mobility", "hundred_nodes_roam_seed_16", 275),
    ("messaging-sim::mobility", "hundred_nodes_roam_seed_04", 273),
    ("messaging-sim::mobility", "hundred_nodes_roam_seed_12", 272),
    ("messaging-sim::mobility", "hundred_nodes_roam_seed_14", 269),
    ("messaging-sim::mobility", "hundred_nodes_roam_seed_01", 269),
    ("messaging-sim::mobility", "hundred_nodes_roam_seed_17", 232),
    (
        "messaging-sim::field",
        "hundred_nodes_and_smaller_or_larger_generated_fields",
        230,
    ),
    ("messaging-sim::mobility", "hundred_nodes_roam_seed_03", 226),
    ("messaging-sim::mobility", "hundred_nodes_roam_seed_10", 223),
    ("messaging-sim::mobility", "hundred_nodes_roam_seed_11", 223),
    ("messaging-sim::mobility", "hundred_nodes_roam_seed_08", 222),
    ("messaging-sim::mobility", "hundred_nodes_roam_seed_15", 220),
    ("messaging-sim::mobility", "hundred_nodes_roam_seed_02", 214),
    ("messaging-sim::mobility", "hundred_nodes_roam_seed_13", 213),
    ("messaging-sim::mobility", "hundred_nodes_roam_seed_09", 207),
    (
        "messaging-sim::field",
        "hundred_nodes_spread_entities_while_they_move_fade_and_fail",
        191,
    ),
    (
        "messaging-sim::field",
        "hundred_nodes_spread_entities_again_after_a_partition_heals",
        164,
    ),
    (
        "messaging-sim::adaptive",
        "hundred_nodes_converge_after_a_late_join_and_survive_any_one_relay_loss",
        160,
    ),
    (
        "messaging-sim::publish",
        "hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_2",
        134,
    ),
    (
        "messaging-sim::publish",
        "hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_5",
        131,
    ),
    (
        "messaging-sim::scenarios",
        "hundred_nodes_linking_at_once_converge_within_the_storm_budget",
        127,
    ),
    (
        "messaging-sim::publish",
        "hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_1",
        126,
    ),
    (
        "messaging-sim::neighbours",
        "hundred_nodes_on_one_segment_link_up_to_the_limit_refill_after_a_crash_and_rejoin_1",
        121,
    ),
    (
        "messaging-sim::publish",
        "hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_7",
        120,
    ),
    (
        "messaging-sim::publish",
        "hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_9",
        113,
    ),
    (
        "messaging-sim::neighbours",
        "hundred_nodes_on_one_segment_link_up_to_the_limit_refill_after_a_crash_and_rejoin_4",
        108,
    ),
    (
        "messaging-sim::neighbours",
        "hundred_nodes_on_one_segment_link_up_to_the_limit_refill_after_a_crash_and_rejoin_0",
        107,
    ),
    (
        "messaging-sim::publish",
        "hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_4",
        105,
    ),
    (
        "messaging-sim::publish",
        "hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_0",
        104,
    ),
    (
        "messaging-sim::publish",
        "hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_3",
        104,
    ),
    (
        "messaging-sim::publish",
        "hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_8",
        100,
    ),
    (
        "messaging-sim::requests",
        "hundred_nodes_answer_requests_and_report_notices_0",
        97,
    ),
    (
        "messaging-sim::neighbours",
        "hundred_nodes_on_one_segment_link_up_to_the_limit_refill_after_a_crash_and_rejoin_2",
        91,
    ),
    (
        "messaging-sim::neighbours",
        "hundred_nodes_on_one_segment_link_up_to_the_limit_refill_after_a_crash_and_rejoin_3",
        91,
    ),
    (
        "messaging-sim::requests",
        "hundred_nodes_answer_requests_and_report_notices_1",
        72,
    ),
    (
        "messaging-sim::publish",
        "hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_6",
        72,
    ),
    (
        "messaging-sim::adaptive",
        "hundred_nodes_repeatedly_split_and_merge_on_a_moving_radio_network",
        40,
    ),
];

/// A simulation by its nextest binary id and its name.
type Simulation<'a> = (&'a str, &'a str);

/// How long `simulation` is reckoned to take: what [`SECONDS`] says, or the mean of it.
fn seconds((binary, name): Simulation<'_>) -> u32 {
    SECONDS
        .iter()
        .find(|entry| (entry.0, entry.1) == (binary, name))
        .map_or_else(mean, |entry| entry.2)
}

fn mean() -> u32 {
    let entries = u32::try_from(SECONDS.len()).unwrap_or(u32::MAX).max(1);
    SECONDS.iter().map(|entry| entry.2).sum::<u32>() / entries
}

/// Deals `simulations` into `n` shares, the longest first, each into the share with the
/// fewest seconds so far. The order they are given in changes nothing.
fn deal(mut simulations: Vec<Simulation<'_>>, n: usize) -> Vec<Vec<Simulation<'_>>> {
    simulations.sort_by_key(|&simulation| (std::cmp::Reverse(seconds(simulation)), simulation));
    let mut shares = vec![(0, Vec::new()); n];
    for simulation in simulations {
        if let Some((load, share)) = shares.iter_mut().min_by_key(|(load, _)| *load) {
            *load += seconds(simulation);
            share.push(simulation);
        }
    }
    shares.into_iter().map(|(_, share)| share).collect()
}

fn exactly((binary, name): Simulation<'_>) -> String {
    format!("(binary_id(={binary}) & test(={name}))")
}

/// The nextest filter of share `part` of the simulations `listed`, which is what
/// `cargo nextest list --message-format oneline` prints of them.
pub(crate) fn filter(listed: &str, part: Partition) -> Result<String, Failure> {
    let simulations = listed
        .lines()
        .map(|line| {
            line.split_once(' ')
                .ok_or_else(|| Failure::Gate(format!("nextest listed no test in `{line}`")))
        })
        .collect::<Result<Vec<_>, _>>()?;
    if simulations.is_empty() {
        return Err(Failure::Gate("nextest listed no simulation".into()));
    }
    let terms: Vec<String> = deal(simulations, part.count())
        .into_iter()
        .nth(part.index())
        .into_iter()
        .flatten()
        .map(exactly)
        .collect();
    if terms.is_empty() {
        Ok("none()".to_owned())
    } else {
        Ok(terms.join(" | "))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::{SECONDS, Simulation, deal, exactly, filter, mean, seconds};
    use crate::run::parse_partition;

    const UNNAMED: [Simulation<'static>; 9] = [
        ("messaging-sim::added", "hundred_nodes_added_0"),
        ("messaging-sim::added", "hundred_nodes_added_1"),
        ("messaging-sim::added", "hundred_nodes_added_10"),
        ("messaging-sim::added", "hundred_nodes_added_2"),
        ("messaging-sim::added", "hundred_nodes_added_3"),
        ("messaging-sim::added", "hundred_nodes_added_4"),
        ("messaging-sim::added", "hundred_nodes_added_5"),
        ("messaging-sim::other", "hundred_nodes_added_0"),
        ("messaging-sim::other", "tests::a_100_node_mesh"),
    ];

    fn named() -> Vec<Simulation<'static>> {
        SECONDS
            .iter()
            .map(|&(binary, name, _)| (binary, name))
            .collect()
    }

    /// Lists the table's simulations and [`UNNAMED`] as nextest does, and says for each
    /// of `simulations` how many of `n` shares play it.
    fn players(simulations: &[Simulation<'_>], n: usize) -> Vec<usize> {
        let listed = [named(), UNNAMED.to_vec()]
            .concat()
            .iter()
            .map(|(binary, name)| format!("{binary} {name}"))
            .collect::<Vec<_>>()
            .join("\n");
        let filters: Vec<String> = (1..=n)
            .filter_map(|k| parse_partition(&format!("{k}/{n}")).ok())
            .filter_map(|part| filter(&listed, part).ok())
            .collect();
        assert_eq!(filters.len(), n);
        simulations
            .iter()
            .map(|&simulation| {
                filters
                    .iter()
                    .flat_map(|filter| filter.split(" | "))
                    .filter(|&term| term == exactly(simulation))
                    .count()
            })
            .collect()
    }

    #[test]
    fn every_simulation_the_table_names_is_in_exactly_one_share() {
        let named = named();
        let distinct: BTreeSet<_> = named.iter().collect();
        assert_eq!(distinct.len(), SECONDS.len(), "a simulation named twice");
        for n in 1..=8 {
            assert_eq!(players(&named, n), vec![1; named.len()], "{n} shares");
        }
    }

    #[test]
    fn exactly_one_share_plays_the_simulations_the_table_does_not_name() {
        for n in 1..=8 {
            assert_eq!(players(&UNNAMED, n), [1; UNNAMED.len()], "{n} shares");
        }
    }

    #[test]
    fn simulations_the_table_does_not_name_are_dealt_over_all_the_shares() {
        for n in 1..=8 {
            let sizes: Vec<usize> = deal(UNNAMED.to_vec(), n).iter().map(Vec::len).collect();
            assert!(
                sizes.iter().all(|&size| size <= UNNAMED.len().div_ceil(n)),
                "{n} shares: {sizes:?}"
            );
        }
    }

    #[test]
    fn every_share_deals_alike_whatever_order_nextest_lists_in() {
        let forward = [named(), UNNAMED.to_vec()].concat();
        let backward: Vec<_> = forward.iter().rev().copied().collect();
        for n in 1..=8 {
            assert_eq!(
                deal(forward.clone(), n),
                deal(backward.clone(), n),
                "{n} shares"
            );
        }
    }

    #[test]
    fn a_share_names_its_simulations_in_full() {
        let part = parse_partition("1/1").expect("a partition");
        let listed = "messaging-sim::added hundred_nodes_added_1\n\
                      messaging-sim::other tests::a_100_node_mesh\n";
        assert_eq!(
            filter(listed, part).expect("a filter"),
            "(binary_id(=messaging-sim::added) & test(=hundred_nodes_added_1)) \
             | (binary_id(=messaging-sim::other) & test(=tests::a_100_node_mesh))"
        );
    }

    #[test]
    fn a_list_without_simulations_is_refused() {
        let part = parse_partition("1/1").expect("a partition");
        for listed in ["", "messaging-sim::publish\n"] {
            assert!(filter(listed, part).is_err(), "{listed:?}");
        }
    }

    #[test]
    fn a_line_that_names_no_test_is_refused_beside_one_that_does() {
        let part = parse_partition("1/1").expect("a partition");
        let good = "messaging-sim::publish hundred_nodes_publish";
        assert!(filter(good, part).is_ok());
        for listed in [format!("{good}\nunreadable"), format!("unreadable\n{good}")] {
            assert!(filter(&listed, part).is_err(), "{listed:?}");
        }
    }

    #[test]
    fn the_shares_differ_by_no_more_than_the_longest_simulation() {
        let longest = SECONDS.iter().map(|entry| entry.2).max().unwrap_or(0);
        assert!((1..=longest).contains(&mean()));
        for simulations in [named(), [named(), UNNAMED.to_vec()].concat()] {
            for n in 1..=8 {
                let loads: Vec<u32> = deal(simulations.clone(), n)
                    .into_iter()
                    .map(|share| share.into_iter().map(seconds).sum())
                    .collect();
                let spread = loads.iter().max().zip(loads.iter().min());
                assert!(
                    spread.is_some_and(|(max, min)| max - min <= longest),
                    "{n} shares: {loads:?}"
                );
            }
        }
    }
}

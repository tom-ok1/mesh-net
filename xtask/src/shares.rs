//! The shares of the 100-node simulations that CI plays in jobs of their own. A share
//! holds simulations by how long they take, not by how many there are, so the shares
//! end together.

use crate::run::Partition;

/// How long each simulation took on a GitHub runner (ubuntu-latest, four at once), in
/// seconds: the longer of two runs. A simulation this table does not name still runs,
/// in the share with the fewest seconds; name it here once a run shows how long it
/// takes.
const SECONDS: &[(&str, &str, u32)] = &[
    (
        "coordination-sim::tasks",
        "a_task_that_ends_during_a_partition_longer_than_the_done_deadline_stays_lost_on_100_nodes",
        357,
    ),
    (
        "coordination-sim::tasks",
        "a_task_that_ends_during_a_partition_shorter_than_the_done_deadline_reaches_its_author_done_on_100_nodes",
        337,
    ),
    (
        "coordination-sim::tasks",
        "a_cancel_outlives_a_partition_as_long_as_the_create_can_still_arrive_on_100_nodes",
        280,
    ),
    (
        "coordination-sim::tasks",
        "a_reachable_owner_whose_agent_never_takes_the_task_does_not_make_it_lost_on_100_nodes",
        231,
    ),
    (
        "coordination-sim::tasks",
        "a_lost_task_can_be_cancelled_and_does_not_run_when_its_owner_comes_back_on_100_nodes",
        218,
    ),
    (
        "coordination-sim::cancel",
        "a_cancel_whose_first_copy_is_lost_is_delivered_by_messagings_retry_on_100_nodes",
        217,
    ),
    (
        "coordination-sim::cancel",
        "a_cancel_arriving_several_times_tells_the_agent_once_on_100_nodes",
        204,
    ),
    (
        "messaging-sim::neighbours",
        "hundred_nodes_on_one_segment_link_up_to_the_limit_refill_after_a_crash_and_rejoin_1",
        199,
    ),
    (
        "coordination-sim::cancel",
        "a_task_cancelled_before_its_create_arrives_is_never_offered_on_100_nodes",
        187,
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
        "coordination-sim::cancel",
        "after_the_owner_restarts_a_cancel_is_answered_unknown_on_100_nodes",
        154,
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
        "coordination-sim::tasks",
        "statuses_delayed_lost_or_repeated_never_move_a_task_or_its_detail_back_on_100_nodes",
        103,
    ),
    (
        "coordination-sim::scenarios",
        "a_published_entity_reaches_all_of_a_100_node_mesh",
        102,
    ),
    (
        "coordination-sim::scenarios",
        "a_100_node_mesh_holds_what_it_subscribes_to_and_tasks_need_a_subscription_1",
        93,
    ),
    (
        "coordination-sim::scenarios",
        "a_100_node_mesh_holds_what_it_subscribes_to_and_tasks_need_a_subscription_0",
        90,
    ),
    (
        "messaging-sim::publish",
        "hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_6",
        82,
    ),
    (
        "coordination-sim::scenarios",
        "a_100_node_mesh_holds_what_it_subscribes_to_and_tasks_need_a_subscription_3",
        65,
    ),
    (
        "coordination-sim::scenarios",
        "a_100_node_mesh_holds_what_it_subscribes_to_and_tasks_need_a_subscription_2",
        62,
    ),
    (
        "coordination-sim::tasks",
        "a_task_created_during_a_partition_is_pending_and_runs_after_it_heals_on_100_nodes",
        53,
    ),
    (
        "coordination-sim::scenarios",
        "publishes_lost_or_out_of_order_change_nothing_once_the_owner_publishes_again_on_100_nodes",
        38,
    ),
    (
        "coordination-sim::tasks",
        "every_task_costs_one_create_at_most_one_cancel_one_done_and_one_notification_per_change_on_100_nodes",
        37,
    ),
    (
        "coordination-sim::scenarios",
        "two_nodes_publishing_one_id_converge_on_the_lower_node_id_on_100_nodes",
        21,
    ),
    (
        "coordination-sim::tasks",
        "after_the_owner_restarts_the_task_is_lost_by_the_restart_notice_and_not_rerun_on_100_nodes",
        20,
    ),
    (
        "coordination-sim::tasks",
        "the_response_to_a_create_names_the_tasks_channel_on_100_nodes",
        18,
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

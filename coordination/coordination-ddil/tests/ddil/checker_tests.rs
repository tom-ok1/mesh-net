//! The checkers are the oracle, so each is tested on its own, on small transcripts
//! written by hand: one it judges met, one it judges unmet (the violation it exists
//! to catch), and one that gives it no chance.

use coordination_ddil::checkers::{
    ANNOUNCE_MS, Bounds, Condition, L8_INTERVALS, OBSERVATION, PEAK_KIB, SETTLE, SLACK, SLOW_E5_MS,
    SLOW_N2_MS, SLOW_V1_MS, Verdict, d1_e2, e1, e4, e5, e5_bound, e6, l1, l2, l2_bound, l4, l5, l6,
    l7, l7_bound, l8, l8_bound, n1, n2, n2_bound, n4, n6, n6_bound, n9_to_n11, t1, t2, t4, t6, t7,
    v1, v1_bound,
};
use coordination_ddil::transcript::{Mark, Millis, ParseError, Record, Transcript, What};

use super::testing::parse;

type Lines = Vec<String>;

fn transcript(mut lines: Lines) -> Result<Transcript, ParseError> {
    lines.sort_by_key(|l| l.split(' ').next().and_then(|t| t.parse::<Millis>().ok()));
    parse(&lines.join("\n"))
}

fn start(node: usize, run: u32, at: Millis) -> String {
    format!("{at} n{node} mark-start run={run} id={node:02x}")
}

fn starts(nodes: usize) -> Lines {
    (0..nodes).map(|n| start(n, 0, 0)).collect()
}

fn status(at: Millis, node: usize, adjacent: &str, reachable: &str) -> String {
    format!(
        "{at} n{node} status last=0 adjacent={adjacent} reachable={reachable} pending_requests=0 \
         open_channels=0 links_ended_full_queue=0 publishes_dropped=0 publishes_without_subscriber=0 \
         requests_timed_out=0 request_retransmissions=0 frames_unroutable=0 messages_old_run=0 skipped=0"
    )
}

fn last(at: Millis, node: usize, adjacent: &str, reachable: &str) -> String {
    status(at, node, adjacent, reachable).replace("last=0", "last=1")
}

/// Samples of `node` every second from `from` to `to`.
fn samples(node: usize, from: Millis, to: Millis, adjacent: &str, reachable: &str) -> Lines {
    (from..=to)
        .step_by(1_000)
        .map(|at| status(at, node, adjacent, reachable))
        .collect()
}

fn task(
    at: Millis,
    node: usize,
    tag: &str,
    (author, owner): (usize, usize),
    state: &str,
    cancel: bool,
    detail: &str,
) -> String {
    format!(
        "{at} n{node} {tag} task=aa author=n{author} owner=n{owner} assignee=ddil/e{owner} state={state} cancel={} detail={detail}",
        u8::from(cancel)
    )
}

fn create(at: Millis, author: usize, owner: usize, lifetime: Millis) -> String {
    format!(
        "{at} n{author} call op=create target=ddil/e{owner} lifetime={lifetime} result=ok task=aa author=n{author} owner=n{owner} assignee=ddil/e{owner} state=pending cancel=0 detail=-"
    )
}

fn subscribe(at: Millis, node: usize, pattern: &str) -> String {
    format!("{at} n{node} call op=subscribe target={pattern} result=ok")
}

fn publish(at: Millis, node: usize, id: &str, version: u64) -> String {
    format!("{at} n{node} call op=publish target={id} lifetime=10000 result=ok version={version}")
}

fn held(at: Millis, node: usize, tag: &str, id: &str, owner: usize, version: u64) -> String {
    format!("{at} n{node} {tag} id={id} owner=n{owner} version={version} live=1")
}

fn unmet(verdict: &Verdict) -> bool {
    matches!(verdict, Verdict::Unmet { .. })
}

type Checked = Result<(), ParseError>;

fn partition(adjacent_after: bool) -> Lines {
    let mut lines = starts(2);
    lines.push("10000 n0 mark-out peer=n1".into());
    lines.push("20000 n0 mark-in peer=n1".into());
    let (a, b) = if adjacent_after {
        ("n1", "n0")
    } else {
        ("-", "-")
    };
    lines.extend(samples(0, 21_000, 20_000 + SETTLE, a, a));
    lines.extend(samples(1, 21_000, 20_000 + SETTLE, b, b));
    lines
}

#[test]
fn l1_wants_both_ends_adjacent_again_after_contact() -> Checked {
    let met = transcript(partition(true))?;
    assert_eq!(l1(&met), Verdict::Met);
    assert_eq!(l2(&met), Some(1_000));
    let broken = transcript(partition(false))?;
    assert!(unmet(&l1(&broken)), "{:?}", l1(&broken));
    let mut short = partition(false);
    short.retain(|l| !l.contains("mark-in"));
    assert_eq!(l1(&transcript(short)?), Verdict::NotExercised);
    Ok(())
}

fn three_in_a_line(at: Millis, n2_reaches: &str) -> Lines {
    let mut lines = starts(3);
    lines.push("0 n0 mark-out peer=n2".into());
    lines.push(status(at, 0, "n1", "n1,n2"));
    lines.push(status(at, 1, "n0,n2", "n0,n2"));
    lines.push(status(at, 2, "n1", n2_reaches));
    lines
}

#[test]
fn n1_wants_every_node_listed_reachable_once_links_settle() -> Checked {
    let met = transcript(three_in_a_line(SETTLE, "n0,n1"))?;
    assert_eq!(n1(&met), Verdict::Met);
    let broken = transcript(three_in_a_line(SETTLE, "n1"))?;
    assert!(unmet(&n1(&broken)), "{:?}", n1(&broken));
    let early = transcript(three_in_a_line(SETTLE - 1_000, "n1"))?;
    assert_eq!(n1(&early), Verdict::NotExercised);
    let mut converging = three_in_a_line(1_000, "n1");
    converging.extend(three_in_a_line(2_000, "n0,n1").into_iter().skip(4));
    assert_eq!(n2(&transcript(converging)?), Some(2_000));
    Ok(())
}

fn restart(seen_again: bool) -> Lines {
    let mut lines = starts(2);
    lines.push(subscribe(0, 0, "ddil/**"));
    lines.push("10000 n1 mark-stop".into());
    lines.push(start(1, 1, 20_000));
    lines.push(publish(21_000, 1, "ddil/e1", 500));
    let reach = if seen_again { "n1" } else { "-" };
    lines.extend(samples(0, 21_000, 20_000 + SETTLE, reach, reach));
    if seen_again {
        lines.push(held(22_000, 0, "entity-changed", "ddil/e1", 1, 500));
    }
    lines
}

#[test]
fn n4_wants_a_restarted_node_reachable_and_its_entities_flowing() -> Checked {
    assert_eq!(n4(&transcript(restart(true))?), Verdict::Met);
    let broken = n4(&transcript(restart(false))?);
    assert!(unmet(&broken), "{broken:?}");
    let mut held_nothing = restart(true);
    held_nothing.retain(|l| !l.contains("entity-changed"));
    assert!(unmet(&n4(&transcript(held_nothing)?)));
    assert_eq!(n4(&transcript(partition(true))?), Verdict::NotExercised);
    let mut never_ran = restart(true);
    never_ran.push(create(22_000, 1, 0, 60_000));
    never_ran.push(status(70_000, 0, "n1", "n1"));
    assert!(unmet(&n4(&transcript(never_ran)?)));
    let mut too_late_to_run = restart(true);
    too_late_to_run.push(create(30_000, 1, 0, 60_000));
    assert_eq!(n4(&transcript(too_late_to_run)?), Verdict::Met);
    Ok(())
}

fn created_unreachable(answer: Option<String>) -> Lines {
    let mut lines = starts(2);
    lines.push(status(500, 0, "-", "-"));
    lines.push(create(1_000, 0, 1, 60_000));
    lines.extend(answer);
    lines.push(status(61_000 + SLACK, 0, "-", "-"));
    lines
}

#[test]
fn n9_to_n11_want_an_answer_by_the_lifetime() -> Checked {
    let expired = task(
        61_000,
        0,
        "task-changed",
        (0, 1),
        "failed:expired",
        false,
        "-",
    );
    assert_eq!(
        n9_to_n11(&transcript(created_unreachable(Some(expired)))?),
        Verdict::Met
    );
    let broken = n9_to_n11(&transcript(created_unreachable(None))?);
    assert!(unmet(&broken), "{broken:?}");
    let mut reachable = starts(2);
    reachable.push(status(500, 0, "n1", "n1"));
    reachable.push(create(1_000, 0, 1, 60_000));
    reachable.push(task(
        1_000,
        0,
        "task-changed",
        (0, 1),
        "running",
        false,
        "00000001",
    ));
    reachable.push(status(61_000 + SLACK, 0, "n1", "n1"));
    assert_eq!(n9_to_n11(&transcript(reachable)?), Verdict::NotExercised);
    Ok(())
}

fn narrow(holds: &str) -> Lines {
    let mut lines = starts(3);
    lines.push(subscribe(0, 0, "ddil/e1"));
    lines.push(publish(0, 1, "ddil/e1", 1));
    lines.push(publish(0, 2, "ddil/e2", 1));
    lines.push(status(1_000, 0, "n1", "n1,n2"));
    lines.push(held(1_000, 0, "entity", holds, 1, 1));
    lines
}

#[test]
fn d1_e2_want_no_entity_held_beyond_the_subscriptions() -> Checked {
    assert_eq!(d1_e2(&transcript(narrow("ddil/e1"))?), Verdict::Met);
    let broken = d1_e2(&transcript(narrow("ddil/e2"))?);
    assert!(unmet(&broken), "{broken:?}");
    let mut everything = narrow("ddil/e1");
    everything.push(subscribe(0, 0, "ddil/**"));
    assert_eq!(d1_e2(&transcript(everything)?), Verdict::NotExercised);
    Ok(())
}

fn versions(seen: &[(&str, u64)]) -> Lines {
    let mut lines = starts(2);
    for (i, &(tag, version)) in (1_u64..).zip(seen) {
        lines.push(if tag == "expired" {
            format!("{} n0 entity-expired id=ddil/e1 owner=n1", i * 1_000)
        } else {
            held(i * 1_000, 0, tag, "ddil/e1", 1, version)
        });
    }
    lines
}

#[test]
fn e1_wants_versions_of_one_owner_to_only_rise_until_expiry() -> Checked {
    let met = versions(&[
        ("entity-changed", 5),
        ("entity", 6),
        ("expired", 0),
        ("entity-changed", 3),
    ]);
    assert_eq!(e1(&transcript(met)?), Verdict::Met);
    let broken = e1(&transcript(versions(&[
        ("entity-changed", 6),
        ("entity-changed", 5),
    ]))?);
    assert!(unmet(&broken), "{broken:?}");
    assert_eq!(
        e1(&transcript(versions(&[("entity-changed", 6)]))?),
        Verdict::NotExercised
    );
    let sampled_lower = e1(&transcript(versions(&[
        ("entity-changed", 6),
        ("entity", 5),
    ]))?);
    assert!(unmet(&sampled_lower), "{sampled_lower:?}");
    let sample_went_back = e1(&transcript(versions(&[("entity", 6), ("entity", 5)]))?);
    assert!(unmet(&sample_went_back), "{sample_went_back:?}");
    Ok(())
}

/// A sample reads what the node holds, while the changes that led there may still
/// wait in the subscription's queue: lossy-100ms seed 1 on Netns sampled version 63
/// and then heard 62 and 63, in that order, in the same millisecond.
#[test]
fn e1_lets_changes_heard_after_a_sample_catch_up_to_it() -> Checked {
    let mut lines = starts(2);
    lines.push(held(1_000, 0, "entity", "ddil/e1", 1, 61));
    lines.push(held(2_000, 0, "entity", "ddil/e1", 1, 63));
    lines.push(held(2_000, 0, "entity-changed", "ddil/e1", 1, 62));
    lines.push(held(2_000, 0, "entity-changed", "ddil/e1", 1, 63));
    assert_eq!(e1(&transcript(lines)?), Verdict::Met);
    Ok(())
}

fn spread(reached: bool, end: Millis) -> Lines {
    let mut lines = starts(2);
    lines.push(subscribe(0, 1, "ddil/**"));
    lines.push(publish(1_000, 0, "ddil/e0", 100));
    if reached {
        lines.push(held(3_000, 1, "entity-changed", "ddil/e0", 0, 101));
    }
    lines.push(last(end, 1, "n0", "n0"));
    lines
}

#[test]
fn e4_wants_every_subscriber_to_hold_the_owners_next_publish() -> Checked {
    let met = transcript(spread(true, SETTLE))?;
    assert_eq!(e4(&met), Verdict::Met);
    assert_eq!(e5(&met), Some(3_000));
    let broken = e4(&transcript(spread(false, SETTLE))?);
    assert!(unmet(&broken), "{broken:?}");
    assert_eq!(
        e4(&transcript(spread(false, SETTLE - 1_000))?),
        Verdict::NotExercised
    );
    Ok(())
}

fn shared(owner_held: usize) -> Lines {
    vec![
        "0 n0 mark-start run=0 id=bb".into(),
        "0 n1 mark-start run=0 id=cc".into(),
        "0 n2 mark-start run=0 id=aa".into(),
        subscribe(0, 1, "ddil/**"),
        publish(0, 0, "ddil/x", 1),
        "0 n2 call op=publish target=ddil/x lifetime=10000 result=owned-elsewhere".into(),
        last(SETTLE, 1, "n0,n2", "n0,n2"),
        held(SETTLE, 1, "entity", "ddil/x", owner_held, 1),
    ]
}

#[test]
fn e6_wants_subscribers_to_settle_on_the_lower_node_id() -> Checked {
    assert_eq!(e6(&transcript(shared(2))?), Verdict::Met);
    let broken = e6(&transcript(shared(0))?);
    assert!(unmet(&broken), "{broken:?}");
    assert_eq!(
        e6(&transcript(spread(true, SETTLE))?),
        Verdict::NotExercised
    );
    Ok(())
}

fn followed(seen: &[(&str, &str)]) -> Lines {
    let mut lines = starts(2);
    lines.push(create(1_000, 0, 1, 60_000));
    for (i, &(state, detail)) in (2_u64..).zip(seen) {
        lines.push(task(
            i * 1_000,
            0,
            "task-changed",
            (0, 1),
            state,
            false,
            detail,
        ));
    }
    lines
}

#[test]
fn t1_wants_the_author_to_never_see_a_task_go_back() -> Checked {
    let met = followed(&[
        ("running", "00000001"),
        ("running", "00000002"),
        ("ok", "-"),
    ]);
    assert_eq!(t1(&transcript(met)?), Verdict::Met);
    let back = t1(&transcript(followed(&[
        ("running", "00000002"),
        ("running", "00000001"),
    ]))?);
    assert!(unmet(&back), "{back:?}");
    let after_done = t1(&transcript(followed(&[("ok", "-"), ("cancelled", "-")]))?);
    assert!(unmet(&after_done), "{after_done:?}");
    let state_back = t1(&transcript(followed(&[
        ("running", "-"),
        ("pending", "-"),
    ]))?);
    assert!(unmet(&state_back), "{state_back:?}");
    let mut restart = followed(&[("running", "00000002")]);
    restart.push(task(5000, 0, "task-changed", (0, 1), "running", false, "-"));
    assert!(unmet(&t1(&transcript(restart.clone())?)));
    restart.push("3000 n1 mark-stop".into());
    restart.push(start(1, 1, 4000));
    assert!(unmet(&t1(&transcript(restart.clone())?)));
    restart.push(task(
        6000,
        0,
        "task-changed",
        (0, 1),
        "running",
        false,
        "00000001",
    ));
    assert!(unmet(&t1(&transcript(restart)?)));
    assert_eq!(t1(&transcript(starts(2))?), Verdict::NotExercised);
    Ok(())
}

#[test]
fn t2_wants_one_offer_per_task_per_run() -> Checked {
    let offer = |at| task(at, 1, "task-offered", (0, 1), "pending", false, "-");
    let mut met = starts(2);
    met.push(offer(1_000));
    met.push("2000 n1 mark-stop".into());
    met.push(start(1, 1, 3_000));
    met.push(offer(4_000));
    assert_eq!(t2(&transcript(met)?), Verdict::Met);
    let mut twice = starts(2);
    twice.push(offer(1_000));
    twice.push(offer(4_000));
    let broken = t2(&transcript(twice)?);
    assert!(unmet(&broken), "{broken:?}");
    assert_eq!(t2(&transcript(starts(2))?), Verdict::NotExercised);
    Ok(())
}

#[test]
fn t4_wants_a_creation_with_the_owner_unreachable_to_succeed_pending() -> Checked {
    assert!(unmet(&t4(&transcript(created_unreachable(None))?)));
    let mut accepted = created_unreachable(None);
    accepted.push(task(
        1_000,
        1,
        "task-offered",
        (0, 1),
        "pending",
        false,
        "-",
    ));
    assert!(unmet(&t4(&transcript(accepted.clone())?)));
    accepted.push(task(
        1000,
        1,
        "task-accepted",
        (0, 1),
        "pending",
        false,
        "-",
    ));
    assert_eq!(t4(&transcript(accepted.clone())?), Verdict::Met);
    accepted.retain(|line| !line.contains("op=create"));
    accepted.push(
        create(2_000, 0, 1, 60_000)
            .replace("lifetime=", "started=1000 lifetime=")
            .replace("state=pending", "state=running"),
    );
    assert!(unmet(&t4(&transcript(accepted.clone())?)));
    accepted.push(task(
        1_500,
        1,
        "task-reported",
        (0, 1),
        "running",
        false,
        "-",
    ));
    assert_eq!(t4(&transcript(accepted.clone())?), Verdict::Met);
    accepted.retain(|line| !line.contains("task-offered"));
    assert!(unmet(&t4(&transcript(accepted)?)));
    let mut refused = starts(2);
    refused.push(status(500, 0, "-", "-"));
    refused.push(held(500, 0, "entity", "ddil/e1", 1, 1));
    refused.push("1000 n0 call op=create target=ddil/e1 lifetime=60000 result=too-large".into());
    let broken = t4(&transcript(refused.clone())?);
    assert!(unmet(&broken), "{broken:?}");
    let expired = refused.join("\n").replace("too-large", "unknown-assignee");
    assert_eq!(t4(&parse(&expired)?), Verdict::NotExercised);
    let mut reachable = starts(2);
    reachable.push(status(500, 0, "n1", "n1"));
    reachable.push(create(1_000, 0, 1, 60_000));
    assert_eq!(t4(&transcript(reachable)?), Verdict::NotExercised);
    Ok(())
}

fn ended(author_sees_it: bool, contact: bool) -> Lines {
    let mut lines = starts(2);
    let reach = if contact { "n1" } else { "-" };
    lines.push(create(1_000, 0, 1, 60_000));
    lines.extend(samples(0, 1_500, 1_500 + SETTLE, reach, reach));
    if contact {
        lines.push(task(
            2_000,
            1,
            "task-offered",
            (0, 1),
            "pending",
            false,
            "-",
        ));
        lines.push(task(5_000, 1, "task-changed", (0, 1), "ok", false, "-"));
    }
    if author_sees_it {
        lines.push(task(5_000, 0, "task-changed", (0, 1), "ok", false, "-"));
    }
    lines
}

#[test]
fn t6_wants_a_task_ended_at_the_owner_to_end_at_the_author_in_contact() -> Checked {
    assert_eq!(t6(&transcript(ended(true, true))?), Verdict::Met);
    let broken = t6(&transcript(ended(false, true))?);
    assert!(unmet(&broken), "{broken:?}");
    let mut never_arrived = ended(false, true);
    never_arrived.retain(|l| !l.contains(" n1 task-"));
    assert!(unmet(&t6(&transcript(never_arrived)?)));
    assert_eq!(t6(&transcript(ended(false, false))?), Verdict::NotExercised);
    Ok(())
}

fn away(held: bool) -> Lines {
    let mut lines = starts(2);
    lines.push(status(500, 0, "n1", "n1"));
    lines.push(create(1_000, 0, 1, 600_000));
    let end = 1_500 + OBSERVATION + SLACK;
    lines.extend(samples(0, 1_500, end, "-", "-"));
    if held {
        lines.push(task(end, 0, "task", (0, 1), "pending", false, "-"));
    }
    lines
}

#[test]
fn t7_wants_a_task_lost_after_the_grace_period_and_reported_again() -> Checked {
    assert_eq!(t7(&transcript(away(true))?), Verdict::Met);
    assert!(unmet(&t7(&transcript(away(false))?)));
    assert_eq!(t7(&transcript(ended(true, true))?), Verdict::NotExercised);
    let back = 1_500 + OBSERVATION + SLACK + 1_000;
    let mut again = away(true);
    again.extend(samples(0, back, back + 2 * SLACK, "n1", "n1"));
    again.push(task(back, 0, "task", (0, 1), "pending", false, "-"));
    again.push(task(
        back + 500,
        1,
        "task-changed",
        (0, 1),
        "running",
        false,
        "00000001",
    ));
    assert!(unmet(&t7(&transcript(again.clone())?)));
    again.push(task(
        back + 510,
        0,
        "task-changed",
        (0, 1),
        "running",
        false,
        "00000001",
    ));
    assert_eq!(t7(&transcript(again.clone())?), Verdict::Met);
    again.retain(|l| !l.contains(" task task="));
    assert!(unmet(&t7(&transcript(again)?)));
    let mut restarted = away(true);
    restarted.push("20000 n1 mark-stop".into());
    restarted.push(start(1, 1, 25_000));
    restarted.push(task(
        15_000,
        1,
        "task-changed",
        (0, 1),
        "running",
        false,
        "00000001",
    ));
    assert_eq!(t7(&transcript(restarted.clone())?), Verdict::Met);
    let mut stale = restarted.clone();
    stale.push(task(30_000, 1, "task", (0, 1), "running", false, "-"));
    assert!(unmet(&t7(&transcript(stale)?)));
    restarted.push(task(
        31_000,
        1,
        "task-offered",
        (0, 1),
        "pending",
        false,
        "-",
    ));
    assert!(unmet(&t7(&transcript(restarted)?)));
    Ok(())
}

#[test]
fn v1_measures_from_the_path_coming_back_to_the_first_status() -> Checked {
    let mut lines = created_unreachable(None);
    lines.push("0 n0 mark-out peer=n1".into());
    lines.push("30000 n0 mark-in peer=n1".into());
    lines.push(status(30_500, 0, "n1", "n1"));
    lines.push(task(
        31_000,
        0,
        "task-changed",
        (0, 1),
        "running",
        false,
        "00000001",
    ));
    assert_eq!(v1(&transcript(lines)?), Some(1_000));
    assert_eq!(v1(&transcript(created_unreachable(None))?), None);
    Ok(())
}

const NOMINAL_ON_9K6: &str = "profile=limited-9k6 rate=9600 load=nominal over=1";
const LIGHT_ON_9K6: &str = "profile=limited-9k6 rate=9600 load=light over=0";
const ON_CLEAR: &str = "profile=clear rate=- load=nominal over=0";

/// Two nodes linked for 80 s under `condition`, sampled every second. From
/// `dropped_at` n0 has dropped 5 publishes, from `ended_at` it has ended a link at a
/// full queue, and in `lost` neither lists the other adjacent.
fn shaped(
    condition: Option<&str>,
    dropped_at: Option<Millis>,
    ended_at: Option<Millis>,
    lost: Option<(Millis, Millis)>,
) -> Lines {
    let mut lines = starts(2);
    if let Some(condition) = condition {
        lines.push(format!("0 n0 mark-condition {condition}"));
    }
    for at in (1_000..=80_000).step_by(1_000) {
        for node in 0..2 {
            let gone = lost.is_some_and(|(from, to)| at >= from && at < to);
            let adjacent = match (gone, node) {
                (true, _) => "-",
                (false, 0) => "n1",
                (false, _) => "n0",
            };
            let dropped = 5 * u64::from(dropped_at.is_some_and(|d| node == 0 && at >= d));
            let ended = u64::from(ended_at.is_some_and(|e| node == 0 && at >= e));
            lines.push(
                status(at, node, adjacent, adjacent)
                    .replace(
                        "links_ended_full_queue=0",
                        &format!("links_ended_full_queue={ended}"),
                    )
                    .replace(
                        "publishes_dropped=0",
                        &format!("publishes_dropped={dropped}"),
                    ),
            );
        }
    }
    lines
}

#[test]
fn l4_wants_publishes_dropped_and_the_adjacency_kept_under_a_load_above_the_link() -> Checked {
    let met = shaped(Some(NOMINAL_ON_9K6), Some(30_000), None, None);
    assert_eq!(l4(&transcript(met)?), Verdict::Met);
    let never_full = l4(&transcript(shaped(Some(NOMINAL_ON_9K6), None, None, None))?);
    assert!(unmet(&never_full), "{never_full:?}");
    let lost = shaped(
        Some(NOMINAL_ON_9K6),
        Some(30_000),
        None,
        Some((40_000, 45_000)),
    );
    let broken = l4(&transcript(lost.clone())?);
    assert!(unmet(&broken), "{broken:?}");
    let mut stalled = lost;
    stalled.push("35000 n0 mark-stall peer=n1 length=8000".into());
    assert_eq!(l4(&transcript(stalled)?), Verdict::Met);
    let light = shaped(Some(LIGHT_ON_9K6), Some(30_000), None, None);
    assert_eq!(l4(&transcript(light)?), Verdict::NotExercised);
    let unrecorded = shaped(None, Some(30_000), None, None);
    assert_eq!(l4(&transcript(unrecorded)?), Verdict::NotExercised);
    Ok(())
}

#[test]
fn l5_wants_no_adjacency_lost_and_no_link_ended_full_under_a_load_within_the_link() -> Checked {
    let met = shaped(Some(LIGHT_ON_9K6), None, None, None);
    assert_eq!(l5(&transcript(met)?), Verdict::Met);
    let lost = shaped(Some(LIGHT_ON_9K6), None, None, Some((40_000, 45_000)));
    let broken = l5(&transcript(lost)?);
    assert!(unmet(&broken), "{broken:?}");
    let ended = l5(&transcript(shaped(
        Some(LIGHT_ON_9K6),
        None,
        Some(30_000),
        None,
    ))?);
    assert!(unmet(&ended), "{ended:?}");
    let above = shaped(Some(NOMINAL_ON_9K6), None, None, Some((40_000, 45_000)));
    assert_eq!(l5(&transcript(above)?), Verdict::NotExercised);
    let clear = shaped(Some(ON_CLEAR), None, None, Some((40_000, 45_000)));
    assert_eq!(l5(&transcript(clear)?), Verdict::NotExercised);
    Ok(())
}

#[test]
fn l6_wants_links_ended_full_only_on_limited_links_and_made_again() -> Checked {
    let clear = shaped(Some(ON_CLEAR), None, None, None);
    assert_eq!(l6(&transcript(clear)?), Verdict::Met);
    let ended_on_clear = l6(&transcript(shaped(
        Some(ON_CLEAR),
        None,
        Some(30_000),
        None,
    ))?);
    assert!(unmet(&ended_on_clear), "{ended_on_clear:?}");
    let made_again = shaped(
        Some(NOMINAL_ON_9K6),
        None,
        Some(30_000),
        Some((30_000, 32_000)),
    );
    assert_eq!(l6(&transcript(made_again)?), Verdict::Met);
    let never_again = shaped(
        Some(NOMINAL_ON_9K6),
        None,
        Some(30_000),
        Some((30_000, 81_000)),
    );
    let broken = l6(&transcript(never_again)?);
    assert!(unmet(&broken), "{broken:?}");
    let unrecorded = shaped(None, None, Some(30_000), None);
    assert_eq!(l6(&transcript(unrecorded)?), Verdict::NotExercised);
    let quiet = shaped(Some(NOMINAL_ON_9K6), None, None, None);
    assert_eq!(l6(&transcript(quiet)?), Verdict::NotExercised);
    Ok(())
}

#[test]
fn t7_does_not_judge_a_task_whose_owner_is_its_author() -> Checked {
    let mut own = starts(1);
    own.push(status(500, 0, "-", "-"));
    own.push(create(1_000, 0, 0, 300_000));
    own.extend(samples(0, 2_000, 2_000 + OBSERVATION + 2 * SLACK, "-", "-"));
    assert_eq!(t7(&transcript(own.clone())?), Verdict::NotExercised);
    let mut other = own;
    other.push(create(1_500, 0, 1, 300_000).replace("task=aa", "task=bb"));
    let broken = t7(&transcript(other)?);
    assert!(unmet(&broken), "{broken:?}");
    Ok(())
}

#[test]
fn t6_leaves_a_task_whose_owner_was_down_at_its_creation_to_t7() -> Checked {
    let mut lines = starts(2);
    lines.push("500 n1 mark-stop".into());
    lines.push(create(1_000, 0, 1, 60_000));
    lines.push(start(1, 1, 10_000));
    lines.extend(samples(0, 11_000, 80_000, "n1", "n1"));
    assert_eq!(t6(&transcript(lines)?), Verdict::NotExercised);
    Ok(())
}

#[test]
fn t7_does_not_want_a_task_still_lost_lost_again() -> Checked {
    let mut lines = starts(2);
    lines.push(status(500, 0, "n1", "n1"));
    lines.push(create(1_000, 0, 1, 300_000));
    let away = 2_000 + OBSERVATION + SLACK;
    lines.extend(samples(0, 2_000, away, "-", "-"));
    lines.extend(samples(0, away + 1_000, away + 10_000, "n1", "n1"));
    lines.push(task(away + 1_000, 0, "task", (0, 1), "pending", false, "-"));
    let again = away + 11_000;
    lines.extend(samples(0, again, again + OBSERVATION + SLACK, "-", "-"));
    assert!(unmet(&t7(&transcript(lines.clone())?)));
    lines.push(task(
        again + OBSERVATION + SLACK,
        0,
        "task",
        (0, 1),
        "pending",
        false,
        "-",
    ));
    assert_eq!(t7(&transcript(lines)?), Verdict::Met);
    Ok(())
}

#[test]
fn t7_does_not_want_a_task_still_lost_lost_again_when_its_owner_stops() -> Checked {
    let mut lines = starts(2);
    lines.push(create(1_000, 0, 1, 300_000));
    lines.push("100000 n1 mark-stop".into());
    lines.push(start(1, 1, 105_000));
    lines.extend(samples(0, 2_000, 100_000 + OBSERVATION + SLACK, "n1", "n1"));
    lines.push(task(
        100_000 + OBSERVATION + SLACK,
        0,
        "task",
        (0, 1),
        "pending",
        false,
        "-",
    ));
    let mut restored = lines.clone();
    restored.push(task(106_000, 1, "task", (0, 1), "running", false, "-"));
    assert!(unmet(&t7(&transcript(restored)?)));
    let mut invented = lines.clone();
    invented.push(task(107_000, 0, "task-changed", (0, 1), "ok", false, "-"));
    assert!(unmet(&t7(&transcript(invented)?)));
    assert_eq!(t7(&transcript(lines)?), Verdict::Met);
    Ok(())
}

#[test]
fn n4_wants_no_entity_of_another_node_at_a_node_with_no_path() -> Checked {
    let mut lines = starts(2);
    lines.push(subscribe(0, 1, "ddil/**"));
    lines.push(publish(0, 0, "ddil/e0", 1));
    lines.push("10000 n1 mark-stop".into());
    lines.push("15000 n0 mark-out peer=n1".into());
    lines.push(start(1, 1, 20_000));
    lines.push(subscribe(20_000, 1, "ddil/**"));
    lines.extend(samples(1, 21_000, 20_000 + SETTLE, "-", "-"));
    lines.extend(samples(0, 21_000, 20_000 + SETTLE, "-", "-"));
    assert_eq!(n4(&transcript(lines)?), Verdict::Met);
    Ok(())
}

/// A condition line of the nominal load on `profile`, with its figures.
fn condition(profile: &str, rate: &str, delay: Millis, loss: u16, beacon_loss: u16) -> String {
    format!(
        "0 n0 mark-condition profile={profile} rate={rate} load=nominal over=0 delay={delay} every=1000 loss={loss} beacon_loss={beacon_loss}"
    )
}

#[test]
fn the_bounds_follow_the_delay_the_publish_interval_the_rate_and_the_losses() -> Checked {
    let bounds = |line: String| -> Result<Bounds, ParseError> {
        let record: Record = line.parse()?;
        let What::Mark(Mark::Condition {
            profile,
            rate_bps,
            load,
            over,
            delay,
            every,
            loss_permille,
            beacon_loss_permille,
        }) = &record.what
        else {
            return Err(ParseError("not a condition".into()));
        };
        Ok(Bounds::of(&Condition {
            profile,
            rate_bps: *rate_bps,
            load,
            over: *over,
            delay: *delay,
            every: *every,
            loss_permille: *loss_permille,
            beacon_loss_permille: *beacon_loss_permille,
        }))
    };
    let clear = bounds(condition("clear", "-", 0, 0, 0))?;
    assert_eq!(
        (clear.l2, clear.n2, clear.e5, clear.v1),
        (5_000, 5_000, 4_000, 5_000)
    );
    let late = bounds(condition("disrupted-1s", "-", 1_000, 0, 0))?;
    assert_eq!(
        (late.l2, late.n2, late.e5, late.v1),
        (11_000, 25_000, 24_000, 25_000)
    );
    let slow = bounds(condition("limited-9k6", "9600", 0, 0, 0))?;
    assert_eq!(
        (slow.n2, slow.e5, slow.v1),
        (SLOW_N2_MS, 1_000 + SLOW_E5_MS, SLOW_V1_MS)
    );
    let fast = bounds(condition("limited-64k", "64000", 0, 0, 0))?;
    assert_eq!(fast, clear);
    let lossy = bounds(condition("lossy-100ms", "-", 100, 100, 0))?;
    assert_eq!(lossy.l7, 5_600 + 4 * ANNOUNCE_MS);
    assert_eq!(lossy.n2, 7_000 + lossy.l7);
    let beacons = bounds(condition("beacon-loss-50", "-", 0, 0, 500))?;
    assert_eq!(beacons.l8, L8_INTERVALS * ANNOUNCE_MS);
    assert_eq!(beacons.e5, 4_000 + beacons.l8);
    Ok(())
}

/// Two nodes out of range from 10 s to 20 s that list each other adjacent again
/// from `linked` on.
fn back_in_range(linked: Millis) -> Lines {
    let mut lines = starts(2);
    lines.push("10000 n0 mark-out peer=n1".into());
    lines.push("20000 n0 mark-in peer=n1".into());
    lines.extend(samples(0, 21_000, linked - 1_000, "-", "-"));
    lines.extend(samples(1, 21_000, linked - 1_000, "-", "-"));
    lines.extend(samples(0, linked, 20_000 + SETTLE, "n1", "n1"));
    lines.extend(samples(1, linked, 20_000 + SETTLE, "n0", "n0"));
    lines
}

#[test]
fn l2_judged_wants_every_return_of_contact_linked_within_its_bound() -> Checked {
    let mut met = back_in_range(25_000);
    met.push(condition("clear", "-", 0, 0, 0));
    assert_eq!(l2_bound(&transcript(met)?), Verdict::Met);
    let mut late = back_in_range(26_000);
    late.push(condition("clear", "-", 0, 0, 0));
    let broken = l2_bound(&transcript(late)?);
    assert!(unmet(&broken), "{broken:?}");
    let mut slower = back_in_range(26_000);
    slower.push(condition("disrupted-1s", "-", 1_000, 0, 0));
    assert_eq!(l2_bound(&transcript(slower)?), Verdict::Met);
    assert_eq!(
        l2_bound(&transcript(back_in_range(26_000))?),
        Verdict::NotExercised,
        "no condition, no bound"
    );
    Ok(())
}

/// Two nodes on clear links, out of range from 10 s and in range again from 20 s for
/// `contact` ms, sampled every second until `end`; they list each other adjacent from
/// `linked` on, if at all, until the contact ends.
fn short_contact(contact: Millis, linked: Option<Millis>, end: Millis) -> Lines {
    let mut lines = starts(2);
    lines.push(condition("clear", "-", 0, 0, 0));
    lines.push("10000 n0 mark-out peer=n1".into());
    lines.push("20000 n0 mark-in peer=n1".into());
    let over = 20_000 + contact;
    if over <= end {
        lines.push(format!("{over} n0 mark-out peer=n1"));
    }
    for at in (21_000..=end).step_by(1_000) {
        let adjacent = linked.is_some_and(|from| at >= from && at < over);
        lines.push(status(at, 0, if adjacent { "n1" } else { "-" }, "-"));
        lines.push(status(at, 1, if adjacent { "n0" } else { "-" }, "-"));
    }
    lines
}

#[test]
fn l2_judged_wants_a_contact_that_ends_unlinked_unmet_when_the_bound_fits_in_it() -> Checked {
    let end = 20_000 + SETTLE;
    let linked = transcript(short_contact(5_000, Some(24_000), end))?;
    assert_eq!(l2_bound(&linked), Verdict::Met);
    assert_eq!(l2(&linked), Some(4_000));
    let unlinked = transcript(short_contact(5_000, None, end))?;
    let broken = l2_bound(&unlinked);
    assert!(
        matches!(&broken, Verdict::Unmet { why } if why.contains("did not list")),
        "{broken:?}"
    );
    assert_eq!(
        l2(&unlinked),
        None,
        "a contact that never linked measures nothing"
    );
    assert_eq!(
        l1(&unlinked),
        Verdict::NotExercised,
        "L1 gives a contact SETTLE"
    );
    assert_eq!(
        l2_bound(&transcript(short_contact(4_000, None, end))?),
        Verdict::NotExercised,
        "a contact shorter than the bound"
    );
    assert_eq!(
        l2_bound(&transcript(short_contact(SETTLE, None, 24_000))?),
        Verdict::NotExercised,
        "a run that ends within the bound"
    );
    Ok(())
}

#[test]
fn a_return_of_contact_taken_away_at_the_same_time_is_no_contact() -> Checked {
    let mut lines = starts(2);
    lines.push(condition("clear", "-", 0, 0, 0));
    lines.push("10000 n0 mark-out peer=n1".into());
    lines.push("20000 n0 mark-in peer=n1".into());
    lines.push("20000 n0 mark-out peer=n1".into());
    lines.extend(samples(0, 21_000, 20_000 + SETTLE, "-", "-"));
    lines.extend(samples(1, 21_000, 20_000 + SETTLE, "-", "-"));
    let phantom = transcript(lines)?;
    assert_eq!(l1(&phantom), Verdict::NotExercised);
    assert_eq!(l2_bound(&phantom), Verdict::NotExercised);
    Ok(())
}

/// n0 creates a task for n1 at 1 s with no path to it and a lifetime of 60 s, has a
/// path from `contact` on, sees the task run at `ran`, if at all, and the run ends at
/// `end`; on clear links.
fn into_contact(contact: Millis, ran: Option<Millis>, end: Millis) -> Lines {
    let mut lines = starts(2);
    lines.push(condition("clear", "-", 0, 0, 0));
    lines.push("0 n0 mark-out peer=n1".into());
    lines.push(status(500, 0, "-", "-"));
    lines.push(create(1_000, 0, 1, 60_000));
    lines.push(format!("{contact} n0 mark-in peer=n1"));
    lines.extend(ran.map(|at| task(at, 0, "task-changed", (0, 1), "running", false, "00000001")));
    lines.push(status(end, 0, "n1", "n1"));
    lines
}

#[test]
fn v1_judged_wants_a_task_never_seen_running_unmet_when_the_bound_fits() -> Checked {
    let ran = transcript(into_contact(30_000, Some(31_000), 71_000))?;
    assert_eq!(v1_bound(&ran), Verdict::Met);
    let never = transcript(into_contact(30_000, None, 71_000))?;
    let broken = v1_bound(&never);
    assert!(
        matches!(&broken, Verdict::Unmet { why } if why.contains("never saw it run")),
        "{broken:?}"
    );
    assert_eq!(
        v1(&never),
        None,
        "a task never seen running measures nothing"
    );
    assert_eq!(
        v1_bound(&transcript(into_contact(56_000, None, 71_000))?),
        Verdict::Unmet {
            why: "n0 created task aa for n1 at 1000 ms with no path, had one at 56000 ms and \
                  never saw it run or end by 61000 ms: 5000 ms, not less than the bound of \
                  5000 ms on clear"
                .into()
        },
        "a contact that leaves the bound of the lifetime"
    );
    assert_eq!(
        v1_bound(&transcript(into_contact(57_000, None, 71_000))?),
        Verdict::NotExercised,
        "a contact that leaves less than the bound of the lifetime"
    );
    assert_eq!(
        v1_bound(&transcript(into_contact(30_000, None, 34_000))?),
        Verdict::NotExercised,
        "a run that ends within the bound"
    );
    let mut stopped = into_contact(30_000, None, 71_000);
    stopped.push("32000 n1 mark-stop".into());
    assert_eq!(
        v1_bound(&transcript(stopped)?),
        Verdict::NotExercised,
        "an owner that stops within the bound"
    );
    let mut restarted = into_contact(20_000, None, 71_000);
    restarted.push("500 n1 mark-stop".into());
    restarted.push(start(1, 1, 30_000));
    restarted.push(task(30_000, 0, "task", (0, 1), "pending", false, "-"));
    assert_eq!(
        v1_bound(&transcript(restarted)?),
        Verdict::NotExercised,
        "an owner down when the task was created is T7's: its next run never held it"
    );
    Ok(())
}

/// Three nodes in a line on `profile` at `rate`, whose last fault is at 0 and whose
/// far end lists every node reachable from `settled` on.
fn converging(settled: Millis, profile: &str, rate: &str) -> Lines {
    let mut lines = three_in_a_line(1_000, "n1");
    lines.extend(three_in_a_line(settled, "n0,n1").into_iter().skip(4));
    lines.push(condition(profile, rate, 0, 0, 0));
    lines
}

#[test]
fn n2_e5_and_v1_judged_want_every_instance_within_its_bound() -> Checked {
    let clear = |settled: Millis| converging(settled, "clear", "-");
    assert_eq!(n2_bound(&transcript(clear(4_000))?), Verdict::Met);
    let broken = n2_bound(&transcript(clear(6_000))?);
    assert!(unmet(&broken), "{broken:?}");
    let mut spread_out = spread(true, SETTLE);
    spread_out.push(condition("clear", "-", 0, 0, 0));
    assert_eq!(e5_bound(&transcript(spread_out)?), Verdict::Met);
    let held_late = |profile: &str, rate: &str| {
        let mut lines = spread(false, SETTLE);
        lines.push(held(5_000, 1, "entity-changed", "ddil/e0", 0, 101));
        lines.push(condition(profile, rate, 0, 0, 0));
        lines
    };
    let broken = e5_bound(&transcript(held_late("clear", "-"))?);
    assert!(unmet(&broken), "{broken:?}");
    assert_eq!(
        e5_bound(&transcript(held_late("limited-9k6", "9600"))?),
        Verdict::Met
    );
    let contact = |ran: Millis| {
        let mut lines = created_unreachable(None);
        lines.push("0 n0 mark-out peer=n1".into());
        lines.push("30000 n0 mark-in peer=n1".into());
        lines.push(status(30_500, 0, "n1", "n1"));
        lines.push(task(
            ran,
            0,
            "task-changed",
            (0, 1),
            "running",
            false,
            "00000001",
        ));
        lines.push(condition("clear", "-", 0, 0, 0));
        lines
    };
    assert_eq!(v1_bound(&transcript(contact(34_000))?), Verdict::Met);
    let broken = v1_bound(&transcript(contact(36_000))?);
    assert!(unmet(&broken), "{broken:?}");
    Ok(())
}

#[test]
fn n2_judged_on_a_slow_link_wants_every_instance_within_the_slow_bound() -> Checked {
    let slow = |settled: Millis| converging(settled, "limited-9k6", "9600");
    assert_eq!(n2_bound(&transcript(slow(7_500))?), Verdict::Met);
    let above = n2_bound(&transcript(slow(12_001))?);
    assert!(unmet(&above), "{above:?}");
    let fast = n2_bound(&transcript(converging(7_500, "limited-64k", "64000"))?);
    assert!(unmet(&fast), "{fast:?}");
    Ok(())
}

/// Two nodes started at 0 that list each other adjacent from `linked` on, under a
/// condition that loses `loss` of the packets and `beacon_loss` of the beacons.
fn first_link(linked: Millis, loss: u16, beacon_loss: u16) -> Lines {
    let mut lines = starts(2);
    lines.push(condition("x", "-", 100, loss, beacon_loss));
    lines.extend(samples(0, 1_000, linked - 1_000, "-", "-"));
    lines.extend(samples(1, 1_000, linked - 1_000, "-", "-"));
    lines.extend(samples(0, linked, 60_000, "n1", "n1"));
    lines.extend(samples(1, linked, 60_000, "n0", "n0"));
    lines
}

#[test]
fn l7_and_l8_time_the_first_links_on_a_path_that_loses_packets_or_beacons() -> Checked {
    let lossy = transcript(first_link(3_000, 100, 0))?;
    assert_eq!(l7(&lossy), Some(3_000));
    assert_eq!(l7_bound(&lossy), Verdict::Met);
    assert_eq!(l8_bound(&lossy), Verdict::NotExercised);
    let slow = l7_bound(&transcript(first_link(30_000, 100, 0))?);
    assert!(unmet(&slow), "{slow:?}");
    let beacons = transcript(first_link(30_000, 0, 500))?;
    assert_eq!(l8(&beacons), Some(30_000));
    assert_eq!(l8_bound(&beacons), Verdict::Met);
    assert_eq!(l7_bound(&beacons), Verdict::NotExercised);
    let never = l8_bound(&transcript(first_link(50_000, 0, 500))?);
    assert!(unmet(&never), "{never:?}");
    let mut unlinked = first_link(3_000, 100, 0);
    unlinked.push("0 n0 mark-out peer=n1".into());
    assert_eq!(l7_bound(&transcript(unlinked)?), Verdict::NotExercised);
    Ok(())
}

#[test]
fn n6_wants_the_peak_memory_of_every_run_of_every_node_within_its_bound() -> Checked {
    let mut lines = starts(2);
    lines.push("1000 n0 memory peak_kib=20000".into());
    lines.push("2000 n0 memory peak_kib=21000".into());
    lines.push("1000 n1 memory peak_kib=19000".into());
    assert_eq!(n6(&transcript(lines.clone())?), Some(21_000));
    assert_eq!(n6_bound(&transcript(lines.clone())?), Verdict::Met);
    lines.push(start(1, 1, 3_000));
    lines.push(format!("4000 n1 memory peak_kib={}", PEAK_KIB + 1));
    let broken = n6_bound(&transcript(lines)?);
    assert!(
        matches!(&broken, Verdict::Unmet { why } if why.contains("run 1 of n1")),
        "{broken:?}"
    );
    assert_eq!(n6_bound(&transcript(starts(2))?), Verdict::NotExercised);
    Ok(())
}

#[test]
fn local_calls_track_agent_reports_and_author_observations_independently() -> Checked {
    let mut lines = starts(1);
    lines.push(task(1000, 0, "task-offered", (0, 0), "pending", false, "-"));
    lines.push(task(
        1000,
        0,
        "task-reported",
        (0, 0),
        "running",
        false,
        "00000001",
    ));
    lines.push(create(1000, 0, 0, 60_000));
    lines.push(task(1000, 0, "task-changed", (0, 0), "pending", false, "-"));
    lines.push(task(
        1001,
        0,
        "task-changed",
        (0, 0),
        "running",
        false,
        "00000001",
    ));
    assert_eq!(t1(&transcript(lines.clone())?), Verdict::Met);
    for event in ["task-reported", "task-changed"] {
        let mut broken = lines.clone();
        broken.push(task(1002, 0, event, (0, 0), "pending", false, "-"));
        assert!(unmet(&t1(&transcript(broken)?)), "{event}");
    }
    lines.extend(samples(0, 1000, 60_000, "-", "-"));
    lines.push(task(2000, 0, "task-reported", (0, 0), "ok", false, "-"));
    assert!(unmet(&t6(&transcript(lines.clone())?)));
    lines.push(task(2001, 0, "task-changed", (0, 0), "ok", false, "-"));
    assert_eq!(t6(&transcript(lines)?), Verdict::Met);
    Ok(())
}

#[test]
fn t4_requires_explicit_acceptance_despite_clock_skew() -> Checked {
    let mut lines = created_unreachable(None);
    lines.push(task(999, 1, "task-offered", (0, 1), "pending", false, "-"));
    for invalid in [
        task(1000, 1, "task-reported", (0, 1), "pending", false, "-"),
        task(1000, 1, "task-accepted", (1, 1), "pending", false, "-"),
        task(1000, 1, "task-accepted", (0, 1), "pending", false, "-").replace("task=aa", "task=bb"),
        task(998, 1, "task-accepted", (0, 1), "pending", false, "-"),
    ] {
        let mut broken = lines.clone();
        broken.push(invalid);
        assert!(unmet(&t4(&transcript(broken)?)));
    }
    assert!(unmet(&t4(&transcript(lines.clone())?)));
    lines.push(task(
        1002,
        1,
        "task-accepted",
        (0, 1),
        "pending",
        false,
        "-",
    ));
    assert_eq!(t4(&transcript(lines)?), Verdict::Met);
    Ok(())
}

//! The checkers are the oracle, so each is tested on its own, on small transcripts
//! written by hand: one it judges met, one it judges unmet (the violation it exists
//! to catch), and one that gives it no chance.

use super::checkers::{
    GRACE, SETTLE, SLACK, Verdict, d1_e2, e1, e4, e5, e6, l1, l2, l4, l5, l6, n1, n2, n4,
    n9_to_n11, t1, t2, t4, t6, t7, v1,
};
use super::testing::parse;
use super::transcript::{Millis, ParseError, Transcript};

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
    lost: bool,
    detail: &str,
) -> String {
    format!(
        "{at} n{node} {tag} task=aa author=n{author} owner=n{owner} assignee=ddil/e{owner} state={state} lost={} cancel=0 detail={detail}",
        u8::from(lost)
    )
}

fn create(at: Millis, author: usize, owner: usize, lifetime: Millis) -> String {
    format!(
        "{at} n{author} call op=create target=ddil/e{owner} lifetime={lifetime} result=ok task=aa author=n{author} owner=n{owner} assignee=ddil/e{owner} state=pending lost=0 cancel=0 detail=-"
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
    let lost = task(61_000, 0, "task-lost", (0, 1), "pending", true, "-");
    assert_eq!(
        n9_to_n11(&transcript(created_unreachable(Some(lost)))?),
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
    assert_eq!(t4(&transcript(created_unreachable(None))?), Verdict::Met);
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

fn away(lost: bool) -> Lines {
    let mut lines = starts(2);
    lines.push(status(500, 0, "n1", "n1"));
    lines.push(create(1_000, 0, 1, 600_000));
    lines.extend(samples(0, 1_500, 1_500 + GRACE + SLACK, "-", "-"));
    if lost {
        lines.push(task(
            1_500 + GRACE,
            0,
            "task-lost",
            (0, 1),
            "pending",
            true,
            "-",
        ));
    }
    lines
}

#[test]
fn t7_wants_a_task_lost_after_the_grace_period_and_reported_again() -> Checked {
    assert_eq!(t7(&transcript(away(true))?), Verdict::Met);
    let broken = t7(&transcript(away(false))?);
    assert!(unmet(&broken), "{broken:?}");
    assert_eq!(t7(&transcript(ended(true, true))?), Verdict::NotExercised);

    let back = 1_500 + GRACE + SLACK + 1_000;
    let mut again = away(true);
    again.extend(samples(0, back, back + 2 * SLACK, "n1", "n1"));
    again.push(format!(
        "{back} n0 task task=aa author=n0 owner=n1 assignee=ddil/e1 state=pending lost=1 cancel=0 detail=-"
    ));
    again.push(task(
        back + 500,
        1,
        "task-changed",
        (0, 1),
        "running",
        false,
        "00000001",
    ));
    let mut never_again = again.clone();
    again.push(task(
        back + 500,
        0,
        "task-changed",
        (0, 1),
        "running",
        false,
        "00000001",
    ));
    assert_eq!(t7(&transcript(again)?), Verdict::Met);
    let broken = t7(&transcript(never_again.clone())?);
    assert!(unmet(&broken), "{broken:?}");
    let mut forgotten = never_again.clone();
    forgotten.retain(|l| !l.contains(" task task="));
    assert_eq!(t7(&transcript(forgotten)?), Verdict::Met);

    never_again.retain(|l| !l.contains("task-"));
    let mut restarted = never_again;
    restarted.push("20000 n1 mark-stop".into());
    restarted.push(start(1, 1, 25_000));
    let broken = t7(&transcript(restarted.clone())?);
    assert!(unmet(&broken), "{broken:?}");
    restarted.push(task(30_000, 0, "task-lost", (0, 1), "pending", true, "-"));
    restarted.push(task(
        1_500 + GRACE,
        0,
        "task-lost",
        (0, 1),
        "pending",
        true,
        "-",
    ));
    assert_eq!(t7(&transcript(restarted)?), Verdict::Met);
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
    own.extend(samples(0, 2_000, 2_000 + GRACE + 2 * SLACK, "-", "-"));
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
    let away = 2_000 + GRACE + SLACK;
    lines.extend(samples(0, 2_000, away, "-", "-"));
    lines.push(task(61_000, 0, "task-lost", (0, 1), "pending", true, "-"));
    lines.extend(samples(0, away + 1_000, away + 10_000, "n1", "n1"));
    let again = away + 11_000;
    lines.extend(samples(0, again, again + GRACE + SLACK, "-", "-"));
    for at in (again..=again + GRACE + SLACK).step_by(1_000) {
        lines.push(task(at, 0, "task", (0, 1), "pending", true, "-"));
    }
    assert_eq!(t7(&transcript(lines)?), Verdict::Met);
    Ok(())
}

#[test]
fn t7_does_not_want_a_task_still_lost_lost_again_when_its_owner_stops() -> Checked {
    let mut lines = starts(2);
    lines.push(create(1_000, 0, 1, 60_000));
    lines.push(task(61_000, 0, "task-lost", (0, 1), "pending", true, "-"));
    lines.push("100000 n1 mark-stop".into());
    lines.extend(samples(0, 2_000, 100_000 + GRACE + SLACK, "n1", "n1"));
    assert_eq!(t7(&transcript(lines.clone())?), Verdict::NotExercised);
    lines.retain(|l| !l.contains("task-lost"));
    let broken = t7(&transcript(lines)?);
    assert!(unmet(&broken), "{broken:?}");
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

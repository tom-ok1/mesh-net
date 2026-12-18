//! The in-process run: scenarios played on five nodes in a line over
//! the in-memory radio under paused time, and judged by the checkers of the rows. These are the part that runs in `cargo xtask check`: the clear
//! control, and the faults the radio gives today (out of range, a node restarted).
//! A failure names its scenario, profile and seed. With `MESH_DDIL_REPORT` set, each
//! test also writes its transcript and table under `target/verify/ddil/`.
//!
//! [`cells`] is the matrix: every profile with every scenario, each
//! compared with `harness/ddil-expectations.txt`. Five cells, the control and one
//! profile of each condition under the nominal load with one seed, are ordinary
//! tests; the others are ignored, and `cargo xtask ddil` plays them all, over the
//! seeds `MESH_DDIL_SEEDS` gives, and then `cells::the_table`.

#[path = "ddil/mod.rs"]
mod ddil;

use coordination_ddil::checkers::Verdict;
use coordination_ddil::profiles;
use coordination_ddil::report::Report;
use coordination_ddil::scenario::{Creation, Fault, FaultKind, Profile, Scenario, entity_of};
use coordination_ddil::scenarios;
use coordination_ddil::transcript::Transcript;
use ddil::matrix::play_alone;
use ddil::testing::{normalized, unmet, verdict};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Plays the scenario `name` with `seed` on clear links.
fn play_named(name: &str, seed: u64) -> TestResult<(Report, Transcript)> {
    let profile = Profile::clear();
    let (scenario, load) =
        scenarios::named(name, &profile, seed).ok_or_else(|| format!("no scenario {name}"))?;
    Ok(play_alone(&scenario, load, &profile)?)
}

/// No row is unmet, and each of `met` is met rather than left unexercised.
fn expect(report: &Report, met: &[&str]) -> TestResult {
    if let Some(unmet) = unmet(report) {
        return Err(unmet.into());
    }
    for row in met {
        if verdict(report, row) != Some(&Verdict::Met) {
            return Err(format!(
                "{}: {row} was {:?}, and the scenario exists to exercise it\n{}",
                report.reproduce(),
                verdict(report, row),
                report.table()
            )
            .into());
        }
    }
    Ok(())
}

/// The first line at which two transcripts of one seed differ, once normalized.
fn same(scenario: &Scenario, a: &Transcript, b: &Transcript) -> TestResult {
    let (a, b) = (normalized(a).lines(), normalized(b).lines());
    if let Some((i, (x, y))) = a.iter().zip(&b).enumerate().find(|(_, (x, y))| x != y) {
        return Err(format!(
            "scenario {} with seed {}: line {i} differs:\n{x}\n{y}",
            scenario.name, scenario.seed
        )
        .into());
    }
    assert_eq!(a.len(), b.len(), "the transcripts differ in length");
    Ok(())
}

#[test]
fn the_clear_control_meets_every_row_it_exercises() -> TestResult {
    let (report, _) = play_named("nominal", 1)?;
    expect(&report, &["N1", "E1", "E4", "T1", "T2", "T6", "L6"])
}

#[test]
fn a_partition_that_heals_inside_the_lifetimes_loses_nothing() -> TestResult {
    let (report, _) = play_named("partition-30s", 2)?;
    expect(&report, &["L1", "N1", "E4", "T4", "T6", "N9-N11"])
}

#[test]
fn a_partition_longer_than_the_grace_period_loses_tasks_and_finds_them_again() -> TestResult {
    let (report, _) = play_named("partition-120s", 3)?;
    expect(&report, &["L1", "N1", "T4", "T6", "T7"])
}

#[test]
fn a_node_started_again_rejoins_and_its_tasks_are_lost_at_their_authors() -> TestResult {
    use coordination_ddil::transcript::{Mark, State, TaskEvent, What};

    let (report, transcript) = play_named("restart", 4)?;
    let restart = transcript
        .records
        .iter()
        .find(|r| r.node == 3 && matches!(r.what, What::Mark(Mark::Start { run: 1, .. })))
        .ok_or("no restart")?
        .at;
    let records = &transcript.records;
    let still_active = |id: &str| {
        records.iter().any(|r| {
            r.node == 1
                && r.at >= restart
                && matches!(&r.what, What::SampledTask(held) if held.task == id)
        })
    };
    let task = records
        .iter()
        .rev()
        .find_map(|r| {
            let What::Task(TaskEvent::Reported, t) = &r.what else {
                return None;
            };
            (r.node == 3 && r.at < restart && t.state == State::Running && still_active(&t.task))
                .then_some(&t.task)
        })
        .ok_or("no running task surviving the outage at the author")?;
    let offers: Vec<_> = records
        .iter()
        .filter_map(|r| match &r.what {
            What::Task(TaskEvent::Offered, t) if r.node == 3 => Some((r.at, &t.task)),
            _ => None,
        })
        .collect();
    let offered: Vec<_> = offers
        .iter()
        .filter_map(|&(at, id)| (id == task).then_some(at))
        .collect();
    assert!(
        matches!(offered.as_slice(), [at] if *at < restart),
        "{offered:?}"
    );
    assert!(!records.iter().any(|r| r.node == 3
        && r.at >= restart
        && matches!(&r.what, What::SampledTask(t) | What::Task(_, t) if t.task == *task)));
    assert!(offers.iter().any(|&(at,id)| {
        at >= restart && id != task && records.iter().any(|r| {
            r.node == 1 && r.at >= at &&
                matches!(&r.what, What::Task(TaskEvent::Changed, done) if done.task == *id && done.state == State::Ok)
        })
    }), "a fresh call must complete after restart");
    expect(&report, &["N4", "T7", "N1"])
}

#[test]
fn two_publishers_of_one_id_settle_on_the_lower_node_id_and_a_narrow_subscriber_holds_only_its_own()
-> TestResult {
    let (report, _) = play_named("shared-id", 5)?;
    expect(&report, &["E6", "D1/E2", "E4"])
}

#[test]
fn the_same_seed_gives_the_same_transcript() -> TestResult {
    let mut scenario = Scenario::nominal("same-seed", 6, 70_000);
    for (at, kind) in [
        (30_000, FaultKind::OutOfRange(2, 3)),
        (40_000, FaultKind::InRange(2, 3)),
        (45_000, FaultKind::Stop(0)),
        (50_000, FaultKind::Start(0)),
    ] {
        scenario.faults.push(Fault { at, kind });
    }
    let profile = Profile::clear();
    let (_, first) = play_alone(&scenario, "nominal", &profile)?;
    let (_, second) = play_alone(&scenario, "nominal", &profile)?;
    same(&scenario, &first, &second)
}

/// What the driver of a node does when a command of its application, a frame or
/// timer of the mesh and a timer of the engine are ready at one instant has to be a
/// function of the state, not of chance. The loads keep
/// their steps off the protocol's 100 ms grid so that this rarely happens; here every
/// publish and creation is put on it, so the commands land with the mesh's own timers
/// and with the frames those timers send, and one seed is played four times.
#[test]
fn the_same_seed_gives_the_same_transcript_when_commands_meet_the_timers() -> TestResult {
    use coordination_ddil::scenario::{PUBLISH_AT, TASK_AT};
    let mut scenario = Scenario::nominal("on-the-grid", 8, 40_000);
    for plan in &mut scenario.plans {
        for publish in &mut plan.publish {
            publish.from = 1_000 - PUBLISH_AT;
            publish.every = Some(500);
        }
    }
    scenario.task_load = None;
    for at in (5_000..35_000).step_by(1_000) {
        let node = usize::try_from(at / 1_000 % 5).unwrap_or(0);
        scenario.creations.push(Creation {
            at: at - TASK_AT,
            node,
            assignee: entity_of((node + 2) % 5),
            size: 100,
            lifetime: 60_000,
            work: None,
            cancel_after: None,
        });
    }
    scenario.faults.push(Fault {
        at: 20_000,
        kind: FaultKind::OutOfRange(1, 2),
    });
    scenario.faults.push(Fault {
        at: 25_000,
        kind: FaultKind::InRange(1, 2),
    });
    let profile = Profile::clear();
    let (_, first) = play_alone(&scenario, "nominal", &profile)?;
    for _ in 0..3 {
        let (_, again) = play_alone(&scenario, "nominal", &profile)?;
        same(&scenario, &first, &again)?;
    }
    Ok(())
}

/// The rows only the netns run exercises are expected not exercised on every profile
/// of the in-process run, and the netns run has its own expectation of each, on
/// the control and on the profiles only it plays.
#[test]
fn the_rows_of_the_netns_run_alone_are_expected_there_and_not_here() -> TestResult {
    use coordination_ddil::checkers::NETNS_ROWS;
    use coordination_ddil::expectations::{Expectations, Expected, NETNS};
    let expectations = Expectations::load()?;
    for profile in profiles::PROFILES {
        for row in NETNS_ROWS {
            assert_eq!(
                expectations.get(profile, row),
                Some(&Expected::NotExercised),
                "{profile} {row}"
            );
        }
    }
    for profile in ["clear"].iter().chain(&profiles::NETNS_ONLY) {
        assert!(
            expectations
                .get(&format!("{NETNS}{profile}"), "N6")
                .is_some(),
            "{NETNS}{profile} N6"
        );
    }
    Ok(())
}

/// The matrix, one test per profile and scenario.
mod cells {
    use super::ddil::matrix;

    macro_rules! cell {
        (part $name:ident, $profile:literal, $scenario:literal) => {
            #[test]
            fn $name() -> Result<(), String> {
                matrix::play_cell($profile, $scenario)
            }
        };
        (full $name:ident, $profile:literal, $scenario:literal) => {
            #[ignore = "the whole matrix: cargo xtask ddil"]
            #[test]
            fn $name() -> Result<(), String> {
                matrix::play_cell($profile, $scenario)
            }
        };
    }

    macro_rules! sweep {
        ($name:ident, $up:expr) => {
            #[ignore = "the V1 sweep of the whole matrix: cargo xtask ddil"]
            #[test]
            fn $name() -> Result<(), String> {
                matrix::play_sweep($up)
            }
        };
    }

    cell!(part clear_nominal, "clear", "nominal");
    cell!(full clear_light, "clear", "light");
    cell!(full clear_partition_30s, "clear", "partition-30s");
    cell!(full clear_partition_120s, "clear", "partition-120s");
    cell!(full clear_restart, "clear", "restart");
    cell!(full clear_shared_id, "clear", "shared-id");
    cell!(part limited_9k6_nominal, "limited-9k6", "nominal");
    cell!(full limited_9k6_light, "limited-9k6", "light");
    cell!(full limited_9k6_partition_30s, "limited-9k6", "partition-30s");
    cell!(full limited_9k6_partition_120s, "limited-9k6", "partition-120s");
    cell!(full limited_9k6_restart, "limited-9k6", "restart");
    cell!(full limited_9k6_shared_id, "limited-9k6", "shared-id");
    cell!(full limited_64k_nominal, "limited-64k", "nominal");
    cell!(full limited_64k_light, "limited-64k", "light");
    cell!(full limited_64k_partition_30s, "limited-64k", "partition-30s");
    cell!(full limited_64k_partition_120s, "limited-64k", "partition-120s");
    cell!(full limited_64k_restart, "limited-64k", "restart");
    cell!(full limited_64k_shared_id, "limited-64k", "shared-id");
    cell!(full disrupted_250ms_nominal, "disrupted-250ms", "nominal");
    cell!(full disrupted_250ms_light, "disrupted-250ms", "light");
    cell!(full disrupted_250ms_partition_30s, "disrupted-250ms", "partition-30s");
    cell!(full disrupted_250ms_partition_120s, "disrupted-250ms", "partition-120s");
    cell!(full disrupted_250ms_restart, "disrupted-250ms", "restart");
    cell!(full disrupted_250ms_shared_id, "disrupted-250ms", "shared-id");
    cell!(part disrupted_1s_nominal, "disrupted-1s", "nominal");
    cell!(full disrupted_1s_light, "disrupted-1s", "light");
    cell!(full disrupted_1s_partition_30s, "disrupted-1s", "partition-30s");
    cell!(full disrupted_1s_partition_120s, "disrupted-1s", "partition-120s");
    cell!(full disrupted_1s_restart, "disrupted-1s", "restart");
    cell!(full disrupted_1s_shared_id, "disrupted-1s", "shared-id");
    cell!(part intermittent_5_30_nominal, "intermittent-5-30", "nominal");
    cell!(full intermittent_5_30_light, "intermittent-5-30", "light");
    cell!(full intermittent_5_30_partition_30s, "intermittent-5-30", "partition-30s");
    cell!(full intermittent_5_30_partition_120s, "intermittent-5-30", "partition-120s");
    cell!(full intermittent_5_30_restart, "intermittent-5-30", "restart");
    cell!(full intermittent_5_30_shared_id, "intermittent-5-30", "shared-id");
    cell!(full intermittent_30_300_nominal, "intermittent-30-300", "nominal");
    cell!(full intermittent_30_300_light, "intermittent-30-300", "light");
    cell!(full intermittent_30_300_partition_30s, "intermittent-30-300", "partition-30s");
    cell!(full intermittent_30_300_partition_120s, "intermittent-30-300", "partition-120s");
    cell!(full intermittent_30_300_restart, "intermittent-30-300", "restart");
    cell!(full intermittent_30_300_shared_id, "intermittent-30-300", "shared-id");
    cell!(part denied_120s_nominal, "denied-120s", "nominal");
    cell!(full denied_120s_light, "denied-120s", "light");
    cell!(full denied_120s_partition_30s, "denied-120s", "partition-30s");
    cell!(full denied_120s_partition_120s, "denied-120s", "partition-120s");
    cell!(full denied_120s_restart, "denied-120s", "restart");
    cell!(full denied_120s_shared_id, "denied-120s", "shared-id");
    cell!(full denied_10min_nominal, "denied-10min", "nominal");
    cell!(full denied_10min_light, "denied-10min", "light");
    cell!(full denied_10min_partition_30s, "denied-10min", "partition-30s");
    cell!(full denied_10min_partition_120s, "denied-10min", "partition-120s");
    cell!(full denied_10min_restart, "denied-10min", "restart");
    cell!(full denied_10min_shared_id, "denied-10min", "shared-id");

    sweep!(v1_contact_2s, 2_000);
    sweep!(v1_contact_5s, 5_000);
    sweep!(v1_contact_10s, 10_000);
    sweep!(v1_contact_15s, 15_000);
    sweep!(v1_contact_20s, 20_000);
    sweep!(v1_contact_30s, 30_000);

    /// Reads the cells the run before wrote, writes the table and fails on every
    /// difference from the expectations. `cargo xtask ddil` runs it after the cells.
    #[ignore = "reads the cells of the whole matrix: cargo xtask ddil"]
    #[test]
    fn the_table() -> Result<(), String> {
        matrix::the_table().map(drop)
    }

    #[test]
    fn the_part_is_one_scenario_for_the_control_and_each_condition() {
        assert_eq!(matrix::PART.len(), 5);
        let conditions: Vec<&str> = matrix::PART
            .iter()
            .map(|(p, _)| p.split('-').next().unwrap_or_default())
            .collect();
        assert_eq!(
            conditions,
            ["clear", "limited", "disrupted", "intermittent", "denied"]
        );
    }
}

#[test]
fn the_same_seed_gives_the_same_table_on_a_shaped_profile() -> TestResult {
    let profile = profiles::named("disrupted-250ms").ok_or("no disrupted-250ms")?;
    let mut scenario = Scenario::nominal("same-seed-shaped", 7, 70_000);
    scenario.creations.push(Creation {
        at: 20_750,
        node: 1,
        assignee: entity_of(4),
        size: 100,
        lifetime: 60_000,
        work: None,
        cancel_after: None,
    });
    let (first, a) = play_alone(&scenario, "nominal", &profile)?;
    let (second, b) = play_alone(&scenario, "nominal", &profile)?;
    assert_eq!(first.table(), second.table());
    same(&scenario, &a, &b)?;
    assert!(
        a.records
            .iter()
            .any(|r| r.to_string().contains("mark-stall")),
        "the stall at 40 s was played"
    );
    Ok(())
}

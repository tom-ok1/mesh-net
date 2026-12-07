//! What only the test target needs of the in-process run, kept out of
//! coordination-ddil, which a node process uses as well: reading a transcript back,
//! comparing two runs of one seed, and where the reports go, which only an
//! integration test knows (`CARGO_TARGET_TMPDIR`).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use coordination_ddil::checkers::Verdict;
use coordination_ddil::report::Report;
use coordination_ddil::transcript::{Answer, Call, Mark, Millis, Op, ParseError, Transcript, What};

/// The environment variable that asks the tests to write their reports, which
/// `cargo xtask ddil` sets.
pub(crate) const WRITE_REPORTS: &str = "MESH_DDIL_REPORT";

/// The target directory of the build: the parent of the one Cargo gives
/// integration tests for their own files.
pub(crate) fn target_dir() -> PathBuf {
    let tmp = Path::new(env!("CARGO_TARGET_TMPDIR"));
    tmp.parent().unwrap_or(tmp).to_path_buf()
}

/// Where the in-process run writes its reports: `target/verify/ddil`.
pub(crate) fn verify_dir() -> PathBuf {
    target_dir().join("verify").join("ddil")
}

/// Writes the report's transcript and table under [`verify_dir`] when
/// [`WRITE_REPORTS`] is set, and returns the path of the table.
pub(crate) fn write_if_asked(
    report: &Report,
    transcript: &Transcript,
) -> std::io::Result<Option<PathBuf>> {
    if std::env::var_os(WRITE_REPORTS).is_none() {
        return Ok(None);
    }
    report.write_in(&verify_dir(), transcript).map(Some)
}

/// The verdict of `row` in `report`.
pub(crate) fn verdict<'a>(report: &'a Report, row: &str) -> Option<&'a Verdict> {
    report.rows.iter().find(|(r, _)| *r == row).map(|(_, v)| v)
}

/// The rows of `report` judged unmet, each with why, in one text that names the
/// scenario, the profile and the seed that reproduce them; `None` when there is none.
pub(crate) fn unmet(report: &Report) -> Option<String> {
    let unmet: Vec<String> = report
        .rows
        .iter()
        .filter_map(|(row, v)| match v {
            Verdict::Unmet { why } => Some(format!("{row}: {why}")),
            _ => None,
        })
        .collect();
    (!unmet.is_empty()).then(|| format!("{}\n{}", report.reproduce(), unmet.join("\n")))
}

/// Reads the lines of a transcript back; empty lines are skipped.
pub(crate) fn parse(lines: &str) -> Result<Transcript, ParseError> {
    let records = lines
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(str::parse)
        .collect::<Result<_, _>>()?;
    Ok(Transcript { records })
}

/// The transcript with what the run draws outside the scenario's seed taken out,
/// so two runs of one seed compare line by line: each task id becomes its number
/// in order of first appearance, and each version becomes the owner's run times
/// 10^9 plus its place after the first version that run published. Records of one
/// time and node are put in the order of their lines.
pub(crate) fn normalized(transcript: &Transcript) -> Transcript {
    let mut bases: BTreeMap<usize, Vec<u64>> = BTreeMap::new();
    for record in &transcript.records {
        if let What::Call(Call {
            op: Op::Publish,
            result:
                Ok(Answer {
                    version: Some(version),
                    ..
                }),
            ..
        }) = &record.what
        {
            let runs = bases.entry(record.node).or_default();
            let run = run_of(transcript, record.node, record.at);
            while runs.len() <= run {
                runs.push(*version);
            }
        }
    }
    let version = |owner: usize, v: u64| -> u64 {
        let runs = bases.get(&owner).map(Vec::as_slice).unwrap_or_default();
        let run = runs.iter().rposition(|&base| base <= v);
        match run {
            Some(run) => {
                let base = runs.get(run).copied().unwrap_or_default();
                u64::try_from(run).unwrap_or(u64::MAX) * 1_000_000_000 + (v - base)
            }
            None => v,
        }
    };
    let mut tasks: BTreeMap<String, String> = BTreeMap::new();
    let mut rename = |task: &mut String| {
        let next = tasks.len();
        let name = tasks
            .entry(task.clone())
            .or_insert_with(|| format!("t{next}"));
        task.clone_from(name);
    };
    let mut records = transcript.records.clone();
    for record in &mut records {
        match &mut record.what {
            What::EntityChanged(held) | What::SampledEntity(held) => {
                held.version = version(held.owner, held.version);
            }
            What::Task(_, task) | What::SampledTask(task) => rename(&mut task.task),
            What::Call(call) => {
                if matches!(call.op, Op::Update | Op::Cancel) {
                    rename(&mut call.target);
                }
                if let Ok(answer) = &mut call.result {
                    if let Some(task) = &mut answer.task {
                        rename(&mut task.task);
                    }
                    if let Some(v) = &mut answer.version {
                        *v = version(record.node, *v);
                    }
                }
            }
            _ => {}
        }
    }
    records.sort_by_cached_key(|r| (r.at, r.node, r.to_string()));
    Transcript { records }
}

/// Which run of `node` was up at `at`: the number of its starts before it, less one.
pub(crate) fn run_of(transcript: &Transcript, node: usize, at: Millis) -> usize {
    transcript
        .records
        .iter()
        .filter(|r| {
            r.node == node && r.at <= at && matches!(r.what, What::Mark(Mark::Start { .. }))
        })
        .count()
        .saturating_sub(1)
}

#[test]
fn normalizing_takes_out_task_ids_and_wall_clock_versions() -> Result<(), ParseError> {
    let run = |base: u64, task: &str| {
        parse(&format!(
            "0 n0 mark-start run=0 id=aa
0 n1 mark-start run=0 id=bb
1 n0 call op=publish target=ddil/e0 lifetime=10 result=ok version={base}
2 n1 entity-changed id=ddil/e0 owner=n0 version={} live=1
3 n1 call op=create target=ddil/e0 lifetime=10 result=ok task={task} author=n1 owner=n0 assignee=ddil/e0 state=pending lost=0 cancel=0 detail=-
4 n0 task-offered task={task} author=n1 owner=n0 assignee=ddil/e0 state=pending lost=0 cancel=0 detail=-
5 n0 mark-start run=1 id=aa
6 n0 call op=publish target=ddil/e0 lifetime=10 result=ok version={}
7 n1 entity id=ddil/e0 owner=n0 version={} live=1",
            base + 1,
            base + 5_000,
            base + 5_002
        ))
    };
    let one = normalized(&run(1_000_000, "aa11")?);
    let two = normalized(&run(9_000_000, "bb22")?);
    assert_eq!(one.lines(), two.lines());
    assert!(one.lines().iter().any(|l| l.contains("version=1000000002")));
    assert!(one.lines().iter().any(|l| l.contains("task=t0")));
    Ok(())
}

#[test]
fn a_report_writes_its_table_and_transcript_inside_the_directory() -> Result<(), String> {
    use coordination_ddil::scenario::{Profile, Scenario};
    let scenario = Scenario::nominal("../up/and away", 3, 1_000);
    let mut profile = Profile::clear();
    profile.name = "..".into();
    let transcript =
        parse("0 n0 mark-start run=0 id=aa\n0 n0 note hello").map_err(|e| e.to_string())?;
    let report = Report::judge(&scenario, &profile, &transcript);
    assert_eq!(unmet(&report), None);
    assert_eq!(verdict(&report, "L1"), Some(&Verdict::NotExercised));
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("ddil-report-test");
    let table = report
        .write_in(&dir, &transcript)
        .map_err(|e| e.to_string())?;
    assert!(table.starts_with(&dir));
    assert_eq!(
        table.file_name().and_then(|n| n.to_str()),
        Some(".._up_and_away-3.table")
    );
    let written =
        std::fs::read_to_string(table.with_extension("transcript")).map_err(|e| e.to_string())?;
    assert_eq!(parse(&written).map_err(|e| e.to_string())?, transcript);
    assert!(
        std::fs::read_to_string(&table)
            .map_err(|e| e.to_string())?
            .contains("| L1 | not exercised |")
    );
    assert!(target_dir().join("tmp").is_dir());
    Ok(())
}

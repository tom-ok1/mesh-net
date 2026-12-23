//! The matrix of the in-process run: every
//! profile of [`PROFILES`] with every scenario of [`SCENARIOS`], over the seeds
//! [`SEEDS`] asks for, compared with the expectations; and a sweep of contact
//! lengths that measures V1.
//!
//! A cell is one profile and one scenario over every seed. It plays each seed,
//! judges it, writes its files when [`WRITE_REPORTS`] is set (each transcript and
//! table, and `<profile>/<scenario>.cell`, the verdicts and measures of every seed),
//! and fails when a verdict is one that the expectation of the whole matrix does not
//! admit ([`Expectations::admits_part`]). [`Table::read`] folds every cell file
//! under `target/verify/ddil/` into one table of row by profile, the worst verdict
//! over scenarios and seeds and each measure's spread, which compares equal to the
//! expectations or fails ([`Table::differences`]).
//!
//! [`PART`] is the part of the matrix that `cargo xtask check` plays: one scenario
//! and one seed for each condition. `cargo xtask ddil` plays every cell with
//! [`SEEDS`] set and then reads the table.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use coordination_ddil::checkers::{BOUND_ROWS, MEASURES, ROWS, SHAPED_ROWS, Verdict};
use coordination_ddil::expectations::{Expectations, Expected, FILE, NETNS, word};
use coordination_ddil::player::Player;
use coordination_ddil::profiles::{MISSING, PROFILES, condition, intermittent, named};
use coordination_ddil::report::Report;
use coordination_ddil::scenario::{FAULT_AT, Profile, Scenario};
use coordination_ddil::scenarios::{self, SCENARIOS};
use coordination_ddil::transcript::{Answer, Call, Millis, Op, Transcript, What};

use super::testing::{WRITE_REPORTS, verify_dir, write_if_asked};

/// The environment variable that sets how many seeds every cell plays, from 1; one
/// when it is not set.
pub(crate) const SEEDS: &str = "MESH_DDIL_SEEDS";

/// How many seeds the expectations of [`FILE`] are the fold of, the seeds of
/// `cargo xtask ddil`. A table of fewer seeds is a part of that matrix and is
/// compared as one ([`Expectations::admits_part`]); a table of as many or more is
/// compared exactly, so a row a further seed breaks is a finding.
pub(crate) const EXPECTED_SEEDS: usize = 3;

/// The cells of `cargo xtask check`, profile and scenario: the control and one
/// profile of each condition, under the nominal load.
pub(crate) const PART: [(&str, &str); 5] = [
    ("clear", "nominal"),
    ("limited-9k6", "nominal"),
    ("disrupted-1s", "nominal"),
    ("intermittent-5-30", "nominal"),
    ("denied-120s", "nominal"),
];

/// The contact lengths the V1 sweep plays, each at the start of every
/// [`SWEEP_PERIOD`].
pub(crate) const SWEEP: [Millis; 6] = [2_000, 5_000, 10_000, 15_000, 20_000, 30_000];

pub(crate) const SWEEP_PERIOD: Millis = 60_000;

/// The contact the bound of V1 states on clear links: every seed of
/// the sweep at this contact carries a task from creation to its first Status, and
/// misses none.
pub(crate) const V1_CONTACT: Millis = 5_000;

/// How long a run of the sweep lasts: five periods.
pub(crate) const SWEEP_DURATION: Millis = 5 * SWEEP_PERIOD;

/// The seeds every cell plays: 1 to the number [`SEEDS`] gives, or 1 alone.
pub(crate) fn seeds() -> Result<Vec<u64>, String> {
    let count = match std::env::var(SEEDS) {
        Err(std::env::VarError::NotPresent) => 1,
        Err(e) => return Err(format!("{SEEDS}: {e}")),
        Ok(text) => text
            .trim()
            .parse::<u64>()
            .ok()
            .filter(|&n| n > 0)
            .ok_or_else(|| format!("{SEEDS}={text} is not a number of seeds from 1"))?,
    };
    Ok((1..=count).collect())
}

/// Plays `scenario` under the load `load` on `profile`: the transcript, with the
/// condition first, and its report, whose files are written when asked.
pub(crate) async fn play(
    scenario: &Scenario,
    load: &str,
    profile: &Profile,
) -> Result<(Report, Transcript), String> {
    let reproduce = || {
        format!(
            "scenario {} on profile {} with seed {}",
            scenario.name, profile.name, scenario.seed
        )
    };
    let mut transcript = super::radio::in_process()
        .play(scenario, profile)
        .await
        .map_err(|e| format!("{}: {e}", reproduce()))?;
    transcript
        .records
        .insert(0, condition(scenario, profile, load));
    let report = Report::judge(scenario, profile, &transcript);
    write_if_asked(&report, &transcript)
        .map_err(|e| format!("{}: cannot write the report: {e}", reproduce()))?;
    Ok((report, transcript))
}

/// Plays as [`play`] does, alone on a runtime of its own under paused time, so a run
/// depends on its seed only: the tokio timer wheel orders timers due in one
/// millisecond by where they fell from the runtime's start, and so two runs of one
/// seed on one runtime, one after the other, can differ.
pub(crate) fn play_alone(
    scenario: &Scenario,
    load: &str,
    profile: &Profile,
) -> Result<(Report, Transcript), String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .map_err(|e| format!("no runtime: {e}"))?
        .block_on(play(scenario, load, profile))
}

/// The lines of a cell file for one seed's report.
pub(crate) fn cell_lines(report: &Report) -> Vec<String> {
    let mut lines = Vec::new();
    for (row, verdict) in &report.rows {
        let mut line = format!(
            "{} {} row {row} {}",
            report.scenario,
            report.seed,
            word(verdict)
        );
        if let Verdict::Unmet { why } = verdict {
            line.push(' ');
            line.push_str(&why.replace('\n', " "));
        }
        lines.push(line);
    }
    for (row, measure) in &report.measures {
        lines.push(format!(
            "{} {} measure {row} {}",
            report.scenario,
            report.seed,
            measure.map_or("-".to_owned(), |ms| ms.to_string())
        ));
    }
    lines
}

fn write_cell(
    profile: &str,
    scenario: &str,
    reports: &[Report],
    extra: &[String],
) -> Result<(), String> {
    if std::env::var_os(WRITE_REPORTS).is_none() {
        return Ok(());
    }
    let dir = verify_dir().join(profile);
    std::fs::create_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    let mut text = reports
        .iter()
        .flat_map(cell_lines)
        .chain(extra.iter().cloned())
        .collect::<Vec<_>>()
        .join("\n");
    text.push('\n');
    let file = dir.join(format!("{scenario}.cell"));
    std::fs::write(&file, text).map_err(|e| format!("{}: {e}", file.display()))
}

/// Plays the cell of `profile` and `scenario` over every seed, writes its files when
/// asked, and fails on a verdict the expectations do not admit for a part of the
/// matrix, naming the scenario, the profile and the seed.
pub(crate) fn play_cell(profile: &str, kind: &str) -> Result<(), String> {
    let expectations = Expectations::load()?;
    let profile = named(profile).ok_or_else(|| format!("no profile `{profile}`"))?;
    let mut reports = Vec::new();
    for seed in seeds()? {
        let (scenario, load) = scenarios::named(kind, &profile, seed)
            .ok_or_else(|| format!("no scenario `{kind}`"))?;
        let (report, _) = play_alone(&scenario, load, &profile)?;
        reports.push(report);
    }
    write_cell(&profile.name, kind, &reports, &[])?;
    let differences: Vec<String> = reports
        .iter()
        .flat_map(|report| expectations.differences(report))
        .collect();
    if differences.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "{} verdicts differ from {FILE}:\n{}",
            differences.len(),
            differences.join("\n")
        ))
    }
}

/// The profile of the sweep whose contact lasts `up` in every [`SWEEP_PERIOD`].
pub(crate) fn sweep_profile(up: Millis) -> Profile {
    intermittent(
        &format!("intermittent-{}-{}", up / 1_000, SWEEP_PERIOD / 1_000),
        up,
        SWEEP_PERIOD,
    )
}

/// How `verdict`, the fold of every scenario and seed of `profile`, differs from the
/// expectation of `row`, either way, or `None` when it is the one expected.
pub(crate) fn differs(
    expectations: &Expectations,
    profile: &str,
    row: &str,
    verdict: &Verdict,
) -> Option<String> {
    let Some(expected) = expectations.get(profile, row) else {
        return Some(format!(
            "{profile} {row}: {} and {FILE} expects nothing: add a line",
            word(verdict)
        ));
    };
    (expected.word() != word(verdict)).then(|| {
        format!(
            "{profile} {row}: expected {}, was {}{}",
            expected.describe(),
            word(verdict),
            match verdict {
                Verdict::Unmet { why } => format!(": {why}"),
                _ => String::new(),
            }
        )
    })
}

/// Plays the nominal load on the sweep's profile of contact `up` over every seed,
/// and writes its cell when asked, with how many tasks each seed carried within one
/// contact and how many it missed ([`sweep_carried`]). Its rows are judged but not
/// compared: the sweep is there for V1.
pub(crate) fn play_sweep(up: Millis) -> Result<(), String> {
    let profile = sweep_profile(up);
    let mut reports = Vec::new();
    let mut extra = Vec::new();
    for seed in seeds()? {
        let scenario = Scenario::nominal("nominal", seed, SWEEP_DURATION);
        let (report, transcript) = play_alone(&scenario, "nominal", &profile)?;
        let (carried, missed) = sweep_carried(&transcript, up, SWEEP_PERIOD, SWEEP_DURATION);
        extra.push(format!("nominal {seed} measure V1-carried {carried}"));
        extra.push(format!("nominal {seed} measure V1-missed {missed}"));
        reports.push(report);
    }
    write_cell(&profile.name, "nominal", &reports, &extra)
}

/// Of the tasks created out of contact on a run whose links are in range for `up`
/// at the start of every `period`, and whose next contact starts inside their
/// lifetime and ends inside the run: how many the author saw RUNNING or DONE before
/// that contact ended, and how many it did not.
pub(crate) fn sweep_carried(
    transcript: &Transcript,
    up: Millis,
    period: Millis,
    duration: Millis,
) -> (u64, u64) {
    let (mut carried, mut missed) = (0, 0);
    for record in &transcript.records {
        let What::Call(Call {
            op: Op::Create,
            started,
            lifetime,
            result: Ok(Answer {
                task: Some(task), ..
            }),
            ..
        }) = &record.what
        else {
            continue;
        };
        let created = started.unwrap_or(record.at);
        if period == 0 || created % period < up {
            continue;
        }
        let contact = (created / period + 1) * period;
        let ends = contact + up + FAULT_AT;
        if ends > duration || contact > created + lifetime.unwrap_or(0) {
            continue;
        }
        let ran = transcript.records.iter().any(|r| {
            r.node == record.node
                && r.at <= ends
                && match &r.what {
                    What::Task(_, rec) | What::SampledTask(rec) => {
                        rec.task == task.task && rec.state.rank() >= 1
                    }
                    _ => false,
                }
        });
        if ran {
            carried += 1;
        } else {
            missed += 1;
        }
    }
    (carried, missed)
}

/// Every row a report judges, in the order of the table.
pub(crate) fn rows() -> Vec<&'static str> {
    ROWS.iter()
        .chain(SHAPED_ROWS.iter())
        .chain(BOUND_ROWS.iter())
        .map(|&(row, _)| row)
        .collect()
}

/// One profile's column: the worst verdict of each row over every scenario and seed,
/// with the run that gave it, and every value of each measure.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Column {
    pub(crate) verdicts: BTreeMap<String, (Verdict, String)>,
    pub(crate) measures: BTreeMap<String, Vec<Millis>>,
    /// The runs folded in, as scenario and seed.
    pub(crate) runs: Vec<(String, u64)>,
    /// How many runs broke each row.
    pub(crate) unmet_runs: BTreeMap<String, usize>,
}

fn rank(verdict: &Verdict) -> u8 {
    match verdict {
        Verdict::NotExercised => 0,
        Verdict::Met => 1,
        Verdict::Unmet { .. } => 2,
    }
}

impl Column {
    /// Folds the line of a cell file in.
    fn fold_line(&mut self, line: &str) -> Result<(), String> {
        let mut fields = line.splitn(6, ' ');
        let mut next = || fields.next().unwrap_or_default();
        let (scenario, seed, what, row, value) = (next(), next(), next(), next(), next());
        let why = next();
        let seed: u64 = seed
            .parse()
            .map_err(|_| format!("`{line}`: `{seed}` is not a seed"))?;
        let run = (scenario.to_owned(), seed);
        if !self.runs.contains(&run) {
            self.runs.push(run);
        }
        match what {
            "row" => {
                let verdict = match value {
                    "met" => Verdict::Met,
                    "not-exercised" => Verdict::NotExercised,
                    "unmet" => Verdict::Unmet { why: why.into() },
                    other => return Err(format!("`{line}`: `{other}` is not a verdict")),
                };
                if rank(&verdict) == 2 {
                    *self.unmet_runs.entry(row.into()).or_default() += 1;
                }
                let worse = self
                    .verdicts
                    .get(row)
                    .is_none_or(|(held, _)| rank(&verdict) > rank(held));
                if worse {
                    self.verdicts
                        .insert(row.into(), (verdict, format!("{scenario} seed {seed}")));
                }
            }
            "measure" => {
                let values = self.measures.entry(row.into()).or_default();
                if value != "-" {
                    values.push(
                        value
                            .parse()
                            .map_err(|_| format!("`{line}`: `{value}` is not a measure"))?,
                    );
                }
            }
            other => return Err(format!("`{line}`: `{other}` is neither row nor measure")),
        }
        Ok(())
    }

    /// The worst verdict of `row`, not exercised when no run judged it.
    pub(crate) fn verdict(&self, row: &str) -> Verdict {
        self.verdicts
            .get(row)
            .map_or(Verdict::NotExercised, |(v, _)| v.clone())
    }
}

/// Min, median and max of `values`, or `None` for none.
pub(crate) fn spread(values: &[Millis]) -> Option<(Millis, Millis, Millis)> {
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let min = *sorted.first()?;
    let max = *sorted.last()?;
    let median = *sorted.get(sorted.len() / 2)?;
    Some((min, median, max))
}

/// The matrix as folded from the cell files.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Table {
    pub(crate) columns: BTreeMap<String, Column>,
}

impl Table {
    /// Folds every cell file under `dir`, one directory per profile.
    pub(crate) fn read(dir: &Path) -> Result<Self, String> {
        let mut table = Self::default();
        let entries = std::fs::read_dir(dir).map_err(|e| {
            format!(
                "{}: {e}: play the matrix first (`cargo xtask ddil`)",
                dir.display()
            )
        })?;
        let mut cells: Vec<(String, PathBuf)> = Vec::new();
        for entry in entries.flatten() {
            let profile = entry.file_name().to_string_lossy().into_owned();
            for file in std::fs::read_dir(entry.path())
                .into_iter()
                .flatten()
                .flatten()
            {
                let path = file.path();
                if path.extension().is_some_and(|e| e == "cell") {
                    cells.push((profile.clone(), path));
                }
            }
        }
        cells.sort();
        let order = |path: &Path| {
            let stem = path.file_stem().map(|s| s.to_string_lossy().into_owned());
            SCENARIOS
                .iter()
                .position(|s| Some(*s) == stem.as_deref())
                .unwrap_or(SCENARIOS.len())
        };
        cells.sort_by_key(|(profile, path)| (profile.clone(), order(path)));
        for (profile, path) in cells {
            let text =
                std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
            let column = table.columns.entry(profile).or_default();
            for line in text.lines().filter(|l| !l.trim().is_empty()) {
                column
                    .fold_line(line)
                    .map_err(|e| format!("{}: {e}", path.display()))?;
            }
        }
        Ok(table)
    }

    /// Every way the table differs from `expectations`, either way, for every row of
    /// every profile of [`PROFILES`]; a profile not played differs in every row. A
    /// cell of the matrix or a contact of the sweep that was not played is a
    /// difference too, so a cell whose file is missing cannot leave the table green.
    pub(crate) fn differences(&self, expectations: &Expectations) -> Vec<String> {
        let mut differences = Vec::new();
        for profile in PROFILES {
            let Some(column) = self.columns.get(profile) else {
                differences.push(format!("{profile}: not played"));
                continue;
            };
            for kind in SCENARIOS {
                if !column.runs.iter().any(|(s, _)| s == kind) {
                    differences.push(format!("{profile}: scenario {kind} not played"));
                }
            }
            for row in rows() {
                if let Some(d) = self.compare(expectations, profile, row, &column.verdict(row)) {
                    differences.push(d);
                }
            }
        }
        for up in SWEEP {
            let profile = sweep_profile(up).name;
            if !self.columns.contains_key(&profile) {
                differences.push(format!("{profile}: the V1 sweep not played"));
            }
        }
        let sweep = sweep_profile(V1_CONTACT).name;
        if let Some(verdict) = self.sweep_v1() {
            differences.extend(self.compare(expectations, &sweep, "V1", &verdict));
        }
        for (profile, row) in expectations.by.keys() {
            let known = (PROFILES.contains(&profile.as_str()) && rows().contains(&row.as_str()))
                || (*profile == sweep && row == "V1")
                || profile.starts_with(NETNS);
            if !known {
                differences.push(format!(
                    "{profile} {row}: in {FILE}, and no such profile or row"
                ));
            }
        }
        differences
    }

    /// Whether the contact of [`V1_CONTACT`] works in the sweep: met when every seed
    /// carried a task within one contact and missed none, unmet with the counts when
    /// not; `None` when that contact was not played.
    pub(crate) fn sweep_v1(&self) -> Option<Verdict> {
        let column = self.columns.get(&sweep_profile(V1_CONTACT).name)?;
        let count = |name: &str| column.measures.get(name).cloned().unwrap_or_default();
        let (carried, missed) = (count("V1-carried"), count("V1-missed"));
        let runs = column.runs.len();
        let works = runs > 0
            && carried.len() == runs
            && missed.len() == runs
            && carried.iter().all(|&c| c > 0)
            && missed.iter().all(|&m| m == 0);
        Some(if works {
            Verdict::Met
        } else {
            Verdict::Unmet {
                why: format!(
                    "a contact of {} s in every {} s carried {} tasks and missed {} over {runs} runs",
                    V1_CONTACT / 1_000,
                    SWEEP_PERIOD / 1_000,
                    carried.iter().sum::<u64>(),
                    missed.iter().sum::<u64>()
                ),
            }
        })
    }

    /// How many seeds the table holds: the most any profile of [`PROFILES`] played.
    pub(crate) fn seed_count(&self) -> usize {
        self.columns
            .iter()
            .filter(|(p, _)| PROFILES.contains(&p.as_str()))
            .map(|(_, c)| {
                let mut seeds: Vec<u64> = c.runs.iter().map(|&(_, s)| s).collect();
                seeds.sort_unstable();
                seeds.dedup();
                seeds.len()
            })
            .max()
            .unwrap_or(0)
    }

    /// Whether the table is compared with the expectations as a part of the matrix
    /// they are for: it holds fewer than [`EXPECTED_SEEDS`] seeds.
    pub(crate) fn is_part(&self) -> bool {
        self.seed_count() < EXPECTED_SEEDS
    }

    /// How the folded `verdict` of `row` on `profile` differs from its expectation:
    /// exactly ([`differs`]) for a whole table, as a part
    /// ([`Expectations::admits_part`]) for one of fewer seeds.
    fn compare(
        &self,
        expectations: &Expectations,
        profile: &str,
        row: &str,
        verdict: &Verdict,
    ) -> Option<String> {
        if self.is_part() {
            expectations.admits_part(profile, row, verdict)
        } else {
            differs(expectations, profile, row, verdict)
        }
    }

    /// The expectations this table would meet, as the lines of [`FILE`]: what an
    /// edit of the file starts from once a difference is understood.
    pub(crate) fn proposed(&self, expectations: &Expectations) -> String {
        let mut text = String::new();
        for profile in PROFILES {
            let Some(column) = self.columns.get(profile) else {
                continue;
            };
            for row in rows() {
                let verdict = column.verdict(row);
                let kept = expectations
                    .get(profile, row)
                    .filter(|e| word(&verdict) == e.word());
                let line = match (&verdict, kept) {
                    (_, Some(Expected::Unmet { seen })) => {
                        format!("{profile} {row} unmet {seen}")
                    }
                    (Verdict::Unmet { why }, _) => {
                        let at = column
                            .verdicts
                            .get(row)
                            .map(|(_, at)| at.as_str())
                            .unwrap_or_default();
                        format!("{profile} {row} unmet {at}: {why}")
                    }
                    (verdict, _) => format!("{profile} {row} {}", word(verdict)),
                };
                let _ = writeln!(text, "{line}");
            }
            text.push('\n');
        }
        if let Some(verdict) = self.sweep_v1() {
            let _ = writeln!(
                text,
                "{} V1 {}",
                sweep_profile(V1_CONTACT).name,
                word(&verdict)
            );
        }
        text
    }

    /// The title, the seeds and scenarios, and how the table is compared.
    fn render_head(&self) -> String {
        let mut text = String::from("# The in-process run, row by profile\n\n");
        let seeds: Vec<u64> = self
            .columns
            .values()
            .flat_map(|c| c.runs.iter().map(|&(_, s)| s))
            .collect();
        let _ = writeln!(
            text,
            "Seeds 1 to {}; scenarios {}. A verdict is the worst over every scenario and seed: \
             unmet, else met, else not exercised (`-`). Transcripts: \
             `target/verify/ddil/<profile>/<scenario>-<seed>.transcript`.\n",
            seeds.iter().max().copied().unwrap_or(0),
            SCENARIOS.join(", ")
        );
        if self.is_part() {
            let _ = writeln!(
                text,
                "{} seeds: compared as a part of the {EXPECTED_SEEDS}-seed matrix: a row expected \
                 met may be met or not exercised, one expected not exercised only not exercised, \
                 one expected unmet anything.\n",
                self.seed_count()
            );
        }
        text
    }

    /// The table of row by profile, the measures, every unmet row with the run that
    /// broke it, the V1 sweep and the differences from `expectations`.
    pub(crate) fn render(&self, expectations: &Expectations, differences: &[String]) -> String {
        let mut text = self.render_head();
        let played: Vec<&str> = PROFILES
            .iter()
            .copied()
            .filter(|p| self.columns.contains_key(*p))
            .collect();
        let _ = writeln!(text, "| row | {} |", played.join(" | "));
        let _ = writeln!(text, "|-----|{}", "------|".repeat(played.len()));
        for row in rows() {
            let cells: Vec<String> = played
                .iter()
                .map(|p| {
                    let column = self.columns.get(*p);
                    let verdict = column.map_or(Verdict::NotExercised, |c| c.verdict(row));
                    let cell = match verdict {
                        Verdict::Met => "met".to_owned(),
                        Verdict::NotExercised => "-".to_owned(),
                        Verdict::Unmet { .. } => format!(
                            "**unmet** {}/{}",
                            column
                                .and_then(|c| c.unmet_runs.get(row))
                                .copied()
                                .unwrap_or(0),
                            column.map_or(0, |c| c.runs.len())
                        ),
                    };
                    let flag = match self.compare(expectations, p, row, &verdict) {
                        Some(_) => " (!)",
                        None => "",
                    };
                    format!("{cell}{flag}")
                })
                .collect();
            let _ = writeln!(text, "| {row} | {} |", cells.join(" | "));
        }
        let _ = writeln!(
            text,
            "\n`unmet k/n`: k of the profile's n runs broke the row. `(!)`: differs from `{FILE}`.\n\n\
             ## Measures, ms (N6 in KiB): min / median / max (runs with an instance)\n"
        );
        let _ = writeln!(text, "| measure | {} |", played.join(" | "));
        let _ = writeln!(text, "|-----|{}", "------|".repeat(played.len()));
        for (measure, _) in MEASURES {
            let cells: Vec<String> = played
                .iter()
                .map(|p| {
                    let values = self
                        .columns
                        .get(*p)
                        .and_then(|c| c.measures.get(measure))
                        .cloned()
                        .unwrap_or_default();
                    spread(&values).map_or("-".to_owned(), |(min, median, max)| {
                        format!("{min} / {median} / {max} ({})", values.len())
                    })
                })
                .collect();
            let _ = writeln!(text, "| {measure} | {} |", cells.join(" | "));
        }
        let _ = writeln!(text, "\n## Unmet rows, the first run that broke each\n");
        for p in &played {
            let Some(column) = self.columns.get(*p) else {
                continue;
            };
            for row in rows() {
                if let Some((Verdict::Unmet { why }, at)) = column.verdicts.get(row) {
                    let _ = writeln!(text, "- {p} {row} ({at}): {why}");
                }
            }
        }
        text.push_str(&self.render_sweep());
        let _ = writeln!(
            text,
            "\n## Not played\n\n{}: the radio cannot give a pair that hears each other's \
             beacons and cannot open a channel.",
            MISSING.join(", ")
        );
        let _ = writeln!(text, "\n## Differences from `{FILE}`\n");
        if differences.is_empty() {
            text.push_str("None.\n");
        }
        for d in differences {
            let _ = writeln!(text, "- {d}");
        }
        text
    }

    /// The V1 sweep: for each contact length, V1 over the seeds, and whether every
    /// seed carried every task it measured from creation to its first Status within
    /// one contact.
    fn render_sweep(&self) -> String {
        let mut text = format!(
            "\n## V1: the shortest contact that carries a task from creation to its first Status\n\n\
             Five nodes in a line under the nominal load for {} s, every link in range for the \
             first part of every {} s. A task created out of contact is carried when its author \
             sees it RUNNING or DONE before the next contact ends, and missed when not. V1 is \
             the time from the contact to that first sight, the worst of each run. A contact \
             works when every seed carried at least one task and missed none.\n\n\
             | contact | carried | missed | V1 min / median / max (runs) | works |\n\
             |-----|-----|-----|-----|-----|\n",
            SWEEP_DURATION / 1_000,
            SWEEP_PERIOD / 1_000
        );
        let mut shortest = None;
        for up in SWEEP {
            let profile = sweep_profile(up);
            let Some(column) = self.columns.get(&profile.name) else {
                let _ = writeln!(text, "| {} s | not played | | | |", up / 1_000);
                continue;
            };
            let values = column.measures.get("V1").cloned().unwrap_or_default();
            let count = |name: &str| column.measures.get(name).cloned().unwrap_or_default();
            let (carried, missed) = (count("V1-carried"), count("V1-missed"));
            let runs = column.runs.len();
            let works = runs > 0
                && carried.len() == runs
                && missed.len() == runs
                && carried.iter().all(|&c| c > 0)
                && missed.iter().all(|&m| m == 0);
            if works && shortest.is_none() {
                shortest = Some(up);
            }
            let _ = writeln!(
                text,
                "| {} s | {} | {} | {} | {} |",
                up / 1_000,
                carried.iter().sum::<u64>(),
                missed.iter().sum::<u64>(),
                spread(&values).map_or("-".to_owned(), |(min, median, max)| format!(
                    "{min} / {median} / {max} ({})",
                    values.len()
                )),
                if works { "yes" } else { "no" }
            );
        }
        let _ = writeln!(
            text,
            "\nShortest contact that works: {}.",
            shortest.map_or("none of those played".to_owned(), |up| format!(
                "{} s",
                up / 1_000
            ))
        );
        text
    }

    /// Writes `table.md` and `expectations.proposed.txt` beside the cells, and
    /// returns the path of the table.
    pub(crate) fn write(
        &self,
        expectations: &Expectations,
        differences: &[String],
    ) -> Result<PathBuf, String> {
        let dir = verify_dir();
        let table = dir.join("table.md");
        std::fs::write(&table, self.render(expectations, differences))
            .map_err(|e| format!("{}: {e}", table.display()))?;
        let proposed = dir.join("expectations.proposed.txt");
        std::fs::write(&proposed, self.proposed(expectations))
            .map_err(|e| format!("{}: {e}", proposed.display()))?;
        Ok(table)
    }
}

/// Reads the table of the cells written last, writes it, and fails on every
/// difference from the expectations.
pub(crate) fn the_table() -> Result<PathBuf, String> {
    let expectations = Expectations::load()?;
    let table = Table::read(&verify_dir())?;
    let differences = table.differences(&expectations);
    let path = table.write(&expectations, &differences)?;
    if differences.is_empty() {
        Ok(path)
    } else {
        Err(format!(
            "{} differences from {FILE} (table: {}):\n{}",
            differences.len(),
            path.display(),
            differences.join("\n")
        ))
    }
}

#[test]
fn a_table_folds_the_worst_verdict_and_every_measure_of_its_cells() -> Result<(), String> {
    let mut column = Column::default();
    for line in [
        "nominal 1 row L1 met",
        "nominal 2 row L1 unmet n1 did not list n2 adjacent",
        "light 1 row L1 met",
        "nominal 1 row E6 not-exercised",
        "nominal 1 measure L2 1200",
        "nominal 2 measure L2 800",
        "light 1 measure L2 -",
    ] {
        column.fold_line(line)?;
    }
    assert_eq!(
        column.verdict("L1"),
        Verdict::Unmet {
            why: "n1 did not list n2 adjacent".into()
        }
    );
    assert_eq!(
        column.verdicts.get("L1").map(|(_, at)| at.as_str()),
        Some("nominal seed 2")
    );
    assert_eq!(column.verdict("E6"), Verdict::NotExercised);
    assert_eq!(column.verdict("T1"), Verdict::NotExercised);
    assert_eq!(column.runs.len(), 3);
    assert_eq!(
        spread(column.measures.get("L2").map_or(&[][..], Vec::as_slice)),
        Some((800, 1_200, 1_200))
    );
    assert!(column.fold_line("nominal x row L1 met").is_err());
    assert!(column.fold_line("nominal 1 row L1 maybe").is_err());
    column.fold_line("nominal 3 row E6 not-exercised")?;
    let mut table = Table::default();
    table.columns.insert("clear".into(), column);
    assert_eq!(table.seed_count(), EXPECTED_SEEDS);
    assert!(!table.is_part());
    let expectations = Expectations::parse("clear L1 met\n")?;
    let differences = table.differences(&expectations);
    assert!(
        differences
            .iter()
            .any(|d| d.starts_with("clear L1: expected met, was unmet"))
    );
    assert!(differences.iter().any(|d| d == "limited-9k6: not played"));
    assert!(
        table
            .proposed(&expectations)
            .contains("clear L1 unmet nominal seed 2:")
    );
    assert!(
        table
            .render(&expectations, &differences)
            .contains("| L1 | **unmet** 1/4 (!) |")
    );
    Ok(())
}

#[test]
fn a_table_of_fewer_seeds_is_compared_as_a_part_of_the_matrix() -> Result<(), String> {
    let expectations = Expectations::parse("clear L1 met\nclear E6 not-exercised\n")?;
    let table_of = |lines: &[&str]| -> Result<Table, String> {
        let mut column = Column::default();
        for line in lines {
            column.fold_line(line)?;
        }
        let mut table = Table::default();
        table.columns.insert("clear".into(), column);
        Ok(table)
    };
    let clear_rows = |table: &Table| -> Vec<String> {
        table
            .differences(&expectations)
            .into_iter()
            .filter(|d| d.starts_with("clear L1") || d.starts_with("clear E6"))
            .collect()
    };
    let quiet = table_of(&[
        "nominal 1 row L1 not-exercised",
        "nominal 1 row E6 not-exercised",
    ])?;
    assert!(quiet.is_part());
    assert_eq!(clear_rows(&quiet), Vec::<String>::new());
    assert!(
        quiet
            .render(&expectations, &[])
            .contains("1 seeds: compared as a part of the 3-seed matrix")
    );
    let broken = table_of(&["nominal 1 row L1 unmet n1 lost n2", "nominal 1 row E6 met"])?;
    let differences = clear_rows(&broken);
    assert_eq!(differences.len(), 2, "{differences:?}");
    assert!(
        differences
            .iter()
            .any(|d| d.starts_with("clear L1: expected met over the matrix"))
    );
    let mut whole = quiet;
    for seed in 2..=3 {
        if let Some(column) = whole.columns.get_mut("clear") {
            column.fold_line(&format!("nominal {seed} row L1 not-exercised"))?;
        }
    }
    assert!(!whole.is_part());
    assert!(
        clear_rows(&whole)
            .iter()
            .any(|d| d.starts_with("clear L1: expected met, was not-exercised"))
    );
    Ok(())
}

#[test]
fn a_cell_whose_file_is_missing_is_a_difference_of_the_table() -> Result<(), String> {
    let expectations = Expectations::parse("")?;
    let mut cells: Vec<(String, &str)> = PROFILES
        .iter()
        .flat_map(|profile| SCENARIOS.iter().map(|&kind| ((*profile).to_owned(), kind)))
        .collect();
    cells.extend(SWEEP.iter().map(|&up| (sweep_profile(up).name, "nominal")));
    let differences_of = |cells: &[&(String, &str)]| -> Result<Vec<String>, String> {
        let mut table = Table::default();
        for (profile, kind) in cells {
            table
                .columns
                .entry(profile.clone())
                .or_default()
                .fold_line(&format!("{kind} 1 row L1 met"))?;
        }
        Ok(table.differences(&expectations))
    };
    let whole = differences_of(&cells.iter().collect::<Vec<_>>())?;
    for (missing, (profile, kind)) in cells.iter().enumerate() {
        let others: Vec<&(String, &str)> = cells
            .iter()
            .enumerate()
            .filter(|&(i, _)| i != missing)
            .map(|(_, cell)| cell)
            .collect();
        let found: Vec<String> = differences_of(&others)?
            .into_iter()
            .filter(|d| !whole.contains(d))
            .collect();
        assert!(
            !found.is_empty() && found.iter().all(|d| d.starts_with(&format!("{profile}:"))),
            "without {profile} {kind}: {found:?}"
        );
    }
    Ok(())
}

#[test]
fn the_sweep_names_the_shortest_contact_every_seed_carried_a_task_in() -> Result<(), String> {
    let mut table = Table::default();
    for (up, missed) in [(2_000, "1"), (5_000, "0"), (10_000, "0")] {
        let mut column = Column::default();
        for seed in 1..=2 {
            column.fold_line(&format!("nominal {seed} measure V1 1000"))?;
            column.fold_line(&format!("nominal {seed} measure V1-carried 2"))?;
            let missed = if seed == 1 { missed } else { "0" };
            column.fold_line(&format!("nominal {seed} measure V1-missed {missed}"))?;
        }
        table.columns.insert(sweep_profile(up).name, column);
    }
    let text = table.render_sweep();
    assert!(
        text.contains("| 2 s | 4 | 1 | 1000 / 1000 / 1000 (2) | no |"),
        "{text}"
    );
    assert!(
        text.contains("| 5 s | 4 | 0 | 1000 / 1000 / 1000 (2) | yes |"),
        "{text}"
    );
    assert!(text.contains("Shortest contact that works: 5 s."), "{text}");
    Ok(())
}

#[test]
fn a_sweep_run_counts_tasks_carried_and_missed_within_their_next_contact() -> Result<(), String> {
    let create = |at: Millis, task: &str| {
        format!(
            "{at} n0 call op=create target=ddil/e1 lifetime=60000 result=ok task={task} author=n0 owner=n1 assignee=ddil/e1 state=pending cancel=0 detail=-"
        )
    };
    let running = |at: Millis, task: &str| {
        format!(
            "{at} n0 task-changed task={task} author=n0 owner=n1 assignee=ddil/e1 state=running cancel=0 detail=00000001"
        )
    };
    let lines = [
        create(1_000, "aa"),
        create(20_000, "bb"),
        create(30_000, "cc"),
        running(61_000, "bb"),
        running(70_000, "cc"),
        create(250_000, "dd"),
    ];
    let transcript = super::testing::parse(&lines.join("\n")).map_err(|e| e.to_string())?;
    assert_eq!(sweep_carried(&transcript, 5_000, 60_000, 300_000), (1, 1));
    Ok(())
}

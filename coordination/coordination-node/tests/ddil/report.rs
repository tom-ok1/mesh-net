//! The verdicts and measures of one played scenario, and the files that keep them
//! under a directory the caller gives: `<dir>/<profile>/<scenario>-<seed>.transcript`,
//! the transcript's lines, and `.table`, a table of row by profile (docs/adr/0023,
//! The in-process run). The test target writes under `target/verify/ddil`, the netns
//! run under its `--report`.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use super::checkers::{BOUND_ROWS, MEASURES, ROWS, SHAPED_ROWS, Verdict};
use super::scenario::{Profile, Scenario};
use super::transcript::{Millis, Transcript};

/// What the checkers said of one transcript.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Report {
    pub(crate) scenario: String,
    pub(crate) profile: String,
    pub(crate) seed: u64,
    pub(crate) rows: Vec<(&'static str, Verdict)>,
    pub(crate) measures: Vec<(&'static str, Option<Millis>)>,
}

impl Report {
    /// Runs every checker and every measure on `transcript`.
    pub(crate) fn judge(scenario: &Scenario, profile: &Profile, transcript: &Transcript) -> Self {
        Self {
            scenario: scenario.name.clone(),
            profile: profile.name.clone(),
            seed: scenario.seed,
            rows: ROWS
                .iter()
                .chain(SHAPED_ROWS.iter())
                .chain(BOUND_ROWS.iter())
                .map(|&(row, check)| (row, check(transcript)))
                .collect(),
            measures: MEASURES
                .iter()
                .map(|&(row, measure)| (row, measure(transcript)))
                .collect(),
        }
    }

    /// The scenario, profile and seed of this run.
    pub(crate) fn reproduce(&self) -> String {
        format!(
            "scenario {} on profile {} with seed {}",
            self.scenario, self.profile, self.seed
        )
    }

    /// A table of row by profile, with this run's one profile.
    pub(crate) fn table(&self) -> String {
        let mut table = format!("| row | {} |\n|-----|------|\n", self.profile);
        for (row, verdict) in &self.rows {
            let cell = match verdict {
                Verdict::Met => "met".to_owned(),
                Verdict::Unmet { why } => format!("unmet: {why}"),
                Verdict::NotExercised => "not exercised".to_owned(),
            };
            let _ = writeln!(table, "| {row} | {cell} |");
        }
        for (row, measure) in &self.measures {
            let unit = if *row == "N6" { "KiB" } else { "ms" };
            let cell = measure.map_or("no instance".to_owned(), |v| format!("{v} {unit}"));
            let _ = writeln!(table, "| {row} | {cell} |");
        }
        table
    }

    /// The path of this run's file with `extension` under `dir`:
    /// `<dir>/<profile>/<scenario>-<seed>.<extension>`.
    pub(crate) fn file(&self, dir: &Path, extension: &str) -> PathBuf {
        dir.join(file_name(&self.profile)).join(format!(
            "{}-{}.{extension}",
            file_name(&self.scenario),
            self.seed
        ))
    }

    /// Writes the transcript and the table under `dir` and returns the path of the
    /// table.
    pub(crate) fn write_in(&self, dir: &Path, transcript: &Transcript) -> std::io::Result<PathBuf> {
        let table = self.file(dir, "table");
        if let Some(parent) = table.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut lines = transcript.lines().join("\n");
        lines.push('\n');
        std::fs::write(self.file(dir, "transcript"), lines)?;
        std::fs::write(&table, format!("{}\n\n{}", self.reproduce(), self.table()))?;
        Ok(table)
    }
}

/// A name safe as one path component: anything but letters, digits, `-`, `_` and `.`
/// becomes `_`, and a name of dots becomes `_`.
pub(crate) fn file_name(name: &str) -> String {
    let safe: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if safe.chars().all(|c| c == '.') {
        "_".into()
    } else {
        safe
    }
}

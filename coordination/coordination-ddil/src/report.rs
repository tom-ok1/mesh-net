use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use super::checkers::{BOUND_ROWS, MEASURES, ROWS, SHAPED_ROWS, Verdict};
use super::scenario::{Profile, Scenario};
use super::transcript::{Millis, Transcript};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    pub scenario: String,
    pub profile: String,
    pub seed: u64,
    pub rows: Vec<(&'static str, Verdict)>,
    pub measures: Vec<(&'static str, Option<Millis>)>,
}

impl Report {
    pub fn judge(scenario: &Scenario, profile: &Profile, transcript: &Transcript) -> Self {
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

    #[must_use]
    pub fn reproduce(&self) -> String {
        format!(
            "scenario {} on profile {} with seed {}",
            self.scenario, self.profile, self.seed
        )
    }

    #[must_use]
    pub fn table(&self) -> String {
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

    #[must_use]
    pub fn file(&self, dir: &Path, extension: &str) -> PathBuf {
        dir.join(file_name(&self.profile)).join(format!(
            "{}-{}.{extension}",
            file_name(&self.scenario),
            self.seed
        ))
    }

    pub fn write_in(&self, dir: &Path, transcript: &Transcript) -> std::io::Result<PathBuf> {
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

#[must_use]
pub fn file_name(name: &str) -> String {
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

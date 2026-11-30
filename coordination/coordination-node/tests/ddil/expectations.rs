//! What a run on DDIL links is expected to give, row by profile (docs/adr/0023,
//! Expectations), read from [`FILE`]. A line is a profile, a row and `met`,
//! `not-exercised` or `unmet`, separated by spaces; `unmet` is followed by the ADR
//! that owns the row and one line of what was seen; the others may be followed by a
//! reason. Blank lines and lines starting with `#` are skipped.
//!
//! ```text
//! clear L4 not-exercised clear links have no rate
//! limited-9k6 T2 unmet 0021 at 99389 ms n4 was handed a task again (partition-30s seed 1)
//! ```
//!
//! An expectation is of the whole in-process matrix on a profile: the worst verdict
//! over every scenario and seed. One run, or a part of the matrix, only has to give
//! a verdict the whole could fold into ([`Expectations::differences`]); the matrix
//! of the test target compares equal to it as well.
//!
//! A profile written `netns:<profile>` is the netns run's alone (docs/adr/0031): the
//! rows only it exercises (L7, L8, N6) and the profiles only it plays. The netns run
//! reads such a line in place of the in-process one ([`Expectations::netns`]); the
//! in-process run skips it.

use std::collections::BTreeMap;
use std::path::PathBuf;

use super::checkers::Verdict;
use super::report::Report;

/// The file, relative to the root of the workspace.
pub(crate) const FILE: &str = "harness/ddil-expectations.txt";

/// The start of a profile that only the netns run reads.
pub(crate) const NETNS: &str = "netns:";

/// What one row is expected to give on one profile.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Expected {
    Met,
    NotExercised,
    /// Broken, as `seen`, by a promise of the ADR `adr`.
    Unmet {
        adr: String,
        seen: String,
    },
}

impl Expected {
    pub(crate) fn word(&self) -> &'static str {
        match self {
            Expected::Met => "met",
            Expected::NotExercised => "not-exercised",
            Expected::Unmet { .. } => "unmet",
        }
    }

    /// The word, and for `unmet` the ADR and what was seen.
    pub(crate) fn describe(&self) -> String {
        match self {
            Expected::Unmet { adr, seen } => format!("unmet (ADR {adr}: {seen})"),
            other => other.word().to_owned(),
        }
    }
}

/// The word of a verdict, as the file writes it.
pub(crate) fn word(verdict: &Verdict) -> &'static str {
    match verdict {
        Verdict::Met => "met",
        Verdict::NotExercised => "not-exercised",
        Verdict::Unmet { .. } => "unmet",
    }
}

/// Every expectation, by profile and row.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Expectations {
    pub(crate) by: BTreeMap<(String, String), Expected>,
}

/// The path of [`FILE`] in the checkout this was built from.
pub(crate) fn path() -> PathBuf {
    let crate_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    crate_dir
        .parent()
        .and_then(|layer| layer.parent())
        .map_or(crate_dir.clone(), PathBuf::from)
        .join(FILE)
}

impl Expectations {
    /// Reads [`FILE`].
    pub(crate) fn load() -> Result<Self, String> {
        let path = path();
        let text = std::fs::read_to_string(&path)
            .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        Self::parse(&text).map_err(|e| format!("{}: {e}", path.display()))
    }

    pub(crate) fn parse(text: &str) -> Result<Self, String> {
        let mut by = BTreeMap::new();
        for (number, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let mut fields = line.split_whitespace();
            let mut next = || fields.next().unwrap_or_default();
            let (profile, row, word) = (next(), next(), next());
            let expected = match word {
                "met" => Expected::Met,
                "not-exercised" => Expected::NotExercised,
                "unmet" => {
                    let adr = next();
                    let seen = line
                        .splitn(5, char::is_whitespace)
                        .nth(4)
                        .unwrap_or_default()
                        .trim();
                    if adr.is_empty() || seen.is_empty() {
                        return Err(format!(
                            "line {}: `unmet` needs the ADR that owns the row and what was seen",
                            number + 1
                        ));
                    }
                    Expected::Unmet {
                        adr: adr.into(),
                        seen: seen.into(),
                    }
                }
                other => {
                    return Err(format!(
                        "line {}: `{other}` is not met, not-exercised or unmet",
                        number + 1
                    ));
                }
            };
            if by
                .insert((profile.to_owned(), row.to_owned()), expected)
                .is_some()
            {
                return Err(format!(
                    "line {}: {profile} {row} is expected twice",
                    number + 1
                ));
            }
        }
        Ok(Self { by })
    }

    pub(crate) fn get(&self, profile: &str, row: &str) -> Option<&Expected> {
        self.by.get(&(profile.to_owned(), row.to_owned()))
    }

    /// The expectations of the netns run: every line, a `netns:` one in place of the
    /// in-process line of its profile and row.
    pub(crate) fn netns(&self) -> Self {
        let mut by: BTreeMap<(String, String), Expected> = self
            .by
            .iter()
            .filter(|((profile, _), _)| !profile.starts_with(NETNS))
            .map(|(key, expected)| (key.clone(), expected.clone()))
            .collect();
        for ((profile, row), expected) in &self.by {
            if let Some(profile) = profile.strip_prefix(NETNS) {
                by.insert((profile.to_owned(), row.clone()), expected.clone());
            }
        }
        Self { by }
    }

    /// How `verdict`, given by a part of the scenarios and seeds of `profile`,
    /// differs from what the expectation of `row` for all of them admits, or `None`
    /// when the whole could fold into the expectation: a row expected met may be met
    /// or not exercised by a part, one expected not exercised only not exercised, and
    /// one expected unmet anything, as another part may be what breaks it.
    pub(crate) fn admits_part(
        &self,
        profile: &str,
        row: &str,
        verdict: &Verdict,
    ) -> Option<String> {
        let Some(expected) = self.get(profile, row) else {
            return Some(format!(
                "{profile} {row}: {} and {FILE} expects nothing: add a line",
                word(verdict)
            ));
        };
        let admitted = match expected {
            Expected::Met => !matches!(verdict, Verdict::Unmet { .. }),
            Expected::NotExercised => *verdict == Verdict::NotExercised,
            Expected::Unmet { .. } => true,
        };
        (!admitted).then(|| {
            format!(
                "{profile} {row}: expected {} over the matrix, and this run was {}{}",
                expected.describe(),
                word(verdict),
                match verdict {
                    Verdict::Unmet { why } => format!(": {why}"),
                    _ => String::new(),
                }
            )
        })
    }

    /// Every row of `report`, one run of one scenario on one profile, whose verdict
    /// the expectations of its profile do not admit ([`Expectations::admits_part`]),
    /// each naming the scenario, the profile and the seed.
    pub(crate) fn differences(&self, report: &Report) -> Vec<String> {
        report
            .rows
            .iter()
            .filter_map(|(row, verdict)| {
                self.admits_part(&report.profile, row, verdict)
                    .map(|d| format!("{}: {d}", report.reproduce()))
            })
            .collect()
    }
}

#[test]
fn expectations_read_their_lines_and_admit_what_the_whole_could_fold_into() -> Result<(), String> {
    let expectations = Expectations::parse(
        "# a comment\n\n\
         clear L1 met\n\
         clear L4 not-exercised clear links have no rate\n\
         limited-9k6 L5 unmet 0019 n2 lost n3 at 61 s (seed 1)\n",
    )?;
    assert_eq!(
        expectations.get("limited-9k6", "L5"),
        Some(&Expected::Unmet {
            adr: "0019".into(),
            seen: "n2 lost n3 at 61 s (seed 1)".into()
        })
    );
    let unmet = Verdict::Unmet { why: "x".into() };
    assert_eq!(
        expectations.admits_part("clear", "L1", &Verdict::NotExercised),
        None
    );
    assert!(expectations.admits_part("clear", "L1", &unmet).is_some());
    assert!(
        expectations
            .admits_part("clear", "L4", &Verdict::Met)
            .is_some()
    );
    assert!(
        expectations
            .admits_part("clear", "N1", &Verdict::Met)
            .is_some()
    );
    assert_eq!(
        expectations.admits_part("limited-9k6", "L5", &Verdict::Met),
        None
    );
    assert!(Expectations::parse("clear L1 unmet 0019").is_err());
    assert!(Expectations::parse("clear L1 maybe").is_err());
    assert!(Expectations::parse("clear L1 met\nclear L1 met").is_err());
    let report = Report {
        scenario: "nominal".into(),
        profile: "clear".into(),
        seed: 2,
        rows: vec![("L1", unmet), ("L4", Verdict::NotExercised)],
        measures: Vec::new(),
    };
    assert_eq!(
        expectations.differences(&report),
        [
            "scenario nominal on profile clear with seed 2: clear L1: expected met over the matrix, and this run was unmet: x"
        ]
    );
    assert!(
        Expected::Unmet {
            adr: "0019".into(),
            seen: "s".into()
        }
        .describe()
        .contains("0019: s")
    );
    Ok(())
}

#[test]
fn the_netns_run_reads_its_own_lines_in_place_of_the_in_process_ones() -> Result<(), String> {
    let both = Expectations::parse(
        "clear N6 not-exercised every node shares one process
         clear N1 met
         netns:clear N6 met
         netns:lossy-100ms L7 met
",
    )?;
    assert_eq!(
        both.get("clear", "N6"),
        Some(&Expected::NotExercised),
        "the in-process run skips the netns lines"
    );
    assert_eq!(both.get("lossy-100ms", "L7"), None);
    let netns = both.netns();
    assert_eq!(netns.get("clear", "N6"), Some(&Expected::Met));
    assert_eq!(netns.get("clear", "N1"), Some(&Expected::Met));
    assert_eq!(netns.get("lossy-100ms", "L7"), Some(&Expected::Met));
    assert!(netns.by.keys().all(|(p, _)| !p.starts_with(NETNS)));
    Ok(())
}

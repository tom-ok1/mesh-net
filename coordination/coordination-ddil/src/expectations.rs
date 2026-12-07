use std::collections::BTreeMap;
use std::path::PathBuf;

use super::checkers::Verdict;
use super::report::Report;

pub const FILE: &str = "harness/ddil-expectations.txt";

pub const NETNS: &str = "netns:";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Expected {
    Met,
    NotExercised,
    Unmet { seen: String },
}

impl Expected {
    #[must_use]
    pub fn word(&self) -> &'static str {
        match self {
            Expected::Met => "met",
            Expected::NotExercised => "not-exercised",
            Expected::Unmet { .. } => "unmet",
        }
    }

    #[must_use]
    pub fn describe(&self) -> String {
        match self {
            Expected::Unmet { seen } => format!("unmet ({seen})"),
            other => other.word().to_owned(),
        }
    }
}

#[must_use]
pub fn word(verdict: &Verdict) -> &'static str {
    match verdict {
        Verdict::Met => "met",
        Verdict::NotExercised => "not-exercised",
        Verdict::Unmet { .. } => "unmet",
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Expectations {
    pub by: BTreeMap<(String, String), Expected>,
}

pub(crate) fn path() -> PathBuf {
    let crate_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    crate_dir
        .parent()
        .and_then(|layer| layer.parent())
        .map_or(crate_dir.clone(), PathBuf::from)
        .join(FILE)
}

impl Expectations {
    pub fn load() -> Result<Self, String> {
        let path = path();
        let text = std::fs::read_to_string(&path)
            .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        Self::parse(&text).map_err(|e| format!("{}: {e}", path.display()))
    }

    pub fn parse(text: &str) -> Result<Self, String> {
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
                    let seen = line
                        .splitn(4, char::is_whitespace)
                        .nth(3)
                        .unwrap_or_default()
                        .trim();
                    if seen.is_empty() {
                        return Err(format!("line {}: `unmet` needs what was seen", number + 1));
                    }
                    Expected::Unmet { seen: seen.into() }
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

    #[must_use]
    pub fn get(&self, profile: &str, row: &str) -> Option<&Expected> {
        self.by.get(&(profile.to_owned(), row.to_owned()))
    }

    #[must_use]
    pub fn netns(&self) -> Self {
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

    #[must_use]
    pub fn admits_part(&self, profile: &str, row: &str, verdict: &Verdict) -> Option<String> {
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

    #[must_use]
    pub fn differences(&self, report: &Report) -> Vec<String> {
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
         limited-9k6 L5 unmet n2 lost n3 at 61 s (seed 1)\n",
    )?;
    assert_eq!(
        expectations.get("limited-9k6", "L5"),
        Some(&Expected::Unmet {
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
    assert!(Expectations::parse("clear L1 unmet").is_err());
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
        Expected::Unmet { seen: "s".into() }
            .describe()
            .contains("(s)")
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

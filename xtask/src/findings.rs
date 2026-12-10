//! What an adversarial review found, read from the trailers of the commits that fixed it,
//! so that how much the reviews catch can be counted (R-107). A commit that fixes a
//! finding carries `Found-by: adversary` and one `Finding: <kind>` per finding.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;

use crate::{Failure, Outcome, run};

const FINDERS: [&str; 1] = ["adversary"];

const KINDS: [(&str, &str); 5] = [
    (
        "regression",
        "its reproducer fails at the head and passes at the merge base",
    ),
    (
        "promise",
        "its reproducer fails at the head and at the base: it refutes a promise",
    ),
    (
        "test-gap",
        "the behaviour was right, but a mutant survived or a promise had no test",
    ),
    (
        "harness",
        "a check, gate, CI job or tool let a mistake through",
    ),
    ("docs", "prose said what the code does not"),
];

const FOUND_BY: &str = "found-by";
const FINDING: &str = "finding";

#[derive(Debug, Clone, PartialEq, Eq)]
struct Commit {
    sha: String,
    subject: String,
    trailers: Vec<(String, String)>,
}

impl Commit {
    fn values(&self, key: &str) -> impl Iterator<Item = &str> {
        self.trailers
            .iter()
            .filter(move |(k, _)| k.eq_ignore_ascii_case(key))
            .map(|(_, v)| v.as_str())
    }

    fn short(&self) -> &str {
        self.sha.get(..7).unwrap_or(&self.sha)
    }
}

pub(crate) fn run(root: &Path, args: &[&str]) -> Outcome {
    match args {
        ["--base", base] => {
            let commits = log(root, &format!("{base}..HEAD"))?;
            let problems = check(&commits);
            if problems.is_empty() {
                Ok(())
            } else {
                Err(Failure::Gate(format!(
                    "findings:\n{}\n\nKinds:\n{}",
                    problems.join("\n"),
                    kinds_help()
                )))
            }
        }
        ["--report"] => report_of(root, "HEAD"),
        ["--report", range] => report_of(root, range),
        _ => Err(Failure::Gate(
            "usage: cargo xtask findings --base REV | --report [REV-RANGE]".to_owned(),
        )),
    }
}

fn report_of(root: &Path, range: &str) -> Outcome {
    let commits = log(root, range)?;
    print!("{}", report(&commits, range));
    Ok(())
}

fn kinds_help() -> String {
    KINDS
        .iter()
        .map(|(kind, meaning)| format!("  {kind:<11} {meaning}"))
        .collect::<Vec<_>>()
        .join("\n")
}

fn log(root: &Path, range: &str) -> Result<Vec<Commit>, Failure> {
    let text = run::captured(
        Command::new("git")
            .args([
                "log",
                "--format=%H%x1f%s%x1f%(trailers:only,unfold)%x1e",
                range,
                "--",
            ])
            .current_dir(root),
        &format!("git log {range}"),
    )?;
    Ok(parse_log(&text))
}

fn parse_log(text: &str) -> Vec<Commit> {
    text.split('\u{1e}')
        .filter_map(|record| {
            let mut fields = record.trim_start_matches('\n').splitn(3, '\u{1f}');
            let sha = fields.next().filter(|sha| !sha.is_empty())?.to_owned();
            let subject = fields.next().unwrap_or_default().to_owned();
            let trailers = fields
                .next()
                .unwrap_or_default()
                .lines()
                .filter_map(|line| line.split_once(':'))
                .map(|(key, value)| (key.trim().to_owned(), value.trim().to_owned()))
                .collect();
            Some(Commit {
                sha,
                subject,
                trailers,
            })
        })
        .collect()
}

fn check(commits: &[Commit]) -> Vec<String> {
    let mut problems = Vec::new();
    for commit in commits {
        let at = format!("{} {}", commit.short(), commit.subject);
        for (key, _) in &commit.trailers {
            let lower = key.to_ascii_lowercase();
            if (lower.starts_with("found") || lower.starts_with("finding"))
                && lower != FOUND_BY
                && lower != FINDING
            {
                problems.push(format!(
                    "  - R-107: {at}: trailer `{key}` is not `Found-by` or `Finding`. Reword the \
                     commit (`git rebase -i`, `reword`)."
                ));
            }
        }
        let finders: Vec<&str> = commit.values(FOUND_BY).collect();
        let kinds: Vec<&str> = commit.values(FINDING).collect();
        for finder in &finders {
            if !FINDERS.contains(finder) {
                problems.push(format!(
                    "  - R-107: {at}: `Found-by: {finder}` names no finder this repository \
                     counts; write `Found-by: {}`.",
                    FINDERS.join("` or `Found-by: ")
                ));
            }
        }
        for kind in &kinds {
            if !KINDS.iter().any(|(known, _)| known == kind) {
                problems.push(format!(
                    "  - R-107: {at}: `Finding: {kind}` is not a kind of finding; use one of \
                     the kinds below."
                ));
            }
        }
        if finders.is_empty() && !kinds.is_empty() {
            problems.push(format!(
                "  - R-107: {at}: a `Finding` trailer needs `Found-by: adversary` beside it."
            ));
        }
        if !finders.is_empty() && kinds.is_empty() {
            problems.push(format!(
                "  - R-107: {at}: `Found-by` needs one `Finding: <kind>` trailer per finding \
                 the commit fixes."
            ));
        }
    }
    problems
}

fn report(commits: &[Commit], range: &str) -> String {
    let mut by_kind: BTreeMap<&str, Vec<&Commit>> = BTreeMap::new();
    let mut fixing = 0;
    for commit in commits {
        let kinds: Vec<&str> = commit.values(FINDING).collect();
        if commit.values(FOUND_BY).next().is_some() && !kinds.is_empty() {
            fixing += 1;
            for kind in kinds {
                by_kind.entry(kind).or_default().push(commit);
            }
        }
    }
    let total: usize = by_kind.values().map(Vec::len).sum();
    let mut lines = vec![format!(
        "Findings fixed in {range}: {total}, in {fixing} of {} commits",
        commits.len()
    )];
    for (kind, _) in KINDS {
        let count = by_kind.get(kind).map_or(0, Vec::len);
        lines.push(format!("  {kind:<11} {count}"));
    }
    for (kind, fixed) in &by_kind {
        lines.push(format!("\n{kind}:"));
        let mut seen: Vec<&str> = Vec::new();
        for commit in fixed {
            if !seen.contains(&commit.sha.as_str()) {
                seen.push(&commit.sha);
                lines.push(format!("  {} {}", commit.short(), commit.subject));
            }
        }
    }
    lines.join("\n") + "\n"
}

#[cfg(test)]
mod tests {
    use super::*;

    fn commit(sha: &str, trailers: &[(&str, &str)]) -> Commit {
        Commit {
            sha: sha.to_owned(),
            subject: format!("subject of {sha}"),
            trailers: trailers
                .iter()
                .map(|&(k, v)| (k.to_owned(), v.to_owned()))
                .collect(),
        }
    }

    const CO_AUTHOR: (&str, &str) = ("Co-Authored-By", "Claude <noreply@anthropic.com>");

    #[test]
    fn commits_without_findings_and_well_formed_findings_pass() {
        let commits = [
            commit("a000000", &[CO_AUTHOR]),
            commit(
                "b000000",
                &[
                    ("Found-by", "adversary"),
                    ("Finding", "regression"),
                    ("Finding", "test-gap"),
                    CO_AUTHOR,
                ],
            ),
            commit("c000000", &[("found-by", "adversary"), ("FINDING", "docs")]),
        ];
        assert_eq!(check(&commits), Vec::<String>::new());
    }

    #[test]
    fn an_unknown_kind_is_rejected_under_r107() {
        let problems = check(&[commit(
            "a000000",
            &[("Found-by", "adversary"), ("Finding", "bug")],
        )]);
        assert_eq!(problems.len(), 1);
        assert!(problems[0].contains("R-107") && problems[0].contains("`Finding: bug`"));
    }

    #[test]
    fn a_finding_without_its_finder_and_a_finder_without_a_finding_are_rejected() {
        let problems = check(&[
            commit("a000000", &[("Finding", "regression")]),
            commit("b000000", &[("Found-by", "adversary")]),
        ]);
        assert_eq!(problems.len(), 2, "{problems:?}");
        assert!(problems[0].contains("a000000") && problems[0].contains("needs `Found-by"));
        assert!(problems[1].contains("b000000") && problems[1].contains("one `Finding"));
    }

    #[test]
    fn an_unknown_finder_is_rejected() {
        let problems = check(&[commit(
            "a000000",
            &[("Found-by", "reviewer"), ("Finding", "promise")],
        )]);
        assert_eq!(problems.len(), 1);
        assert!(problems[0].contains("`Found-by: reviewer`"));
    }

    #[test]
    fn a_misspelt_trailer_is_rejected_rather_than_left_uncounted() {
        let problems = check(&[commit(
            "a000000",
            &[("Found-by", "adversary"), ("Findings", "regression")],
        )]);
        assert!(
            problems.iter().any(|p| p.contains("`Findings`")),
            "{problems:?}"
        );
    }

    #[test]
    fn the_log_is_read_commit_by_commit_with_its_trailers() {
        let text = "aaaa\u{1f}first\u{1f}Found-by: adversary\nFinding: promise\n\u{1e}\n\
                    bbbb\u{1f}second: with a colon\u{1f}\u{1e}\n";
        let mut first = commit("aaaa", &[("Found-by", "adversary"), ("Finding", "promise")]);
        first.subject = "first".to_owned();
        let mut second = commit("bbbb", &[]);
        second.subject = "second: with a colon".to_owned();
        assert_eq!(parse_log(text), vec![first, second]);
    }

    #[test]
    fn the_report_counts_each_finding_by_kind_and_lists_each_commit_once() {
        let commits = [
            commit(
                "a000000",
                &[
                    ("Found-by", "adversary"),
                    ("Finding", "regression"),
                    ("Finding", "regression"),
                ],
            ),
            commit("b000000", &[("Found-by", "adversary"), ("Finding", "docs")]),
            commit("c000000", &[CO_AUTHOR]),
        ];
        let out = report(&commits, "HEAD");
        assert!(
            out.starts_with("Findings fixed in HEAD: 3, in 2 of 3 commits\n"),
            "{out}"
        );
        assert!(out.contains("  regression  2\n") && out.contains("  docs        1\n"));
        assert!(out.contains("  test-gap    0\n"));
        assert_eq!(
            out.matches("a000000 subject of a000000").count(),
            1,
            "{out}"
        );
    }

    #[test]
    fn the_repository_history_reads() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let commits = log(&root, "HEAD").expect("git log reads");
        assert!(!commits.is_empty());
    }
}

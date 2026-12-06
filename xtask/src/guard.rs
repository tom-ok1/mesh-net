//! Tests are not removed or ignored to get green (R-101). Compares the tests of the
//! working tree with those of a base revision; CI runs it on every pull request.
//! Harness files, the other way to weaken a check, are behind CODEOWNERS.

use std::path::Path;
use std::process::Command;

use crate::{Failure, Outcome};

const APPROVAL_LABEL: &str = "weakening-approved";

/// How many tests the Rust sources of a tree declare, and how many of them it ignores.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
struct Tally {
    tests: usize,
    ignored: usize,
}

pub(crate) fn run(root: &Path, args: &[&str]) -> Outcome {
    let ["--base", base] = args else {
        return Err(Failure::Gate(
            "usage: cargo xtask guard --base <rev>".into(),
        ));
    };
    if base.starts_with('-') {
        return Err(Failure::Gate(format!("guard: {base} is not a revision")));
    }
    let before = tally(&attribute_lines(root, Some(base))?);
    let after = tally(&attribute_lines(root, None)?);
    let problems = compare(before, after);
    if problems.is_empty() {
        eprintln!(
            "guard: {} tests, {} ignored (base {base}: {}, {})",
            after.tests, after.ignored, before.tests, before.ignored
        );
        Ok(())
    } else {
        Err(Failure::Gate(format!(
            "guard (against {base}):\n{}",
            problems.join("\n")
        )))
    }
}

/// The lines of every tracked `.rs` file that open an attribute, in `rev` or, without
/// one, in the working tree.
fn attribute_lines(root: &Path, rev: Option<&str>) -> Result<String, Failure> {
    let mut command = Command::new("git");
    command.args(["grep", "-h", "-E", "-e", r"^\s*#\["]);
    if let Some(rev) = rev {
        command.arg(rev);
    }
    let output = command
        .args(["--", "*.rs"])
        .current_dir(root)
        .output()
        .map_err(|e| Failure::Gate(format!("cannot run git grep: {e}")))?;
    match output.status.code() {
        Some(0 | 1) => Ok(String::from_utf8_lossy(&output.stdout).into_owned()),
        _ => Err(Failure::Gate(format!(
            "git grep failed{}: {}",
            rev.map(|rev| format!(" in {rev}")).unwrap_or_default(),
            String::from_utf8_lossy(&output.stderr).trim()
        ))),
    }
}

fn tally(lines: &str) -> Tally {
    let mut tally = Tally::default();
    for line in lines.lines() {
        let attribute: String = line.chars().filter(|c| !c.is_whitespace()).collect();
        if attribute.starts_with("#[test]")
            || attribute.starts_with("#[tokio::test")
            || attribute.starts_with("#[rstest")
        {
            tally.tests += 1;
        }
        if attribute.starts_with("#[ignore") || attribute.contains(",ignore") {
            tally.ignored += 1;
        }
    }
    tally
}

fn compare(before: Tally, after: Tally) -> Vec<String> {
    let mut problems = Vec::new();
    let approval = format!(
        "If it is meant, say why in the pull request; a human approves it with the label `{APPROVAL_LABEL}`."
    );
    if after.tests < before.tests {
        problems.push(format!(
            "  - R-101: the tree declares {} tests, the base {}. Never remove a test to get green: \
             fix the code, or replace the test with one that checks the same promise. {approval}",
            after.tests, before.tests
        ));
    }
    if after.ignored > before.ignored {
        problems.push(format!(
            "  - R-101: the tree ignores {} tests, the base {}. Never ignore a test to get green: \
             fix the code or the test. {approval}",
            after.ignored, before.ignored
        ));
    }
    problems
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tests_and_ignored_tests_are_counted_by_their_attributes() {
        let lines = "#[test]\n    #[tokio::test(start_paused = true)]\n#[ ignore = \"slow\" ]\n\
                     #[derive(Debug)]\n#[cfg(test)]\n#[cfg_attr(miri, ignore)]\n#[tokio::test]";
        assert_eq!(
            tally(lines),
            Tally {
                tests: 3,
                ignored: 2
            }
        );
    }

    #[test]
    fn the_same_or_more_tests_and_no_more_ignored_pass() {
        let before = Tally {
            tests: 10,
            ignored: 1,
        };
        assert!(compare(before, before).is_empty());
        let after = Tally {
            tests: 12,
            ignored: 0,
        };
        assert!(compare(before, after).is_empty());
    }

    #[test]
    fn fewer_tests_are_rejected_under_r101() {
        let problems = compare(
            Tally {
                tests: 10,
                ignored: 0,
            },
            Tally {
                tests: 9,
                ignored: 0,
            },
        );
        assert_eq!(problems.len(), 1);
        assert!(problems[0].contains("R-101") && problems[0].contains(APPROVAL_LABEL));
    }

    #[test]
    fn a_test_newly_ignored_is_rejected_although_none_was_removed() {
        let problems = compare(
            Tally {
                tests: 10,
                ignored: 0,
            },
            Tally {
                tests: 10,
                ignored: 1,
            },
        );
        assert_eq!(problems.len(), 1);
        assert!(problems[0].contains("ignores 1"));
    }
}

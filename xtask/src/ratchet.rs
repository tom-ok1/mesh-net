//! Lint-exception budget. `#[expect(lint, reason = "...")]` is the only sanctioned
//! way to silence a lint; this ratchet keeps the number of them from growing
//! without a human approving it.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::{Failure, Outcome};

const SCANNED_DIRS: [&str; 2] = ["crates", "bins"];
const BASELINE: &str = "harness/expect-baseline.toml";

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Baseline {
    #[serde(default)]
    files: BTreeMap<String, usize>,
}

pub(crate) fn run(root: &Path) -> Outcome {
    let text = std::fs::read_to_string(root.join(BASELINE))
        .map_err(|e| Failure::Gate(format!("cannot read {BASELINE}: {e}")))?;
    let baseline: Baseline =
        toml::from_str(&text).map_err(|e| Failure::Gate(format!("invalid {BASELINE}: {e}")))?;
    let actual = count_tree(root)?;
    let problems = compare(&baseline.files, &actual);
    if problems.is_empty() {
        Ok(())
    } else {
        Err(Failure::Gate(format!(
            "lint-exception ratchet:\n{}",
            problems.join("\n")
        )))
    }
}

fn compare(baseline: &BTreeMap<String, usize>, actual: &BTreeMap<String, usize>) -> Vec<String> {
    let mut problems = Vec::new();
    for (file, &count) in actual {
        let allowed = baseline.get(file).copied().unwrap_or(0);
        if count > allowed {
            problems.push(format!(
                "  - R-006: {file} has {count} #[expect] lint exception(s), budget is {allowed}. \
                 Fix the code instead of silencing the lint. If the exception is genuinely needed, \
                 a human must raise the budget in {BASELINE}."
            ));
        }
    }
    for (file, &allowed) in baseline {
        let count = actual.get(file).copied().unwrap_or(0);
        if count < allowed {
            problems.push(format!(
                "  - {file}: budget is {allowed} but only {count} remain. Lower it to {count} in {BASELINE} \
                 (or delete the entry if 0) so the ratchet stays tight."
            ));
        }
    }
    problems
}

fn count_tree(root: &Path) -> Result<BTreeMap<String, usize>, Failure> {
    let mut counts = BTreeMap::new();
    for dir in SCANNED_DIRS {
        let mut stack: Vec<PathBuf> = vec![root.join(dir)];
        while let Some(path) = stack.pop() {
            let Ok(entries) = std::fs::read_dir(&path) else {
                continue;
            };
            for entry in entries.flatten() {
                let p = entry.path();
                if p.is_dir() {
                    if p.file_name().is_some_and(|n| n != "target") {
                        stack.push(p);
                    }
                } else if p.extension().is_some_and(|e| e == "rs") {
                    let source = std::fs::read_to_string(&p)
                        .map_err(|e| Failure::Gate(format!("cannot read {}: {e}", p.display())))?;
                    let n = count_attr(&source);
                    if n > 0 {
                        let rel = p.strip_prefix(root).unwrap_or(&p);
                        counts.insert(rel.to_string_lossy().replace('\\', "/"), n);
                    }
                }
            }
        }
    }
    Ok(counts)
}

fn count_attr(source: &str) -> usize {
    let compact: String = source.chars().filter(|c| !c.is_whitespace()).collect();
    compact.matches("#[expect(").count() + compact.matches("#![expect(").count()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_outer_and_inner_expect_attributes() {
        let src = "#![expect(clippy::a, reason = \"x\")]\n#[expect(\n  clippy::b,\n  reason = \"y\"\n)]\nfn f() { opt.expect(\"msg\"); }";
        assert_eq!(count_attr(src), 2);
    }

    #[test]
    fn growth_beyond_budget_fails_and_names_the_rule() {
        let baseline = BTreeMap::from([("a.rs".to_owned(), 1)]);
        let actual = BTreeMap::from([("a.rs".to_owned(), 2), ("b.rs".to_owned(), 1)]);
        let problems = compare(&baseline, &actual);
        assert_eq!(problems.len(), 2);
        assert!(problems.iter().all(|p| p.contains("R-006")));
    }

    #[test]
    fn shrinking_requires_lowering_the_budget() {
        let baseline = BTreeMap::from([("a.rs".to_owned(), 3)]);
        let actual = BTreeMap::from([("a.rs".to_owned(), 1)]);
        let problems = compare(&baseline, &actual);
        assert_eq!(problems.len(), 1);
        assert!(problems[0].contains("Lower it to 1"));
    }

    #[test]
    fn matching_budget_passes() {
        let both = BTreeMap::from([("a.rs".to_owned(), 2)]);
        assert!(compare(&both, &both).is_empty());
    }
}

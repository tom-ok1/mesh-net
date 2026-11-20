//! Proves that the lint configuration still catches the mistakes it exists for.
//! A rule that has never been seen to fire proves nothing.

use std::collections::BTreeSet;
use std::path::Path;
use std::process::Command;

use serde::Deserialize;

use crate::{Failure, Outcome};

const CANARY_DIR: &str = "harness/canary";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Expected {
    case: Vec<Case>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    rule: String,
    file: String,
    lint: String,
    #[serde(default)]
    message_contains: Vec<String>,
    #[serde(default = "one")]
    min_count: usize,
}

fn one() -> usize {
    1
}

#[derive(Debug, Deserialize)]
struct Diagnostic {
    code: Option<Code>,
    spans: Vec<Span>,
    rendered: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Code {
    code: String,
}

#[derive(Debug, Deserialize)]
struct Span {
    file_name: String,
    is_primary: bool,
}

#[derive(Debug, Deserialize)]
struct CargoMessage {
    reason: String,
    message: Option<Diagnostic>,
}

pub(crate) fn run(root: &Path) -> Outcome {
    let expected = load_expected(root)?;
    let mut problems = coverage_gaps(root, &expected)?;
    let diagnostics = canary_diagnostics(root)?;

    for case in &expected.case {
        let path = format!("{CANARY_DIR}/{}", case.file);
        let hits = diagnostics
            .iter()
            .filter(|d| d.code.as_ref().is_some_and(|c| c.code == case.lint))
            .filter(|d| d.spans.iter().any(|s| s.is_primary && s.file_name == path))
            .filter(|d| {
                let text = d.rendered.as_deref().unwrap_or_default();
                case.message_contains
                    .iter()
                    .all(|needle| text.contains(needle))
            })
            .count();
        if hits < case.min_count {
            problems.push(format!(
                "  - {}: expected >= {} `{}` diagnostic(s) in {path} containing {:?}, got {hits}",
                case.rule, case.min_count, case.lint, case.message_contains
            ));
        }
    }

    if problems.is_empty() {
        eprintln!("  {} canary case(s) fired as expected", expected.case.len());
        Ok(())
    } else {
        Err(Failure::Gate(format!(
            "lint configuration no longer catches known mistakes:\n{}",
            problems.join("\n")
        )))
    }
}

fn load_expected(root: &Path) -> Result<Expected, Failure> {
    let path = root.join(CANARY_DIR).join("expected.toml");
    let text = std::fs::read_to_string(&path)
        .map_err(|e| Failure::Gate(format!("cannot read {}: {e}", path.display())))?;
    toml::from_str(&text).map_err(|e| Failure::Gate(format!("invalid {}: {e}", path.display())))
}

fn coverage_gaps(root: &Path, expected: &Expected) -> Result<Vec<String>, Failure> {
    let clippy_toml = std::fs::read_to_string(root.join("clippy.toml"))
        .map_err(|e| Failure::Gate(format!("cannot read clippy.toml: {e}")))?;
    let declared = rule_ids(&clippy_toml);
    let covered: BTreeSet<&str> = expected.case.iter().map(|c| c.rule.as_str()).collect();
    Ok(declared
        .iter()
        .filter(|id| !covered.contains(id.as_str()))
        .map(|id| {
            format!(
                "  - {id} appears in clippy.toml but has no case in {CANARY_DIR}/expected.toml. \
                 Add a deliberate violation to the canary so the rule is proven to fire."
            )
        })
        .collect())
}

fn rule_ids(text: &str) -> BTreeSet<String> {
    let mut ids = BTreeSet::new();
    let bytes = text.as_bytes();
    let mut i = 0;
    while let Some(offset) = text.get(i..).and_then(|rest| rest.find("R-")) {
        let start = i + offset;
        let digits: String = text
            .get(start + 2..)
            .unwrap_or_default()
            .chars()
            .take_while(char::is_ascii_digit)
            .collect();
        if !digits.is_empty() {
            ids.insert(format!("R-{digits}"));
        }
        i = start + 2;
        if i >= bytes.len() {
            break;
        }
    }
    ids
}

fn canary_diagnostics(root: &Path) -> Result<Vec<Diagnostic>, Failure> {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let output = Command::new(cargo)
        .args([
            "clippy",
            "--package",
            "harness-canary",
            "--message-format=json",
        ])
        .current_dir(root)
        .output()
        .map_err(|e| Failure::Gate(format!("cannot run clippy on the canary: {e}")))?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let diagnostics: Vec<Diagnostic> = stdout
        .lines()
        .filter_map(|line| serde_json::from_str::<CargoMessage>(line).ok())
        .filter(|m| m.reason == "compiler-message")
        .filter_map(|m| m.message)
        .collect();
    if diagnostics.is_empty() {
        return Err(Failure::Gate(format!(
            "clippy produced no diagnostics for the canary; it probably failed to build:\n{}",
            String::from_utf8_lossy(&output.stderr)
        )));
    }
    Ok(diagnostics)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_rule_ids_from_reasons() {
        let text =
            r#"{ reason = "R-001: x" }, { reason = "R-012: y (docs/rules.md#r-012)" }, "R-" "#;
        let ids: Vec<String> = rule_ids(text).into_iter().collect();
        assert_eq!(ids, vec!["R-001".to_owned(), "R-012".to_owned()]);
    }
}

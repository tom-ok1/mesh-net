//! Proves that the lint configuration still catches the mistakes it exists for.
//! A rule that has never been seen to fire proves nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde::Deserialize;

use crate::{Failure, Outcome, run};

const CANARY_DIR: &str = "harness/canary";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Expected {
    case: Vec<Case>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    rule: Option<String>,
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
struct Manifest {
    workspace: ManifestWorkspace,
}

#[derive(Debug, Deserialize)]
struct ManifestWorkspace {
    lints: BTreeMap<String, BTreeMap<String, LintSetting>>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum LintSetting {
    Level(String),
    Table { level: String },
}

impl LintSetting {
    fn level(&self) -> &str {
        match self {
            LintSetting::Level(level) | LintSetting::Table { level } => level,
        }
    }
}

const LINT_GROUPS: [&str; 21] = [
    "clippy::all",
    "clippy::cargo",
    "clippy::complexity",
    "clippy::correctness",
    "clippy::nursery",
    "clippy::pedantic",
    "clippy::perf",
    "clippy::restriction",
    "clippy::style",
    "clippy::suspicious",
    "deprecated_safe",
    "future_incompatible",
    "keyword_idents",
    "let_underscore",
    "nonstandard_style",
    "refining_impl_trait",
    "rust_2018_compatibility",
    "rust_2018_idioms",
    "rust_2021_compatibility",
    "rust_2024_compatibility",
    "unused",
];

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
                case.rule.as_deref().unwrap_or(&case.lint),
                case.min_count,
                case.lint,
                case.message_contains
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
    run::load_toml(&root.join(CANARY_DIR).join("expected.toml"))
}

fn coverage_gaps(root: &Path, expected: &Expected) -> Result<Vec<String>, Failure> {
    let rules = rule_ids(&run::read(&root.join("clippy.toml"))?);
    let manifest: Manifest = run::load_toml(&root.join("Cargo.toml"))?;
    let lints = workspace_lints(&manifest);
    Ok(gaps(expected, &rules, &lints))
}

fn gaps(expected: &Expected, rules: &BTreeSet<String>, lints: &BTreeSet<String>) -> Vec<String> {
    let covered_rules: BTreeSet<&str> = expected
        .case
        .iter()
        .filter_map(|c| c.rule.as_deref())
        .collect();
    let covered_lints: BTreeSet<&str> = expected.case.iter().map(|c| c.lint.as_str()).collect();
    let missing_rules = rules
        .iter()
        .filter(|id| !covered_rules.contains(id.as_str()))
        .map(|id| format!("  - {id} appears in clippy.toml but has no case"));
    let missing_lints = lints
        .iter()
        .filter(|lint| !covered_lints.contains(lint.as_str()))
        .map(|lint| {
            format!("  - `{lint}` is set in [workspace.lints] of Cargo.toml but has no case")
        });
    missing_rules
        .chain(missing_lints)
        .map(|gap| {
            format!(
                "{gap} in {CANARY_DIR}/expected.toml. \
                 Add a deliberate violation to the canary so the rule is proven to fire."
            )
        })
        .collect()
}

fn workspace_lints(manifest: &Manifest) -> BTreeSet<String> {
    manifest
        .workspace
        .lints
        .iter()
        .flat_map(|(tool, lints)| {
            lints
                .iter()
                .filter(|(_, setting)| setting.level() != "allow")
                .map(move |(name, _)| match tool.as_str() {
                    "rust" => name.clone(),
                    _ => format!("{tool}::{name}"),
                })
        })
        .filter(|lint| !LINT_GROUPS.contains(&lint.as_str()))
        .collect()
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
    let output = run::cargo_command()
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

    #[test]
    fn every_workspace_lint_but_groups_and_allowed_ones_needs_a_case() {
        let manifest: Manifest = toml::from_str(
            r#"
            [workspace.lints.rust]
            unsafe_code = "forbid"
            rust_2018_idioms = { level = "warn", priority = -1 }

            [workspace.lints.clippy]
            pedantic = { level = "warn", priority = -1 }
            missing_errors_doc = "allow"
            panic = "deny"
            large_futures = { level = "warn" }
            "#,
        )
        .unwrap();
        let lints = workspace_lints(&manifest);
        assert_eq!(
            lints.iter().map(String::as_str).collect::<Vec<_>>(),
            ["clippy::large_futures", "clippy::panic", "unsafe_code"]
        );
        let expected: Expected = toml::from_str(
            r#"
            [[case]]
            file = "src/a.rs"
            lint = "clippy::panic"
            "#,
        )
        .unwrap();
        let problems = gaps(&expected, &BTreeSet::from(["R-007".to_owned()]), &lints);
        assert_eq!(problems.len(), 3, "{problems:?}");
        assert!(problems.iter().any(|p| p.contains("R-007")));
        assert!(
            problems
                .iter()
                .any(|p| p.contains("`clippy::large_futures`"))
        );
        assert!(problems.iter().any(|p| p.contains("`unsafe_code`")));
    }

    #[test]
    fn the_canary_has_a_case_for_every_rule_and_workspace_lint() {
        let root = crate::workspace_root();
        let expected = load_expected(&root).unwrap();
        assert_eq!(
            coverage_gaps(&root, &expected).unwrap(),
            Vec::<String>::new()
        );
    }
}

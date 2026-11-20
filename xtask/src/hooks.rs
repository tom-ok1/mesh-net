//! Claude Code hook handlers. Exit code 2 (`Failure::Blocking`) feeds stderr
//! back to the agent so it fixes the problem before moving on.

use std::io::Read as _;
use std::path::Path;
use std::process::{Command, Stdio};

use serde::Deserialize;

use crate::{Failure, Outcome, run};

#[derive(Debug, Default, Deserialize)]
struct HookInput {
    #[serde(default)]
    tool_input: Option<ToolInput>,
    #[serde(default)]
    session_id: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct ToolInput {
    file_path: Option<String>,
}

fn read_input() -> HookInput {
    let mut raw = String::new();
    if std::io::stdin().read_to_string(&mut raw).is_err() {
        return HookInput::default();
    }
    serde_json::from_str(&raw).unwrap_or_default()
}

pub(crate) fn post_edit(root: &Path) -> Outcome {
    let input = read_input();
    let Some(file) = input.tool_input.and_then(|t| t.file_path) else {
        return Ok(());
    };
    let path = Path::new(&file);
    if path.extension().is_none_or(|e| e != "rs") {
        return Ok(());
    }
    let Ok(relative) = path.strip_prefix(root) else {
        return Ok(());
    };
    let relative = relative.to_string_lossy().into_owned();

    let fmt = Command::new("rustfmt")
        .args(["--edition", "2024", &relative])
        .current_dir(root)
        .stdin(Stdio::null())
        .output()
        .map_err(|e| Failure::Gate(format!("cannot run rustfmt: {e}")))?;
    if !fmt.status.success() {
        return Err(Failure::Blocking(format!(
            "rustfmt could not parse {relative}:\n{}",
            String::from_utf8_lossy(&fmt.stderr)
        )));
    }

    if !run::tool_available("ast-grep", &["--version"]) {
        return Ok(());
    }
    let scan = Command::new("ast-grep")
        .args(["scan", "--report-style", "short", &relative])
        .current_dir(root)
        .stdin(Stdio::null())
        .output()
        .map_err(|e| Failure::Gate(format!("cannot run ast-grep: {e}")))?;
    if scan.status.success() {
        return Ok(());
    }
    Err(Failure::Blocking(format!(
        "{}{}\nFix these in {relative} now (docs/rules.md explains each rule).",
        String::from_utf8_lossy(&scan.stdout),
        String::from_utf8_lossy(&scan.stderr)
    )))
}

const MAX_STOP_BLOCKS: u32 = 3;
const NOISE: [&str; 9] = [
    "Compiling ",
    "Checking ",
    "Finished ",
    "Running ",
    "Starting ",
    "PASS ",
    "Doc-tests ",
    "Blocking ",
    "Downloaded ",
];

pub(crate) fn stop(root: &Path) -> Outcome {
    let input = read_input();
    if !has_changes(root) {
        return Ok(());
    }
    let counter = root.join("target/.harness").join(format!(
        "stop-blocks-{}",
        input.session_id.as_deref().unwrap_or("unknown")
    ));
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let output = Command::new(cargo)
        .args(["xtask", "check"])
        .current_dir(root)
        .stdin(Stdio::null())
        .output()
        .map_err(|e| Failure::Gate(format!("cannot run cargo xtask check: {e}")))?;
    if output.status.success() {
        let _ = std::fs::remove_file(&counter);
        return Ok(());
    }

    let blocks = std::fs::read_to_string(&counter)
        .ok()
        .and_then(|s| s.trim().parse::<u32>().ok())
        .unwrap_or(0);
    if blocks >= MAX_STOP_BLOCKS {
        let _ = std::fs::remove_file(&counter);
        println!(
            "harness: `cargo xtask check` still fails after {MAX_STOP_BLOCKS} attempts; \
             letting the agent stop so a human can look. Do not merge this state."
        );
        return Ok(());
    }
    if let Some(dir) = counter.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    let _ = std::fs::write(&counter, (blocks + 1).to_string());

    let log = String::from_utf8_lossy(&output.stderr);
    Err(Failure::Blocking(format!(
        "{}\n\n`cargo xtask check` must pass before you finish (attempt {} of {MAX_STOP_BLOCKS}). \
         Fix the cause; never weaken a lint, rule or test to get green. \
         If a check itself is wrong, stop and explain why to the human instead.",
        relevant_tail(&log, 120),
        blocks + 1
    )))
}

fn relevant_tail(log: &str, max_lines: usize) -> String {
    let lines: Vec<&str> = log
        .lines()
        .filter(|l| !NOISE.iter().any(|n| l.trim_start().starts_with(n)))
        .collect();
    let skip = lines.len().saturating_sub(max_lines);
    lines.get(skip..).unwrap_or_default().join("\n")
}

fn has_changes(root: &Path) -> bool {
    Command::new("git")
        .args(["status", "--porcelain"])
        .current_dir(root)
        .output()
        .map_or(true, |o| !o.stdout.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relevant_tail_drops_cargo_progress_and_keeps_errors() {
        let log = "==> clippy\n    Checking mesh-wire v0.0.0\nerror: use of a disallowed method\n  = note: R-001: inject time\n    Finished dev";
        assert_eq!(
            relevant_tail(log, 10),
            "==> clippy\nerror: use of a disallowed method\n  = note: R-001: inject time"
        );
    }

    #[test]
    fn relevant_tail_keeps_only_the_last_lines() {
        let log = "a\nb\nc\nd";
        assert_eq!(relevant_tail(log, 2), "c\nd");
    }
}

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
    stop_hook_active: bool,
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

pub(crate) fn stop(root: &Path) -> Outcome {
    let input = read_input();
    if input.stop_hook_active {
        return Ok(());
    }
    if !has_changes(root) {
        return Ok(());
    }
    run::check(root).map_err(|failure| {
        Failure::Blocking(format!(
            "{failure}\n\n`cargo xtask check` must pass before you finish. \
             Fix the cause; never weaken a lint, rule or test to get green. \
             If a check itself is wrong, stop and explain why to the human instead."
        ))
    })
}

fn has_changes(root: &Path) -> bool {
    Command::new("git")
        .args(["status", "--porcelain"])
        .current_dir(root)
        .output()
        .map_or(true, |o| !o.stdout.is_empty())
}

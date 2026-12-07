//! Hook handlers: the Claude Code hooks (post-edit, stop). No git hook runs a
//! gate; CI does, on every pull request and push to main.
//! Exit code 2 (`Failure::Blocking`) feeds stderr
//! back to the agent so it fixes the problem before moving on.

use std::io::Read as _;
use std::path::{Path, PathBuf};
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
    let file = input.tool_input.and_then(|t| t.file_path);
    let check = file
        .as_deref()
        .map_or(Some(StopCheck::Lint), |f| stop_check(root, Path::new(f)));
    if let Some(check) = check {
        mark_edited(root, input.session_id.as_deref(), check);
    }
    let Some(file) = file else {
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

/// What the Stop hook runs for a session: the gate, `cargo xtask lint`, or after edits of
/// Markdown only `cargo xtask documents` (R-104), the step of the gate that reads them.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum StopCheck {
    Documents,
    Lint,
}

impl StopCheck {
    fn command(self) -> &'static str {
        match self {
            StopCheck::Documents => "documents",
            StopCheck::Lint => "lint",
        }
    }
}

/// What changing `path` asks of the Stop hook. Fail-safe: only an absolute path outside
/// `root` asks nothing and only a Markdown file asks for documents alone; anything else,
/// a relative path included, arms the gate, so a wrong answer costs an unnecessary run,
/// never a skipped one.
fn stop_check(root: &Path, path: &Path) -> Option<StopCheck> {
    if path.is_absolute() && !path.starts_with(root) {
        return None;
    }
    if path.extension().is_some_and(|e| e == "md") {
        Some(StopCheck::Documents)
    } else {
        Some(StopCheck::Lint)
    }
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
    let session = input.session_id.as_deref();
    let Some(check) = armed(root, session) else {
        return Ok(());
    };
    if !has_changes(root) {
        return Ok(());
    }
    let counter = root.join("target/.harness").join(format!(
        "stop-blocks-{}",
        input.session_id.as_deref().unwrap_or("unknown")
    ));
    let command = check.command();
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let output = Command::new(cargo)
        .args(["xtask", command])
        .current_dir(root)
        .stdin(Stdio::null())
        .output()
        .map_err(|e| Failure::Gate(format!("cannot run cargo xtask {command}: {e}")))?;
    if output.status.success() {
        let _ = std::fs::remove_file(&counter);
        clear_edited(root, session);
        return Ok(());
    }

    let blocks = std::fs::read_to_string(&counter)
        .ok()
        .and_then(|s| s.trim().parse::<u32>().ok())
        .unwrap_or(0);
    if blocks >= MAX_STOP_BLOCKS {
        let _ = std::fs::remove_file(&counter);
        println!(
            "harness: `cargo xtask {command}` still fails after {MAX_STOP_BLOCKS} attempts; \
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
        "{}\n\n`cargo xtask {command}` must pass before you finish (attempt {} of {MAX_STOP_BLOCKS}). \
         It runs no tests: run `cargo xtask check` for those; CI runs them on every pull request and push to main. \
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

/// Where the post-edit hook records that `session` made an edit that asks for `check`.
/// Only those sessions are gated on stop, so a session that only read code is not
/// blocked by another session's half-finished edits in the shared working tree.
fn edit_mark(root: &Path, session: &str, check: StopCheck) -> PathBuf {
    let safe: String = session
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let name = match check {
        StopCheck::Lint => format!("edited-{safe}"),
        StopCheck::Documents => format!("markdown-edited-{safe}"),
    };
    root.join("target/.harness").join(name)
}

fn mark_edited(root: &Path, session: Option<&str>, check: StopCheck) {
    let Some(session) = session else { return };
    let mark = edit_mark(root, session, check);
    if let Some(dir) = mark.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    let _ = std::fs::write(mark, "");
}

fn clear_edited(root: &Path, session: Option<&str>) {
    if let Some(session) = session {
        for check in [StopCheck::Lint, StopCheck::Documents] {
            let _ = std::fs::remove_file(edit_mark(root, session, check));
        }
    }
}

/// What the Stop hook runs for `session`: the gate if any of its edits armed it, else
/// documents if one asked for that. Without a session id we cannot tell whose edits
/// these are, so the gate.
fn armed(root: &Path, session: Option<&str>) -> Option<StopCheck> {
    let Some(session) = session else {
        return Some(StopCheck::Lint);
    };
    [StopCheck::Lint, StopCheck::Documents]
        .into_iter()
        .find(|&check| edit_mark(root, session, check).exists())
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
        let log = "==> clippy\n    Checking messaging-wire v0.0.0\nerror: use of a disallowed method\n  = note: R-001: inject time\n    Finished dev";
        assert_eq!(
            relevant_tail(log, 10),
            "==> clippy\nerror: use of a disallowed method\n  = note: R-001: inject time"
        );
    }

    fn scratch(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("xtask-hooks-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn a_session_that_never_edited_is_not_gated() {
        let root = scratch("never-edited");
        assert_eq!(armed(&root, Some("reader")), None);
    }

    #[test]
    fn an_edit_gates_only_the_session_that_made_it() {
        let root = scratch("one-writer");
        mark_edited(&root, Some("writer"), StopCheck::Lint);
        assert_eq!(armed(&root, Some("writer")), Some(StopCheck::Lint));
        assert_eq!(armed(&root, Some("reader")), None);
    }

    #[test]
    fn a_passing_check_clears_the_mark() {
        let root = scratch("cleared");
        mark_edited(&root, Some("writer"), StopCheck::Lint);
        mark_edited(&root, Some("writer"), StopCheck::Documents);
        clear_edited(&root, Some("writer"));
        assert_eq!(armed(&root, Some("writer")), None);
    }

    #[test]
    fn without_a_session_id_every_stop_is_gated() {
        let root = scratch("no-id");
        assert_eq!(armed(&root, None), Some(StopCheck::Lint));
    }

    #[test]
    fn a_session_that_edited_only_markdown_runs_documents_and_one_more_edit_runs_the_gate() {
        let root = scratch("markdown-then-source");
        mark_edited(&root, Some("writer"), StopCheck::Documents);
        assert_eq!(armed(&root, Some("writer")), Some(StopCheck::Documents));
        mark_edited(&root, Some("writer"), StopCheck::Lint);
        mark_edited(&root, Some("writer"), StopCheck::Documents);
        assert_eq!(armed(&root, Some("writer")), Some(StopCheck::Lint));
    }

    #[test]
    fn a_session_id_cannot_escape_the_harness_directory() {
        let root = scratch("escape");
        assert_eq!(
            edit_mark(&root, "../../x", StopCheck::Lint),
            root.join("target/.harness/edited-______x")
        );
        assert_eq!(
            edit_mark(&root, "../../x", StopCheck::Documents),
            root.join("target/.harness/markdown-edited-______x")
        );
    }

    #[test]
    fn a_markdown_edit_inside_the_repo_does_not_arm_the_gate() {
        let root = Path::new("/repo");
        assert_eq!(
            stop_check(root, Path::new("/repo/docs/architecture.md")),
            Some(StopCheck::Documents)
        );
    }

    #[test]
    fn an_edit_outside_the_repo_does_not_arm_the_gate() {
        let root = Path::new("/repo");
        assert_eq!(stop_check(root, Path::new("/elsewhere/src/lib.rs")), None);
        assert_eq!(stop_check(root, Path::new("/repository/src/lib.rs")), None);
        assert_eq!(stop_check(root, Path::new("/elsewhere/notes.md")), None);
    }

    #[test]
    fn source_manifests_and_unknown_files_arm_the_gate() {
        let root = Path::new("/repo");
        for file in [
            "/repo/xtask/src/hooks.rs",
            "/repo/Cargo.toml",
            "/repo/harness/arch.toml",
            "/repo/docs/notes.MD",
            "src/lib.rs",
        ] {
            assert_eq!(
                stop_check(root, Path::new(file)),
                Some(StopCheck::Lint),
                "{file}"
            );
        }
    }

    #[test]
    fn relevant_tail_keeps_only_the_last_lines() {
        let log = "a\nb\nc\nd";
        assert_eq!(relevant_tail(log, 2), "c\nd");
    }
}

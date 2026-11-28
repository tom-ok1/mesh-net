//! Hook handlers: the Claude Code hooks (post-edit, stop) and the git pre-commit
//! hook. For the Claude Code hooks, exit code 2 (`Failure::Blocking`) feeds stderr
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
    if file
        .as_deref()
        .is_none_or(|f| can_affect_gate(root, Path::new(f)))
    {
        mark_edited(root, input.session_id.as_deref());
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

/// Whether changing `path` can change the outcome of a gate (the Stop gate, or
/// `check` in the pre-commit hook). Fail-safe: only
/// an absolute path outside `root` or a Markdown file is known not to; anything
/// else, a relative path included, arms the gate, so a wrong answer costs an
/// unnecessary run, never a skipped one.
fn can_affect_gate(root: &Path, path: &Path) -> bool {
    if path.is_absolute() && !path.starts_with(root) {
        return false;
    }
    path.extension().is_none_or(|e| e != "md")
}

/// The git pre-commit hook: runs `check` unless only Markdown is staged
/// (docs/adr/0020).
pub(crate) fn pre_commit(root: &Path) -> Outcome {
    let staged = Command::new("git")
        .args(["diff", "--cached", "--name-only", "--no-renames", "-z"])
        .current_dir(root)
        .stdin(Stdio::null())
        .stderr(Stdio::inherit())
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| o.stdout);
    if gate_can_be_skipped(root, staged.as_deref()) {
        eprintln!("pre-commit: only Markdown is staged; skipping `cargo xtask check`");
        return Ok(());
    }
    run::check(root)
}

/// Whether the pre-commit gate may be skipped, given the raw output of
/// `git diff --cached --name-only -z` (`None` when git failed). True only when the
/// list is non-empty, parses, and no path in it can affect a gate.
fn gate_can_be_skipped(root: &Path, staged: Option<&[u8]>) -> bool {
    let Some(raw) = staged.and_then(|s| std::str::from_utf8(s).ok()) else {
        return false;
    };
    let raw = raw.strip_suffix('\0').unwrap_or(raw);
    if raw.is_empty() {
        return false;
    }
    raw.split('\0')
        .all(|p| !p.is_empty() && !can_affect_gate(root, &root.join(p)))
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
    if !edited_by(root, session) || !has_changes(root) {
        return Ok(());
    }
    let counter = root.join("target/.harness").join(format!(
        "stop-blocks-{}",
        input.session_id.as_deref().unwrap_or("unknown")
    ));
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let output = Command::new(cargo)
        .args(["xtask", "lint"])
        .current_dir(root)
        .stdin(Stdio::null())
        .output()
        .map_err(|e| Failure::Gate(format!("cannot run cargo xtask lint: {e}")))?;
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
            "harness: `cargo xtask lint` still fails after {MAX_STOP_BLOCKS} attempts; \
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
        "{}\n\n`cargo xtask lint` must pass before you finish (attempt {} of {MAX_STOP_BLOCKS}). \
         It runs no tests: tests and doctests run in `cargo xtask check`, at commit. \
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

/// Where the post-edit hook records that `session` edited a file. Only those
/// sessions are gated on stop, so a session that only read code is not blocked
/// by another session's half-finished edits in the shared working tree.
fn edit_mark(root: &Path, session: &str) -> PathBuf {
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
    root.join("target/.harness").join(format!("edited-{safe}"))
}

fn mark_edited(root: &Path, session: Option<&str>) {
    let Some(session) = session else { return };
    let mark = edit_mark(root, session);
    if let Some(dir) = mark.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    let _ = std::fs::write(mark, "");
}

fn clear_edited(root: &Path, session: Option<&str>) {
    if let Some(session) = session {
        let _ = std::fs::remove_file(edit_mark(root, session));
    }
}

/// Without a session id we cannot tell whose edits these are, so gate.
fn edited_by(root: &Path, session: Option<&str>) -> bool {
    session.is_none_or(|s| edit_mark(root, s).exists())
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
        assert!(!edited_by(&root, Some("reader")));
    }

    #[test]
    fn an_edit_gates_only_the_session_that_made_it() {
        let root = scratch("one-writer");
        mark_edited(&root, Some("writer"));
        assert!(edited_by(&root, Some("writer")));
        assert!(!edited_by(&root, Some("reader")));
    }

    #[test]
    fn a_passing_check_clears_the_mark() {
        let root = scratch("cleared");
        mark_edited(&root, Some("writer"));
        clear_edited(&root, Some("writer"));
        assert!(!edited_by(&root, Some("writer")));
    }

    #[test]
    fn without_a_session_id_every_stop_is_gated() {
        let root = scratch("no-id");
        assert!(edited_by(&root, None));
    }

    #[test]
    fn a_session_id_cannot_escape_the_harness_directory() {
        let root = scratch("escape");
        assert_eq!(
            edit_mark(&root, "../../x"),
            root.join("target/.harness/edited-______x")
        );
    }

    #[test]
    fn a_markdown_edit_inside_the_repo_does_not_arm_the_gate() {
        let root = Path::new("/repo");
        assert!(!can_affect_gate(
            root,
            Path::new("/repo/docs/adr/0001-x.md")
        ));
    }

    #[test]
    fn an_edit_outside_the_repo_does_not_arm_the_gate() {
        let root = Path::new("/repo");
        assert!(!can_affect_gate(root, Path::new("/elsewhere/src/lib.rs")));
        assert!(!can_affect_gate(root, Path::new("/repository/src/lib.rs")));
    }

    #[test]
    fn source_manifests_and_unknown_files_arm_the_gate() {
        let root = Path::new("/repo");
        for file in [
            "/repo/xtask/src/hooks.rs",
            "/repo/Cargo.toml",
            "/repo/harness/arch.toml",
            "/repo/.githooks/pre-commit",
            "/repo/docs/notes.MD",
            "src/lib.rs",
        ] {
            assert!(can_affect_gate(root, Path::new(file)), "{file}");
        }
    }

    #[test]
    fn pre_commit_with_nothing_staged_runs_the_gate() {
        let root = Path::new("/repo");
        assert!(!gate_can_be_skipped(root, Some(b"")));
    }

    #[test]
    fn pre_commit_with_only_markdown_staged_skips_the_gate() {
        let root = Path::new("/repo");
        assert!(gate_can_be_skipped(
            root,
            Some(b"README.md\0docs/adr/0020-x.md\0")
        ));
    }

    #[test]
    fn pre_commit_with_markdown_and_rust_staged_runs_the_gate() {
        let root = Path::new("/repo");
        assert!(!gate_can_be_skipped(
            root,
            Some(b"README.md\0xtask/src/hooks.rs\0")
        ));
    }

    #[test]
    fn pre_commit_with_only_a_manifest_staged_runs_the_gate() {
        let root = Path::new("/repo");
        assert!(!gate_can_be_skipped(root, Some(b"Cargo.toml\0")));
    }

    #[test]
    fn pre_commit_with_a_markdown_file_renamed_to_rust_runs_the_gate() {
        let root = Path::new("/repo");
        assert!(!gate_can_be_skipped(root, Some(b"docs/x.md\0src/x.rs\0")));
    }

    #[test]
    fn pre_commit_runs_the_gate_when_git_fails_or_its_output_does_not_parse() {
        let root = Path::new("/repo");
        assert!(!gate_can_be_skipped(root, None));
        assert!(!gate_can_be_skipped(root, Some(b"a.md\0\xff.md\0")));
        assert!(!gate_can_be_skipped(root, Some(b"a.md\0\0b.md\0")));
    }

    #[test]
    fn relevant_tail_keeps_only_the_last_lines() {
        let log = "a\nb\nc\nd";
        assert_eq!(relevant_tail(log, 2), "c\nd");
    }
}

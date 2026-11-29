//! The two runs of docs/adr/0023 on DDIL links. xtask only starts cargo and the
//! harness binary; the scenarios, checkers and table live in coordination-node.
//!
//! - `ddil [--seeds N]`: the in-process run, all of it. It plays every cell of the
//!   matrix (the `cells::` tests of coordination-node's `ddil` target, ignored ones
//!   included) with reports on and `N` seeds, then `cells::the_table`, which folds the
//!   cells into one table and compares it with `harness/ddil-expectations.txt`. It
//!   prints the table and fails on any difference.
//! - `ddil-netns`: builds the examples `ddil_node` and `ddil_netns` and runs the
//!   harness, under `sudo -E` on Linux when not root.

use std::path::{Path, PathBuf};
use std::process::Command;

use crate::run::{cargo_with, exec, tool_available};
use crate::{Failure, Outcome};

/// How many seeds every cell plays unless `--seeds` says otherwise.
const DEFAULT_SEEDS: u64 = 3;

/// The test target that holds the matrix.
const TARGET: &str = "ddil";

/// The test that reads the cells and writes the table.
const TABLE: &str = "cells::the_table";

/// The expectations the table is compared with.
const EXPECTATIONS: &str = "harness/ddil-expectations.txt";

/// The number of seeds `args` asks for.
fn seeds(args: &[&str]) -> Result<u64, Failure> {
    match args {
        [] => Ok(DEFAULT_SEEDS),
        ["--seeds", n] => n
            .parse::<u64>()
            .ok()
            .filter(|&n| n > 0)
            .ok_or_else(|| Failure::Gate(format!("--seeds {n}: a number of seeds from 1"))),
        _ => Err(Failure::Gate(format!(
            "cargo xtask ddil [--seeds N]: unexpected `{}`",
            args.join(" ")
        ))),
    }
}

/// The target directory cargo builds into.
fn target_dir(root: &Path) -> PathBuf {
    std::env::var_os("CARGO_TARGET_DIR").map_or_else(|| root.join("target"), PathBuf::from)
}

/// The cargo arguments that run the cells, or the table, of the matrix.
fn test_args(nextest: bool, table: bool) -> Vec<&'static str> {
    let mut args = if nextest {
        vec![
            "nextest",
            "run",
            "-p",
            "coordination-node",
            "--test",
            TARGET,
            "--run-ignored",
            "all",
            "--no-fail-fast",
            "--failure-output",
            "final",
            "-E",
        ]
    } else {
        vec!["test", "-p", "coordination-node", "--test", TARGET, "--"]
    };
    match (nextest, table) {
        (true, false) => args.push("test(/^cells::/) - test(=cells::the_table)"),
        (true, true) => args.push("test(=cells::the_table)"),
        (false, false) => args.extend(["--include-ignored", "cells::", "--skip", TABLE]),
        (false, true) => args.extend(["--include-ignored", "--exact", TABLE]),
    }
    args
}

pub(crate) fn run(root: &Path, args: &[&str]) -> Outcome {
    let seeds = seeds(args)?;
    let dir = target_dir(root).join("verify").join("ddil");
    if dir.exists() {
        std::fs::remove_dir_all(&dir)
            .map_err(|e| Failure::Gate(format!("cannot clear {}: {e}", dir.display())))?;
    }
    let seeds_text = seeds.to_string();
    let env = [
        ("MESH_DDIL_REPORT", "1"),
        ("MESH_DDIL_SEEDS", seeds_text.as_str()),
    ];
    let nextest = tool_available("cargo", &["nextest", "--version"]);
    eprintln!(
        "==> ddil: every cell of the matrix, {seeds} seed{}",
        if seeds == 1 { "" } else { "s" }
    );
    let cells = cargo_with(root, &test_args(nextest, false), &env);
    eprintln!("==> ddil: the table");
    let table = cargo_with(root, &test_args(nextest, true), &env);
    let table_file = dir.join("table.md");
    match std::fs::read_to_string(&table_file) {
        Ok(text) => println!("{text}"),
        Err(e) => eprintln!("no table at {}: {e}", table_file.display()),
    }
    eprintln!(
        "table: {}\ntranscripts: {}/<profile>/<scenario>-<seed>.transcript\nproposed expectations: {}",
        table_file.display(),
        dir.display(),
        dir.join("expectations.proposed.txt").display()
    );
    match (cells, table) {
        (Ok(()), Ok(())) => {
            eprintln!("\nddil: every verdict is the one {EXPECTATIONS} expects");
            Ok(())
        }
        (cells, table) => Err(Failure::Gate(format!(
            "ddil: verdicts differ from {EXPECTATIONS}{}{}",
            cells
                .err()
                .map_or(String::new(), |e| format!("\n  cells: {e}")),
            table
                .err()
                .map_or(String::new(), |e| format!("\n  table: {e}"))
        ))),
    }
}

/// Whether this process runs as root, by `id -u`.
fn is_root() -> bool {
    Command::new("id")
        .arg("-u")
        .output()
        .is_ok_and(|out| String::from_utf8_lossy(&out.stdout).trim() == "0")
}

/// The program and arguments that run the netns harness.
fn netns_command(harness: &Path, node: &Path, report: &Path, sudo: bool) -> Vec<String> {
    let mut command = Vec::new();
    if sudo {
        command.extend(["sudo".to_owned(), "-E".to_owned()]);
    }
    command.push(harness.display().to_string());
    command.extend([
        "--node".to_owned(),
        node.display().to_string(),
        "--report".to_owned(),
        report.display().to_string(),
    ]);
    command
}

pub(crate) fn netns(root: &Path, args: &[&str]) -> Outcome {
    if !args.is_empty() {
        return Err(Failure::Gate(format!(
            "cargo xtask ddil-netns: unexpected `{}`",
            args.join(" ")
        )));
    }
    eprintln!("==> ddil-netns: build the examples");
    cargo_with(
        root,
        &[
            "build",
            "-p",
            "coordination-node",
            "--example",
            "ddil_node",
            "--example",
            "ddil_netns",
        ],
        &[],
    )?;
    let examples = target_dir(root).join("debug").join("examples");
    let command = netns_command(
        &examples.join("ddil_netns"),
        &examples.join("ddil_node"),
        &target_dir(root).join("verify").join("ddil-netns"),
        cfg!(target_os = "linux") && !is_root(),
    );
    let Some((program, rest)) = command.split_first() else {
        return Err(Failure::Gate("no command".into()));
    };
    eprintln!("==> ddil-netns: {}", command.join(" "));
    exec(
        Command::new(program).args(rest).current_dir(root),
        &command.join(" "),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seeds_default_to_three_and_take_a_positive_number() {
        assert!(matches!(seeds(&[]), Ok(3)));
        assert!(matches!(seeds(&["--seeds", "5"]), Ok(5)));
        assert!(seeds(&["--seeds", "0"]).is_err());
        assert!(seeds(&["--seeds", "x"]).is_err());
        assert!(seeds(&["--seeds"]).is_err());
        assert!(seeds(&["--other"]).is_err());
    }

    #[test]
    fn the_cells_run_before_the_table_and_the_table_alone() {
        let cells = test_args(true, false);
        assert!(cells.contains(&"all"));
        assert_eq!(
            cells.last(),
            Some(&"test(/^cells::/) - test(=cells::the_table)")
        );
        assert_eq!(
            test_args(true, true).last(),
            Some(&"test(=cells::the_table)")
        );
        let fallback = test_args(false, false);
        assert!(fallback.ends_with(&["--include-ignored", "cells::", "--skip", TABLE]));
    }

    #[test]
    fn the_netns_harness_gets_its_node_and_report_and_sudo_when_asked() {
        let command = netns_command(
            Path::new("t/ddil_netns"),
            Path::new("t/ddil_node"),
            Path::new("t/verify/ddil-netns"),
            true,
        );
        assert_eq!(
            command,
            [
                "sudo",
                "-E",
                "t/ddil_netns",
                "--node",
                "t/ddil_node",
                "--report",
                "t/verify/ddil-netns"
            ]
        );
        assert_eq!(
            netns_command(Path::new("h"), Path::new("n"), Path::new("r"), false).first(),
            Some(&"h".to_owned())
        );
    }
}

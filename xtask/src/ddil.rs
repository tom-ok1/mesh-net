//! The two runs of docs/adr/0023 on DDIL links. xtask only starts cargo and the
//! harness binary; the scenarios, checkers and table live in coordination-node.
//!
//! - `ddil [--seeds N]`: the in-process run, all of it. It plays every cell of the
//!   matrix (the `cells::` tests of coordination-node's `ddil` target, ignored ones
//!   included) with reports on and `N` seeds, then `cells::the_table`, which folds the
//!   cells into one table and compares it with `harness/ddil-expectations.txt`. It
//!   prints the table and fails on any difference.
//! - `ddil [--seeds N] --partition K/N`: share K of N of those cells. It adds their
//!   files to `target/verify/ddil`, clears nothing and reads no table.
//! - `ddil --table`: `cells::the_table` alone, over the cell files already in
//!   `target/verify/ddil`. CI plays the shares in jobs of their own and then the
//!   table in one job (docs/adr/0035).
//! - `ddil-netns`: builds the examples `ddil_node` and `ddil_netns` and runs the
//!   harness, under `sudo -E` on Linux when not root.
//! - `ddil-netns --partition K/N`: the same, the harness playing share K of N of the
//!   cells of the netns run. Each share is the whole verdict on its cells, so no job
//!   folds them; CI plays four (docs/adr/0036).

use std::path::{Path, PathBuf};
use std::process::Command;

use crate::run::{Partition, cargo_with, exec, nextest_partition, parse_partition, tool_available};
use crate::{Failure, Outcome};

/// How many seeds every cell plays unless `--seeds` says otherwise.
const DEFAULT_SEEDS: u64 = 3;

/// The test target that holds the matrix.
const TARGET: &str = "ddil";

/// The test that reads the cells and writes the table.
const TABLE: &str = "cells::the_table";

/// The expectations the table is compared with.
const EXPECTATIONS: &str = "harness/ddil-expectations.txt";

const USAGE: &str =
    "usage: cargo xtask ddil [--seeds N] [--partition K/N] | cargo xtask ddil --table";

const NETNS_USAGE: &str = "usage: cargo xtask ddil-netns [--partition K/N]";

/// What one `cargo xtask ddil` plays.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Run {
    /// Every cell into a cleared directory, then the table.
    Whole { seeds: u64 },
    /// The cells of one share, added to the directory, and no table.
    Share { seeds: u64, part: Partition },
    /// The table of the cells already in the directory.
    Table,
}

/// What `args` asks for: `--seeds` and `--partition` once each at most, in any
/// order, or `--table` alone.
fn parse(args: &[&str]) -> Result<Run, Failure> {
    let usage = || Failure::Gate(format!("{USAGE}: unexpected `{}`", args.join(" ")));
    if let ["--table"] = args {
        return Ok(Run::Table);
    }
    let (mut seeds, mut part) = (None, None);
    for pair in args.chunks(2) {
        match pair {
            ["--seeds", n] if seeds.is_none() => seeds = Some(parse_seeds(n)?),
            ["--partition", spec] if part.is_none() => part = Some(parse_partition(spec)?),
            _ => return Err(usage()),
        }
    }
    let seeds = seeds.unwrap_or(DEFAULT_SEEDS);
    Ok(part.map_or(Run::Whole { seeds }, |part| Run::Share { seeds, part }))
}

fn parse_seeds(n: &str) -> Result<u64, Failure> {
    n.parse::<u64>()
        .ok()
        .filter(|&n| n > 0)
        .ok_or_else(|| Failure::Gate(format!("--seeds {n}: a number of seeds from 1")))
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

/// The cargo arguments that run share `part` (nextest's partition, as
/// [`nextest_partition`] spells it) of the cells, and not the table.
fn share_args(part: &str) -> Vec<&str> {
    let mut args = test_args(true, false);
    args.extend(["--partition", part]);
    args
}

/// The environment of a run of the cells: reports on, `seeds` seeds.
fn cells_env(seeds: &str) -> [(&'static str, &str); 2] {
    [("MESH_DDIL_REPORT", "1"), ("MESH_DDIL_SEEDS", seeds)]
}

pub(crate) fn run(root: &Path, args: &[&str]) -> Outcome {
    let run = parse(args)?;
    let dir = target_dir(root).join("verify").join("ddil");
    let nextest = tool_available("cargo", &["nextest", "--version"]);
    match run {
        Run::Whole { seeds } => {
            if dir.exists() {
                std::fs::remove_dir_all(&dir)
                    .map_err(|e| Failure::Gate(format!("cannot clear {}: {e}", dir.display())))?;
            }
            eprintln!(
                "==> ddil: every cell of the matrix, {}",
                plural_seeds(seeds)
            );
            let seeds = seeds.to_string();
            let cells = cargo_with(root, &test_args(nextest, false), &cells_env(&seeds));
            verdict(cells, table(root, nextest, &dir))
        }
        Run::Share { seeds, part } => {
            if !nextest {
                return Err(Failure::Gate(
                    "a share of the cells needs cargo-nextest".into(),
                ));
            }
            let share = nextest_partition(part);
            eprintln!(
                "==> ddil: the cells of share {share}, {}, added to {}",
                plural_seeds(seeds),
                dir.display()
            );
            let seeds = seeds.to_string();
            cargo_with(root, &share_args(&share), &cells_env(&seeds)).map_err(|e| {
                Failure::Gate(format!(
                    "ddil: share {share}: verdicts differ from {EXPECTATIONS}\n  cells: {e}"
                ))
            })?;
            eprintln!(
                "\nddil: every cell of share {share} played as {EXPECTATIONS} admits; \
                 `cargo xtask ddil --table` reads the table once every share has played"
            );
            Ok(())
        }
        Run::Table => verdict(Ok(()), table(root, nextest, &dir)),
    }
}

fn plural_seeds(seeds: u64) -> String {
    format!("{seeds} seed{}", if seeds == 1 { "" } else { "s" })
}

/// Runs the table over the cell files in `dir` and prints it.
fn table(root: &Path, nextest: bool, dir: &Path) -> Outcome {
    eprintln!("==> ddil: the table");
    let table = cargo_with(
        root,
        &test_args(nextest, true),
        &[("MESH_DDIL_REPORT", "1")],
    );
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
    table
}

/// The outcome of a run from those of its cells and its table.
fn verdict(cells: Outcome, table: Outcome) -> Outcome {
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

/// What `args` asks of `cargo xtask ddil-netns`: every cell of the netns run, or
/// share K of N of them, `--partition K/N` as [`parse_partition`] reads it.
fn parse_netns(args: &[&str]) -> Result<Option<Partition>, Failure> {
    match args {
        [] => Ok(None),
        ["--partition", spec] => parse_partition(spec).map(Some),
        _ => Err(Failure::Gate(format!(
            "{NETNS_USAGE}: unexpected `{}`",
            args.join(" ")
        ))),
    }
}

/// The program and arguments that run the netns harness, on `share` of its cells
/// when given.
fn netns_command(
    harness: &Path,
    node: &Path,
    report: &Path,
    sudo: bool,
    share: Option<Partition>,
) -> Vec<String> {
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
    if let Some(share) = share {
        command.extend(["--partition".to_owned(), share.to_string()]);
    }
    command
}

pub(crate) fn netns(root: &Path, args: &[&str]) -> Outcome {
    let share = parse_netns(args)?;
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
        share,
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
        assert_eq!(parse(&[]).ok(), Some(Run::Whole { seeds: 3 }));
        assert_eq!(parse(&["--seeds", "5"]).ok(), Some(Run::Whole { seeds: 5 }));
        assert!(parse(&["--seeds", "0"]).is_err());
        assert!(parse(&["--seeds", "x"]).is_err());
        assert!(parse(&["--seeds"]).is_err());
        assert!(parse(&["--other"]).is_err());
    }

    #[test]
    fn a_share_takes_seeds_in_any_order_and_the_table_takes_nothing() {
        let share = |seeds| {
            parse_partition("2/4")
                .ok()
                .map(|part| Run::Share { seeds, part })
        };
        assert_eq!(parse(&["--partition", "2/4"]).ok(), share(3));
        assert_eq!(
            parse(&["--seeds", "1", "--partition", "2/4"]).ok(),
            share(1)
        );
        assert_eq!(
            parse(&["--partition", "2/4", "--seeds", "1"]).ok(),
            share(1)
        );
        assert_eq!(parse(&["--table"]).ok(), Some(Run::Table));
        for bad in [
            &["--partition", "5/4"][..],
            &["--partition"],
            &["--partition", "1/4", "--partition", "2/4"],
            &["--seeds", "1", "--seeds", "2"],
            &["--table", "--seeds", "3"],
            &["--partition", "1/4", "--table"],
        ] {
            assert!(parse(bad).is_err(), "{bad:?}");
        }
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
    fn a_share_is_nextests_count_partition_of_the_cells_without_the_table() {
        let part = parse_partition("2/4")
            .map(nextest_partition)
            .unwrap_or_default();
        assert_eq!(
            share_args(&part),
            [
                "nextest",
                "run",
                "-p",
                "coordination-node",
                "--test",
                "ddil",
                "--run-ignored",
                "all",
                "--no-fail-fast",
                "--failure-output",
                "final",
                "-E",
                "test(/^cells::/) - test(=cells::the_table)",
                "--partition",
                "count:2/4"
            ]
        );
    }

    #[test]
    fn the_netns_harness_gets_its_node_and_report_and_sudo_when_asked() {
        let command = netns_command(
            Path::new("t/ddil_netns"),
            Path::new("t/ddil_node"),
            Path::new("t/verify/ddil-netns"),
            true,
            None,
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
            netns_command(Path::new("h"), Path::new("n"), Path::new("r"), false, None).first(),
            Some(&"h".to_owned())
        );
    }

    #[test]
    fn a_share_of_the_netns_run_reaches_the_harness_as_an_argument_after_sudo() {
        let share = parse_partition("2/4").ok();
        assert_eq!(
            netns_command(
                Path::new("t/ddil_netns"),
                Path::new("t/ddil_node"),
                Path::new("t/verify/ddil-netns"),
                true,
                share,
            ),
            [
                "sudo",
                "-E",
                "t/ddil_netns",
                "--node",
                "t/ddil_node",
                "--report",
                "t/verify/ddil-netns",
                "--partition",
                "2/4"
            ]
        );
    }

    #[test]
    fn the_netns_run_takes_a_share_or_nothing() {
        assert_eq!(parse_netns(&[]).ok(), Some(None));
        assert_eq!(
            parse_netns(&["--partition", "3/4"]).ok(),
            Some(parse_partition("3/4").ok())
        );
        for bad in [
            &["--partition", "5/4"][..],
            &["--partition", "0/4"],
            &["--partition"],
            &["--partition", "1/4", "--partition", "2/4"],
            &["--seeds", "3"],
            &["--table"],
            &["2/4"],
        ] {
            assert!(parse_netns(bad).is_err(), "{bad:?}");
        }
    }
}

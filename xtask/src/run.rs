use std::path::Path;
use std::process::{Command, Stdio};

use serde::de::DeserializeOwned;

use crate::{Failure, Outcome, arch, documents, events, ratchet, selftest, shares};

const CANARY: &str = "harness-canary";

/// What the name of a test holds when it simulates a mesh of a hundred nodes. Those
/// tests are most of the time of the whole suite, so `check` leaves them to `ci`. A test named otherwise runs in `check`: a wrong name costs time,
/// never a test that no gate runs.
const HUNDRED_NODE_TESTS: [&str; 2] = ["100_node", "hundred_nodes"];

/// The crates the simulations of a hundred nodes live in. The simulations build
/// these and no other. A test with such a name in another crate is
/// no simulation to the gates: it runs in `check`.
const SIMULATION_CRATES: [&str; 1] = ["messaging-sim"];

/// The test group of .config/nextest.toml whose tests measure against the real clock,
/// one at a time. CI plays them in a job of their own, beside the gate.
const REAL_CLOCK_GROUP: &str = "real-clock";

/// The crates that job builds. A test of the group in another crate is no
/// real-clock test to the gates: the gate runs it.
const REAL_CLOCK_CRATES: [&str; 2] = ["messaging-link-quinn", "messaging-node"];

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Tests {
    AllButHundredNodes,
    HundredNodesOnly,
    /// `AllButHundredNodes` but the real-clock tests: the tests of `ci-gate`.
    AllButHundredNodesAndRealClock,
    /// The real-clock tests of `AllButHundredNodes`: the tests of `real-clock`.
    RealClockOnly,
}

pub(crate) fn lint(root: &Path) -> Outcome {
    static_steps(root)?;
    eprintln!("\nlint: all gates passed");
    Ok(())
}

pub(crate) fn check(root: &Path) -> Outcome {
    static_steps(root)?;
    step("tests", || tests(root, Tests::AllButHundredNodes))?;
    eprintln!("\ncheck: all gates passed");
    Ok(())
}

/// The static gate: every step of `check` that runs no test. The agent Stop hook
/// runs only these, through `lint`.
fn static_steps(root: &Path) -> Outcome {
    step("fmt", || {
        cargo(root, &["fmt", "--all", "--", "--check"])
            .map_err(|e| with_hint(e, "run `cargo xtask fmt`"))
    })?;
    step("comments (R-020)", || comments(root, &[]))?;
    step("arch-check", || arch::run(root))?;
    step("ratchet", || ratchet::run(root))?;
    step("documents (R-104)", || documents::run(root))?;
    step("events (R-022)", || events::run(root))?;
    step("clippy", || {
        cargo(
            root,
            &[
                "clippy",
                "--workspace",
                "--exclude",
                CANARY,
                "--all-targets",
                "--",
                "-D",
                "warnings",
            ],
        )
    })
}

pub(crate) fn ci(root: &Path) -> Outcome {
    ci_steps(root, Tests::AllButHundredNodes)?;
    step("100-node tests", || simulations(root, None))?;
    eprintln!("\nci: all gates passed");
    Ok(())
}

/// `ci` but the 100-node simulations, which CI runs in jobs of their own, a share
/// each, and the real-clock tests, which it runs in a job of their own.
pub(crate) fn ci_gate(root: &Path) -> Outcome {
    ci_steps(root, Tests::AllButHundredNodesAndRealClock)?;
    eprintln!("\nci-gate: all gates passed");
    Ok(())
}

/// The real-clock tests that `ci-gate` leaves out.
pub(crate) fn real_clock(root: &Path) -> Outcome {
    step("real-clock tests", || tests(root, Tests::RealClockOnly))?;
    eprintln!("\nreal-clock: all gates passed");
    Ok(())
}

/// The 100-node simulations, all of them or the share `partition` names.
pub(crate) fn simulations_command(root: &Path, args: &[&str]) -> Outcome {
    let partition = match args {
        [] => None,
        ["--partition", spec] => Some(parse_partition(spec)?),
        _ => {
            return Err(Failure::Gate(
                "usage: cargo xtask simulations [--partition K/N]".into(),
            ));
        }
    };
    step("100-node tests", || simulations(root, partition))?;
    eprintln!("\nsimulations: all gates passed");
    Ok(())
}

fn ci_steps(root: &Path, which: Tests) -> Outcome {
    static_steps(root)?;
    step("ast-grep rule tests", || {
        exec(
            Command::new("ast-grep")
                .args(["test", "--skip-snapshot-tests"])
                .current_dir(root),
            "ast-grep test",
        )
    })?;
    step("lint-selftest", || selftest::run(root))?;
    step("tests", || tests(root, which))?;
    step("cargo-deny", || {
        if !tool_available("cargo", &["deny", "--version"]) && !in_ci() {
            eprintln!("  skipped: cargo-deny not installed (required in CI)");
            return Ok(());
        }
        cargo(root, &["deny", "--locked", "check"])
    })
}

/// Share `k` of `n` of a set of tests, the 100-node simulations or the cells of
/// `cargo xtask ddil` or `cargo xtask ddil-netns`, `1 <= k <= n`. It is written
/// `k/n`, as [`parse_partition`] reads it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct Partition {
    k: usize,
    n: usize,
}

impl Partition {
    /// Which share this is, from 0.
    pub(crate) fn index(self) -> usize {
        self.k - 1
    }

    /// How many shares there are.
    pub(crate) fn count(self) -> usize {
        self.n
    }
}

impl std::fmt::Display for Partition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.k, self.n)
    }
}

pub(crate) fn parse_partition(spec: &str) -> Result<Partition, Failure> {
    let bad = || {
        Failure::Gate(format!(
            "--partition takes K/N with 1 <= K <= N, not `{spec}`"
        ))
    };
    let (k, n) = spec.split_once('/').ok_or_else(bad)?;
    let k: usize = k.parse().map_err(|_| bad())?;
    let n: usize = n.parse().map_err(|_| bad())?;
    if k == 0 || n == 0 || k > n {
        return Err(bad());
    }
    Ok(Partition { k, n })
}

fn simulations(root: &Path, partition: Option<Partition>) -> Outcome {
    match partition {
        None => tests(root, Tests::HundredNodesOnly),
        Some(part) => {
            if !tool_available("cargo", &["nextest", "--version"]) {
                return Err(Failure::Gate(
                    "a share of the simulations needs cargo-nextest".into(),
                ));
            }
            let all = nextest_filter(Tests::HundredNodesOnly);
            let list = nextest_list_args(Tests::HundredNodesOnly, &all);
            let listed = captured(
                cargo_command().args(&list).current_dir(root),
                &format!("cargo {}", list.join(" ")),
            )?;
            let args = share_args(&listed, part)?;
            cargo(root, &args.iter().map(String::as_str).collect::<Vec<_>>())
        }
    }
}

/// The arguments that run share `part` of the simulations `listed`, which is what
/// [`nextest_list_args`] prints, and no other.
fn share_args(listed: &str, part: Partition) -> Result<Vec<String>, Failure> {
    let filter = shares::filter(listed, part)?;
    let args = nextest_args(Tests::HundredNodesOnly, &filter);
    Ok(args.into_iter().map(str::to_owned).collect())
}

/// nextest's `count` partition deals the tests left by the filter out in turn, so
/// the shares together are every test the filter selects, each once. The cells of
/// `cargo xtask ddil` are shared so; the simulations by [`shares::filter`].
pub(crate) fn nextest_partition(part: Partition) -> String {
    format!("count:{}/{}", part.k, part.n)
}

pub(crate) fn fmt(root: &Path) -> Outcome {
    cargo(root, &["fmt", "--all"])
}

pub(crate) fn comments(root: &Path, files: &[&str]) -> Outcome {
    if !tool_available("ast-grep", &["--version"]) {
        return Err(Failure::Gate(
            "ast-grep is not installed: `npm i -g @ast-grep/cli` or `cargo install ast-grep --locked`"
                .into(),
        ));
    }
    let mut cmd = Command::new("ast-grep");
    cmd.args(["scan", "--report-style", "short"])
        .args(files)
        .current_dir(root);
    exec(&mut cmd, "ast-grep scan")
}

fn tests(root: &Path, which: Tests) -> Outcome {
    if tool_available("cargo", &["nextest", "--version"]) {
        let filter = nextest_filter(which);
        return cargo(root, &nextest_args(which, &filter));
    }
    if in_ci() {
        return Err(Failure::Gate("cargo-nextest is required in CI".into()));
    }
    let Some(runs) = libtest_runs(which) else {
        return Err(Failure::Gate(format!(
            "the tests of {which:?} need cargo-nextest, whose test groups pick them"
        )));
    };
    eprintln!("  cargo-nextest not installed; falling back to cargo test");
    runs.iter().try_for_each(|args| cargo(root, args))
}

/// The packages cargo builds for `which`.
fn packages(which: Tests) -> Vec<&'static str> {
    let only = |crates: &'static [&'static str]| crates.iter().flat_map(|&name| ["-p", name]);
    match which {
        Tests::AllButHundredNodes | Tests::AllButHundredNodesAndRealClock => {
            vec!["--workspace", "--exclude", CANARY]
        }
        Tests::HundredNodesOnly => only(&SIMULATION_CRATES).collect(),
        Tests::RealClockOnly => only(&REAL_CLOCK_CRATES).collect(),
    }
}

fn nextest_args(which: Tests, filter: &str) -> Vec<&str> {
    let mut args = vec!["nextest", "run"];
    args.extend(packages(which));
    args.extend(["--no-tests=pass", "-E", filter]);
    args
}

/// Lists what [`nextest_args`] runs, a line each, as [`shares::filter`] reads it:
/// without the colour that `CARGO_TERM_COLOR`, which CI sets, puts even into a pipe.
fn nextest_list_args(which: Tests, filter: &str) -> Vec<&str> {
    let mut args = vec!["nextest", "list"];
    args.extend(packages(which));
    args.extend(["--message-format", "oneline", "--color", "never"]);
    args.extend(["-E", filter]);
    args
}

fn nextest_filter(which: Tests) -> String {
    let names = HUNDRED_NODE_TESTS
        .map(|name| format!("test(~{name})"))
        .join(" | ");
    let crates = SIMULATION_CRATES
        .map(|name| format!("package(={name})"))
        .join(" | ");
    let hundred_nodes = format!("({names}) & ({crates})");
    let real_clock_crates = REAL_CLOCK_CRATES
        .map(|name| format!("package(={name})"))
        .join(" | ");
    let real_clock = format!("group({REAL_CLOCK_GROUP}) & ({real_clock_crates})");
    match which {
        Tests::AllButHundredNodes => format!("not ({hundred_nodes})"),
        Tests::HundredNodesOnly => hundred_nodes,
        Tests::AllButHundredNodesAndRealClock => {
            format!("not ({hundred_nodes}) & not ({real_clock})")
        }
        Tests::RealClockOnly => format!("not ({hundred_nodes}) & ({real_clock})"),
    }
}

/// The `cargo test` runs that stand in for nextest: the same tests, since libtest
/// filters by name and cargo by package. libtest knows no test group, so the tests
/// that split at the real-clock group have none.
fn libtest_runs(which: Tests) -> Option<Vec<Vec<&'static str>>> {
    let simulation_crates = || {
        let mut args = vec!["test"];
        args.extend(packages(Tests::HundredNodesOnly));
        args.extend(["--all-targets", "--"]);
        args
    };
    match which {
        Tests::AllButHundredNodes => {
            let mut others = vec!["test"];
            others.extend(packages(which));
            others.extend(
                SIMULATION_CRATES
                    .into_iter()
                    .flat_map(|name| ["--exclude", name]),
            );
            others.push("--all-targets");
            let mut skipping = simulation_crates();
            skipping.extend(
                HUNDRED_NODE_TESTS
                    .into_iter()
                    .flat_map(|name| ["--skip", name]),
            );
            Some(vec![others, skipping])
        }
        Tests::HundredNodesOnly => {
            let mut only = simulation_crates();
            only.extend(HUNDRED_NODE_TESTS);
            Some(vec![only])
        }
        Tests::AllButHundredNodesAndRealClock | Tests::RealClockOnly => None,
    }
}

fn step(name: &str, f: impl FnOnce() -> Outcome) -> Outcome {
    eprintln!("==> {name}");
    f().map_err(|e| match e {
        Failure::Gate(msg) => Failure::Gate(format!("gate `{name}` failed: {msg}")),
        blocking @ Failure::Blocking(_) => blocking,
    })
}

pub(crate) fn cargo(root: &Path, args: &[&str]) -> Outcome {
    exec(
        cargo_command().args(args).current_dir(root),
        &format!("cargo {}", args.join(" ")),
    )
}

/// Runs cargo with `args` and the environment variables `env` added.
pub(crate) fn cargo_with(root: &Path, args: &[&str], env: &[(&str, &str)]) -> Outcome {
    let mut label: Vec<String> = env.iter().map(|(k, v)| format!("{k}={v}")).collect();
    label.push(format!("cargo {}", args.join(" ")));
    let label = label.join(" ");
    exec(
        cargo_command()
            .args(args)
            .envs(env.iter().copied())
            .current_dir(root),
        &label,
    )
}

/// The cargo that runs xtask, so a gate builds with the toolchain it was started with.
/// It starts without the variables `cargo run` set to describe xtask: build scripts that
/// read them (ring's reads `CARGO_PKG_NAME` and `CARGO_MANIFEST_DIR`) would otherwise run
/// again, and rebuild what depends on them, each time a gate follows a plain `cargo` or
/// the other way round.
pub(crate) fn cargo_command() -> Command {
    let mut command = Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()));
    for (name, _) in std::env::vars_os() {
        if set_by_cargo_run(&name) {
            command.env_remove(name);
        }
    }
    command
}

/// Whether `cargo run` sets `name` for the program it runs, to describe its package and
/// target. `CARGO`, the cargo that ran it, is kept.
fn set_by_cargo_run(name: &std::ffi::OsStr) -> bool {
    let Some(name) = name.to_str() else {
        return false;
    };
    name.starts_with("CARGO_PKG_")
        || matches!(
            name,
            "CARGO_MANIFEST_DIR"
                | "CARGO_MANIFEST_PATH"
                | "CARGO_MANIFEST_LINKS"
                | "CARGO_CRATE_NAME"
                | "CARGO_BIN_NAME"
                | "CARGO_PRIMARY_PACKAGE"
                | "OUT_DIR"
        )
}

/// Runs `cmd` and returns what it printed on stdout; its stderr goes to ours.
pub(crate) fn captured(cmd: &mut Command, label: &str) -> Result<String, Failure> {
    let output = cmd
        .stdin(Stdio::null())
        .stderr(Stdio::inherit())
        .output()
        .map_err(|e| Failure::Gate(format!("could not start `{label}`: {e}")))?;
    if !output.status.success() {
        return Err(Failure::Gate(format!(
            "`{label}` exited with {}",
            output.status
        )));
    }
    String::from_utf8(output.stdout)
        .map_err(|e| Failure::Gate(format!("`{label}` did not print text: {e}")))
}

pub(crate) fn read(path: &Path) -> Result<String, Failure> {
    std::fs::read_to_string(path)
        .map_err(|e| Failure::Gate(format!("cannot read {}: {e}", path.display())))
}

pub(crate) fn load_toml<T: DeserializeOwned>(path: &Path) -> Result<T, Failure> {
    toml::from_str(&read(path)?)
        .map_err(|e| Failure::Gate(format!("invalid {}: {e}", path.display())))
}

pub(crate) fn exec(cmd: &mut Command, label: &str) -> Outcome {
    let status = cmd
        .stdin(Stdio::null())
        .status()
        .map_err(|e| Failure::Gate(format!("could not start `{label}`: {e}")))?;
    if status.success() {
        Ok(())
    } else {
        Err(Failure::Gate(format!("`{label}` exited with {status}")))
    }
}

pub(crate) fn tool_available(program: &str, args: &[&str]) -> bool {
    Command::new(program)
        .args(args)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

fn in_ci() -> bool {
    std::env::var_os("CI").is_some()
}

fn with_hint(failure: Failure, hint: &str) -> Failure {
    match failure {
        Failure::Gate(msg) => Failure::Gate(format!("{msg} ({hint})")),
        other @ Failure::Blocking(_) => other,
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Partition, Tests, cargo_command, libtest_runs, nextest_args, nextest_filter,
        nextest_list_args, nextest_partition, packages, parse_partition, set_by_cargo_run,
        share_args,
    };

    #[test]
    fn what_cargo_run_says_about_xtask_is_not_handed_to_the_cargo_it_starts() {
        for name in [
            "CARGO_PKG_NAME",
            "CARGO_PKG_VERSION_MAJOR",
            "CARGO_PKG_RUST_VERSION",
            "CARGO_MANIFEST_DIR",
            "CARGO_MANIFEST_PATH",
            "CARGO_MANIFEST_LINKS",
            "CARGO_CRATE_NAME",
            "CARGO_BIN_NAME",
            "CARGO_PRIMARY_PACKAGE",
            "OUT_DIR",
        ] {
            assert!(set_by_cargo_run(name.as_ref()), "{name}");
        }
        for name in [
            "CARGO",
            "CARGO_HOME",
            "CARGO_TARGET_DIR",
            "CARGO_TERM_COLOR",
            "CARGO_INCREMENTAL",
            "CARGO_PROFILE_DEV_DEBUG",
            "RUSTFLAGS",
            "PATH",
            "CI",
        ] {
            assert!(!set_by_cargo_run(name.as_ref()), "{name}");
        }
    }

    #[test]
    fn the_cargo_a_gate_starts_does_not_inherit_the_package_of_the_test_that_runs_it() {
        assert!(std::env::var_os("CARGO_PKG_NAME").is_some());
        assert!(std::env::var_os("CARGO_MANIFEST_DIR").is_some());
        let command = cargo_command();
        let removed: Vec<_> = command
            .get_envs()
            .filter(|(_, value)| value.is_none())
            .map(|(name, _)| name.to_owned())
            .collect();
        for name in ["CARGO_PKG_NAME", "CARGO_MANIFEST_DIR"] {
            assert!(removed.iter().any(|r| r == name), "{name} in {removed:?}");
        }
    }

    #[test]
    fn check_and_ci_split_the_tests_by_the_same_names_and_leave_none_out() {
        let fast = nextest_filter(Tests::AllButHundredNodes);
        let large = nextest_filter(Tests::HundredNodesOnly);
        assert_eq!(
            large,
            "(test(~100_node) | test(~hundred_nodes)) \
             & (package(=messaging-sim))"
        );
        assert_eq!(fast, format!("not ({large})"));
    }

    #[test]
    fn the_simulations_build_their_crates_alone_and_check_builds_the_workspace() {
        assert_eq!(
            nextest_args(Tests::HundredNodesOnly, "f"),
            [
                "nextest",
                "run",
                "-p",
                "messaging-sim",
                "--no-tests=pass",
                "-E",
                "f"
            ]
        );
        assert_eq!(
            nextest_args(Tests::AllButHundredNodes, "f"),
            [
                "nextest",
                "run",
                "--workspace",
                "--exclude",
                "harness-canary",
                "--no-tests=pass",
                "-E",
                "f"
            ]
        );
    }

    #[test]
    fn the_shares_are_dealt_from_a_plain_list_of_the_simulations_alone() {
        assert_eq!(
            nextest_list_args(Tests::HundredNodesOnly, "f"),
            [
                "nextest",
                "list",
                "-p",
                "messaging-sim",
                "--message-format",
                "oneline",
                "--color",
                "never",
                "-E",
                "f"
            ]
        );
    }

    #[test]
    fn each_share_runs_the_simulations_dealt_to_it_and_no_other() {
        let listed = "messaging-sim::added hundred_nodes_added_0\n\
                      messaging-sim::added hundred_nodes_added_1\n";
        for (spec, filter) in [
            (
                "1/2",
                "(binary_id(=messaging-sim::added) & test(=hundred_nodes_added_0))",
            ),
            (
                "2/2",
                "(binary_id(=messaging-sim::added) & test(=hundred_nodes_added_1))",
            ),
        ] {
            let part = parse_partition(spec).expect("a partition");
            assert_eq!(
                share_args(listed, part).expect("the arguments of a share"),
                [
                    "nextest",
                    "run",
                    "-p",
                    "messaging-sim",
                    "--no-tests=pass",
                    "-E",
                    filter
                ],
                "{spec}"
            );
        }
    }

    #[test]
    fn without_nextest_the_same_names_are_skipped_or_selected_in_the_same_crates() {
        assert_eq!(
            libtest_runs(Tests::AllButHundredNodes),
            Some(vec![
                vec![
                    "test",
                    "--workspace",
                    "--exclude",
                    "harness-canary",
                    "--exclude",
                    "messaging-sim",
                    "--all-targets"
                ],
                vec![
                    "test",
                    "-p",
                    "messaging-sim",
                    "--all-targets",
                    "--",
                    "--skip",
                    "100_node",
                    "--skip",
                    "hundred_nodes"
                ],
            ])
        );
        assert_eq!(
            libtest_runs(Tests::HundredNodesOnly),
            Some(vec![vec![
                "test",
                "-p",
                "messaging-sim",
                "--all-targets",
                "--",
                "100_node",
                "hundred_nodes"
            ]])
        );
        assert_eq!(libtest_runs(Tests::AllButHundredNodesAndRealClock), None);
        assert_eq!(libtest_runs(Tests::RealClockOnly), None);
    }

    #[test]
    fn the_gate_and_the_real_clock_job_split_what_check_runs_and_leave_none_out() {
        let check = nextest_filter(Tests::AllButHundredNodes);
        let real_clock = "group(real-clock) \
                          & (package(=messaging-link-quinn) | package(=messaging-node))";
        assert_eq!(
            nextest_filter(Tests::RealClockOnly),
            format!("{check} & ({real_clock})")
        );
        assert_eq!(
            nextest_filter(Tests::AllButHundredNodesAndRealClock),
            format!("{check} & not ({real_clock})")
        );
        assert_eq!(
            packages(Tests::RealClockOnly),
            ["-p", "messaging-link-quinn", "-p", "messaging-node"]
        );
        assert_eq!(
            packages(Tests::AllButHundredNodesAndRealClock),
            packages(Tests::AllButHundredNodes)
        );
    }

    #[test]
    fn a_share_of_the_simulations_is_k_of_n_and_nothing_else() {
        assert_eq!(parse_partition("2/4").ok(), Some(Partition { k: 2, n: 4 }));
        for bad in ["0/4", "5/4", "1/0", "4", "a/b", "1/2/3", ""] {
            assert!(parse_partition(bad).is_err(), "{bad}");
        }
        assert_eq!(nextest_partition(Partition { k: 3, n: 4 }), "count:3/4");
    }

    #[test]
    fn a_share_is_written_as_it_is_read() {
        for spec in ["1/1", "2/4", "4/4", "7/12"] {
            assert_eq!(
                parse_partition(spec).ok().map(|part| part.to_string()),
                Some(spec.to_owned())
            );
        }
    }
}

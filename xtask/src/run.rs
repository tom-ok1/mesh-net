use std::collections::BTreeSet;
use std::path::Path;
use std::process::{Command, Stdio};

use serde::Deserialize;
use serde::de::DeserializeOwned;

use crate::{Failure, Outcome, arch, documents, events, ratchet, selftest};

const CANARY: &str = "harness-canary";

/// What the name of a test holds when it simulates a mesh of a hundred nodes. Those
/// tests are most of the time of the whole suite, so `check` leaves them to `ci`. A test named otherwise runs in `check`: a wrong name costs time,
/// never a test that no gate runs.
const HUNDRED_NODE_TESTS: [&str; 2] = ["100_node", "hundred_nodes"];

/// The crates the simulations of a hundred nodes live in. The simulations build
/// these and no other. A test with such a name in another crate is
/// no simulation to the gates: it runs in `check`.
const SIMULATION_CRATES: [&str; 2] = ["coordination-sim", "messaging-sim"];

/// The test binaries, by package and test target, that measure throughput or pacing
/// against the real clock over real sockets. A test beside them measures them and they
/// it, so they run in a step of their own, after the other tests, one at a time: the
/// test group `real-clock` of `.config/nextest.toml` holds the same binaries.
const REAL_CLOCK_TESTS: [(&str, &str); 5] = [
    ("messaging-link-quinn", "paced_path"),
    ("messaging-link-quinn", "attack"),
    ("messaging-node", "line_capacity"),
    ("messaging-node", "link_capacity"),
    ("messaging-node", "slow_quic_link"),
];

/// The tests the gates run, in three steps that share no test: every test of the
/// workspace is in exactly one of them.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Tests {
    Main,
    RealClock,
    HundredNodes,
}

impl Tests {
    fn step(self) -> &'static str {
        match self {
            Tests::Main => "tests",
            Tests::RealClock => "real-clock tests",
            Tests::HundredNodes => "100-node tests",
        }
    }
}

/// A gate of `cargo xtask`: its steps, run in order until one fails.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum GateCommand {
    Lint,
    Check,
    Ci,
    CiGate,
    RealClock,
}

/// A step of a gate. A failed step stops its gate, so a gate runs the cheap checks
/// first, then the tests, and the real-clock tests after the others: a failure hides
/// the verdict of no step that could have run before it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Step {
    Static,
    AstGrepRuleTests,
    LintSelftest,
    CargoDeny,
    Tests(Tests),
}

const CI_GATE: [Step; 5] = [
    Step::Static,
    Step::AstGrepRuleTests,
    Step::LintSelftest,
    Step::CargoDeny,
    Step::Tests(Tests::Main),
];

const CI: [Step; 7] = [
    Step::Static,
    Step::AstGrepRuleTests,
    Step::LintSelftest,
    Step::CargoDeny,
    Step::Tests(Tests::Main),
    Step::Tests(Tests::RealClock),
    Step::Tests(Tests::HundredNodes),
];

impl GateCommand {
    fn command(self) -> &'static str {
        match self {
            GateCommand::Lint => "lint",
            GateCommand::Check => "check",
            GateCommand::Ci => "ci",
            GateCommand::CiGate => "ci-gate",
            GateCommand::RealClock => "real-clock",
        }
    }

    /// `lint` is what the agent Stop hook runs: it runs no test and needs no tool but
    /// cargo and ast-grep. `ci-gate` is `ci` but the real-clock tests and the 100-node
    /// simulations, which CI runs in jobs of their own.
    fn steps(self) -> &'static [Step] {
        match self {
            GateCommand::Lint => &[Step::Static],
            GateCommand::Check => &[
                Step::Static,
                Step::Tests(Tests::Main),
                Step::Tests(Tests::RealClock),
            ],
            GateCommand::Ci => &CI,
            GateCommand::CiGate => &CI_GATE,
            GateCommand::RealClock => &[Step::Tests(Tests::RealClock)],
        }
    }
}

pub(crate) fn gate(root: &Path, gate: GateCommand) -> Outcome {
    for &each in gate.steps() {
        run_step(root, each)?;
    }
    eprintln!("\n{}: all gates passed", gate.command());
    Ok(())
}

fn run_step(root: &Path, which: Step) -> Outcome {
    match which {
        Step::Static => static_steps(root),
        Step::AstGrepRuleTests => step("ast-grep rule tests", || {
            exec(
                Command::new("ast-grep")
                    .args(["test", "--skip-snapshot-tests"])
                    .current_dir(root),
                "ast-grep test",
            )
        }),
        Step::LintSelftest => step("lint-selftest", || selftest::run(root)),
        Step::CargoDeny => step("cargo-deny", || {
            if !tool_available("cargo", &["deny", "--version"]) && !in_ci() {
                eprintln!("  skipped: cargo-deny not installed (required in CI)");
                return Ok(());
            }
            cargo(root, &["deny", "--locked", "check"])
        }),
        Step::Tests(which) => step(which.step(), || tests(root, which)),
    }
}

/// The static gate: every step of `check` that runs no test.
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
    step(Tests::HundredNodes.step(), || simulations(root, partition))?;
    eprintln!("\nsimulations: all gates passed");
    Ok(())
}

/// Share `k` of `n` of a set of tests, the 100-node simulations or the cells of
/// `cargo xtask ddil` or `cargo xtask ddil-netns`, `1 <= k <= n`. It is written
/// `k/n`, as [`parse_partition`] reads it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct Partition {
    k: u32,
    n: u32,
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
    let k: u32 = k.parse().map_err(|_| bad())?;
    let n: u32 = n.parse().map_err(|_| bad())?;
    if k == 0 || n == 0 || k > n {
        return Err(bad());
    }
    Ok(Partition { k, n })
}

fn simulations(root: &Path, partition: Option<Partition>) -> Outcome {
    match partition {
        None => tests(root, Tests::HundredNodes),
        Some(part) => {
            if !tool_available("cargo", &["nextest", "--version"]) {
                return Err(Failure::Gate(
                    "a share of the simulations needs cargo-nextest".into(),
                ));
            }
            let filter = nextest_filter(Tests::HundredNodes);
            let share = nextest_partition(part);
            let mut args = nextest_args(Tests::HundredNodes, &filter);
            args.extend(["--partition", &share]);
            cargo(root, &args)
        }
    }
}

/// nextest's `count` partition deals the tests left by the filter out in turn, so
/// the shares together are every test the filter selects, each once.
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
    eprintln!("  cargo-nextest not installed; falling back to cargo test");
    let workspace = match which {
        Tests::Main => workspace_packages(root)?,
        Tests::RealClock | Tests::HundredNodes => Vec::new(),
    };
    libtest_runs(which, &workspace).iter().try_for_each(|args| {
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        cargo(root, &args)
    })
}

/// The packages that hold a real-clock test binary, each once.
fn real_clock_packages() -> BTreeSet<&'static str> {
    REAL_CLOCK_TESTS
        .into_iter()
        .map(|(package, _)| package)
        .collect()
}

/// The packages, and for the real-clock tests the test targets, cargo builds for
/// `which`. A real-clock binary renamed or gone fails the build of its step, so the
/// step never passes by running nothing.
fn targets(which: Tests) -> Vec<&'static str> {
    match which {
        Tests::Main => vec!["--workspace", "--exclude", CANARY],
        Tests::RealClock => real_clock_packages()
            .into_iter()
            .flat_map(|package| ["-p", package])
            .chain(
                REAL_CLOCK_TESTS
                    .into_iter()
                    .flat_map(|(_, binary)| ["--test", binary]),
            )
            .collect(),
        Tests::HundredNodes => SIMULATION_CRATES
            .into_iter()
            .flat_map(|name| ["-p", name])
            .collect(),
    }
}

fn nextest_args(which: Tests, filter: &str) -> Vec<&str> {
    let mut args = vec!["nextest", "run"];
    args.extend(targets(which));
    args.extend(["--no-tests=pass", "-E", filter]);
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
    let real_clock = REAL_CLOCK_TESTS
        .map(|(package, binary)| format!("binary_id(={package}::{binary})"))
        .join(" | ");
    match which {
        Tests::Main => format!("not ({hundred_nodes}) & not ({real_clock})"),
        Tests::RealClock => real_clock,
        Tests::HundredNodes => hundred_nodes,
    }
}

/// A workspace package as `cargo metadata` lists it.
#[derive(Deserialize, Debug)]
struct Package {
    name: String,
    targets: Vec<Target>,
}

#[derive(Deserialize, Debug)]
struct Target {
    name: String,
    kind: Vec<String>,
}

#[derive(Deserialize)]
struct Metadata {
    packages: Vec<Package>,
}

fn workspace_packages(root: &Path) -> Result<Vec<Package>, Failure> {
    let output = captured(
        cargo_command()
            .args(["metadata", "--no-deps", "--format-version", "1"])
            .current_dir(root),
        "cargo metadata",
    )?;
    serde_json::from_str::<Metadata>(&output)
        .map(|metadata| metadata.packages)
        .map_err(|e| Failure::Gate(format!("cannot parse cargo metadata: {e}")))
}

/// The `cargo test` runs that stand in for nextest: the same tests, since libtest
/// filters by name and cargo by package and target. A package that holds a
/// real-clock binary runs in `Tests::Main` with every target of its in `workspace`
/// named but those binaries, as `--all-targets` would test them.
fn libtest_runs(which: Tests, workspace: &[Package]) -> Vec<Vec<String>> {
    let owned = |args: Vec<&str>| args.into_iter().map(str::to_owned).collect::<Vec<_>>();
    let simulation_crates = || {
        let mut args = vec!["test"];
        args.extend(targets(Tests::HundredNodes));
        args.extend(["--all-targets", "--"]);
        args
    };
    match which {
        Tests::Main => {
            let mut others = vec!["test"];
            others.extend(targets(which));
            others.extend(
                SIMULATION_CRATES
                    .into_iter()
                    .chain(real_clock_packages())
                    .flat_map(|name| ["--exclude", name]),
            );
            others.push("--all-targets");
            let mut skipping = simulation_crates();
            skipping.extend(
                HUNDRED_NODE_TESTS
                    .into_iter()
                    .flat_map(|name| ["--skip", name]),
            );
            let mut runs = vec![owned(others), owned(skipping)];
            runs.extend(
                workspace
                    .iter()
                    .filter(|package| real_clock_packages().contains(package.name.as_str()))
                    .map(all_targets_but_real_clock),
            );
            runs
        }
        Tests::RealClock => {
            let mut only = vec!["test"];
            only.extend(targets(which));
            only.extend(["--", "--test-threads=1"]);
            vec![owned(only)]
        }
        Tests::HundredNodes => {
            let mut only = simulation_crates();
            only.extend(HUNDRED_NODE_TESTS);
            vec![owned(only)]
        }
    }
}

/// `cargo test -p` of `package` with each target `--all-targets` tests named, but
/// its real-clock binaries.
fn all_targets_but_real_clock(package: &Package) -> Vec<String> {
    let mut args = vec!["test".to_owned(), "-p".to_owned(), package.name.clone()];
    for target in &package.targets {
        let real_clock = REAL_CLOCK_TESTS.contains(&(package.name.as_str(), target.name.as_str()));
        match target.kind.first().map(String::as_str) {
            None | Some("custom-build") => {}
            Some("test") if real_clock => {}
            Some(kind @ ("bin" | "example" | "test" | "bench")) => {
                args.extend([format!("--{kind}"), target.name.clone()]);
            }
            Some(_) => args.push("--lib".to_owned()),
        }
    }
    args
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
pub(crate) fn cargo_command() -> Command {
    Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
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
        CI, CI_GATE, GateCommand, Package, Partition, Step, Target, Tests, libtest_runs, load_toml,
        nextest_args, nextest_filter, nextest_partition, parse_partition,
    };

    const GATES: [GateCommand; 5] = [
        GateCommand::Lint,
        GateCommand::Check,
        GateCommand::Ci,
        GateCommand::CiGate,
        GateCommand::RealClock,
    ];

    #[test]
    fn check_and_ci_split_the_tests_by_the_same_names_and_leave_none_out() {
        let main = nextest_filter(Tests::Main);
        let real_clock = nextest_filter(Tests::RealClock);
        let large = nextest_filter(Tests::HundredNodes);
        assert_eq!(
            large,
            "(test(~100_node) | test(~hundred_nodes)) \
             & (package(=coordination-sim) | package(=messaging-sim))"
        );
        assert_eq!(
            real_clock,
            "binary_id(=messaging-link-quinn::paced_path) \
             | binary_id(=messaging-link-quinn::attack) \
             | binary_id(=messaging-node::line_capacity) \
             | binary_id(=messaging-node::link_capacity) \
             | binary_id(=messaging-node::slow_quic_link)"
        );
        assert_eq!(main, format!("not ({large}) & not ({real_clock})"));
    }

    #[test]
    fn the_real_clock_tests_are_the_test_group_of_nextest_toml_that_runs_one_at_a_time() {
        let config: toml::Table =
            load_toml(&crate::workspace_root().join(".config/nextest.toml")).unwrap();
        let unspaced = |text: &str| text.split_whitespace().collect::<String>();
        let groups = config["profile"]["default"]["overrides"]
            .as_array()
            .unwrap();
        let filters: Vec<String> = groups
            .iter()
            .filter(|each| each["test-group"].as_str() == Some("real-clock"))
            .map(|each| unspaced(each["filter"].as_str().unwrap()))
            .collect();
        assert_eq!(
            filters,
            [unspaced(&nextest_filter(Tests::RealClock))],
            "the filter of the test group `real-clock` in .config/nextest.toml must name \
             the binaries of REAL_CLOCK_TESTS in xtask/src/run.rs, in the same order"
        );
        assert_eq!(
            config["test-groups"]["real-clock"]["max-threads"].as_integer(),
            Some(1)
        );
    }

    #[test]
    fn lint_runs_no_test_and_needs_no_tool_ci_installs() {
        assert_eq!(GateCommand::Lint.steps(), [Step::Static]);
    }

    #[test]
    fn every_gate_runs_its_cheap_checks_before_its_tests_and_the_real_clock_tests_after_the_others()
    {
        for gate in GATES {
            let steps = gate.steps();
            let first_test = steps
                .iter()
                .position(|step| matches!(step, Step::Tests(_)))
                .unwrap_or(steps.len());
            assert!(
                steps[first_test..]
                    .iter()
                    .all(|step| matches!(step, Step::Tests(_))),
                "{gate:?}"
            );
            let at = |which| steps.iter().position(|step| *step == Step::Tests(which));
            if let (Some(main), Some(real_clock)) = (at(Tests::Main), at(Tests::RealClock)) {
                assert!(main < real_clock, "{gate:?}");
            }
        }
    }

    #[test]
    fn check_runs_every_test_but_the_simulations_and_ci_every_test_once() {
        assert_eq!(
            GateCommand::Check.steps(),
            [
                Step::Static,
                Step::Tests(Tests::Main),
                Step::Tests(Tests::RealClock)
            ]
        );
        for which in [Tests::Main, Tests::RealClock, Tests::HundredNodes] {
            let runs = GateCommand::Ci
                .steps()
                .iter()
                .filter(|step| **step == Step::Tests(which));
            assert_eq!(runs.count(), 1, "{which:?}");
        }
    }

    #[test]
    fn ci_gate_and_the_jobs_of_their_own_are_ci() {
        assert_eq!(GateCommand::CiGate.steps(), CI_GATE);
        assert_eq!(
            GateCommand::RealClock.steps(),
            [Step::Tests(Tests::RealClock)]
        );
        assert_eq!(
            [
                CI_GATE.as_slice(),
                GateCommand::RealClock.steps(),
                &[Step::Tests(Tests::HundredNodes)]
            ]
            .concat(),
            CI
        );
        assert_eq!(
            CI_GATE[..4],
            [
                Step::Static,
                Step::AstGrepRuleTests,
                Step::LintSelftest,
                Step::CargoDeny
            ]
        );
    }

    #[test]
    fn the_real_clock_tests_build_their_binaries_alone() {
        assert_eq!(
            nextest_args(Tests::RealClock, "f"),
            [
                "nextest",
                "run",
                "-p",
                "messaging-link-quinn",
                "-p",
                "messaging-node",
                "--test",
                "paced_path",
                "--test",
                "attack",
                "--test",
                "line_capacity",
                "--test",
                "link_capacity",
                "--test",
                "slow_quic_link",
                "--no-tests=pass",
                "-E",
                "f"
            ]
        );
    }

    #[test]
    fn the_simulations_build_their_crates_alone_and_check_builds_the_workspace() {
        assert_eq!(
            nextest_args(Tests::HundredNodes, "f"),
            [
                "nextest",
                "run",
                "-p",
                "coordination-sim",
                "-p",
                "messaging-sim",
                "--no-tests=pass",
                "-E",
                "f"
            ]
        );
        assert_eq!(
            nextest_args(Tests::Main, "f"),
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

    /// Two packages that hold real-clock binaries beside other targets, and one whose
    /// test target has a real-clock binary's name but is none.
    fn workspace() -> [Package; 3] {
        let target = |kind: &str, name: &str| Target {
            name: name.to_owned(),
            kind: vec![kind.to_owned()],
        };
        [
            Package {
                name: "messaging-link-quinn".to_owned(),
                targets: vec![
                    target("lib", "messaging_link_quinn"),
                    target("test", "paced_path"),
                    target("test", "beacon"),
                    target("test", "attack"),
                    target("custom-build", "build-script-build"),
                ],
            },
            Package {
                name: "messaging-node".to_owned(),
                targets: vec![
                    target("lib", "messaging_node"),
                    target("example", "ddil_node"),
                    target("test", "line_capacity"),
                    target("test", "embed"),
                    target("bench", "throughput"),
                    target("test", "link_capacity"),
                    target("test", "slow_quic_link"),
                ],
            },
            Package {
                name: "model".to_owned(),
                targets: vec![target("lib", "model"), target("test", "paced_path")],
            },
        ]
    }

    #[test]
    fn without_nextest_the_same_names_are_skipped_or_selected_in_the_same_crates() {
        assert_eq!(
            libtest_runs(Tests::Main, &workspace()),
            [
                vec![
                    "test",
                    "--workspace",
                    "--exclude",
                    "harness-canary",
                    "--exclude",
                    "coordination-sim",
                    "--exclude",
                    "messaging-sim",
                    "--exclude",
                    "messaging-link-quinn",
                    "--exclude",
                    "messaging-node",
                    "--all-targets"
                ],
                vec![
                    "test",
                    "-p",
                    "coordination-sim",
                    "-p",
                    "messaging-sim",
                    "--all-targets",
                    "--",
                    "--skip",
                    "100_node",
                    "--skip",
                    "hundred_nodes"
                ],
                vec![
                    "test",
                    "-p",
                    "messaging-link-quinn",
                    "--lib",
                    "--test",
                    "beacon"
                ],
                vec![
                    "test",
                    "-p",
                    "messaging-node",
                    "--lib",
                    "--example",
                    "ddil_node",
                    "--test",
                    "embed",
                    "--bench",
                    "throughput"
                ],
            ]
        );
        assert_eq!(
            libtest_runs(Tests::HundredNodes, &workspace()),
            [vec![
                "test",
                "-p",
                "coordination-sim",
                "-p",
                "messaging-sim",
                "--all-targets",
                "--",
                "100_node",
                "hundred_nodes"
            ]]
        );
    }

    #[test]
    fn without_nextest_the_real_clock_binaries_run_alone_one_test_at_a_time() {
        assert_eq!(
            libtest_runs(Tests::RealClock, &workspace()),
            [vec![
                "test",
                "-p",
                "messaging-link-quinn",
                "-p",
                "messaging-node",
                "--test",
                "paced_path",
                "--test",
                "attack",
                "--test",
                "line_capacity",
                "--test",
                "link_capacity",
                "--test",
                "slow_quic_link",
                "--",
                "--test-threads=1"
            ]]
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

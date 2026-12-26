//! `mutants --base REV`: breaks the lines the commits since REV changed in the pure state
//! machines, one mutant at a time, and names each mutant that no test of its crate fails
//! on. The mutants of `Debug` text are not tried. It reports; a surviving mutant fails
//! nothing. A run that could not judge what it was asked to fails, so that it never reads as
//! a clean one. cargo-mutants makes the mutants and plays the tests, in copies of the tree.
//!
//! A mutant can spin and take all the memory, so each is bounded: its tests by a time in
//! proportion to that of the tests of the tree unmutated, each test process by an address
//! space of its own, and all of them together by [`BUDGET_SECS`]. The bounds are those of
//! `prlimit` and `timeout`, so it runs on Linux only.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;
use std::process::{Command, Stdio};

use serde::Deserialize;

use crate::{Failure, Outcome, run};

const CRATES: [&str; 2] = ["messaging-proto", "coordination-proto"];

/// The mutants left out: what a value prints as for who debugs it. Those of `Display` stay:
/// such a text can go to a peer, as that of an entity's id does.
const TEXT: &str = r"<impl (\w+::)*Debug for ";

/// How long cargo-mutants may take, its build and its run of the tree unmutated included.
/// The mutants it has not reached by then are counted as not run.
const BUDGET_SECS: u32 = 480;

/// How many mutants are built and tested at once, and how many tests of each.
const JOBS: usize = 3;
const TEST_THREADS: usize = 2;

/// The tests of a mutant are ended when they take this many times what they take
/// unmutated, or [`LEAST_TEST_SECS`] if that is longer.
const TEST_TIME_FACTOR: u32 = 3;
const LEAST_TEST_SECS: u32 = 30;

/// The address space of one test process. All of them at once take [`JOBS`] times
/// [`TEST_THREADS`] times this.
const TEST_BYTES: u64 = 1 << 30;

/// What the Rust runtime prints before it aborts a process that got no memory.
const OUT_OF_MEMORY: &str = "memory allocation of ";

/// The exit code of `timeout` when it ended the command.
const TIMED_OUT: i32 = 124;

/// The variables that point git at a repository, as `git rev-parse --local-env-vars` lists
/// them. git sets some for a hook, for `git bisect run` and for an alias.
const REPOSITORY_VARIABLES: [&str; 15] = [
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_COMMON_DIR",
    "GIT_CONFIG",
    "GIT_CONFIG_COUNT",
    "GIT_CONFIG_PARAMETERS",
    "GIT_DIR",
    "GIT_GRAFT_FILE",
    "GIT_IMPLICIT_WORK_TREE",
    "GIT_INDEX_FILE",
    "GIT_NO_REPLACE_OBJECTS",
    "GIT_OBJECT_DIRECTORY",
    "GIT_PREFIX",
    "GIT_REPLACE_REF_BASE",
    "GIT_SHALLOW_FILE",
    "GIT_WORK_TREE",
];

/// A mutant as cargo-mutants writes it. Its name is its place, `file:line:column`, and
/// the change.
#[derive(Deserialize)]
struct Mutant {
    name: String,
    package: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Verdict {
    Survived,
    OutOfTime,
    OutOfMemory,
    Caught,
    DoesNotBuild,
}

/// The mutants of a diff: those judged, by verdict, and how many of all there are.
#[derive(Debug, PartialEq, Eq)]
struct Report {
    of: usize,
    judged: BTreeMap<Verdict, Vec<String>>,
}

#[derive(Deserialize)]
struct Outcomes {
    outcomes: Vec<Judged>,
}

#[derive(Deserialize)]
struct Judged {
    scenario: Scenario,
    summary: String,
    log_path: String,
}

#[derive(Deserialize)]
enum Scenario {
    Baseline,
    Mutant(Mutant),
}

pub(crate) fn run(root: &Path, args: &[&str]) -> Outcome {
    let ["--base", base] = args else {
        return Err(Failure::Gate(
            "usage: cargo xtask mutants --base REV".into(),
        ));
    };
    if base.starts_with('-') {
        return Err(Failure::Gate(format!("mutants: {base} is not a revision")));
    }
    if !cfg!(target_os = "linux") {
        return Err(Failure::Gate(
            "mutants: it runs on Linux only, where the memory of a mutant that spins is bounded"
                .into(),
        ));
    }
    let out = root.join("target/mutants");
    if out.exists() {
        std::fs::remove_dir_all(&out)
            .map_err(|e| Failure::Gate(format!("cannot remove {}: {e}", out.display())))?;
    }
    std::fs::create_dir_all(&out)
        .map_err(|e| Failure::Gate(format!("cannot make {}: {e}", out.display())))?;
    let diff = out.join("changes.diff");
    std::fs::write(&diff, changes(root, base)?)
        .map_err(|e| Failure::Gate(format!("cannot write {}: {e}", diff.display())))?;
    let diff = diff.to_string_lossy();
    let of = list(root, &["--in-diff", &diff])?.len();
    let report = if of == 0 {
        Report::empty(&list(root, &[])?)?
    } else {
        let whole = test(root, &diff, &out.to_string_lossy())?;
        Report::new(of, judged(&out.join("mutants.out"))?, whole)?
    };
    println!("{}", report.render(base));
    Ok(())
}

/// A git command on the repository at `root`, whatever repository the environment names.
fn git_in(root: &Path) -> Command {
    let mut command = Command::new("git");
    for name in REPOSITORY_VARIABLES {
        command.env_remove(name);
    }
    command.current_dir(root);
    command
}

/// What the commits since `base` left `HEAD` changed the Rust files, as cargo-mutants
/// reads it: it cannot read a name that git quotes for a letter such as `é`.
/// It refuses a tree with anything that is not committed: the mutants would be those of the
/// commits, in copies of a tree that is not theirs, and a change only there would read as
/// none.
fn changes(root: &Path, base: &str) -> Result<String, Failure> {
    let uncommitted = run::captured(
        git_in(root).args(["status", "--porcelain", "--untracked-files=normal"]),
        "git status",
    )?;
    if !uncommitted.is_empty() {
        return Err(Failure::Gate(format!(
            "mutants: it judges what is committed, and this is not. Commit it, or remove it, \
             then run again:\n{uncommitted}"
        )));
    }
    run::captured(
        git_in(root)
            .args([
                "-c",
                "core.quotePath=false",
                "diff",
                "--no-ext-diff",
                "--no-textconv",
                "--no-color",
                "--src-prefix=a/",
                "--dst-prefix=b/",
            ])
            .arg(format!("{base}...HEAD"))
            .args(["--", "*.rs"]),
        &format!("git diff {base}...HEAD"),
    )
}

/// The arguments that pick the mutants of [`CRATES`].
fn selection() -> Vec<&'static str> {
    let mut args = vec!["mutants", "--no-config", "--exclude-re", TEXT];
    args.extend(CRATES.iter().flat_map(|name| ["-p", name]));
    args
}

/// The mutants of [`CRATES`] that `filter` leaves. cargo-mutants prints no list at all when
/// a diff has none.
fn list(root: &Path, filter: &[&str]) -> Result<Vec<Mutant>, Failure> {
    let listed = run::captured(
        run::cargo_command()
            .args(selection())
            .args(filter)
            .args(["--list", "--json"])
            .current_dir(root),
        "cargo mutants --list",
    )?;
    if listed.trim().is_empty() {
        return Ok(Vec::new());
    }
    serde_json::from_str(&listed)
        .map_err(|e| Failure::Gate(format!("mutants: cannot read the list of mutants: {e}")))
}

/// Refuses a cargo-mutants that finds no mutant in one of [`CRATES`], `all` being those it
/// finds without a diff: that it finds none in a diff then says nothing of the diff. It
/// only warns of a crate it does not find.
fn finds_mutants(all: &[Mutant]) -> Outcome {
    match CRATES
        .iter()
        .find(|name| !all.iter().any(|mutant| mutant.package == **name))
    {
        None => Ok(()),
        Some(name) => Err(Failure::Gate(format!(
            "mutants: `cargo mutants` finds no mutant in the whole of {name}: it does not work \
             here, or the crate has another name"
        ))),
    }
}

/// The `--config` value that gives each test process [`TEST_BYTES`] and no more.
fn limited_tests() -> String {
    format!("target.\"cfg(all())\".runner=[\"prlimit\",\"--as={TEST_BYTES}\"]")
}

fn test_args(diff: &str, out: &str) -> Vec<String> {
    let mut args: Vec<String> = selection().into_iter().map(str::to_owned).collect();
    args.extend([
        format!("--in-diff={diff}"),
        "--shuffle".to_owned(),
        format!("--jobs={JOBS}"),
        "--test-tool=nextest".to_owned(),
        format!("--timeout-multiplier={TEST_TIME_FACTOR}"),
        format!("--minimum-test-timeout={LEAST_TEST_SECS}"),
        format!("--cargo-arg=--config={}", limited_tests()),
        "--cargo-test-arg=--max-fail=1:immediate".to_owned(),
        format!("--cargo-test-arg=--test-threads={TEST_THREADS}"),
        format!("--output={out}"),
    ]);
    args
}

/// Tests the mutants of `diff`, and says whether it got through all of them. It is
/// interrupted, not killed, when the time is over: only then does cargo-mutants end what
/// it started.
fn test(root: &Path, diff: &str, out: &str) -> Result<bool, Failure> {
    let cargo = run::cargo_command();
    let mut command = Command::new("timeout");
    command
        .args(["--signal=INT", &BUDGET_SECS.to_string()])
        .arg(cargo.get_program())
        .args(test_args(diff, out))
        .current_dir(root)
        .env("CARGO_INCREMENTAL", "1")
        .stdin(Stdio::null())
        .stdout(std::io::stderr());
    for (name, _) in cargo.get_envs().filter(|(_, value)| value.is_none()) {
        command.env_remove(name);
    }
    for name in ["CARGO_TARGET_DIR", "NEXTEST_PROFILE"] {
        command.env_remove(name);
    }
    let status = command
        .status()
        .map_err(|e| Failure::Gate(format!("could not start `timeout cargo mutants`: {e}")))?;
    finished(status.code())
}

/// Whether cargo-mutants judged every mutant (0, or with survivors 2, or with tests that
/// timed out 3), or was stopped by the budget.
fn finished(code: Option<i32>) -> Result<bool, Failure> {
    match code {
        Some(0 | 2 | 3) => Ok(true),
        Some(TIMED_OUT) => Ok(false),
        Some(4) => Err(Failure::Gate(
            "mutants: the tests fail or do not build without a mutant, so none was judged".into(),
        )),
        Some(5) => Err(Failure::Gate(
            "mutants: the files differ from HEAD: commit the change, then run again".into(),
        )),
        code => Err(Failure::Gate(format!(
            "mutants: `cargo mutants` did not run to its end (exit code {code:?})"
        ))),
    }
}

/// The verdicts of `out/outcomes.json`, which cargo-mutants writes again after each
/// mutant; none if it judged nothing.
fn judged(out: &Path) -> Result<BTreeMap<Verdict, Vec<String>>, Failure> {
    let path = out.join("outcomes.json");
    if !path.exists() {
        return Ok(BTreeMap::new());
    }
    verdicts(&run::read(&path)?, |log| run::read(&out.join(log)))
}

fn verdicts(
    outcomes: &str,
    read: impl Fn(&str) -> Result<String, Failure>,
) -> Result<BTreeMap<Verdict, Vec<String>>, Failure> {
    let parsed: Outcomes = serde_json::from_str(outcomes)
        .map_err(|e| Failure::Gate(format!("mutants: cannot read outcomes.json: {e}")))?;
    let mut judged: BTreeMap<Verdict, Vec<String>> = BTreeMap::new();
    for outcome in parsed.outcomes {
        let Scenario::Mutant(mutant) = outcome.scenario else {
            continue;
        };
        let verdict = verdict(&outcome.summary, &read(&outcome.log_path)?).ok_or_else(|| {
            Failure::Gate(format!(
                "mutants: no verdict on {}: `{}`",
                mutant.name, outcome.summary
            ))
        })?;
        judged.entry(verdict).or_default().push(mutant.name);
    }
    for names in judged.values_mut() {
        names.sort();
    }
    Ok(judged)
}

fn verdict(summary: &str, log: &str) -> Option<Verdict> {
    match summary {
        "MissedMutant" => Some(Verdict::Survived),
        "CaughtMutant" if log.contains(OUT_OF_MEMORY) => Some(Verdict::OutOfMemory),
        "CaughtMutant" => Some(Verdict::Caught),
        "Timeout" => Some(Verdict::OutOfTime),
        "Unviable" => Some(Verdict::DoesNotBuild),
        _ => None,
    }
}

impl Report {
    /// The report of a diff without a mutant, `all` being those found without a diff.
    fn empty(all: &[Mutant]) -> Result<Self, Failure> {
        finds_mutants(all)?;
        Ok(Self {
            of: 0,
            judged: BTreeMap::new(),
        })
    }

    /// The report of a run over `of` mutants that got through all of them (`whole`) or ran
    /// out of time, if it is [`Self::usable`].
    fn new(
        of: usize,
        judged: BTreeMap<Verdict, Vec<String>>,
        whole: bool,
    ) -> Result<Self, Failure> {
        let report = Self { of, judged };
        report.usable(whole)?;
        Ok(report)
    }

    fn names(&self, verdict: Verdict) -> &[String] {
        self.judged.get(&verdict).map_or(&[], Vec::as_slice)
    }

    fn total(&self) -> usize {
        self.judged.values().map(Vec::len).sum()
    }

    /// Refuses a run that judged nothing, and one that left out mutants although it got
    /// through all of them (`whole`).
    fn usable(&self, whole: bool) -> Outcome {
        let judged = self.total();
        if judged == 0 {
            Err(Failure::Gate(format!(
                "mutants: none of the {} mutants was judged{}",
                self.of,
                if whole {
                    ""
                } else {
                    " before the time ran out"
                }
            )))
        } else if whole && judged != self.of {
            Err(Failure::Gate(format!(
                "mutants: {judged} of the {} mutants were judged, and the time had not run out",
                self.of
            )))
        } else {
            Ok(())
        }
    }

    fn render(&self, base: &str) -> String {
        let crates = CRATES.join(" and ");
        let mut text = "## Mutants\n\n".to_owned();
        if self.of == 0 {
            let _ = write!(
                text,
                "No mutant was tried of the lines of {crates} changed since {base}: \
                 none was found. The mutants of `Debug` text are not tried."
            );
            return text;
        }
        let survived = self.names(Verdict::Survived);
        let _ = write!(
            text,
            "{} of the {} mutants of the lines of {crates} changed since {base} were judged: \
             {} survived, {} failed a test, {} were ended by a limit, {} do not build. \
             The mutants of `Debug` text are not tried.",
            self.total(),
            self.of,
            survived.len(),
            self.names(Verdict::Caught).len(),
            self.names(Verdict::OutOfTime).len() + self.names(Verdict::OutOfMemory).len(),
            self.names(Verdict::DoesNotBuild).len(),
        );
        let missing = self.of - self.total();
        if missing > 0 {
            let _ = write!(
                text,
                "\n\n**{missing} were not run**: the time ran out ({BUDGET_SECS} s)."
            );
        }
        for (verdict, title) in [
            (
                Verdict::Survived,
                "No test of their own crate fails on these, though one of another crate may. \
                 Write the test that does, unless the mutant behaves the same:",
            ),
            (
                Verdict::OutOfTime,
                "The tests of these did not end in time:",
            ),
            (
                Verdict::OutOfMemory,
                "The tests of these ran out of memory:",
            ),
        ] {
            let names = self.names(verdict);
            if !names.is_empty() {
                let _ = write!(text, "\n\n{title}\n");
                for name in names {
                    let _ = write!(text, "\n- `{name}`");
                }
            }
        }
        text
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Deref;
    use std::path::PathBuf;

    use super::*;

    const WEAK: &str = "messaging/messaging-proto/src/a.rs:4:9: replace && with || in f";
    const SPINS: &str = "messaging/messaging-proto/src/a.rs:7:9: replace <= with < in due";

    fn outcomes(mutants: &[(&str, &str)]) -> String {
        let mut all = vec![serde_json::json!({
            "scenario": "Baseline",
            "summary": "Success",
            "log_path": "log/baseline.log",
            "phase_results": [],
        })];
        all.extend(mutants.iter().map(|(name, summary)| {
            serde_json::json!({
                "scenario": {"Mutant": {
                    "name": name,
                    "package": "messaging-proto",
                    "genre": "BinaryOperator",
                }},
                "summary": summary,
                "log_path": "log/one.log",
                "phase_results": [],
            })
        }));
        serde_json::json!({"outcomes": all, "end_time": null}).to_string()
    }

    fn report(of: usize, mutants: &[(&str, &str)], log: &str) -> Report {
        let judged = verdicts(&outcomes(mutants), |_| Ok(log.to_owned())).unwrap();
        Report { of, judged }
    }

    #[test]
    fn a_mutant_no_test_fails_on_is_named_by_file_and_line() {
        let report = report(2, &[(WEAK, "MissedMutant"), ("b", "CaughtMutant")], "");
        let text = report.render("main");
        assert!(text.contains(&format!("- `{WEAK}`")), "{text}");
        assert!(text.contains("2 of the 2 mutants"), "{text}");
        assert!(text.contains("1 survived, 1 failed a test"), "{text}");
        assert!(!text.contains("`b`"), "{text}");
        assert!(text.contains("one of another crate may"), "{text}");
        assert!(!text.contains("not run"), "{text}");
    }

    #[test]
    fn a_mutant_ended_by_a_limit_is_named_as_such_and_not_as_caught() {
        let slow = report(1, &[(SPINS, "Timeout")], "");
        assert_eq!(slow.names(Verdict::OutOfTime), [SPINS]);
        let log = "memory allocation of 268435456 bytes failed\n SIGABRT [ 1.2s] core";
        let big = report(1, &[(SPINS, "CaughtMutant")], log);
        assert_eq!(big.names(Verdict::OutOfMemory), [SPINS]);
        for (text, title) in [
            (slow.render("main"), "did not end in time"),
            (big.render("main"), "ran out of memory"),
        ] {
            assert!(text.contains(title), "{text}");
            assert!(text.contains(&format!("- `{SPINS}`")), "{text}");
            assert!(
                text.contains("0 failed a test, 1 were ended by a limit"),
                "{text}"
            );
        }
    }

    #[test]
    fn the_mutants_the_time_did_not_reach_are_counted() {
        let report = report(41, &[("a", "CaughtMutant"), ("b", "Unviable")], "");
        assert!(report.usable(false).is_ok());
        let text = report.render("main");
        assert!(text.contains("2 of the 41 mutants"), "{text}");
        assert!(text.contains("**39 were not run**"), "{text}");
    }

    #[test]
    fn a_run_that_judged_nothing_or_lost_mutants_is_refused() {
        assert!(report(3, &[], "").usable(false).is_err());
        assert!(report(3, &[], "").usable(true).is_err());
        assert!(
            report(3, &[("a", "CaughtMutant")], "")
                .usable(true)
                .is_err()
        );
        assert!(report(1, &[("a", "CaughtMutant")], "").usable(true).is_ok());
    }

    #[test]
    fn a_result_without_a_verdict_is_refused() {
        let failed = verdicts(&outcomes(&[(WEAK, "Failure")]), |_| Ok(String::new()));
        assert!(failed.unwrap_err().to_string().contains(WEAK));
        assert!(verdicts("{}", |_| Ok(String::new())).is_err());
    }

    #[test]
    fn only_an_exit_code_of_a_run_that_judged_is_accepted() {
        for code in [0, 2, 3] {
            assert!(finished(Some(code)).unwrap(), "{code}");
        }
        assert!(!finished(Some(TIMED_OUT)).unwrap());
        for code in [
            Some(1),
            Some(4),
            Some(5),
            Some(70),
            Some(101),
            Some(137),
            None,
        ] {
            assert!(finished(code).is_err(), "{code:?}");
        }
    }

    #[test]
    fn a_tool_that_finds_no_mutant_in_a_whole_crate_is_refused() {
        let found = |packages: &[&str]| -> Vec<Mutant> {
            packages
                .iter()
                .map(|package| Mutant {
                    name: WEAK.to_owned(),
                    package: (*package).to_owned(),
                })
                .collect()
        };
        assert!(finds_mutants(&found(&CRATES)).is_ok());
        assert!(finds_mutants(&found(&[])).is_err());
        for missing in CRATES {
            let others: Vec<&str> = CRATES.into_iter().filter(|name| *name != missing).collect();
            let refused = finds_mutants(&found(&others)).unwrap_err().to_string();
            assert!(refused.contains(missing), "{refused}");
        }
    }

    fn git(root: &Path, args: &[&str]) {
        let status = git_in(root).args(args).status().unwrap();
        assert!(status.success(), "git {args:?}");
    }

    fn commit(root: &Path, file: &str) {
        std::fs::write(root.join(file), "fn f() {}\n").unwrap();
        git(root, &["add", "."]);
        git(
            root,
            &["commit", "--quiet", "--no-verify", "--message", file],
        );
    }

    /// The settings of a scratch repository, over those of who runs the tests.
    const SETTINGS: &str = "
[user]
    name = mutants
    email = mutants@invalid
[commit]
    gpgSign = false
[core]
    hooksPath = /dev/null
    excludesFile = /dev/null
    attributesFile = /dev/null
    autocrlf = false
    fsmonitor = false
";

    /// A repository with one commit, removed when it is dropped.
    struct Scratch(PathBuf);

    impl Scratch {
        fn new(name: &str) -> Self {
            let root =
                std::env::temp_dir().join(format!("xtask-mutants-{}-{name}", std::process::id()));
            let _ = std::fs::remove_dir_all(&root);
            std::fs::create_dir_all(&root).unwrap();
            let scratch = Self(root);
            git(
                &scratch,
                &[
                    "-c",
                    "core.hooksPath=/dev/null",
                    "init",
                    "--quiet",
                    "--template=",
                    "--initial-branch=main",
                ],
            );
            let config = scratch.join(".git/config");
            let made = std::fs::read_to_string(&config).unwrap();
            std::fs::write(&config, made + SETTINGS).unwrap();
            commit(&scratch, "first.rs");
            scratch
        }
    }

    impl Deref for Scratch {
        type Target = Path;

        fn deref(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn a_repository_that_the_environment_names_is_neither_read_nor_written() {
        let named = Scratch::new("named");
        let state = || {
            ["log --all --format=%s", "status --porcelain"]
                .map(|args| run::captured(git_in(&named).args(args.split(' ')), args).unwrap())
        };
        let before = state();
        for (variable, path) in [("GIT_DIR", ".git"), ("GIT_INDEX_FILE", ".git/index")] {
            let test = "mutants::tests::what_the_base_gained_since_it_was_left_is_not_a_change";
            let output = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", test])
                .env(variable, named.join(path))
                .output()
                .unwrap();
            let printed = String::from_utf8_lossy(&output.stdout);
            assert!(printed.contains("1 passed"), "{variable}: {printed}");
            assert_eq!(state(), before, "{variable}");
        }
    }

    #[test]
    fn a_changed_file_is_named_as_it_is_and_not_quoted() {
        let root = Scratch::new("names");
        commit(&root, "é.rs");
        let diff = changes(&root, "HEAD~1").unwrap();
        assert!(diff.contains("+++ b/é.rs\n"), "{diff}");
    }

    #[test]
    fn a_change_that_is_not_committed_is_refused() {
        let root = Scratch::new("uncommitted");
        commit(&root, "second.rs");
        let clean = changes(&root, "HEAD~1");
        std::fs::write(root.join("new.rs"), "").unwrap();
        let untracked = changes(&root, "HEAD~1");
        std::fs::remove_file(root.join("new.rs")).unwrap();
        std::fs::write(root.join("first.rs"), "").unwrap();
        let changed = changes(&root, "HEAD~1");
        assert!(clean.is_ok(), "{clean:?}");
        for (refused, file) in [(untracked, "new.rs"), (changed, "first.rs")] {
            let refused = refused.unwrap_err().to_string();
            assert!(refused.contains("commit"), "{refused}");
            assert!(refused.contains(file), "{refused}");
        }
    }

    #[test]
    fn a_report_says_that_debug_text_is_not_tried_and_never_that_there_is_no_mutant() {
        let none = report(0, &[], "").render("main");
        assert!(none.contains("No mutant was tried"), "{none}");
        assert!(!none.contains("have no mutant"), "{none}");
        for text in [
            none,
            report(1, &[(WEAK, "CaughtMutant")], "").render("main"),
        ] {
            assert!(
                text.contains("mutants of `Debug` text are not tried"),
                "{text}"
            );
        }
    }

    #[test]
    fn no_report_is_made_of_a_run_that_lost_mutants_or_of_a_tool_that_finds_none() {
        let one = || report(3, &[("a", "CaughtMutant")], "").judged;
        assert!(Report::new(3, one(), true).is_err());
        assert!(Report::new(3, one(), false).is_ok());
        assert!(Report::new(1, one(), true).is_ok());
        assert!(Report::empty(&[]).is_err());
    }

    #[test]
    fn what_the_base_gained_since_it_was_left_is_not_a_change() {
        let root = Scratch::new("base");
        git(&root, &["branch", "base"]);
        commit(&root, "ours.rs");
        git(&root, &["checkout", "--quiet", "base"]);
        commit(&root, "theirs.rs");
        git(&root, &["checkout", "--quiet", "-"]);
        let diff = changes(&root, "base").unwrap();
        assert!(diff.contains("b/ours.rs"), "{diff}");
        assert!(!diff.contains("theirs.rs"), "{diff}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_test_process_gets_no_more_than_its_address_space() {
        let config: toml::Table = toml::from_str(&limited_tests()).unwrap();
        let runner: Vec<String> = config["target"]["cfg(all())"]["runner"]
            .clone()
            .try_into()
            .unwrap();
        let output = Command::new(&runner[0])
            .args(&runner[1..])
            .args(["sh", "-c", "ulimit -v"])
            .output()
            .unwrap();
        let kibibytes = String::from_utf8(output.stdout).unwrap();
        assert_eq!(kibibytes.trim(), (TEST_BYTES / 1024).to_string());
    }
}

use std::path::Path;
use std::process::{Command, Stdio};

use crate::{Failure, Outcome, arch, ratchet, selftest};

const CANARY: &str = "harness-canary";

pub(crate) fn lint(root: &Path) -> Outcome {
    static_steps(root)?;
    eprintln!("\nlint: all gates passed");
    Ok(())
}

pub(crate) fn check(root: &Path) -> Outcome {
    static_steps(root)?;
    step("tests", || tests(root))?;
    step("doctests", || {
        cargo(root, &["test", "--doc", "--workspace", "--exclude", CANARY])
    })?;
    eprintln!("\ncheck: all gates passed");
    Ok(())
}

/// The static gate: every step of `check` that runs no test. The agent Stop hook
/// runs only these, through `lint` (docs/adr/0020).
fn static_steps(root: &Path) -> Outcome {
    step("fmt", || {
        cargo(root, &["fmt", "--all", "--", "--check"])
            .map_err(|e| with_hint(e, "run `cargo xtask fmt`"))
    })?;
    step("comments (R-020)", || comments(root, &[]))?;
    step("arch-check", || arch::run(root))?;
    step("ratchet", || ratchet::run(root))?;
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
    check(root)?;
    step("ast-grep rule tests", || {
        exec(
            Command::new("ast-grep")
                .args(["test", "--skip-snapshot-tests"])
                .current_dir(root),
            "ast-grep test",
        )
    })?;
    step("lint-selftest", || selftest::run(root))?;
    step("cargo-deny", || {
        if !tool_available("cargo", &["deny", "--version"]) && !in_ci() {
            eprintln!("  skipped: cargo-deny not installed (required in CI)");
            return Ok(());
        }
        cargo(root, &["deny", "--locked", "check"])
    })?;
    eprintln!("\nci: all gates passed");
    Ok(())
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

pub(crate) fn install_git_hooks(root: &Path) -> Outcome {
    exec(
        Command::new("git")
            .args(["config", "core.hooksPath", ".githooks"])
            .current_dir(root),
        "git config core.hooksPath",
    )?;
    eprintln!(
        "git hooks installed: .githooks/pre-commit runs `cargo xtask check` unless only Markdown is staged"
    );
    Ok(())
}

fn tests(root: &Path) -> Outcome {
    if tool_available("cargo", &["nextest", "--version"]) {
        return cargo(
            root,
            &[
                "nextest",
                "run",
                "--workspace",
                "--exclude",
                CANARY,
                "--no-tests=pass",
            ],
        );
    }
    if in_ci() {
        return Err(Failure::Gate("cargo-nextest is required in CI".into()));
    }
    eprintln!("  cargo-nextest not installed; falling back to cargo test");
    cargo(
        root,
        &["test", "--workspace", "--exclude", CANARY, "--all-targets"],
    )
}

fn step(name: &str, f: impl FnOnce() -> Outcome) -> Outcome {
    eprintln!("==> {name}");
    f().map_err(|e| match e {
        Failure::Gate(msg) => Failure::Gate(format!("gate `{name}` failed: {msg}")),
        blocking @ Failure::Blocking(_) => blocking,
    })
}

pub(crate) fn cargo(root: &Path, args: &[&str]) -> Outcome {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    exec(
        Command::new(cargo).args(args).current_dir(root),
        &format!("cargo {}", args.join(" ")),
    )
}

/// Runs cargo with `args` and the environment variables `env` added.
pub(crate) fn cargo_with(root: &Path, args: &[&str], env: &[(&str, &str)]) -> Outcome {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let mut label: Vec<String> = env.iter().map(|(k, v)| format!("{k}={v}")).collect();
    label.push(format!("cargo {}", args.join(" ")));
    let label = label.join(" ");
    exec(
        Command::new(cargo)
            .args(args)
            .envs(env.iter().copied())
            .current_dir(root),
        &label,
    )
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

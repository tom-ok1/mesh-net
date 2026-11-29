//! Single entry point for every gate. The same commands run locally, in agent
//! hooks, in the git pre-commit hook and in CI: `lint` when an agent stops,
//! `check` on a commit that stages anything but Markdown, `ci` in CI
//! (docs/adr/0020).

mod arch;
mod ddil;
mod hooks;
mod ratchet;
mod run;
mod selftest;

use std::path::PathBuf;
use std::process::ExitCode;

const USAGE: &str = "\
cargo xtask <command>

Gates:
  lint             static gate: fmt, ast-grep, arch-check, ratchet, clippy (agent Stop hook)
  check            fast gate: lint + tests but the 100-node simulations, doctests
                   (git pre-commit hook, unless only Markdown is staged)
  ci               check + the 100-node simulations + lint-selftest + ast-grep rule tests + cargo-deny

DDIL runs (docs/adr/0023):
  ddil [--seeds N] the in-process run, every profile and scenario over N seeds (3);
                   prints the table, fails where it differs from harness/ddil-expectations.txt
  ddil-netns       builds the examples ddil_node and ddil_netns and runs the netns harness
                   (Linux, sudo -E when not root)

Individual steps:
  fmt              format the workspace
  arch-check       enforce crate dependency rules from harness/arch.toml
  ratchet          enforce lint-exception budget from harness/expect-baseline.toml
  lint-selftest    prove every clippy rule in harness/canary/expected.toml still fires
  comments         ast-grep scan (R-020)

Plumbing:
  hook post-edit   Claude Code PostToolUse hook (reads hook JSON on stdin)
  hook stop        Claude Code Stop hook (reads hook JSON on stdin)
  pre-commit       git pre-commit hook: check, skipped when only Markdown is staged
  install-git-hooks  point git at .githooks/
";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let root = workspace_root();
    let result = match args.as_slice() {
        ["lint"] => run::lint(&root),
        ["check"] => run::check(&root),
        ["ci"] => run::ci(&root),
        ["fmt"] => run::fmt(&root),
        ["arch-check"] => arch::run(&root),
        ["ratchet"] => ratchet::run(&root),
        ["lint-selftest"] => selftest::run(&root),
        ["comments"] => run::comments(&root, &[]),
        ["hook", "post-edit"] => hooks::post_edit(&root),
        ["hook", "stop"] => hooks::stop(&root),
        ["pre-commit"] => hooks::pre_commit(&root),
        ["install-git-hooks"] => run::install_git_hooks(&root),
        ["ddil", rest @ ..] => ddil::run(&root, rest),
        ["ddil-netns", rest @ ..] => ddil::netns(&root, rest),
        _ => {
            eprint!("{USAGE}");
            return ExitCode::from(64);
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(failure) => {
            eprintln!("\n{failure}");
            failure.exit_code()
        }
    }
}

/// Layer directories, lowest first (docs/adr/0010, docs/adr/0022). A product crate
/// lives directly under one of them, and its layer is that directory. Any crate may
/// depend on a crate of the lowest layer, model.
pub(crate) const LAYERS: [&str; 3] = ["model", "messaging", "coordination"];

/// The layer that a crate of a higher layer reaches only through [`CONTRACT_CRATES`]
/// and [`DEV_CONTRACT_CRATES`] (docs/adr/0010, docs/adr/0022).
pub(crate) const CONTRACT_LAYER: &str = "messaging";

/// The messaging crates a crate of a higher layer may depend on directly (docs/adr/0010,
/// docs/adr/0012, docs/adr/0022).
pub(crate) const CONTRACT_CRATES: [&str; 2] = ["messaging-node", "messaging-sim"];

/// The messaging crates a crate of a higher layer may use in its tests only: as a dev
/// dependency, never a normal or build one (docs/adr/0015).
pub(crate) const DEV_CONTRACT_CRATES: [&str; 1] = ["messaging-link-memory"];

/// Workspace members that belong to no layer.
pub(crate) const TOOLING_CRATES: [&str; 2] = ["xtask", "harness-canary"];

fn workspace_root() -> PathBuf {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    manifest_dir
        .parent()
        .map_or(manifest_dir.clone(), std::path::Path::to_path_buf)
}

#[derive(Debug)]
pub(crate) enum Failure {
    Gate(String),
    Blocking(String),
}

impl Failure {
    fn exit_code(&self) -> ExitCode {
        match self {
            Failure::Gate(_) => ExitCode::FAILURE,
            Failure::Blocking(_) => ExitCode::from(2),
        }
    }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Failure::Gate(msg) | Failure::Blocking(msg) => f.write_str(msg),
        }
    }
}

pub(crate) type Outcome = Result<(), Failure>;

//! Single entry point for every gate. The same commands run locally, in agent
//! hooks and in CI: `lint` when an agent stops, `check` on demand. On every pull
//! request and push to main CI runs `ci-gate`, `real-clock` and the shares of
//! `simulations`, which together are `ci`, `ddil`, and `client-python`; on every pull
//! request also the shares of `ddil-netns`, and `guard`.

mod arch;
mod ddil;
mod dist;
mod documents;
mod events;
mod guard;
mod hooks;
mod ratchet;
mod run;
mod selftest;
mod shares;

use std::path::PathBuf;
use std::process::ExitCode;

const USAGE: &str = "\
cargo xtask <command>

Gates:
  lint             static gate: fmt, ast-grep, arch-check, ratchet, documents, events, clippy
                   (agent Stop hook)
  check            fast gate: lint + tests but the 100-node simulations (on demand)
  ci               check + the 100-node simulations + lint-selftest + ast-grep rule tests + cargo-deny
                   (what CI runs as `ci-gate`, `real-clock` and `simulations`)
  ci-gate          ci but the 100-node simulations and the real-clock tests (the CI job `gate`)
  real-clock       the tests of the nextest group real-clock that ci-gate leaves out
                   (the CI job `real-clock`)
  simulations [--partition K/N]
                   the 100-node simulations, or share K of N, dealt by how long each takes
                   (the CI jobs `simulations`)

DDIL runs:
  ddil [--seeds N] the in-process run, every profile and scenario over N seeds (3);
                   prints the table, fails where it differs from harness/ddil-expectations.txt
                   (the CI job `ddil`)
  ddil [--seeds N] --partition K/N
                   share K of N of its cells, added to target/verify/ddil; no table
  ddil --table     the table of the cells already in target/verify/ddil
  ddil-netns       builds the example ddil_netns and runs it as the netns harness and its nodes
                   (Linux, sudo -E when not root)
  ddil-netns --partition K/N
                   the same, playing share K of N of the netns run's cells (the CI jobs
                   `ddil-netns`)

Releases:
  dist [--target T] [--tag vX.Y.Z]
                   meshd in release mode for one target (the host's), packed with
                   mesh.proto, the systemd files and the sample configuration into
                   target/dist, with its SHA-256, once the binary built takes that
                   configuration (the release job `meshd`)
  deb [--target T] [--tag vX.Y.Z] [--revision N]
                   the same build as the Debian package meshd_<version>-<N>_<arch>.deb
                   (amd64 or arm64; N is 1 without --revision) in target/dist, with
                   its SHA-256: meshd in /usr/bin, the systemd unit and sysusers
                   file, the rest of the archive under /usr/share/doc/meshd, and no
                   /etc/meshd/meshd.toml; it starts nothing (dpkg-deb; the release
                   job `meshd`, and deploy/ansible installs it)
  client-python [--tag vX.Y.Z]
                   the Python client's sdist and wheel, built, installed and tested
                   against a meshd built here, in target/client-python (python3 with
                   venv, and the network; the CI job `client-python`)

Individual steps:
  fmt              format the workspace
  arch-check       enforce crate dependency rules from harness/arch.toml
  ratchet          enforce lint-exception budget from harness/expect-baseline.toml
  lint-selftest    prove every clippy rule in harness/canary/expected.toml still fires
  comments         ast-grep scan (R-020)
  documents        refuse a prose document harness/documents.toml does not list (R-104)
  events           check the event catalog in docs/architecture.md against every tracing
                   call of the product crates (R-022)
  guard --base REV refuse a test of REV gone, ignored, should_panic or under a new cfg
                   (R-101; the CI job `guard`, on pull requests)

Plumbing:
  hook post-edit   Claude Code PostToolUse hook (reads hook JSON on stdin)
  hook stop        Claude Code Stop hook (reads hook JSON on stdin)
";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let root = workspace_root();
    let result = match args.as_slice() {
        ["lint"] => run::lint(&root),
        ["check"] => run::check(&root),
        ["ci"] => run::ci(&root),
        ["ci-gate"] => run::ci_gate(&root),
        ["real-clock"] => run::real_clock(&root),
        ["simulations", rest @ ..] => run::simulations_command(&root, rest),
        ["fmt"] => run::fmt(&root),
        ["arch-check"] => arch::run(&root),
        ["ratchet"] => ratchet::run(&root),
        ["lint-selftest"] => selftest::run(&root),
        ["comments"] => run::comments(&root, &[]),
        ["documents"] => documents::run(&root),
        ["events"] => events::run(&root),
        ["guard", rest @ ..] => guard::run(&root, rest),
        ["hook", "post-edit"] => hooks::post_edit(&root),
        ["hook", "stop"] => hooks::stop(&root),
        ["ddil", rest @ ..] => ddil::run(&root, rest),
        ["ddil-netns", rest @ ..] => ddil::netns(&root, rest),
        ["dist", rest @ ..] => dist::dist(&root, rest),
        ["deb", rest @ ..] => dist::deb(&root, rest),
        ["client-python", rest @ ..] => dist::client_python(&root, rest),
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

/// Layer directories, lowest first. A
/// product crate lives directly under one of them, and its layer is that directory.
/// Any crate may depend on a crate of the lowest layer, model.
pub(crate) const LAYERS: [&str; 4] = ["model", "messaging", "coordination", "api"];

/// The layer that a crate of a higher layer reaches only through [`CONTRACT_CRATES`]
/// and [`DEV_CONTRACT_CRATES`].
pub(crate) const CONTRACT_LAYER: &str = "messaging";

/// The messaging crates a crate of a higher layer may depend on directly.
pub(crate) const CONTRACT_CRATES: [&str; 2] = ["messaging-node", "messaging-sim"];

/// The messaging crates a crate of a higher layer may use in its tests only: as a dev
/// dependency, never a normal or build one.
pub(crate) const DEV_CONTRACT_CRATES: [&str; 2] = ["messaging-link-memory", "messaging-testkit"];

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

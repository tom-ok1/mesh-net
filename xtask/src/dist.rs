//! What a release holds. xtask only starts cargo, tar, sha256sum
//! and Python; `.github/workflows/release.yml` runs these two commands and attaches
//! what they leave.
//!
//! - `dist [--target T] [--tag vX.Y.Z]`: builds meshd in release mode for one
//!   target (the host's without `--target`) and packs it with the contract, the
//!   systemd files and the sample configuration into
//!   `target/dist/meshd-<version>-<target>.tar.gz`, with its SHA-256 beside it.
//!   Before it packs, it asks the binary it built whether `meshd run` takes the
//!   sample configuration, so the target has to be one the host runs.
//! - `client-python [--tag vX.Y.Z]`: builds the Python client's sdist, and its wheel
//!   from that sdist, in a virtual environment under `target/client-python`,
//!   installs the wheel and runs its tests against a meshd built here. The two
//!   files and their SHA-256 are left in `target/client-python/dist`.
//!
//! The version is the workspace's. The Python client's has to equal it, and so has
//! `--tag` without its `v`.

use std::path::{Path, PathBuf};
use std::process::Command;

use serde::Deserialize;

use crate::run::{captured, cargo, exec, read};
use crate::{Failure, Outcome};

const DIST_USAGE: &str = "usage: cargo xtask dist [--target <triple>] [--tag v<version>]";

const CLIENT_USAGE: &str = "usage: cargo xtask client-python [--tag v<version>]";

/// The binary a release is about.
const DAEMON: &str = "meshd";

/// The Python client's project.
const CLIENT_PYTHON: &str = "clients/python";

/// The Python client's name as its files spell it.
const CLIENT_PYTHON_FILES: &str = "meshd_client";

/// The configuration the service unit starts meshd with.
const SAMPLE: &str = "packaging/meshd.toml";

/// What an archive holds beside the binary: where it is in the repository, and
/// where in the archive.
const PACKED: [(&str, &str); 7] = [
    (
        "api/api-grpc/proto/mesh/v1/mesh.proto",
        "proto/mesh/v1/mesh.proto",
    ),
    (
        "api/api-grpc/proto/mesh/admin/v1/admin.proto",
        "proto/mesh/admin/v1/admin.proto",
    ),
    ("packaging/systemd/meshd.service", "systemd/meshd.service"),
    ("packaging/sysusers.d/meshd.conf", "sysusers.d/meshd.conf"),
    (SAMPLE, "meshd.toml"),
    ("api/meshd/examples/meshd.toml", "examples/meshd.toml"),
    ("README.md", "README.md"),
];

/// What an archive holds at its root when the repository has it.
const PACKED_IF_PRESENT: [&str; 3] = ["LICENSE", "LICENSE-MIT", "LICENSE-APACHE"];

#[derive(Debug, Default, PartialEq, Eq)]
struct Args {
    target: Option<String>,
    tag: Option<String>,
}

/// `--target` and `--tag`, once each at most, in any order.
fn parse(args: &[&str], usage: &str, takes_target: bool) -> Result<Args, Failure> {
    let unexpected = || Failure::Gate(format!("{usage}: unexpected `{}`", args.join(" ")));
    let mut parsed = Args::default();
    let mut rest = args;
    loop {
        rest = match rest {
            [] => return Ok(parsed),
            ["--target", target, tail @ ..] if takes_target && parsed.target.is_none() => {
                parsed.target = Some((*target).to_owned());
                tail
            }
            ["--tag", tag, tail @ ..] if parsed.tag.is_none() => {
                parsed.tag = Some((*tag).to_owned());
                tail
            }
            _ => return Err(unexpected()),
        };
    }
}

#[derive(Deserialize)]
struct CargoManifest {
    workspace: Workspace,
}

#[derive(Deserialize)]
struct Workspace {
    package: Versioned,
}

#[derive(Deserialize)]
struct PyProject {
    project: Versioned,
}

#[derive(Deserialize)]
struct Versioned {
    version: String,
}

/// The version of a release: the workspace's, which the Python client's and the
/// tag, when one is given, have to equal.
fn release_version(
    cargo_manifest: &str,
    pyproject: &str,
    tag: Option<&str>,
) -> Result<String, Failure> {
    let cargo: CargoManifest = toml::from_str(cargo_manifest)
        .map_err(|e| Failure::Gate(format!("Cargo.toml has no workspace version: {e}")))?;
    let python: PyProject = toml::from_str(pyproject).map_err(|e| {
        Failure::Gate(format!(
            "{CLIENT_PYTHON}/pyproject.toml has no version: {e}"
        ))
    })?;
    let version = cargo.workspace.package.version;
    let numbers: Vec<&str> = version.split('.').collect();
    if numbers.len() != 3
        || numbers
            .iter()
            .any(|n| n.is_empty() || !n.bytes().all(|b| b.is_ascii_digit()))
    {
        return Err(Failure::Gate(format!(
            "the version {version} is not three numbers: a pre-release or a build part is \
             written one way by cargo and another by Python, so a release has neither"
        )));
    }
    if python.project.version != version {
        return Err(Failure::Gate(format!(
            "{CLIENT_PYTHON}/pyproject.toml is version {} and the workspace {version}: \
             a release is one version; make them equal",
            python.project.version
        )));
    }
    if let Some(tag) = tag
        && tag.strip_prefix('v') != Some(version.as_str())
    {
        return Err(Failure::Gate(format!(
            "the tag {tag} is not v{version}, the version of the workspace: set the version \
             in Cargo.toml and {CLIENT_PYTHON}/pyproject.toml first, then tag"
        )));
    }
    Ok(version)
}

fn version_in(root: &Path, tag: Option<&str>) -> Result<String, Failure> {
    release_version(
        &read(&root.join("Cargo.toml"))?,
        &read(&root.join(CLIENT_PYTHON).join("pyproject.toml"))?,
        tag,
    )
}

fn io(what: &str, path: &Path) -> impl FnOnce(std::io::Error) -> Failure {
    move |e| Failure::Gate(format!("cannot {what} {}: {e}", path.display()))
}

fn host_target() -> Result<String, Failure> {
    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".into());
    let version = captured(Command::new(rustc).arg("-vV"), "rustc -vV")?;
    version
        .lines()
        .find_map(|line| line.strip_prefix("host: "))
        .map(str::to_owned)
        .ok_or_else(|| Failure::Gate("`rustc -vV` names no host".into()))
}

/// Writes `<file>.sha256` beside `file` in `dir`, as `sha256sum -c` reads it there.
fn write_sha256(dir: &Path, file: &str) -> Outcome {
    let sum = captured(
        Command::new("sha256sum").arg(file).current_dir(dir),
        &format!("sha256sum {file}"),
    )?;
    let path = dir.join(format!("{file}.sha256"));
    std::fs::write(&path, sum).map_err(io("write", &path))
}

fn copy(from: &Path, to: &Path) -> Outcome {
    if let Some(parent) = to.parent() {
        std::fs::create_dir_all(parent).map_err(io("create", parent))?;
    }
    std::fs::copy(from, to).map(drop).map_err(io("copy", from))
}

fn cleared(dir: &Path) -> Outcome {
    if dir.exists() {
        std::fs::remove_dir_all(dir).map_err(io("clear", dir))?;
    }
    std::fs::create_dir_all(dir).map_err(io("create", dir))
}

pub(crate) fn dist(root: &Path, args: &[&str]) -> Outcome {
    let args = parse(args, DIST_USAGE, true)?;
    let version = version_in(root, args.tag.as_deref())?;
    let target = match args.target {
        Some(target) => target,
        None => host_target()?,
    };
    cargo(
        root,
        &[
            "build",
            "--release",
            "--locked",
            "-p",
            DAEMON,
            "--target",
            &target,
        ],
    )?;

    let out = root.join("target").join("dist");
    let name = format!("{DAEMON}-{version}-{target}");
    let stage = out.join(&name);
    cleared(&stage)?;
    let binary: PathBuf = ["target", &target, "release", DAEMON].iter().collect();
    copy(&root.join(binary), &stage.join(DAEMON))?;
    for (from, to) in PACKED {
        copy(&root.join(from), &stage.join(to))?;
    }
    for file in PACKED_IF_PRESENT {
        if root.join(file).is_file() {
            copy(&root.join(file), &stage.join(file))?;
        }
    }

    sample_is_taken(
        root,
        &stage.join(DAEMON),
        &out.join(format!("{name}.check")),
    )?;

    let archive = format!("{name}.tar.gz");
    exec(
        Command::new("tar")
            .args(["--sort=name", "--owner=0", "--group=0", "--numeric-owner"])
            .args(["-czf", &archive, &name])
            .current_dir(&out),
        &format!("tar -czf {archive} {name}"),
    )?;
    write_sha256(&out, &archive)?;
    eprintln!("\ndist: target/dist/{archive} and {archive}.sha256");
    Ok(())
}

/// Asks `daemon` whether `meshd run` would take the sample configuration. The
/// sample names no mesh, issuer or member: the question is asked for a mesh made in
/// `scratch`, whose issuer admits a node with a seed made there, in place of the
/// seed the sample names.
fn sample_is_taken(root: &Path, daemon: &Path, scratch: &Path) -> Outcome {
    const MESH: &str = "00000000000000000000000000000001";
    cleared(scratch)?;
    let (seed, issuer_seed, ledger) = (
        scratch.join("seed"),
        scratch.join("issuer.seed"),
        scratch.join("members"),
    );
    let keygen = |out: &Path, label: &str| {
        captured(
            Command::new(daemon).arg("keygen").arg("--out").arg(out),
            label,
        )
    };
    let issuer = keygen(&issuer_seed, "meshd keygen --out <scratch>/issuer.seed")?;
    let key = keygen(&seed, "meshd keygen --out <scratch>/seed")?;
    captured(
        Command::new(daemon)
            .arg("issue")
            .arg("--issuer-seed-file")
            .arg(&issuer_seed)
            .args(["--mesh", MESH, "--node", "1", "--key", key.trim()])
            .arg("--ledger")
            .arg(&ledger),
        "meshd issue --node 1 --ledger <scratch>/members",
    )?;
    exec(
        Command::new(daemon)
            .args(["check-config", "--config", SAMPLE, "--seed-file"])
            .arg(&seed)
            .args(["--mesh", MESH, "--issuer", issuer.trim(), "--members-file"])
            .arg(&ledger)
            .current_dir(root),
        &format!("meshd check-config --config {SAMPLE} for a mesh made in <scratch>"),
    )?;
    std::fs::remove_dir_all(scratch).map_err(io("clear", scratch))
}

pub(crate) fn client_python(root: &Path, args: &[&str]) -> Outcome {
    let args = parse(args, CLIENT_USAGE, false)?;
    let version = version_in(root, args.tag.as_deref())?;
    cargo(root, &["build", "--locked", "-p", DAEMON])?;

    let work = root.join("target").join("client-python");
    cleared(&work)?;
    let venv = work.join("venv");
    let system_python = std::env::var("PYTHON").unwrap_or_else(|_| "python3".into());
    exec(
        Command::new(&system_python)
            .args(["-m", "venv"])
            .arg(&venv)
            .current_dir(root),
        &format!("{system_python} -m venv target/client-python/venv"),
    )?;
    let python = venv.join("bin").join("python");
    let python_runs = |args: &[&str], env: &[(&str, &Path)]| {
        exec(
            Command::new(&python)
                .args(args)
                .envs(env.iter().copied())
                .current_dir(root),
            &format!("python {}", args.join(" ")),
        )
    };

    python_runs(&["-m", "pip", "install", "--quiet", "build"], &[])?;
    python_runs(
        &[
            "-m",
            "build",
            "--outdir",
            "target/client-python/dist",
            CLIENT_PYTHON,
        ],
        &[],
    )?;
    let wheel = format!("{CLIENT_PYTHON_FILES}-{version}-py3-none-any.whl");
    let sdist = format!("{CLIENT_PYTHON_FILES}-{version}.tar.gz");
    let installed = format!("target/client-python/dist/{wheel}[test]");
    python_runs(&["-m", "pip", "install", "--quiet", &installed], &[])?;
    let daemon = root.join("target").join("debug").join(DAEMON);
    let tests = format!("{CLIENT_PYTHON}/tests");
    python_runs(
        &["-m", "pytest", "-p", "no:cacheprovider", &tests],
        &[("MESHD_BIN", &daemon)],
    )?;

    let dist = work.join("dist");
    write_sha256(&dist, &wheel)?;
    write_sha256(&dist, &sdist)?;
    eprintln!("\nclient-python: target/client-python/dist/{wheel} and {sdist}, tested");
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use super::{Args, CLIENT_USAGE, DIST_USAGE, PACKED, parse, release_version};

    const CARGO: &str = "[workspace.package]\nversion = \"1.2.3\"\n";
    const PYTHON: &str = "[project]\nname = \"meshd-client\"\nversion = \"1.2.3\"\n";

    fn repository() -> PathBuf {
        let xtask = Path::new(env!("CARGO_MANIFEST_DIR"));
        xtask
            .parent()
            .map_or(xtask.to_path_buf(), Path::to_path_buf)
    }

    #[test]
    fn everything_an_archive_packs_is_in_the_repository() {
        for (from, _) in PACKED {
            assert!(repository().join(from).is_file(), "{from} is missing");
        }
    }

    #[test]
    fn the_repository_is_one_version() {
        let root = repository();
        let cargo = std::fs::read_to_string(root.join("Cargo.toml")).unwrap_or_default();
        let python =
            std::fs::read_to_string(root.join("clients/python/pyproject.toml")).unwrap_or_default();
        let version = release_version(&cargo, &python, None);
        assert!(version.is_ok(), "{version:?}");
    }

    #[test]
    fn the_unit_starts_meshd_on_the_paths_the_sample_configuration_names() {
        let root = repository();
        let unit = std::fs::read_to_string(root.join("packaging/systemd/meshd.service"))
            .unwrap_or_default();
        let sample = std::fs::read_to_string(root.join(super::SAMPLE)).unwrap_or_default();
        for line in [
            "ExecStart=/usr/local/bin/meshd run --config /etc/meshd/meshd.toml",
            "StateDirectory=meshd",
            "RuntimeDirectory=meshd",
            "ConfigurationDirectory=meshd",
        ] {
            assert!(unit.lines().any(|l| l == line), "the unit lacks `{line}`");
        }
        for path in ["\"/var/lib/meshd/seed\"", "\"/run/meshd/meshd.sock\""] {
            assert!(sample.contains(path), "the sample lacks {path}");
        }
    }

    /// Whether the unit's `SystemCallFilter=` lines, read in order as systemd reads
    /// them, leave each of `calls` allowed: the first line after none or after an empty
    /// one makes an allow list, or with `~` a deny list, and each later line adds to or
    /// takes from it. Knows only the sets that hold the chown family; any other name
    /// stands for itself.
    fn filter_allows(unit: &str, calls: &[&str]) -> bool {
        const FAMILY: [&str; 7] = [
            "chown", "chown32", "fchown", "fchown32", "fchownat", "lchown", "lchown32",
        ];
        // None: no filter. Some((true, s)): only s allowed. Some((false, s)): s denied.
        let mut filter: Option<(bool, std::collections::BTreeSet<&str>)> = None;
        for line in unit
            .lines()
            .filter_map(|l| l.strip_prefix("SystemCallFilter="))
        {
            if line.is_empty() {
                filter = None;
                continue;
            }
            let (allows, listed) = match line.strip_prefix('~') {
                Some(listed) => (false, listed),
                None => (true, line),
            };
            let (allow_list, set) =
                filter.get_or_insert_with(|| (allows, std::collections::BTreeSet::new()));
            for name in listed.split_whitespace() {
                let calls_of: Vec<&str> = match name {
                    "@chown" | "@privileged" | "@system-service" => FAMILY.to_vec(),
                    other => vec![other],
                };
                for call in calls_of {
                    if allows == *allow_list {
                        set.insert(call);
                    } else {
                        set.remove(call);
                    }
                }
            }
        }
        calls.iter().all(|call| match &filter {
            None => true,
            Some((allow_list, set)) => set.contains(call) == *allow_list,
        })
    }

    /// meshd chowns each socket to the group its configuration names, and that group's
    /// members, who need not be in meshd's group, open it inside the runtime directory.
    /// A reading of the unit's text, not of the filter systemd builds from it: the
    /// container run in the pull request that added it is the evidence for that.
    #[test]
    fn the_unit_lets_meshd_give_a_socket_a_group_that_others_may_reach() {
        let unit = std::fs::read_to_string(repository().join("packaging/systemd/meshd.service"))
            .unwrap_or_default();
        // glibc's chown is the syscall chown on x86_64 and fchownat on aarch64.
        assert!(
            filter_allows(&unit, &["chown", "fchownat"]),
            "the unit's SystemCallFilter= forbids chown"
        );
        let mode = unit
            .lines()
            .find_map(|l| l.strip_prefix("RuntimeDirectoryMode="))
            .map_or(Some(0o755), |m| u32::from_str_radix(m, 8).ok());
        assert!(
            mode.is_some_and(|m| m & 0o001 != 0),
            "RuntimeDirectoryMode={:?} keeps a socket's group out of /run/meshd unless it is meshd's",
            mode.map(|m| format!("{m:04o}"))
        );
    }

    #[test]
    fn the_filter_reading_follows_systemds_order_of_sets_and_names() {
        let at = |filters: &str| filter_allows(filters, &["chown", "fchownat"]);
        let shipped =
            "SystemCallFilter=@system-service\nSystemCallFilter=~@privileged @resources\n";
        assert!(!at(shipped));
        assert!(at(&format!("{shipped}SystemCallFilter=@chown\n")));
        assert!(at(&format!(
            "{shipped}SystemCallFilter=chown fchown fchownat lchown\n"
        )));
        assert!(!at(&format!(
            "{shipped}SystemCallFilter=@chown\nSystemCallFilter=~fchownat\n"
        )));
        assert!(at(&format!(
            "{shipped}SystemCallFilter=\nSystemCallFilter=~@resources\n"
        )));
        assert!(!at(&format!(
            "{shipped}SystemCallFilter=\nSystemCallFilter=~@privileged\n"
        )));
    }

    #[test]
    fn a_version_with_a_pre_release_or_a_build_part_is_not_released() {
        for version in [
            "1.2.3-rc.1",
            "1.2.3+build.5",
            "1.2.3-rc.1+build.5",
            "1.2",
            "1.2.3.4",
        ] {
            let cargo = format!("[workspace.package]\nversion = \"{version}\"\n");
            let python = format!("[project]\nname = \"meshd-client\"\nversion = \"{version}\"\n");
            let refused = release_version(&cargo, &python, Some(&format!("v{version}")));
            let reason = refused.err().map(|e| e.to_string()).unwrap_or_default();
            assert!(
                reason.contains(&format!("{version} is not three numbers")),
                "{version}: {reason:?}"
            );
        }
    }

    #[test]
    fn a_release_is_the_version_of_the_workspace() {
        assert_eq!(
            release_version(CARGO, PYTHON, None).ok(),
            Some("1.2.3".into())
        );
        assert_eq!(
            release_version(CARGO, PYTHON, Some("v1.2.3")).ok(),
            Some("1.2.3".into())
        );
    }

    #[test]
    fn a_tag_that_is_not_the_version_is_refused() {
        for tag in ["v1.2.4", "1.2.3", "v1.2.3-rc1", "v"] {
            let refused = release_version(CARGO, PYTHON, Some(tag));
            assert!(
                refused
                    .as_ref()
                    .is_err_and(|e| e.to_string().contains("v1.2.3")),
                "{tag}: {refused:?}"
            );
        }
    }

    #[test]
    fn a_python_client_of_another_version_is_refused() {
        let python = PYTHON.replace("1.2.3", "1.2.2");
        let refused = release_version(CARGO, &python, None);
        assert!(refused.is_err_and(|e| e.to_string().contains("1.2.2")));
    }

    #[test]
    fn dist_takes_a_target_and_a_tag_in_any_order() {
        let both = Args {
            target: Some("aarch64-unknown-linux-gnu".into()),
            tag: Some("v1.2.3".into()),
        };
        let target = ["--target", "aarch64-unknown-linux-gnu"];
        let tag = ["--tag", "v1.2.3"];
        assert_eq!(
            parse(&[target, tag].concat(), DIST_USAGE, true).ok(),
            Some(Args {
                target: both.target.clone(),
                tag: both.tag.clone()
            })
        );
        assert_eq!(
            parse(&[tag, target].concat(), DIST_USAGE, true).ok(),
            Some(both)
        );
        assert_eq!(parse(&[], DIST_USAGE, true).ok(), Some(Args::default()));
    }

    #[test]
    fn arguments_that_are_not_understood_are_refused() {
        for args in [
            &["--target"][..],
            &["--tag", "v1", "--tag", "v2"],
            &["x86_64-unknown-linux-gnu"],
        ] {
            assert!(parse(args, DIST_USAGE, true).is_err(), "{args:?}");
        }
        assert!(parse(&["--target", "t"], CLIENT_USAGE, false).is_err());
    }
}

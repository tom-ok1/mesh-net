//! What a release holds. xtask only starts cargo, tar, dpkg-deb, sha256sum
//! and Python; `.github/workflows/release.yml` runs these commands and attaches
//! what they leave.
//!
//! - `dist [--target T] [--tag vX.Y.Z]`: builds meshd in release mode for one
//!   target (the host's without `--target`) and packs it with the contract, the
//!   systemd files and the sample configuration into
//!   `target/dist/meshd-<version>-<target>.tar.gz`, with its SHA-256 beside it.
//!   Before it packs, it asks the binary it built whether `meshd run` takes the
//!   sample configuration, so the target has to be one the host runs.
//! - `deb [--target T] [--tag vX.Y.Z] [--revision N]`: the same build, packed as
//!   the Debian package `target/dist/meshd_<version>-<N>_<arch>.deb`, with its
//!   SHA-256 beside it: meshd in `/usr/bin`, the unit of the archive running it
//!   from there, the sysusers file, and the rest of the archive under
//!   `/usr/share/doc/meshd`. It ships no `/etc/meshd/meshd.toml`: the deployment
//!   writes it. Its maintainer scripts make the user and reload systemd, and never
//!   enable, start, stop or restart meshd but to stop it when it is removed.
//! - `client-python [--tag vX.Y.Z]`: builds the Python client's sdist, and its wheel
//!   from that sdist, in a virtual environment under `target/client-python`,
//!   installs the wheel and runs its tests against a meshd built here. The two
//!   files and their SHA-256 are left in `target/client-python/dist`.
//!
//! The version is the workspace's. The Python client's has to equal it, and so has
//! `--tag` without its `v`.

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde::Deserialize;

use crate::run::{captured, cargo, exec, read};
use crate::{Failure, Outcome};

const DIST_USAGE: &str = "usage: cargo xtask dist [--target <triple>] [--tag v<version>]";

const DEB_USAGE: &str =
    "usage: cargo xtask deb [--target <triple>] [--tag v<version>] [--revision <number>]";

const CLIENT_USAGE: &str = "usage: cargo xtask client-python [--tag v<version>]";

/// The binary a release is about.
const DAEMON: &str = "meshd";

/// The Python client's project.
const CLIENT_PYTHON: &str = "clients/python";

/// The Python client's name as its files spell it.
const CLIENT_PYTHON_FILES: &str = "meshd_client";

/// The configuration the service unit starts meshd with.
const SAMPLE: &str = "packaging/meshd.toml";

/// The service unit, which runs meshd from [`ARCHIVE_BINARY`].
const UNIT: &str = "packaging/systemd/meshd.service";

/// The user and group the unit runs meshd as.
const SYSUSERS: &str = "packaging/sysusers.d/meshd.conf";

/// Where a person installs the binary of an archive, and where the unit runs it from.
const ARCHIVE_BINARY: &str = "/usr/local/bin/meshd";

/// Where a package installs the binary, and where its unit runs it from.
const PACKAGE_BINARY: &str = "/usr/bin/meshd";

/// Where a package installs what an archive packs beside the binary, but the unit
/// and the sysusers file, each under its path in the archive.
const PACKAGE_DOCS: &str = "usr/share/doc/meshd";

/// The Debian architecture of each target a package is built for.
const ARCHITECTURES: [(&str, &str); 2] = [
    ("x86_64-unknown-linux-gnu", "amd64"),
    ("aarch64-unknown-linux-gnu", "arm64"),
];

/// Once the package is unpacked, the user is made and systemd reads the unit again.
/// Nothing is enabled, started or restarted, on an upgrade either: the deployment
/// does that.
const POSTINST: &str = "\
#!/bin/sh
set -e
if [ \"$1\" = configure ]; then
    systemd-sysusers meshd.conf
    if [ -d /run/systemd/system ]; then
        systemctl daemon-reload
    fi
fi
";

/// Before the package is removed, but not when it is upgraded, meshd is stopped.
const PRERM: &str = "\
#!/bin/sh
set -e
if [ \"$1\" = remove ] && [ -d /run/systemd/system ]; then
    systemctl stop meshd.service
fi
";

/// After the package is removed, systemd forgets the unit. Once it is purged, the
/// unit is disabled too: the links `systemctl enable` made are removed.
const POSTRM: &str = "\
#!/bin/sh
set -e
if [ \"$1\" = purge ]; then
    rm -f /etc/systemd/system/*.wants/meshd.service
fi
if { [ \"$1\" = remove ] || [ \"$1\" = purge ]; } && [ -d /run/systemd/system ]; then
    systemctl daemon-reload
fi
";

/// What an archive holds beside the binary: where it is in the repository, and
/// where in the archive.
const PACKED: [(&str, &str); 6] = [
    (
        "api/api-grpc/proto/mesh/v1/mesh.proto",
        "proto/mesh/v1/mesh.proto",
    ),
    (UNIT, "systemd/meshd.service"),
    (SYSUSERS, "sysusers.d/meshd.conf"),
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
    revision: Option<String>,
}

/// `--tag` and those of `--target` and `--revision` that `takes` names, once each
/// at most, in any order.
fn parse(args: &[&str], usage: &str, takes: &[&str]) -> Result<Args, Failure> {
    let unexpected = || Failure::Gate(format!("{usage}: unexpected `{}`", args.join(" ")));
    let mut parsed = Args::default();
    let mut rest = args;
    loop {
        rest = match rest {
            [] => return Ok(parsed),
            ["--target", target, tail @ ..]
                if takes.contains(&"--target") && parsed.target.is_none() =>
            {
                parsed.target = Some((*target).to_owned());
                tail
            }
            ["--revision", revision, tail @ ..]
                if takes.contains(&"--revision") && parsed.revision.is_none() =>
            {
                parsed.revision = Some((*revision).to_owned());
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

fn set_mode(path: &Path, mode: u32) -> Outcome {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
        .map_err(io("set the mode of", path))
}

fn target_or_host(target: Option<String>) -> Result<String, Failure> {
    target.map_or_else(host_target, Ok)
}

/// Builds meshd in release mode for `target` and returns the path of the binary,
/// once it has said that `meshd run` takes the sample configuration.
fn release_binary(root: &Path, version: &str, target: &str) -> Result<PathBuf, Failure> {
    cargo(
        root,
        &[
            "build",
            "--release",
            "--locked",
            "-p",
            DAEMON,
            "--target",
            target,
        ],
    )?;
    let binary = root
        .join("target")
        .join(target)
        .join("release")
        .join(DAEMON);
    let scratch = root
        .join("target")
        .join("dist")
        .join(format!("{DAEMON}-{version}-{target}.check"));
    sample_is_taken(root, &binary, &scratch)?;
    Ok(binary)
}

pub(crate) fn dist(root: &Path, args: &[&str]) -> Outcome {
    let args = parse(args, DIST_USAGE, &["--target"])?;
    let version = version_in(root, args.tag.as_deref())?;
    let target = target_or_host(args.target)?;
    let binary = release_binary(root, &version, &target)?;

    let out = root.join("target").join("dist");
    let name = format!("{DAEMON}-{version}-{target}");
    let stage = out.join(&name);
    cleared(&stage)?;
    copy(&binary, &stage.join(DAEMON))?;
    for (from, to) in PACKED {
        copy(&root.join(from), &stage.join(to))?;
    }
    for file in PACKED_IF_PRESENT {
        if root.join(file).is_file() {
            copy(&root.join(file), &stage.join(file))?;
        }
    }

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

pub(crate) fn deb(root: &Path, args: &[&str]) -> Outcome {
    let args = parse(args, DEB_USAGE, &["--target", "--revision"])?;
    let version = version_in(root, args.tag.as_deref())?;
    let revision = debian_revision(args.revision.as_deref())?;
    let target = target_or_host(args.target)?;
    let architecture = debian_architecture(&target)?;
    let binary = release_binary(root, &version, &target)?;

    let version = format!("{version}-{revision}");
    let package = format!("{DAEMON}_{version}_{architecture}");
    let out = root.join("target").join("dist");
    stage_package(
        root,
        &binary,
        &control(&version, architecture),
        &out.join(&package),
    )?;
    let deb = format!("{package}.deb");
    exec(
        Command::new("dpkg-deb")
            .args(["--root-owner-group", "-Zxz", "--build", &package, &deb])
            .current_dir(&out),
        &format!("dpkg-deb --build {package} {deb}"),
    )?;
    write_sha256(&out, &deb)?;
    eprintln!("\ndeb: target/dist/{deb} and {deb}.sha256");
    Ok(())
}

/// The revision of a package: `--revision`, a number from 1, or 1 without it.
fn debian_revision(revision: Option<&str>) -> Result<u32, Failure> {
    let Some(text) = revision else {
        return Ok(1);
    };
    text.parse().ok().filter(|n| *n > 0).ok_or_else(|| {
        Failure::Gate(format!(
            "{DEB_USAGE}: --revision {text} is not a number from 1"
        ))
    })
}

fn debian_architecture(target: &str) -> Result<&'static str, Failure> {
    ARCHITECTURES
        .iter()
        .find(|(known, _)| *known == target)
        .map(|(_, architecture)| *architecture)
        .ok_or_else(|| {
            let known: Vec<String> = ARCHITECTURES
                .iter()
                .map(|(target, architecture)| format!("{target} ({architecture})"))
                .collect();
            Failure::Gate(format!(
                "{DEB_USAGE}: a package is built for {}, not for {target}",
                known.join(" or ")
            ))
        })
}

/// The control file of the package of `version`, `<version>-<revision>`, for
/// `architecture`.
fn control(version: &str, architecture: &str) -> String {
    format!(
        "\
Package: {DAEMON}
Version: {version}
Architecture: {architecture}
Maintainer: mesh-net <https://github.com/tom-ok1/mesh-net>
Depends: libc6, systemd
Section: net
Priority: optional
Homepage: https://github.com/tom-ok1/mesh-net
Description: one node of a mesh, served over gRPC on a Unix domain socket
 meshd runs one node of a P2P mesh: QUIC links to the devices around it,
 routes, and the entities and tasks of the mesh. Applications on the device
 use it over gRPC on /run/meshd/meshd.sock, by mesh.proto in
 /usr/share/doc/meshd. The package starts nothing and ships no
 /etc/meshd/meshd.toml: the deployment writes it and starts the unit.
"
    )
}

/// The unit of an archive, running meshd from where a package installs it. Refused
/// when its `ExecStart=` does not run meshd from [`ARCHIVE_BINARY`], so a package
/// never ships a unit that runs a binary it does not install.
fn packaged_unit(unit: &str) -> Result<String, Failure> {
    let packaged = unit.replace(ARCHIVE_BINARY, PACKAGE_BINARY);
    let start = format!("ExecStart={PACKAGE_BINARY} ");
    if packaged.lines().any(|line| line.starts_with(&start)) {
        Ok(packaged)
    } else {
        Err(Failure::Gate(format!(
            "{UNIT} has no line `ExecStart={ARCHIVE_BINARY} ...`, so the package's unit \
             would not run {PACKAGE_BINARY}: run meshd from {ARCHIVE_BINARY} there, or \
             change ARCHIVE_BINARY in xtask/src/dist.rs to where the unit runs it from"
        )))
    }
}

/// Lays the tree of the package out in `stage`, as dpkg-deb packs it: the
/// maintainer's files under `DEBIAN`, and every other file where it is installed,
/// each with its mode. Every directory is 0755.
fn stage_package(root: &Path, binary: &Path, control: &str, stage: &Path) -> Outcome {
    cleared(stage)?;
    let unit = packaged_unit(&read(&root.join(UNIT))?)?;
    let written = [
        ("DEBIAN/control", control, 0o644),
        ("DEBIAN/postinst", POSTINST, 0o755),
        ("DEBIAN/prerm", PRERM, 0o755),
        ("DEBIAN/postrm", POSTRM, 0o755),
        ("usr/lib/systemd/system/meshd.service", &unit, 0o644),
    ];
    for (to, text, mode) in written {
        let to = stage.join(to);
        if let Some(parent) = to.parent() {
            std::fs::create_dir_all(parent).map_err(io("create", parent))?;
        }
        std::fs::write(&to, text).map_err(io("write", &to))?;
        set_mode(&to, mode)?;
    }

    let docs = Path::new(PACKAGE_DOCS);
    let mut copied = vec![
        (
            binary.to_path_buf(),
            PathBuf::from(PACKAGE_BINARY.trim_start_matches('/')),
            0o755,
        ),
        (
            root.join(SYSUSERS),
            PathBuf::from("usr/lib/sysusers.d/meshd.conf"),
            0o644,
        ),
    ];
    for (from, to) in PACKED {
        if from != UNIT && from != SYSUSERS {
            copied.push((root.join(from), docs.join(to), 0o644));
        }
    }
    for file in PACKED_IF_PRESENT {
        if root.join(file).is_file() {
            copied.push((root.join(file), docs.join(file), 0o644));
        }
    }
    for (from, to, mode) in copied {
        let to = stage.join(to);
        copy(&from, &to)?;
        set_mode(&to, mode)?;
    }
    open_directories(stage)
}

fn open_directories(dir: &Path) -> Outcome {
    set_mode(dir, 0o755)?;
    for entry in std::fs::read_dir(dir).map_err(io("read", dir))? {
        let path = entry.map_err(io("read", dir))?.path();
        if path.is_dir() {
            open_directories(&path)?;
        }
    }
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
    let args = parse(args, CLIENT_USAGE, &[])?;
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
    use std::os::unix::fs::PermissionsExt as _;
    use std::path::{Path, PathBuf};

    use super::{
        Args, CLIENT_USAGE, DEB_USAGE, DIST_USAGE, PACKED, PACKED_IF_PRESENT, UNIT, control,
        debian_architecture, debian_revision, packaged_unit, parse, release_version, stage_package,
    };

    const DIST_FLAGS: &[&str] = &["--target"];
    const DEB_FLAGS: &[&str] = &["--target", "--revision"];
    const CLIENT_FLAGS: &[&str] = &[];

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
            revision: None,
        };
        let target = ["--target", "aarch64-unknown-linux-gnu"];
        let tag = ["--tag", "v1.2.3"];
        assert_eq!(
            parse(&[target, tag].concat(), DIST_USAGE, DIST_FLAGS).ok(),
            Some(Args {
                target: both.target.clone(),
                tag: both.tag.clone(),
                revision: None,
            })
        );
        assert_eq!(
            parse(&[tag, target].concat(), DIST_USAGE, DIST_FLAGS).ok(),
            Some(both)
        );
        assert_eq!(
            parse(&[], DIST_USAGE, DIST_FLAGS).ok(),
            Some(Args::default())
        );
    }

    #[test]
    fn arguments_that_are_not_understood_are_refused() {
        for args in [
            &["--target"][..],
            &["--tag", "v1", "--tag", "v2"],
            &["x86_64-unknown-linux-gnu"],
            &["--revision", "2"],
        ] {
            assert!(parse(args, DIST_USAGE, DIST_FLAGS).is_err(), "{args:?}");
        }
        assert!(parse(&["--target", "t"], CLIENT_USAGE, CLIENT_FLAGS).is_err());
        assert!(
            parse(
                &["--revision", "1", "--revision", "2"],
                DEB_USAGE,
                DEB_FLAGS
            )
            .is_err()
        );
    }

    #[test]
    fn deb_takes_a_target_a_tag_and_a_revision_in_any_order() {
        let args = [
            "--revision",
            "3",
            "--tag",
            "v1.2.3",
            "--target",
            "aarch64-unknown-linux-gnu",
        ];
        assert_eq!(
            parse(&args, DEB_USAGE, DEB_FLAGS).ok(),
            Some(Args {
                target: Some("aarch64-unknown-linux-gnu".into()),
                tag: Some("v1.2.3".into()),
                revision: Some("3".into()),
            })
        );
    }

    #[test]
    fn a_revision_is_a_number_from_one_and_one_without_it() {
        assert_eq!(debian_revision(None).ok(), Some(1));
        assert_eq!(debian_revision(Some("2")).ok(), Some(2));
        for refused in ["0", "-1", "1a", "", "4294967296"] {
            let reason = debian_revision(Some(refused)).err().map(|e| e.to_string());
            assert!(
                reason
                    .as_deref()
                    .is_some_and(|r| r.contains(&format!("--revision {refused} "))),
                "{refused:?}: {reason:?}"
            );
        }
    }

    #[test]
    fn a_package_is_built_for_x86_64_and_aarch64_linux_only() {
        assert_eq!(
            debian_architecture("x86_64-unknown-linux-gnu").ok(),
            Some("amd64")
        );
        assert_eq!(
            debian_architecture("aarch64-unknown-linux-gnu").ok(),
            Some("arm64")
        );
        for target in [
            "aarch64-apple-darwin",
            "x86_64-unknown-linux-musl",
            "armv7-unknown-linux-gnueabihf",
        ] {
            let reason = debian_architecture(target)
                .err()
                .map(|e| e.to_string())
                .unwrap_or_default();
            assert!(reason.contains(&format!("not for {target}")), "{reason}");
        }
    }

    #[test]
    fn the_control_file_names_the_package_its_version_and_architecture() {
        let control = control("1.2.3-4", "arm64");
        assert!(control.ends_with('\n'), "{control}");
        let mut fields = Vec::new();
        for line in control.lines() {
            if line.starts_with(' ') {
                assert!(!fields.is_empty(), "a continuation opens the file");
                continue;
            }
            let (name, value) = line.split_once(": ").unwrap_or_default();
            assert!(!name.is_empty() && !value.is_empty(), "`{line}`");
            fields.push((name, value));
        }
        for expected in [
            ("Package", "meshd"),
            ("Version", "1.2.3-4"),
            ("Architecture", "arm64"),
        ] {
            assert!(fields.contains(&expected), "{expected:?} in {fields:?}");
        }
        for required in ["Maintainer", "Description"] {
            assert!(
                fields.iter().any(|(name, _)| *name == required),
                "{required}"
            );
        }
    }

    #[test]
    fn the_packaged_unit_runs_meshd_from_usr_bin() {
        let unit = std::fs::read_to_string(repository().join(UNIT)).unwrap_or_default();
        let packaged = packaged_unit(&unit).unwrap_or_default();
        assert!(
            packaged
                .lines()
                .any(|l| l == "ExecStart=/usr/bin/meshd run --config /etc/meshd/meshd.toml"),
            "{packaged}"
        );
        let pre = packaged
            .lines()
            .find(|l| l.starts_with("ExecStartPre="))
            .unwrap_or_default();
        assert!(pre.contains("exec /usr/bin/meshd keygen --out"), "{pre}");
        assert!(!packaged.contains("/usr/local"), "{packaged}");
        assert_eq!(
            packaged.lines().count(),
            unit.lines().count(),
            "only paths change"
        );
    }

    #[test]
    fn a_unit_that_does_not_start_meshd_from_usr_local_bin_is_not_packaged() {
        for unit in [
            "[Service]\nExecStart=/opt/meshd/bin/meshd run\n",
            "[Service]\nExecStartPre=/usr/local/bin/meshd keygen --out /x\nExecStart=/usr/sbin/meshd run\n",
            "",
        ] {
            let reason = packaged_unit(unit)
                .err()
                .map(|e| e.to_string())
                .unwrap_or_default();
            assert!(
                reason.contains("ExecStart=/usr/local/bin/meshd"),
                "{unit:?}: {reason}"
            );
        }
    }

    fn files_with_modes(dir: &Path, under: &Path, out: &mut Vec<(String, u32)>) {
        let mut entries: Vec<PathBuf> = std::fs::read_dir(dir)
            .map(|read| read.filter_map(Result::ok).map(|e| e.path()).collect())
            .unwrap_or_default();
        entries.sort();
        for path in entries {
            let mode = std::fs::metadata(&path).map_or(0, |m| m.permissions().mode() & 0o7777);
            let name = path
                .strip_prefix(under)
                .map(|p| p.display().to_string())
                .unwrap_or_default();
            if path.is_dir() {
                out.push((format!("{name}/"), mode));
                files_with_modes(&path, under, out);
            } else {
                out.push((name, mode));
            }
        }
    }

    #[test]
    fn a_package_installs_meshd_its_unit_and_its_documents_and_no_configuration() {
        let root = repository();
        let scratch = std::env::temp_dir().join(format!("xtask-dist-{}-deb", std::process::id()));
        let binary = scratch.join("built-meshd");
        let stage = scratch.join("stage");
        let staged = std::fs::create_dir_all(&scratch)
            .and_then(|()| std::fs::write(&binary, "a binary"))
            .map_err(|e| e.to_string())
            .and_then(|()| {
                stage_package(&root, &binary, "Package: meshd\n", &stage).map_err(|e| e.to_string())
            });
        let mut tree = Vec::new();
        files_with_modes(&stage, &stage, &mut tree);
        let read = |path: &str| std::fs::read_to_string(stage.join(path)).unwrap_or_default();
        let (binary_copied, control_written, unit) = (
            read("usr/bin/meshd"),
            read("DEBIAN/control"),
            read("usr/lib/systemd/system/meshd.service"),
        );
        drop(std::fs::remove_dir_all(&scratch));

        assert_eq!(staged, Ok(()));
        let licences: Vec<(String, u32)> = PACKED_IF_PRESENT
            .iter()
            .filter(|file| root.join(file).is_file())
            .map(|file| (format!("usr/share/doc/meshd/{file}"), 0o644))
            .collect();
        let mut expected: Vec<(String, u32)> = [
            ("DEBIAN/", 0o755),
            ("DEBIAN/control", 0o644),
            ("DEBIAN/postinst", 0o755),
            ("DEBIAN/postrm", 0o755),
            ("DEBIAN/prerm", 0o755),
            ("usr/", 0o755),
            ("usr/bin/", 0o755),
            ("usr/bin/meshd", 0o755),
            ("usr/lib/", 0o755),
            ("usr/lib/systemd/", 0o755),
            ("usr/lib/systemd/system/", 0o755),
            ("usr/lib/systemd/system/meshd.service", 0o644),
            ("usr/lib/sysusers.d/", 0o755),
            ("usr/lib/sysusers.d/meshd.conf", 0o644),
            ("usr/share/", 0o755),
            ("usr/share/doc/", 0o755),
            ("usr/share/doc/meshd/", 0o755),
            ("usr/share/doc/meshd/README.md", 0o644),
            ("usr/share/doc/meshd/examples/", 0o755),
            ("usr/share/doc/meshd/examples/meshd.toml", 0o644),
            ("usr/share/doc/meshd/meshd.toml", 0o644),
            ("usr/share/doc/meshd/proto/", 0o755),
            ("usr/share/doc/meshd/proto/mesh/", 0o755),
            ("usr/share/doc/meshd/proto/mesh/v1/", 0o755),
            ("usr/share/doc/meshd/proto/mesh/v1/mesh.proto", 0o644),
        ]
        .into_iter()
        .map(|(path, mode)| (path.to_owned(), mode))
        .chain(licences)
        .collect();
        expected.sort();
        tree.sort();
        assert_eq!(tree, expected);
        assert_eq!(binary_copied, "a binary");
        assert_eq!(control_written, "Package: meshd\n");
        assert!(unit.contains("ExecStart=/usr/bin/meshd run"), "{unit}");
    }
}

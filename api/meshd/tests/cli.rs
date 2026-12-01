//! The binary `meshd` as an operator runs it (docs/adr/0027, docs/adr/0044):
//! `meshd public-key` prints the public key of a seed file, `meshd issue` prints a
//! member record and keeps it in a ledger, and a command line, seed or record it
//! cannot use ends it with the reason and a failing exit status.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const SEED: [u8; 32] = [
    0x9d, 0x61, 0xb1, 0x9d, 0xef, 0xfd, 0x5a, 0x60, 0xba, 0x84, 0x4a, 0xf4, 0x92, 0xec, 0x2c, 0xc4,
    0x44, 0x49, 0xc5, 0x69, 0x7b, 0x32, 0x69, 0x19, 0x70, 0x3b, 0xac, 0x03, 0x1c, 0xae, 0x7f, 0x60,
];

fn meshd(args: &[&str]) -> TestResult<Output> {
    Ok(Command::new(env!("CARGO_BIN_EXE_meshd"))
        .args(args)
        .output()?)
}

fn scratch(name: &str) -> TestResult<PathBuf> {
    let dir = std::env::temp_dir().join(format!("meshd-cli-{}-{name}", std::process::id()));
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut text, b| {
        let _ = write!(text, "{b:02x}");
        text
    })
}

#[test]
fn public_key_prints_the_hex_public_key_of_the_seed_in_the_file() -> TestResult {
    let dir = scratch("public-key")?;
    let file = dir.join("seed");
    std::fs::write(&file, format!("  {}\n\n", hex(&SEED)))?;
    let printed = meshd(&["public-key", "--seed-file", &file.to_string_lossy()])?;
    std::fs::remove_dir_all(&dir)?;

    assert!(printed.status.success(), "{printed:?}");
    assert_eq!(
        String::from_utf8(printed.stdout)?,
        "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a\n",
        "the Ed25519 public key of RFC 8032's first test secret"
    );
    Ok(())
}

#[test]
fn issue_prints_a_record_appends_it_to_the_ledger_and_refuses_a_second_key_for_a_node() -> TestResult
{
    let dir = scratch("issue")?;
    let issuer_seed = dir.join("issuer");
    std::fs::write(&issuer_seed, hex(&[0xee; 32]))?;
    let ledger = dir.join("ledger");
    let mesh = "4d".repeat(16);
    let issue = |node: &str, seed: [u8; 32], more: &[&str]| -> TestResult<Output> {
        let key = hex(&coordination_node::public_key(seed));
        let mut args = vec![
            "issue",
            "--issuer-seed-file",
            issuer_seed.to_str().ok_or("path")?,
            "--mesh",
            &mesh,
            "--node",
            node,
            "--key",
            &key,
            "--ledger",
            ledger.to_str().ok_or("path")?,
        ];
        args.extend(more);
        meshd(&args)
    };
    let first = issue("1", SEED, &[])?;
    let second = issue("2", [2; 32], &[])?;
    let other_key = issue("1", [3; 32], &[])?;
    let same_key_twice = issue("3", [2; 32], &[])?;
    let rotated = issue("1", [3; 32], &["--rotate", "--revision", "2"])?;
    let kept = std::fs::read_to_string(&ledger)?;
    std::fs::remove_dir_all(&dir)?;

    assert!(first.status.success(), "{first:?}");
    let record: coordination_node::MemberRecord =
        String::from_utf8(first.stdout)?.trim().parse()?;
    assert_eq!(record.node, coordination_node::NodeId::from_raw(1));
    assert_eq!(record.public_key, coordination_node::public_key(SEED));
    assert_eq!(record.revision, 1);
    assert_eq!(record.mesh.to_string(), mesh);
    assert!(second.status.success(), "{second:?}");
    for refused in [&other_key, &same_key_twice] {
        assert!(!refused.status.success(), "{refused:?}");
        assert!(refused.stdout.is_empty());
    }
    assert!(String::from_utf8(other_key.stderr.clone())?.contains("--rotate"));
    assert!(String::from_utf8(same_key_twice.stderr.clone())?.contains("under node 2"));
    assert!(rotated.status.success(), "{rotated:?}");
    let lines: Vec<&str> = kept.lines().collect();
    assert_eq!(lines.len(), 3, "{kept}");
    assert_eq!(lines[0], record.to_string());
    Ok(())
}

#[test]
fn two_issues_at_once_never_give_one_number_two_keys_nor_break_the_ledger() -> TestResult {
    let dir = scratch("race")?;
    let issuer_seed = dir.join("issuer");
    std::fs::write(&issuer_seed, hex(&[0xee; 32]))?;
    let mesh = "4d".repeat(16);
    let issue = |ledger: &Path, node: &str, seed: [u8; 32]| -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_meshd"));
        command
            .args(["issue", "--issuer-seed-file"])
            .arg(&issuer_seed)
            .args(["--mesh", &mesh, "--node", node, "--key"])
            .arg(hex(&coordination_node::public_key(seed)))
            .arg("--ledger")
            .arg(ledger)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    };
    let mut outcome = Ok(());
    for run in 0..60 {
        let ledger = dir.join(format!("ledger-{run}"));
        let first = issue(&ledger, "1", [1; 32]).spawn()?;
        let second = issue(&ledger, "1", [2; 32]).spawn()?;
        let (first, second) = (first.wait_with_output()?, second.wait_with_output()?);
        let kept = std::fs::read_to_string(&ledger)?;
        let records = meshd::cli::parse_members(&kept);
        let after = issue(&ledger, "2", [3; 32]).output()?;
        if first.status.success() && second.status.success() {
            outcome = Err(format!("run {run}: both issues succeeded; ledger:\n{kept}"));
        } else if records.as_ref().map_or(true, |r| {
            r.iter().filter(|r| r.node.as_raw() == 1).count() != 1
        }) {
            outcome = Err(format!("run {run}: the ledger is {records:?}:\n{kept}"));
        } else if !after.status.success() {
            outcome = Err(format!("run {run}: a later issue failed: {after:?}"));
        }
        if outcome.is_err() {
            break;
        }
    }
    std::fs::remove_dir_all(&dir)?;
    Ok(outcome?)
}

#[test]
fn issue_appends_its_record_on_a_line_of_its_own_after_a_last_line_without_a_newline() -> TestResult
{
    let dir = scratch("no-newline")?;
    let issuer_seed = dir.join("issuer");
    std::fs::write(&issuer_seed, hex(&[0xee; 32]))?;
    let ledger = dir.join("ledger");
    let mesh = "4d".repeat(16);
    let key = |seed: [u8; 32]| hex(&coordination_node::public_key(seed));
    let issue = |node: &str, seed: [u8; 32]| {
        meshd(&[
            "issue",
            "--issuer-seed-file",
            &issuer_seed.to_string_lossy(),
            "--mesh",
            &mesh,
            "--node",
            node,
            "--key",
            &key(seed),
            "--ledger",
            &ledger.to_string_lossy(),
        ])
    };
    let first = issue("1", [1; 32])?;
    let written = String::from_utf8(first.stdout)?;
    std::fs::write(&ledger, written.trim_end())?;
    let second = issue("2", [2; 32])?;
    let kept = std::fs::read_to_string(&ledger)?;
    std::fs::remove_dir_all(&dir)?;

    assert!(second.status.success(), "{second:?}");
    let records = meshd::cli::parse_members(&kept)?;
    assert_eq!(records.len(), 2, "{kept}");
    assert!(kept.ends_with('\n'), "{kept}");
    Ok(())
}

#[test]
fn a_seed_file_that_does_not_hold_a_seed_ends_meshd_with_the_reason() -> TestResult {
    let dir = scratch("bad-seed")?;
    let file = dir.join("seed");
    std::fs::write(&file, "not a seed")?;
    let printed = meshd(&["public-key", "--seed-file", &file.to_string_lossy()])?;
    let missing = meshd(&[
        "public-key",
        "--seed-file",
        &dir.join("absent").to_string_lossy(),
    ])?;
    std::fs::remove_dir_all(&dir)?;

    assert!(!printed.status.success());
    assert!(printed.stdout.is_empty());
    let reason = String::from_utf8(printed.stderr)?;
    assert!(reason.contains("64 hex digits"), "{reason}");
    assert!(!missing.status.success());
    assert!(String::from_utf8(missing.stderr)?.contains("cannot read"));
    Ok(())
}

#[test]
fn a_command_line_meshd_cannot_use_ends_it_with_the_usage() -> TestResult {
    for args in [
        &[][..],
        &["run", "--seed-file", "s"],
        &["public-key"],
        &["node-id", "--seed-file", "s"],
        &["serve"],
    ] {
        let printed = meshd(args)?;
        assert!(!printed.status.success(), "{args:?}");
        let reason = String::from_utf8(printed.stderr)?;
        assert!(reason.contains("usage:"), "{args:?}: {reason}");
    }
    let help = meshd(&["--help"])?;
    assert!(help.status.success());
    let usage = String::from_utf8(help.stdout)?;
    assert!(usage.contains("meshd public-key --seed-file"), "{usage}");
    assert!(usage.contains("meshd issue --issuer-seed-file"), "{usage}");
    Ok(())
}

#[test]
fn run_refuses_a_socket_path_that_exists_before_it_starts_a_node() -> TestResult {
    let dir = scratch("exists")?;
    let seed = dir.join("seed");
    std::fs::write(&seed, hex(&SEED))?;
    let socket = dir.join("taken.sock");
    std::fs::write(&socket, "")?;
    let printed = meshd(&[
        "run",
        "--seed-file",
        &seed.to_string_lossy(),
        "--listen",
        "127.0.0.1:0",
        "--socket",
        &socket.to_string_lossy(),
        "--mesh",
        &"4d".repeat(16),
        "--issuer",
        &hex(&coordination_node::public_key([0xee; 32])),
        "--no-discover",
    ])?;
    let kept = socket.exists();
    std::fs::remove_dir_all(&dir)?;

    assert!(!printed.status.success());
    let reason = String::from_utf8(printed.stderr)?;
    assert!(reason.contains("cannot bind"), "{reason}");
    assert!(kept, "meshd removed a file it did not create");
    Ok(())
}

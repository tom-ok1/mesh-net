//! The binary `meshd` as an operator runs it (docs/adr/0027): `meshd node-id`
//! prints the id of a seed file, and a command line or seed it cannot use ends it
//! with the reason and a failing exit status.

use std::fmt::Write as _;
use std::path::PathBuf;
use std::process::{Command, Output};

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
fn node_id_prints_the_hex_id_of_the_seed_in_the_file() -> TestResult {
    let dir = scratch("node-id")?;
    let file = dir.join("seed");
    std::fs::write(&file, format!("  {}\n\n", hex(&SEED)))?;
    let printed = meshd(&["node-id", "--seed-file", &file.to_string_lossy()])?;
    std::fs::remove_dir_all(&dir)?;

    assert!(printed.status.success(), "{printed:?}");
    let expected = coordination_node::node_id(SEED);
    assert_eq!(String::from_utf8(printed.stdout)?, format!("{expected}\n"));
    assert_eq!(
        expected.to_string(),
        "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a",
        "the Ed25519 public key of RFC 8032's first test secret"
    );
    Ok(())
}

#[test]
fn a_seed_file_that_does_not_hold_a_seed_ends_meshd_with_the_reason() -> TestResult {
    let dir = scratch("bad-seed")?;
    let file = dir.join("seed");
    std::fs::write(&file, "not a seed")?;
    let printed = meshd(&["node-id", "--seed-file", &file.to_string_lossy()])?;
    let missing = meshd(&[
        "node-id",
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
        &["node-id"],
        &["serve"],
    ] {
        let printed = meshd(args)?;
        assert!(!printed.status.success(), "{args:?}");
        let reason = String::from_utf8(printed.stderr)?;
        assert!(reason.contains("usage:"), "{args:?}: {reason}");
    }
    let help = meshd(&["--help"])?;
    assert!(help.status.success());
    assert!(String::from_utf8(help.stdout)?.contains("meshd node-id --seed-file"));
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

//! The binary `meshd` as an operator runs it:
//! `meshd public-key` prints the public key of a seed file, `meshd issue` prints a
//! member record and keeps it in a ledger, and a command line, seed or record it
//! cannot use ends it with the reason and a failing exit status.

pub mod common;

use std::process::Output;

use common::{ISSUER_SEED, SEED, TestResult, command, hex, scratch};

#[test]
fn public_key_prints_the_hex_public_key_of_the_seed_in_the_file() -> TestResult {
    let dir = scratch("public-key")?;
    let file = dir.join("seed");
    std::fs::write(&file, format!("  {}\n\n", hex(&SEED)))?;
    let printed = command(&["public-key", "--seed-file", &file.to_string_lossy()]).output()?;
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
    std::fs::write(&issuer_seed, hex(&ISSUER_SEED))?;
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
        Ok(command(&args).output()?)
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
fn issue_appends_its_record_on_a_line_of_its_own_after_a_last_line_without_a_newline() -> TestResult
{
    let dir = scratch("no-newline")?;
    let issuer_seed = dir.join("issuer");
    std::fs::write(&issuer_seed, hex(&ISSUER_SEED))?;
    let ledger = dir.join("ledger");
    let mesh = "4d".repeat(16);
    let key = |seed: [u8; 32]| hex(&coordination_node::public_key(seed));
    let issue = |node: &str, seed: [u8; 32]| {
        command(&[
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
        .output()
    };
    let first = issue("1", [1; 32])?;
    let written = String::from_utf8(first.stdout)?;
    std::fs::write(&ledger, written.trim_end())?;
    let second = issue("2", [2; 32])?;
    let kept = std::fs::read_to_string(&ledger)?;
    std::fs::remove_dir_all(&dir)?;

    assert!(second.status.success(), "{second:?}");
    let records = meshd::members::parse_members(&kept)?;
    assert_eq!(records.len(), 2, "{kept}");
    assert!(kept.ends_with('\n'), "{kept}");
    Ok(())
}

#[test]
fn an_issue_the_ledger_refuses_creates_no_ledger_that_did_not_exist() -> TestResult {
    let dir = scratch("refused-no-ledger")?;
    let issuer_seed = dir.join("issuer");
    std::fs::write(&issuer_seed, hex(&ISSUER_SEED))?;
    let ledger = dir.join("ledger");
    let refused = command(&[
        "issue",
        "--issuer-seed-file",
        &issuer_seed.to_string_lossy(),
        "--mesh",
        &"4d".repeat(16),
        "--node",
        "1",
        "--key",
        &hex(&coordination_node::public_key(SEED)),
        "--revision",
        &u64::MAX.to_string(),
        "--ledger",
        &ledger.to_string_lossy(),
    ])
    .output()?;
    let left = ledger.exists();
    std::fs::remove_dir_all(&dir)?;

    assert!(!refused.status.success(), "{refused:?}");
    assert!(refused.stdout.is_empty());
    assert!(!left, "a refused issue left a ledger behind");
    Ok(())
}

#[test]
fn a_seed_file_that_does_not_hold_a_seed_ends_meshd_with_the_reason() -> TestResult {
    let dir = scratch("bad-seed")?;
    let file = dir.join("seed");
    std::fs::write(&file, "not a seed")?;
    let printed = command(&["public-key", "--seed-file", &file.to_string_lossy()]).output()?;
    let missing = command(&[
        "public-key",
        "--seed-file",
        &dir.join("absent").to_string_lossy(),
    ])
    .output()?;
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
        let printed = command(args).output()?;
        assert!(!printed.status.success(), "{args:?}");
        let reason = String::from_utf8(printed.stderr)?;
        assert!(reason.contains("usage:"), "{args:?}: {reason}");
    }
    let help = command(&["--help"]).output()?;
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
    let admin = dir.join("admin.sock");
    let printed = command(&[
        "run",
        "--seed-file",
        &seed.to_string_lossy(),
        "--listen",
        "127.0.0.1:0",
        "--socket",
        &socket.to_string_lossy(),
        "--admin-socket",
        &admin.to_string_lossy(),
        "--mesh",
        &"4d".repeat(16),
        "--issuer",
        &hex(&coordination_node::public_key(ISSUER_SEED)),
        "--no-discover",
    ])
    .output()?;
    let kept = socket.exists();
    let admin_left = admin.exists();
    std::fs::remove_dir_all(&dir)?;

    assert!(!printed.status.success());
    let reason = String::from_utf8(printed.stderr)?;
    assert!(reason.contains("cannot bind"), "{reason}");
    assert!(kept, "meshd removed a file it did not create");
    assert!(!admin_left, "meshd left the admin socket");
    Ok(())
}

#[test]
fn status_asks_the_socket_it_is_given_over_the_one_a_config_file_names() -> TestResult {
    let dir = scratch("status-both")?;
    let socket = dir.join("nobody.sock").to_string_lossy().into_owned();
    let config = dir.join("absent.toml").to_string_lossy().into_owned();
    let no_socket = dir.join("no-socket.toml");
    std::fs::write(&no_socket, "[node]\nsocket = \"/run/meshd/meshd.sock\"\n")?;
    let no_socket = no_socket.to_string_lossy().into_owned();
    let asked = [
        command(&["status", "--admin-socket", &socket, "--config", &config]).output()?,
        command(&["status", "--config", &config, "--admin-socket", &socket]).output()?,
        command(&["status", "--config", &config]).output()?,
        command(&["status", "--config", &no_socket]).output()?,
    ];
    std::fs::remove_dir_all(&dir)?;

    for (asked, reason) in asked.into_iter().zip([
        format!("Error: no meshd answers on {socket}: "),
        format!("Error: no meshd answers on {socket}: "),
        format!("Error: cannot read {config}: "),
        format!("Error: no socket under [admin] in {no_socket}\n"),
    ]) {
        assert!(!asked.status.success(), "{asked:?}");
        assert!(asked.stdout.is_empty(), "{asked:?}");
        let said = String::from_utf8(asked.stderr)?;
        assert!(said.starts_with(&reason), "{reason}: {said}");
    }
    Ok(())
}

#[test]
fn run_and_check_config_without_a_config_file_name_the_first_flag_they_miss_then_the_usage()
-> TestResult {
    let mesh = "4d".repeat(16);
    for (args, flag) in [
        (vec!["run", "--seed-file", "s"], "--listen"),
        (vec!["check-config"], "--seed-file"),
        (
            vec![
                "check-config",
                "--seed-file",
                "s",
                "--listen",
                "[::]:1",
                "--socket",
                "m",
                "--admin-socket",
                "a",
                "--mesh",
                &mesh,
            ],
            "--issuer",
        ),
        (
            vec![
                "run", "--listen", "[::]:1", "--socket", "m", "--mesh", &mesh,
            ],
            "--seed-file",
        ),
        (
            vec![
                "check-config",
                "--seed-file",
                "s",
                "--listen",
                "[::]:1",
                "--socket",
                "m",
                "--mesh",
                &mesh,
            ],
            "--admin-socket",
        ),
    ] {
        let refused = command(&args).output()?;
        assert!(!refused.status.success(), "{args:?}");
        assert!(refused.stdout.is_empty(), "{args:?}");
        assert_eq!(
            String::from_utf8(refused.stderr)?,
            format!(
                "Error: {flag} is required without --config\n\n{}\n",
                meshd::cli::USAGE
            ),
            "{args:?}"
        );
    }
    Ok(())
}

#[test]
fn a_log_filter_meshd_cannot_read_is_blamed_on_the_flag_then_rust_log_then_the_file() -> TestResult
{
    let dir = scratch("filter-blame")?;
    let config = dir.join("meshd.toml");
    let seed = dir.join("absent.seed");
    std::fs::write(
        &config,
        format!(
            "[node]\nseed_file = \"{}\"\nlisten = \"[::]:1\"\nsocket = \"m\"\nmesh = \"{}\"\nissuer = \"{}\"\n\
             [admin]\nsocket = \"a\"\n[log]\nfilter = \"meshd=bogus\"\n",
            seed.display(),
            "4d".repeat(16),
            hex(&coordination_node::public_key(ISSUER_SEED))
        ),
    )?;
    let config = config.to_string_lossy().into_owned();
    let check = |flag: Option<&str>, rust_log: Option<&str>| -> TestResult<String> {
        let mut checking = command(&["check-config", "--config", &config]);
        if let Some(filter) = flag {
            checking.args(["--log-filter", filter]);
        }
        if let Some(filter) = rust_log {
            checking.env("RUST_LOG", filter);
        }
        let checked = checking.output()?;
        assert!(!checked.status.success(), "{checked:?}");
        assert!(checked.stdout.is_empty(), "{checked:?}");
        Ok(String::from_utf8(checked.stderr)?)
    };
    let said = [
        check(Some("meshd=loud"), Some("meshd=noisy"))?,
        check(None, Some("meshd=noisy"))?,
        check(None, Some("  "))?,
        check(None, None)?,
        check(Some("info"), Some("meshd=noisy"))?,
        check(None, Some("info"))?,
    ];
    std::fs::remove_dir_all(&dir)?;

    let cannot_read_the_seed = format!("Error: cannot read {}: ", seed.display());
    for (reason, blamed) in said.iter().zip([
        "Error: --log-filter: ",
        "Error: RUST_LOG: ",
        "Error: filter under [log] in the configuration file: ",
        "Error: filter under [log] in the configuration file: ",
        &cannot_read_the_seed,
        &cannot_read_the_seed,
    ]) {
        assert!(reason.starts_with(blamed), "{blamed}: {reason}");
    }
    Ok(())
}

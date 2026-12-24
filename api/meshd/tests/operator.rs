//! Meshd as an operator runs it without writing Rust. `meshd keygen`
//! makes each node's seed and the issuer's, `meshd issue` admits each node to the
//! mesh, a TOML file says what `meshd run` is told and how the node
//! is tuned, `meshd check-config` says whether run would take it, and
//! `meshd status`, `links`, `routes`, `lsdb`, `peers` and `dump` print what a
//! running meshd holds, as text or as JSON.

pub mod common;

use std::net::UdpSocket;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use meshd::cli::Target;
use meshd::inspect::{self, Question, View};
use serde_json::{Value, json};
use tokio::process::Command;

use common::{DEADLINE, Daemon, TestResult, meshd, scratch};

const MESH: &str = "4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d";

const FAST: &str = "
[discovery]
enabled = false
backoff_min_ms = 100
backoff_max_ms = 200
probe_max_ms = 200

[protocol]
hello_interval_ms = 100
dead_interval_ms = 2000
lsa_holddown_ms = 100
";

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> TestResult<Self> {
        Ok(Self(scratch(name)?))
    }

    fn path(&self, name: &str) -> String {
        self.0.join(name).display().to_string()
    }

    fn write(&self, name: &str, text: &str) -> TestResult<String> {
        std::fs::write(self.0.join(name), text)?;
        Ok(self.path(name))
    }

    /// A configuration file `name`.toml for a node whose seed is `name`.seed,
    /// whose socket is `name`.sock and whose admin socket `name`-admin.sock,
    /// listening on a port the OS chooses, in the mesh whose issuer
    /// [`Scratch::admit`] made and whose records are its ledger.
    fn config(&self, name: &str, node: &str, rest: &str) -> TestResult<String> {
        let text = format!(
            "[node]\nseed_file = \"{}\"\nlisten = \"127.0.0.1:0\"\nsocket = \"{}\"\nmesh = \"{MESH}\"\nissuer = \"{}\"\nmembers_files = [\"{}\"]\n{node}\n{rest}\n[admin]\nsocket = \"{}\"\n",
            self.path(&format!("{name}.seed")),
            self.path(&format!("{name}.sock")),
            std::fs::read_to_string(self.0.join("issuer.pub"))?.trim(),
            self.path("ledger"),
            self.path(&format!("{name}-admin.sock")),
        );
        self.write(&format!("{name}.toml"), &text)
    }

    /// As [`Scratch::config`], listening on `port` of every address.
    fn listening(&self, name: &str, port: u16, rest: &str) -> TestResult<String> {
        let path = self.config(name, "", rest)?;
        let text = std::fs::read_to_string(&path)?;
        std::fs::write(&path, text.replace("127.0.0.1:0", &format!("[::]:{port}")))?;
        Ok(path)
    }

    /// Removes the two sockets of node `name`, which a meshd killed outright leaves.
    fn remove_sockets(&self, name: &str) -> TestResult {
        for socket in [format!("{name}.sock"), format!("{name}-admin.sock")] {
            match std::fs::remove_file(self.0.join(socket)) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
                _ => {}
            }
        }
        Ok(())
    }

    /// What an issuer and a node do before the node runs: `keygen` makes the seed
    /// `name`.seed, and `issue` signs the record that gives its key the number
    /// `node` and adds it to the ledger. The issuer's seed is made at the first
    /// call. Returns the node's public key.
    async fn admit(&self, name: &str, node: u16) -> TestResult<String> {
        if !self.0.join("issuer.pub").exists() {
            let issuer = keygen(&self.path("issuer.seed")).await?;
            self.write("issuer.pub", &issuer)?;
        }
        let key = keygen(&self.path(&format!("{name}.seed"))).await?;
        let issued = meshd(&[
            "issue",
            "--issuer-seed-file",
            &self.path("issuer.seed"),
            "--mesh",
            MESH,
            "--node",
            &node.to_string(),
            "--key",
            &key,
            "--ledger",
            &self.path("ledger"),
        ])
        .await?;
        assert!(issued.status.success(), "{issued:?}");
        Ok(key)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        drop(std::fs::remove_dir_all(&self.0));
    }
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// `meshd keygen --out <path>`: the public key it printed.
async fn keygen(path: &str) -> TestResult<String> {
    let made = meshd(&["keygen", "--out", path]).await?;
    assert!(made.status.success(), "{made:?}");
    Ok(text(&made.stdout).trim().to_owned())
}

fn mode(path: &str) -> TestResult<u32> {
    Ok(std::fs::metadata(path)?.permissions().mode() & 0o777)
}

async fn wait_for(path: &str) -> TestResult {
    let mut probe = tokio::time::interval(Duration::from_millis(20));
    tokio::time::timeout(DEADLINE, async {
        while !Path::new(path).exists() {
            probe.tick().await;
        }
    })
    .await?;
    Ok(())
}

#[tokio::test]
async fn keygen_writes_a_seed_only_its_owner_reads_prints_its_public_key_and_overwrites_nothing()
-> TestResult {
    let dir = Scratch::new("keygen")?;
    let seed = dir.path("seed");
    let id = keygen(&seed).await?;
    assert_eq!(id.len(), 64, "{id}");
    assert_eq!(mode(&seed)?, 0o600);
    let written = std::fs::read_to_string(&seed)?;
    assert_eq!(written.trim().len(), 64, "{written}");

    let read_back = meshd(&["public-key", "--seed-file", &seed]).await?;
    assert_eq!(text(&read_back.stdout).trim(), id);

    let again = meshd(&["keygen", "--out", &seed]).await?;
    assert!(!again.status.success());
    assert!(again.stdout.is_empty(), "{again:?}");
    let reason = text(&again.stderr);
    assert!(
        reason.contains("cannot create") && reason.contains(&seed),
        "{reason}"
    );
    assert_eq!(std::fs::read_to_string(&seed)?, written);

    let other = keygen(&dir.path("other")).await?;
    assert_ne!(other, id);
    Ok(())
}

#[tokio::test]
async fn a_keygen_that_cannot_write_its_file_leaves_none_behind() -> TestResult {
    let dir = Scratch::new("keygen-full")?;
    let seed = dir.path("seed");
    let no_room = "trap '' XFSZ; ulimit -f 0; exec \"$0\" keygen --out \"$1\"";
    let failed = Command::new("/bin/sh")
        .args(["-c", no_room, env!("CARGO_BIN_EXE_meshd"), &seed])
        .stdin(Stdio::null())
        .output()
        .await?;
    assert!(!failed.status.success(), "{failed:?}");
    assert!(failed.stdout.is_empty(), "{failed:?}");
    assert!(
        text(&failed.stderr).contains(&format!("cannot create {seed}")),
        "{failed:?}"
    );
    let left: Vec<_> = std::fs::read_dir(&dir.0)?.collect::<Result<_, _>>()?;
    assert!(left.is_empty(), "{left:?}");

    let made = keygen(&seed).await?;
    assert_eq!(made.len(), 64);
    Ok(())
}

/// The command of the unit's `ExecStartPre`, with this build's meshd in place of
/// the installed one.
fn pre_start() -> TestResult<String> {
    let unit = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../packaging/systemd/meshd.service");
    let unit = std::fs::read_to_string(unit)?;
    let line = unit
        .lines()
        .find_map(|line| line.strip_prefix("ExecStartPre=/bin/sh -c '"))
        .and_then(|rest| rest.strip_suffix('\''))
        .ok_or("the unit has no ExecStartPre of /bin/sh -c '...'")?;
    assert!(line.contains("/usr/local/bin/meshd"), "{line}");
    Ok(line.replace("/usr/local/bin/meshd", env!("CARGO_BIN_EXE_meshd")))
}

#[tokio::test]
async fn the_units_pre_start_makes_a_seed_where_none_or_an_empty_one_is_and_keeps_any_other()
-> TestResult {
    let dir = Scratch::new("pre-start")?;
    let seed = dir.path("seed");
    let pre_start = pre_start()?;
    let run = || async {
        let ran = Command::new("/bin/sh")
            .args(["-c", &pre_start])
            .env("STATE_DIRECTORY", &dir.0)
            .stdin(Stdio::null())
            .output()
            .await?;
        assert!(ran.status.success(), "{ran:?}");
        TestResult::Ok(std::fs::read_to_string(&seed)?)
    };

    let first = run().await?;
    assert_eq!(first.trim().len(), 64, "a seed where none was");
    assert_eq!(mode(&seed)?, 0o600);
    assert_eq!(run().await?, first, "a seed that is there is kept");

    std::fs::write(&seed, "")?;
    let after_empty = run().await?;
    assert_eq!(
        after_empty.trim().len(),
        64,
        "a seed where an empty file was"
    );
    assert_ne!(after_empty, first);
    assert_eq!(mode(&seed)?, 0o600);
    assert_eq!(std::fs::read_dir(&dir.0)?.count(), 1);
    Ok(())
}

#[tokio::test]
async fn check_config_and_run_refuse_the_same_log_filter() -> TestResult {
    let dir = Scratch::new("check-filter")?;
    dir.admit("a", 1).await?;
    let config = dir.config("a", "", "[log]\nfilter = \"meshd=bogus\"\n")?;
    let checked = meshd(&["check-config", "--config", &config]).await?;
    let run = meshd(&["run", "--config", &config]).await?;
    for refused in [&checked, &run] {
        assert!(!refused.status.success(), "{refused:?}");
        assert!(refused.stdout.is_empty(), "{refused:?}");
        assert!(
            text(&refused.stderr).contains("filter under [log]"),
            "{refused:?}"
        );
    }
    assert_eq!(text(&checked.stderr), text(&run.stderr));
    assert!(!Path::new(&dir.path("a.sock")).exists());
    assert!(!Path::new(&dir.path("a-admin.sock")).exists());
    Ok(())
}

#[tokio::test]
async fn status_gives_up_on_a_socket_that_takes_the_call_and_never_answers() -> TestResult {
    let dir = Scratch::new("status-silent")?;
    let socket = dir.path("silent.sock");
    let silent = std::os::unix::net::UnixListener::bind(&socket)?;
    let asked = tokio::time::timeout(DEADLINE, meshd(&["status", "--admin-socket", &socket])).await;
    drop(silent);
    let asked = asked.map_err(|_| "meshd status still waits for a socket that never answers")??;
    assert!(!asked.status.success(), "{asked:?}");
    assert!(asked.stdout.is_empty(), "{asked:?}");
    let reason = text(&asked.stderr);
    assert!(reason.contains(&socket), "{reason}");
    assert!(reason.contains("within 5 s"), "{reason}");
    Ok(())
}

#[tokio::test]
async fn check_config_says_what_run_would_start_and_starts_nothing() -> TestResult {
    let dir = Scratch::new("check-ok")?;
    dir.admit("a", 7).await?;
    let config = dir.config("a", "", FAST)?;
    let checked = meshd(&["check-config", "--config", &config]).await?;
    assert!(checked.status.success(), "{checked:?}");
    assert_eq!(
        text(&checked.stdout),
        format!(
            "ok: node 7 would listen on 127.0.0.1:0, serve applications on {} and its operator on {}\n",
            dir.path("a.sock"),
            dir.path("a-admin.sock")
        )
    );
    assert!(checked.stderr.is_empty(), "{checked:?}");
    assert!(!Path::new(&dir.path("a.sock")).exists());
    assert!(!Path::new(&dir.path("a-admin.sock")).exists());

    let with_flag = meshd(&[
        "check-config",
        "--config",
        &config,
        "--listen",
        "127.0.0.1:7399",
        "--metrics-listen",
        "127.0.0.1:9464",
    ])
    .await?;
    assert!(
        text(&with_flag.stdout).contains("would listen on 127.0.0.1:7399")
            && text(&with_flag.stdout).ends_with(", and /metrics on 127.0.0.1:9464\n"),
        "{with_flag:?}"
    );

    let example = concat!(env!("CARGO_MANIFEST_DIR"), "/examples/meshd.toml");
    let shipped = meshd(&[
        "check-config",
        "--config",
        example,
        "--seed-file",
        &dir.path("a.seed"),
        "--issuer",
        std::fs::read_to_string(dir.path("issuer.pub"))?.trim(),
        "--members-file",
        &dir.path("ledger"),
    ])
    .await?;
    assert!(shipped.status.success(), "{shipped:?}");
    assert!(
        text(&shipped.stdout)
            .contains("node 7 would listen on [::]:7300, serve applications on /run/meshd/meshd.sock and its operator on /run/meshd/admin.sock"),
        "{shipped:?}"
    );

    keygen(&dir.path("stranger.seed")).await?;
    let stranger = dir.config("stranger", "", FAST)?;
    let checked = meshd(&["check-config", "--config", &stranger]).await?;
    assert!(!checked.status.success(), "{checked:?}");
    let reason = text(&checked.stderr);
    assert!(
        reason.contains("no member record of the mesh") && reason.contains("meshd issue --key"),
        "{reason}"
    );
    let run = meshd(&["run", "--config", &stranger]).await?;
    assert!(!run.status.success(), "{run:?}");
    assert!(
        text(&run.stderr).contains("cannot start the node"),
        "{run:?}"
    );
    Ok(())
}

#[tokio::test]
async fn check_config_takes_the_configuration_the_service_unit_ships_once_the_mesh_is_named()
-> TestResult {
    let dir = Scratch::new("check-packaged")?;
    dir.admit("a", 3).await?;
    let packaged = concat!(env!("CARGO_MANIFEST_DIR"), "/../../packaging/meshd.toml");
    let checked = meshd(&[
        "check-config",
        "--config",
        packaged,
        "--seed-file",
        &dir.path("a.seed"),
        "--mesh",
        MESH,
        "--issuer",
        std::fs::read_to_string(dir.path("issuer.pub"))?.trim(),
        "--members-file",
        &dir.path("ledger"),
    ])
    .await?;
    assert!(checked.status.success(), "{checked:?}");
    assert_eq!(
        text(&checked.stdout),
        "ok: node 3 would listen on [::]:7300, serve applications on /run/meshd/meshd.sock and its operator on /run/meshd/admin.sock\n"
    );
    assert!(checked.stderr.is_empty(), "{checked:?}");
    Ok(())
}

#[tokio::test]
async fn check_config_and_run_refuse_the_same_file_with_the_same_reason() -> TestResult {
    let dir = Scratch::new("check-bad")?;
    dir.admit("a", 1).await?;
    for (name, node, rest, reasons) in [
        (
            "misspelt",
            "",
            "[discovery]\nmax_neighbours = 4\n",
            &["unknown field `max_neighbours`", "line 10"][..],
        ),
        (
            "timing",
            "",
            "[protocol]\nhello_interval_ms = 5000\n",
            &["invalid config: dead_interval_ms must exceed hello_interval_ms"][..],
        ),
    ] {
        std::fs::copy(dir.path("a.seed"), dir.path(&format!("{name}.seed")))?;
        let config = dir.config(name, node, rest)?;
        let checked = meshd(&["check-config", "--config", &config]).await?;
        let run = meshd(&["run", "--config", &config]).await?;
        for refused in [&checked, &run] {
            assert!(!refused.status.success(), "{name}: {refused:?}");
            assert!(refused.stdout.is_empty(), "{name}: {refused:?}");
            let reason = text(&refused.stderr);
            assert!(reason.contains(&config), "{name}: {reason}");
            for needle in reasons {
                assert!(reason.contains(needle), "{name}: {reason}");
            }
        }
        assert_eq!(text(&checked.stderr), text(&run.stderr), "{name}");
        assert!(!Path::new(&dir.path(&format!("{name}.sock"))).exists());
        assert!(!Path::new(&dir.path(&format!("{name}-admin.sock"))).exists());
    }

    let no_seed = dir.config("absent", "", "")?;
    let checked = meshd(&["check-config", "--config", &no_seed]).await?;
    assert!(!checked.status.success());
    assert!(text(&checked.stderr).contains("cannot read"), "{checked:?}");

    let no_listen = dir.write("partial.toml", "[node]\nseed_file = \"s\"\n")?;
    let checked = meshd(&["check-config", "--config", &no_listen]).await?;
    assert!(!checked.status.success());
    assert!(
        text(&checked.stderr).contains("no listen address: give --listen, or listen under [node]"),
        "{checked:?}"
    );

    let missing = meshd(&["run", "--config", &dir.path("nowhere.toml")]).await?;
    assert!(!missing.status.success());
    assert!(text(&missing.stderr).contains("cannot read"), "{missing:?}");
    Ok(())
}

/// Which interfaces a machine has only the machine itself can tell, and the file may be
/// for another one: `check-config` takes the file, and says that `run` would refuse here
/// and why, in the words of `run`.
#[tokio::test]
async fn check_config_says_that_run_would_refuse_an_address_nothing_here_holds() -> TestResult {
    let dir = Scratch::new("check-unheld")?;
    dir.admit("a", 7).await?;
    let nowhere = "203.0.113.9:0";
    let unused = [FAST, &loopback("use = false")].concat();
    for (what, listen, rest) in [
        ("an address of another machine", nowhere, FAST),
        (
            "an interface the file leaves out",
            "127.0.0.1:0",
            unused.as_str(),
        ),
        ("both", nowhere, unused.as_str()),
    ] {
        let config = dir.config("a", "", rest)?;
        let given = ["--config", &config, "--listen", listen];
        let checked = meshd(&[&["check-config"][..], &given].concat()).await?;
        assert!(checked.status.success(), "{what}: {checked:?}");
        let said = text(&checked.stdout);
        let (_, refusal) = said
            .split_once("; but on this machine, as it is now, run would refuse: ")
            .ok_or_else(|| format!("{what}: {said}"))?;
        let run = meshd(&[&["run"][..], &given].concat()).await?;
        assert!(!run.status.success(), "{what}: {run:?}");
        assert!(
            text(&run.stderr).contains(refusal.trim_end()),
            "{what}: {said}{run:?}"
        );
    }
    Ok(())
}

/// The node listens on 127.0.0.1 and leaves discovery at its default.
#[tokio::test]
async fn a_node_that_can_find_no_one_starts_and_check_config_and_the_log_say_so_once() -> TestResult
{
    let dir = Scratch::new("unheard")?;
    dir.admit("a", 7).await?;
    let config = dir.config("a", "", "")?;
    let reason = "no node is found by link-local discovery: ";
    let checked = meshd(&["check-config", "--config", &config]).await?;
    assert!(checked.status.success(), "{checked:?}");
    let warning = text(&checked.stderr);
    assert!(
        warning.starts_with(&format!("warning: {reason}")) && warning.lines().count() == 1,
        "{warning}"
    );
    assert!(warning.contains("listen on [::]:0"), "{warning}");
    let mut run = Daemon::run(&["--config", &config], None)?;
    let (_, before) = run.line_with(&["INFO", "meshd is serving"]).await?;
    assert_eq!(before.matches(reason).count(), 1, "{before}");
    assert_eq!(before.matches("WARN").count(), 1, "{before}");
    Ok(())
}

#[tokio::test]
async fn check_config_and_run_refuse_multicast_asked_for_on_an_address_it_cannot_help() -> TestResult
{
    let dir = Scratch::new("unheard-asked")?;
    dir.admit("a", 7).await?;
    let config = dir.config("a", "", "[discovery]\nenabled = true\n")?;
    for command in ["check-config", "run"] {
        for listen in ["0.0.0.0:0", "[::1]:0"] {
            let refused = meshd(&[command, "--config", &config, "--listen", listen]).await?;
            assert!(!refused.status.success(), "{command}: {refused:?}");
            let reason = text(&refused.stderr);
            for needle in [config.as_str(), "under [discovery]", "listen on [::]:0,"] {
                assert!(reason.contains(needle), "{command}: {needle}: {reason}");
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_seed_file_others_can_read_is_a_warning_and_the_node_still_starts() -> TestResult {
    let dir = Scratch::new("exposed")?;
    let seed = dir.path("a.seed");
    dir.admit("a", 7).await?;
    let id = "node_id=7";
    let config = dir.config("a", "", FAST)?;

    let mut kept = Daemon::run(&["--config", &config], None)?;
    let (_, before) = kept.line_with(&["INFO", "meshd is serving", id]).await?;
    assert!(!before.contains("WARN"), "{before}");
    drop(kept);
    wait_gone(&dir.path("a.sock")).await?;

    std::fs::set_permissions(&seed, std::fs::Permissions::from_mode(0o644))?;
    let checked = meshd(&["check-config", "--config", &config]).await?;
    assert!(checked.status.success(), "{checked:?}");
    let warning = text(&checked.stderr);
    assert!(
        warning.starts_with("warning: ") && warning.contains(&seed) && warning.contains("0644"),
        "{warning}"
    );

    dir.remove_sockets("a")?;
    let mut exposed = Daemon::run(&["--config", &config], None)?;
    let (warned, _) = exposed.line_with(&["WARN", &seed, "0644"]).await?;
    assert!(warned.contains("can read the node's key"), "{warned}");
    exposed.line_with(&["INFO", "meshd is serving", id]).await?;
    Ok(())
}

#[tokio::test]
async fn a_seed_file_others_can_read_is_warned_of_before_a_file_of_records_fails_the_run()
-> TestResult {
    let dir = Scratch::new("exposed-then-fails")?;
    dir.admit("a", 7).await?;
    let config = dir.config("a", "", FAST)?;
    std::fs::set_permissions(dir.path("a.seed"), std::fs::Permissions::from_mode(0o644))?;
    let run = meshd(&[
        "run",
        "--config",
        &config,
        "--members-file",
        &dir.path("no-such-ledger"),
    ])
    .await?;
    assert!(!run.status.success(), "{run:?}");
    let said = text(&run.stderr);
    let warned = said.find("can read the node's key");
    let failed = said.find("no-such-ledger");
    assert!(warned.is_some() && warned < failed, "{said}");
    Ok(())
}

/// `meshd run --config <config>` started by a shell whose umask is `umask`.
fn run_under_umask(umask: &str, config: &str) -> Command {
    let mut command = Command::new("/bin/sh");
    command
        .args([
            "-c",
            &format!("umask {umask}; exec \"$0\" run --config \"$1\""),
            env!("CARGO_BIN_EXE_meshd"),
            config,
        ])
        .env_remove("RUST_LOG")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    command
}

#[tokio::test]
async fn run_refuses_a_socket_others_may_open_and_leaves_none_behind() -> TestResult {
    let dir = Scratch::new("socket-mode")?;
    dir.admit("a", 7).await?;
    let config = dir.config("a", "", FAST)?;
    let socket = dir.path("a.sock");
    let admin = dir.path("a-admin.sock");

    let open = tokio::time::timeout(DEADLINE, run_under_umask("000", &config).output())
        .await
        .map_err(|_| "meshd served on a socket every local user may open")??;
    assert!(!open.status.success(), "{open:?}");
    let said = text(&open.stderr);
    assert!(
        said.contains(&socket) && said.contains("0777") && said.contains("umask"),
        "{said}"
    );
    assert!(
        !Path::new(&socket).exists(),
        "the refused socket is removed"
    );
    assert!(!Path::new(&admin).exists(), "the admin socket is not made");

    for umask in ["007", "077", "177"] {
        let mut child = run_under_umask(umask, &config).spawn()?;
        let stderr = child.stderr.take().ok_or("no stderr")?;
        let mut lines = tokio::io::AsyncBufReadExt::lines(tokio::io::BufReader::new(stderr));
        common::line_with(&mut lines, &["INFO", "meshd is serving", "node_id=7"]).await?;
        assert_eq!(mode(&socket)? & 0o007, 0, "umask {umask}");
        assert_eq!(mode(&admin)?, 0o600, "umask {umask}");
        drop(child);
        wait_gone(&socket).await?;
        dir.remove_sockets("a")?;
    }
    Ok(())
}

/// Under the unit's umask 007 and with no group given, an application of the
/// unit's group may open the socket of applications and not the admin socket:
/// that one is meshd's user's alone, mode 0600, whatever the umask.
#[tokio::test]
async fn without_a_group_the_admin_socket_is_meshds_users_alone_and_the_other_follows_the_umask()
-> TestResult {
    let dir = Scratch::new("socket-alone")?;
    dir.admit("a", 7).await?;
    let config = dir.config("a", "", FAST)?;
    let mut child = run_under_umask("007", &config).spawn()?;
    let stderr = child.stderr.take().ok_or("no stderr")?;
    let mut lines = tokio::io::AsyncBufReadExt::lines(tokio::io::BufReader::new(stderr));
    common::line_with(&mut lines, &["INFO", "meshd is serving", "node_id=7"]).await?;
    assert_eq!(mode(&dir.path("a.sock"))?, 0o770);
    assert_eq!(mode(&dir.path("a-admin.sock"))?, 0o600);
    let status = answer(&["status", "--json", "--config", &config]).await?;
    assert_eq!(status["id"], 7, "{status}");
    Ok(())
}

/// `GET <path>` on `address` over HTTP/1.1, the whole answer as text.
async fn http_get(address: &str, path: &str) -> TestResult<String> {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let mut stream = tokio::net::TcpStream::connect(address).await?;
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await?;
    let mut answer = String::new();
    tokio::time::timeout(DEADLINE, stream.read_to_string(&mut answer)).await??;
    Ok(answer)
}

fn field<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    line.split_whitespace()
        .find_map(|field| field.strip_prefix(name)?.strip_prefix('='))
}

#[tokio::test]
async fn metrics_serves_the_nodes_counts_to_a_scraper_only_when_asked() -> TestResult {
    let dir = Scratch::new("metrics")?;
    dir.admit("a", 7).await?;
    let config = dir.config("a", "", FAST)?;

    let mut off = Daemon::run(&["--config", &config], None)?;
    let (serving, _) = off
        .line_with(&["INFO", "meshd is serving", "node_id=7"])
        .await?;
    assert_eq!(field(&serving, "metrics"), Some("off"), "{serving}");
    drop(off);
    wait_gone(&dir.path("a.sock")).await?;
    dir.remove_sockets("a")?;

    let mut on = Daemon::run(
        &["--config", &config, "--metrics-listen", "127.0.0.1:0"],
        None,
    )?;
    let (serving, _) = on
        .line_with(&["INFO", "meshd is serving", "node_id=7"])
        .await?;
    let address = field(&serving, "metrics").ok_or_else(|| format!("no metrics in {serving}"))?;
    assert_ne!(address, "off");
    assert!(!address.ends_with(":0"), "the bound port: {address}");

    let page = http_get(address, "/metrics").await?;
    let (head, body) = page.split_once("\r\n\r\n").ok_or("no head")?;
    assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
    assert!(
        head.to_ascii_lowercase()
            .contains("content-type: text/plain; version=0.0.4"),
        "{head}"
    );
    assert!(body.lines().any(|line| line == "mesh_node_id 7"), "{body}");
    assert!(
        body.contains("# TYPE mesh_messaging_links_refused_total counter\nmesh_messaging_links_refused_total 0\n"),
        "{body}"
    );

    let elsewhere = http_get(address, "/").await?;
    assert!(
        elsewhere.starts_with("HTTP/1.1 404 Not Found\r\n"),
        "{elsewhere}"
    );
    Ok(())
}

type Lines = tokio::io::Lines<tokio::io::BufReader<tokio::process::ChildStderr>>;

/// `meshd run` with /metrics on a free port, under a limit of 64 descriptors.
async fn run_with_few_descriptors(
    config: &str,
) -> TestResult<(tokio::process::Child, Lines, String)> {
    use tokio::io::{AsyncBufReadExt as _, BufReader};
    let mut child = Command::new("/bin/sh")
        .args([
            "-c",
            "ulimit -n 64; exec \"$0\" run --config \"$1\" --metrics-listen 127.0.0.1:0",
            env!("CARGO_BIN_EXE_meshd"),
            config,
        ])
        .env_remove("RUST_LOG")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut lines = BufReader::new(child.stderr.take().ok_or("no stderr")?).lines();
    let serving = next_line_with(&mut lines, "meshd is serving").await?;
    let address = field(&serving, "metrics")
        .ok_or_else(|| format!("no metrics in {serving}"))?
        .to_owned();
    Ok((child, lines, address))
}

async fn next_line_with(lines: &mut Lines, said: &str) -> TestResult<String> {
    let found = tokio::time::timeout(DEADLINE, async {
        while let Some(line) = lines.next_line().await? {
            if line.contains(said) {
                return Ok::<_, std::io::Error>(line);
            }
        }
        Err(std::io::Error::other(format!(
            "meshd ended before it said {said:?}"
        )))
    })
    .await??;
    Ok(found)
}

#[tokio::test]
async fn idle_scrapers_past_the_descriptors_meshd_may_open_leave_the_node_serving() -> TestResult {
    let dir = Scratch::new("metrics-idle")?;
    dir.admit("a", 7).await?;
    let config = dir.config("a", "", FAST)?;
    let (mut child, _lines, address) = run_with_few_descriptors(&config).await?;

    let mut idle = Vec::new();
    for _ in 0..80 {
        idle.push(tokio::net::TcpStream::connect(&address).await?);
    }
    let asked = tokio::time::timeout(
        DEADLINE,
        meshd(&["status", "--admin-socket", &dir.path("a-admin.sock")]),
    )
    .await??;
    assert!(asked.status.success(), "{asked:?}");
    assert!(child.try_wait()?.is_none(), "meshd stopped");

    drop(idle);
    let page = http_get(&address, "/metrics").await?;
    assert!(page.starts_with("HTTP/1.1 200 OK\r\n"), "{page}");
    assert!(child.try_wait()?.is_none(), "meshd stopped");
    Ok(())
}

#[tokio::test]
async fn a_scrape_meshd_has_no_descriptor_to_accept_stops_the_metrics_and_not_the_node()
-> TestResult {
    let dir = Scratch::new("metrics-emfile")?;
    dir.admit("a", 7).await?;
    let config = dir.config("a", "", FAST)?;
    let (mut child, mut lines, address) = run_with_few_descriptors(&config).await?;

    let mut held = Vec::new();
    for _ in 0..80 {
        held.push(tokio::net::UnixStream::connect(dir.path("a.sock")).await?);
    }
    let _scrape = tokio::net::TcpStream::connect(&address).await?;
    let stopped = next_line_with(&mut lines, "the metrics server stopped").await?;
    assert!(stopped.contains("ERROR"), "{stopped}");
    assert!(child.try_wait()?.is_none(), "meshd stopped");

    drop(held);
    let asked = tokio::time::timeout(
        DEADLINE,
        meshd(&["status", "--admin-socket", &dir.path("a-admin.sock")]),
    )
    .await??;
    assert!(asked.status.success(), "{asked:?}");
    assert!(child.try_wait()?.is_none(), "meshd stopped");
    Ok(())
}

#[tokio::test]
async fn connections_that_never_ask_hold_no_slot_of_metrics_for_good() -> TestResult {
    let dir = Scratch::new("metrics-silent")?;
    dir.admit("a", 7).await?;
    let config = dir.config("a", "", FAST)?;
    let mut on = Daemon::run(
        &["--config", &config, "--metrics-listen", "127.0.0.1:0"],
        None,
    )?;
    let (serving, _) = on
        .line_with(&["INFO", "meshd is serving", "node_id=7"])
        .await?;
    let address = field(&serving, "metrics").ok_or_else(|| format!("no metrics in {serving}"))?;

    let mut silent = Vec::new();
    for _ in 0..32 {
        silent.push(tokio::net::TcpStream::connect(address).await?);
    }
    let page = http_get(address, "/metrics").await?;
    assert!(page.starts_with("HTTP/1.1 200 OK\r\n"), "{page}");
    drop(silent);
    Ok(())
}

/// A connection that sends no request within 1 s is closed, so 16 that never
/// ask, opened again as fast as they close, keep a scrape waiting a second, not
/// the 5 s a connection may last.
#[tokio::test]
async fn a_scrape_behind_every_slot_held_by_connections_that_never_ask_is_answered_within_2_s()
-> TestResult {
    let dir = Scratch::new("metrics-header")?;
    dir.admit("a", 7).await?;
    let config = dir.config("a", "", FAST)?;
    let mut on = Daemon::run(
        &["--config", &config, "--metrics-listen", "127.0.0.1:0"],
        None,
    )?;
    let (serving, _) = on
        .line_with(&["INFO", "meshd is serving", "node_id=7"])
        .await?;
    let address = field(&serving, "metrics").ok_or_else(|| format!("no metrics in {serving}"))?;

    let mut silent = Vec::new();
    for _ in 0..16 {
        silent.push(tokio::net::TcpStream::connect(address).await?);
    }
    let page = tokio::time::timeout(Duration::from_secs(2), http_get(address, "/metrics"))
        .await
        .map_err(|_| "16 connections that never asked kept a scrape waiting 2 s")??;
    assert!(page.starts_with("HTTP/1.1 200 OK\r\n"), "{page}");
    drop(silent);
    Ok(())
}

#[tokio::test]
async fn run_refuses_a_metrics_address_it_cannot_bind_before_the_node_starts() -> TestResult {
    let dir = Scratch::new("metrics-taken")?;
    dir.admit("a", 7).await?;
    let config = dir.config("a", "", FAST)?;
    let taken = std::net::TcpListener::bind("127.0.0.1:0")?;
    let address = taken.local_addr()?.to_string();

    let run = meshd(&["run", "--config", &config, "--metrics-listen", &address]).await?;
    assert!(!run.status.success(), "{run:?}");
    let said = text(&run.stderr);
    assert!(
        said.contains(&format!("cannot serve /metrics on {address}")),
        "{said}"
    );
    assert!(!said.contains("meshd is serving"), "{said}");
    assert!(!Path::new(&dir.path("a.sock")).exists(), "{said}");
    assert!(!Path::new(&dir.path("a-admin.sock")).exists(), "{said}");
    Ok(())
}

/// A daemon killed outright leaves its socket; the tests that start a second one on
/// the same path remove it once the first is gone.
async fn wait_gone(socket: &str) -> TestResult {
    let mut probe = tokio::time::interval(Duration::from_millis(20));
    tokio::time::timeout(DEADLINE, async {
        while std::os::unix::net::UnixStream::connect(socket).is_ok() {
            probe.tick().await;
        }
    })
    .await?;
    Ok(())
}

#[tokio::test]
async fn the_filter_and_the_format_the_subscriber_is_given_are_the_files_rust_logs_or_the_flags()
-> TestResult {
    let dir = Scratch::new("log")?;
    dir.admit("a", 1).await?;
    let quiet = format!("{FAST}\n[log]\nfilter = \"error\"\nformat = \"json\"\n");
    let config = dir.config("a", "", &quiet)?;
    let socket = dir.path("a.sock");

    let from_file = Daemon::run(&["--config", &config], None)?;
    wait_for(&socket).await?;
    let mut from_file = from_file;
    drop(from_file.child.start_kill());
    let mut said = String::new();
    while let Some(line) = from_file.stderr.next_line().await? {
        said.push_str(&line);
    }
    assert_eq!(said, "", "the file says error only");
    dir.remove_sockets("a")?;

    let mut from_env = Daemon::run(&["--config", &config], Some("info"))?;
    let (serving, _) = from_env.line_with(&["meshd is serving"]).await?;
    assert!(
        serving.starts_with('{') && serving.contains("\"level\":\"INFO\""),
        "RUST_LOG wins over the file's filter, and the file's format holds: {serving}"
    );
    drop(from_env);
    wait_gone(&socket).await?;
    dir.remove_sockets("a")?;

    let mut from_flag = Daemon::run(
        &[
            "--config",
            &config,
            "--log-filter",
            "info",
            "--log-format",
            "text",
        ],
        Some("error"),
    )?;
    let (serving, _) = from_flag.line_with(&["meshd is serving"]).await?;
    assert!(
        serving.contains("INFO") && !serving.starts_with('{'),
        "the flags are what the subscriber is given: {serving}"
    );
    Ok(())
}

/// A free port of every address of this machine.
fn port() -> std::io::Result<u16> {
    Ok(UdpSocket::bind("[::]:0")?.local_addr()?.port())
}

/// [`FAST`] with `seeds` under [discovery].
fn fast_from(seeds: &[u16]) -> String {
    let seeds: Vec<_> = seeds
        .iter()
        .map(|port| format!("127.0.0.1:{port}"))
        .collect();
    FAST.replace(
        "enabled = false\n",
        &format!("enabled = false\nseeds = {seeds:?}\n"),
    )
}

/// An [[interface]] with `line` for loopback as Linux and as macOS call it.
fn loopback(line: &str) -> String {
    ["lo", "lo0"]
        .map(|name| format!("[[interface]]\nname = \"{name}\"\n{line}\n"))
        .concat()
}

/// An [[interface]] that leaves out every interface no earlier one names.
const NO_OTHER: &str = "[[interface]]\nname = \"*\"\nuse = false\n";

/// The whole path of an operator: an issuer's seed and two nodes' from `keygen`,
/// a record for each from `issue`, the ledger named in both files, timing from the
/// files, and one list of interfaces and of seeds, the same in both. The seeds are both
/// nodes, so each dials itself too. `meshd status` on B prints A as adjacent and
/// reachable once the two are linked, and `meshd links` the interface of the link. B has
/// discovered A though both discover nothing by beacons: with A in its link state it has the
/// address A states on loopback, an interface both files name.
#[tokio::test]
async fn two_meshd_started_from_files_alone_link_and_status_prints_the_link() -> TestResult {
    let dir = Scratch::new("pair")?;
    dir.admit("a", 1).await?;
    dir.admit("b", 2).await?;

    let (a_port, b_port) = (port()?, port()?);
    let same = [&fast_from(&[a_port, b_port]), &loopback(""), NO_OTHER].concat();
    let a_config = dir.listening("a", a_port, &same)?;
    let b_config = dir.listening("b", b_port, &same)?;
    let mut a = Daemon::run(&["--config", &a_config], None)?;
    a.listen().await?;
    let checked = meshd(&["check-config", "--config", &b_config]).await?;
    assert!(checked.status.success(), "{checked:?}");
    let checked = text(&checked.stdout);
    let (_, on) = checked
        .trim_end()
        .rsplit_once(", on the interfaces ")
        .ok_or_else(|| checked.clone())?;
    assert!(["lo", "lo0"].contains(&on), "{checked}");
    let mut b = Daemon::run(&["--config", &b_config], None)?;
    b.listen().await?;

    let linked = "      1  adjacent  reachable\n";
    let mut probe = tokio::time::interval(Duration::from_millis(50));
    let printed = tokio::time::timeout(DEADLINE, async {
        loop {
            let status = meshd(&["status", "--config", &b_config]).await?;
            assert!(status.status.success(), "{status:?}");
            let printed = text(&status.stdout);
            if printed.contains(linked) {
                return Ok::<_, Box<dyn std::error::Error>>(printed);
            }
            probe.tick().await;
        }
    })
    .await
    .map_err(|_| "B never printed A as adjacent and reachable")??;
    assert!(printed.starts_with("node 2\n"), "{printed}");
    assert!(
        printed.contains("nodes: 1 adjacent, 1 reachable, 2 known, 1 discovered\n"),
        "{printed}"
    );

    let links = meshd(&["links", "--config", &b_config]).await?;
    let links = text(&links.stdout);
    assert!(
        links.contains(" peer=1 ") && links.contains(&format!(" interface={on} ")),
        "{links}"
    );

    let by_socket = meshd(&["status", "--admin-socket", &dir.path("a-admin.sock")]).await?;
    assert!(by_socket.status.success(), "{by_socket:?}");
    let a_prints = text(&by_socket.stdout);
    assert!(a_prints.starts_with("node 1\n"), "{a_prints}");
    assert!(
        a_prints.contains("      2  adjacent  reachable\n"),
        "{a_prints}"
    );

    let nobody = meshd(&["status", "--admin-socket", &dir.path("nobody.sock")]).await?;
    assert!(!nobody.status.success());
    assert!(nobody.stdout.is_empty());
    assert!(
        text(&nobody.stderr).contains("no meshd answers on"),
        "{nobody:?}"
    );
    Ok(())
}

/// A of a pair that listens on every address, with `more_of_a` in its file, and B, whose
/// file has A as its one seed and says nothing of interfaces: the daemons and the two
/// admin sockets.
async fn seeded(dir: &Scratch, more_of_a: &str) -> TestResult<([Daemon; 2], [String; 2])> {
    dir.admit("a", 1).await?;
    dir.admit("b", 2).await?;
    let (a_port, b_port) = (port()?, port()?);
    let a = dir.listening("a", a_port, &[FAST, more_of_a].concat())?;
    let b = dir.listening("b", b_port, &fast_from(&[a_port]))?;
    let mut daemons = [
        Daemon::run(&["--config", &a], None)?,
        Daemon::run(&["--config", &b], Some("messaging_runtime=debug,info"))?,
    ];
    for daemon in &mut daemons {
        daemon.listen().await?;
    }
    Ok((
        daemons,
        ["a", "b"].map(|name| dir.path(&format!("{name}-admin.sock"))),
    ))
}

/// B is given one seed and nothing else about the network. It links to it on loopback,
/// where the address is, and `meshd peers` prints one line for the seed, however many
/// interfaces it is dialed from: `--json` has each of them.
#[tokio::test]
async fn a_meshd_given_one_seed_and_no_interface_links_to_it_and_peers_prints_it_on_one_line()
-> TestResult {
    let dir = Scratch::new("seeded")?;
    let (_daemons, [_, b]) = seeded(&dir, "").await?;
    let is_linked = |peers: &Value| {
        entries(peers, "candidates")
            .iter()
            .any(|seed| seed["state"] == "CANDIDATE_STATE_LINKED")
    };
    let peers = answer_once(
        &["peers", "--json", "--admin-socket", &b],
        "B linked to its seed",
        is_linked,
    )
    .await?;
    let on = entries(&peers, "candidates")
        .iter()
        .find(|row| row["state"] == "CANDIDATE_STATE_LINKED");
    let on = on.ok_or("not linked")?;
    let place = format!(
        "on={}({})",
        on["attachment"],
        on["interface"].as_str().ok_or("no interface")?
    );
    assert!(place.contains("(lo"), "{place}");

    let printed = meshd(&["peers", "--admin-socket", &b]).await?;
    let printed = text(&printed.stdout);
    let of_seeds: Vec<_> = printed
        .lines()
        .filter(|line| line.contains("seed="))
        .collect();
    let [seed] = of_seeds.as_slice() else {
        return Err(format!("not one line for the seed: {printed}").into());
    };
    let first = printed.lines().next();
    let lines = printed.lines().count();
    assert_eq!(first, Some(format!("candidates {}", lines - 1).as_str()));
    assert!(
        seed.starts_with("  seed=0 peer=1 state=CANDIDATE_STATE_LINKED ") && seed.contains(&place),
        "{seed}"
    );
    Ok(())
}

/// A's file adds 40 to the cost of loopback. A's own link there costs that much more
/// than B's, and B holds it so in the link state, under the number of A's interface.
#[tokio::test]
async fn the_extra_cost_of_an_interface_reaches_the_link_state_of_the_other_node() -> TestResult {
    let dir = Scratch::new("extra-cost")?;
    let (_daemons, [a, b]) = seeded(&dir, &loopback("extra_cost = 40")).await?;
    let stated = |lsdb: &Value, origin: u64| {
        let records = entries(lsdb, "records").iter();
        let mut of_it = records.filter(|record| record["origin"] == origin);
        let on = entries(of_it.next()?, "attachments").iter().cloned();
        on.into_iter().find(|on| !entries(on, "links").is_empty())
    };
    let lsdb = answer_once(
        &["lsdb", "--json", "--admin-socket", &b],
        "a link stated by both",
        |lsdb| [1, 2].iter().all(|origin| stated(lsdb, *origin).is_some()),
    )
    .await?;
    let links = answer(&["links", "--json", "--admin-socket", &a]).await?;
    let [link] = entries(&links, "links") else {
        return Err(format!("not one link: {links}").into());
    };
    let number = &link["attachment"];
    assert_eq!(link["cost"], 50, "{link}");
    let expected = |interface: &Value, peer: u32, cost: u32| {
        json!({"attachment": number, "interface": interface, "links": [
            {"peer": peer, "peer_attachment": number, "cost": cost}
        ]})
    };
    assert_eq!(
        stated(&lsdb, 1),
        Some(expected(&Value::Null, 2, 50)),
        "A tells no one what its interface is called: {lsdb}"
    );
    assert_eq!(stated(&lsdb, 2), Some(expected(&link["interface"], 1, 10)));
    Ok(())
}

/// A's file leaves loopback out, the one interface where B's seed is A. The two do not
/// link, and A says so before it starts; without that rule they do, as the tests above.
#[tokio::test]
async fn an_interface_the_file_leaves_out_takes_no_link() -> TestResult {
    let dir = Scratch::new("left-out")?;
    let ([_a, mut b], [a_socket, b_socket]) = seeded(&dir, &loopback("use = false")).await?;
    let checked = meshd(&["check-config", "--config", &dir.path("a.toml")]).await?;
    assert!(checked.status.success(), "{checked:?}");
    let checked = text(&checked.stdout);
    let (_, on) = checked
        .rsplit_once(", on ")
        .ok_or_else(|| checked.clone())?;
    let mut names = on.trim_end().split([' ', ',']);
    assert!(
        !names.any(|name| ["lo", "lo0"].contains(&name)),
        "{checked}"
    );

    for _ in 0..20 {
        b.line_with(&["dial failed"]).await?;
    }
    for socket in [&a_socket, &b_socket] {
        let links = answer(&["links", "--json", "--admin-socket", socket]).await?;
        assert_eq!(links, json!({"links": []}));
    }
    Ok(())
}

/// Two meshd whose files say nothing of the network find each other by multicast on the
/// interfaces this machine has, link on one that is not loopback, and each has a route.
#[tokio::test]
#[ignore = "needs an interface beside loopback with an IPv6 link-local address that carries \
            multicast, such as a machine that is on a network has"]
async fn two_meshd_told_nothing_of_the_network_link() -> TestResult {
    let dir = Scratch::new("nothing")?;
    let mut daemons = Vec::new();
    for (name, node) in [("a", 1), ("b", 2)] {
        dir.admit(name, node).await?;
    }
    for name in ["a", "b"] {
        let config = dir.listening(name, port()?, "")?;
        daemons.push(Daemon::run(&["--config", &config], None)?);
    }
    for (name, peer) in [("a", 2), ("b", 1)] {
        let socket = dir.path(&format!("{name}-admin.sock"));
        wait_for(&socket).await?;
        let routes = answer_once(
            &["routes", "--json", "--admin-socket", &socket],
            "a route",
            |routes| !entries(routes, "routes").is_empty(),
        )
        .await?;
        let [route] = entries(&routes, "routes") else {
            return Err(format!("not one route: {routes}").into());
        };
        assert_eq!(route["destination"], peer, "{routes}");
        let links = answer(&["links", "--json", "--admin-socket", &socket]).await?;
        for link in entries(&links, "links") {
            let interface = link["interface"].as_str().ok_or("no interface")?;
            assert!(!interface.starts_with("lo"), "{link}");
        }
    }
    Ok(())
}

/// Timing for two nodes whose link is to be lost: a link that goes down is always
/// young, so the address that reached the lost node waits a backoff of seconds
/// before it is dialed again, long enough for a probe to see it waiting.
const PAIRED: &str = "
[discovery]
enabled = false
backoff_min_ms = 2000
backoff_max_ms = 8000
probe_max_ms = 4000
stable_link_ms = 600000

[protocol]
hello_interval_ms = 100
dead_interval_ms = 2000
lsa_holddown_ms = 100
";

/// `meshd <args>`, which must succeed with one JSON value on one line of stdout
/// and nothing on stderr; the value.
async fn answer(args: &[&str]) -> TestResult<Value> {
    let asked = meshd(args).await?;
    assert!(asked.status.success(), "{args:?}: {asked:?}");
    assert!(asked.stderr.is_empty(), "{args:?}: {asked:?}");
    let printed = text(&asked.stdout);
    assert!(
        printed.ends_with('\n') && printed.lines().count() == 1,
        "{args:?} printed more than one line: {printed}"
    );
    Ok(serde_json::from_str(&printed)?)
}

/// Asks `meshd <args>` until its answer satisfies `holds`, and returns that answer.
async fn answer_once(
    args: &[&str],
    what: &str,
    holds: impl Fn(&Value) -> bool,
) -> TestResult<Value> {
    let mut probe = tokio::time::interval(Duration::from_millis(50));
    let mut last = Value::Null;
    let found = tokio::time::timeout(DEADLINE, async {
        loop {
            last = answer(args).await?;
            if holds(&last) {
                return TestResult::Ok(last.clone());
            }
            probe.tick().await;
        }
    })
    .await;
    match found {
        Ok(answered) => answered,
        Err(_) => Err(format!("never {what}; the last answer: {last}").into()),
    }
}

fn entries<'a>(answer: &'a Value, list: &str) -> &'a [Value] {
    answer[list].as_array().map_or(&[], Vec::as_slice)
}

/// Two meshd started from their files alone, B dialing A, once B lists its link
/// to A as two-way: the two daemons and B's `meshd links --json`.
struct Pair {
    a: Daemon,
    _b: Daemon,
    a_socket: String,
    b_socket: String,
    b_config: String,
    links: Value,
}

impl Pair {
    async fn start(dir: &Scratch) -> TestResult<Self> {
        dir.admit("a", 1).await?;
        dir.admit("b", 2).await?;
        let a_config = dir.config("a", "", PAIRED)?;
        let mut a = Daemon::run(&["--config", &a_config], None)?;
        let a_listens = a.listen().await?;
        let b_config = dir.config("b", "", PAIRED)?;
        let mut b = Daemon::run(&["--config", &b_config, "--dial", &a_listens], None)?;
        b.listen().await?;
        let links = answer_once(
            &["links", "--json", "--config", &b_config],
            "a two-way link of B to A",
            |links| {
                entries(links, "links")
                    .iter()
                    .any(|link| link["peer"] == 1 && link["two_way"] == true)
            },
        )
        .await?;
        Ok(Self {
            a,
            _b: b,
            a_socket: dir.path("a-admin.sock"),
            b_socket: dir.path("b-admin.sock"),
            b_config,
            links,
        })
    }

    /// `meshd status --json` of A and of B once their digests agree and B knows both.
    async fn agreeing_statuses(&self) -> TestResult<(Value, Value)> {
        let mut probe = tokio::time::interval(Duration::from_millis(50));
        tokio::time::timeout(DEADLINE, async {
            loop {
                let a = answer(&["status", "--json", "--admin-socket", &self.a_socket]).await?;
                let b = answer(&["status", "--json", "--admin-socket", &self.b_socket]).await?;
                if a.get("link_state_digest") == b.get("link_state_digest")
                    && entries(&b, "known").len() == 2
                {
                    return TestResult::Ok((a, b));
                }
                probe.tick().await;
            }
        })
        .await
        .map_err(|_| "the digests of A and B never agreed")?
    }
}

/// Each question asked of B through the real binary, as an agent asks it: its link
/// to A, two-way and measured by QUIC; its route to A over that link; the link
/// state, whose digest A's agrees with; its static address, linked; all five in one
/// dump; and the links again as text.
#[tokio::test]
async fn two_linked_meshd_answer_each_question_as_one_json_value() -> TestResult {
    let dir = Scratch::new("inspect")?;
    let pair = Pair::start(&dir).await?;
    let [link] = entries(&pair.links, "links") else {
        return Err(format!("not one link: {}", pair.links).into());
    };
    assert_eq!(link["origin"], "LINK_ORIGIN_DIALED_STATIC", "{link}");
    assert_eq!(link["heard"], true, "{link}");
    let rtt_us = link["transport"]["rtt_us"]
        .as_u64()
        .ok_or_else(|| format!("QUIC measured no round trip: {link}"))?;
    assert!(rtt_us > 0, "{link}");

    let b_socket = pair.b_socket.as_str();
    let routes = answer_once(
        &["routes", "--json", "--admin-socket", b_socket],
        "a route of B",
        |routes| !entries(routes, "routes").is_empty(),
    )
    .await?;
    assert_eq!(
        routes,
        json!({"routes": [{"destination": 1, "next_hop": 1, "link": link["id"]}]})
    );

    let (a_status, b_status) = pair.agreeing_statuses().await?;
    assert_eq!((&a_status["id"], &b_status["id"]), (&json!(1), &json!(2)));
    assert!(b_status["link_state_digest"].is_u64(), "{b_status}");
    assert_eq!(b_status["adjacent"], json!([1]), "{b_status}");
    let lsdb = answer(&["lsdb", "--json", "--admin-socket", b_socket]).await?;
    let mut origins: Vec<_> = entries(&lsdb, "records")
        .iter()
        .filter_map(|record| record["origin"].as_u64())
        .collect();
    origins.sort_unstable();
    assert_eq!(origins, [1, 2], "{lsdb}");
    let of_b = entries(&lsdb, "records")
        .iter()
        .find(|record| record["origin"] == 2)
        .ok_or("no record of B")?;
    let number = &link["attachment"];
    let interface = link["interface"].as_str().ok_or("no interface")?;
    assert!(["lo", "lo0"].contains(&interface), "{link}");
    assert_eq!(
        (&link["cost"], &link["peer_attachment"]),
        (&json!(10), number)
    );
    assert!(link["rtt_us"].is_u64(), "{link}");
    assert_eq!(
        of_b["attachments"],
        json!([{"attachment": number, "interface": interface, "links": [
            {"peer": 1, "peer_attachment": number, "cost": 10}
        ]}]),
        "{lsdb}"
    );

    let peers = answer(&["peers", "--json", "--admin-socket", b_socket]).await?;
    assert_eq!(
        peers,
        json!({"candidates": [{
            "peer": 1,
            "attachment": number,
            "interface": interface,
            "static_address": {"index": 0},
            "discovered": null,
            "state": "CANDIDATE_STATE_LINKED",
            "retry_in_ms": null,
            "last_failure": null
        }]})
    );

    let dumped = meshd(&["dump", "--config", &pair.b_config]).await?;
    assert!(
        dumped.status.success() && dumped.stderr.is_empty(),
        "{dumped:?}"
    );
    let dump: Value = serde_json::from_slice(&dumped.stdout)?;
    let sections: Vec<_> = dump
        .as_object()
        .ok_or("the dump is not an object")?
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(sections, ["links", "lsdb", "peers", "routes", "status"]);
    assert_eq!(dump["status"]["id"], 2, "{dump}");
    assert_eq!(entries(&dump["links"], "links").len(), 1, "{dump}");
    assert_eq!(dump["routes"], routes, "{dump}");
    assert_eq!(entries(&dump["lsdb"], "records").len(), 2, "{dump}");
    assert_eq!(dump["peers"], peers, "{dump}");

    let shown = meshd(&["links", "--admin-socket", b_socket]).await?;
    assert!(shown.status.success(), "{shown:?}");
    let shown = text(&shown.stdout);
    assert!(
        shown.starts_with("links 1\n") && shown.contains(" peer=1 "),
        "{shown}"
    );
    Ok(())
}

/// A is killed while B is linked to it: B's `meshd routes --json` loses the route
/// to A, and its `meshd peers --json` shows the address that reached A waiting,
/// with how long until it is dialed again.
#[tokio::test]
async fn a_meshd_whose_peer_stops_loses_its_route_and_waits_to_dial_it_again() -> TestResult {
    let dir = Scratch::new("inspect-stop")?;
    let pair = Pair::start(&dir).await?;
    let b_socket = pair.b_socket.as_str();
    answer_once(
        &["routes", "--json", "--admin-socket", b_socket],
        "a route of B",
        |routes| !entries(routes, "routes").is_empty(),
    )
    .await?;

    drop(pair.a);
    let routes = answer_once(
        &["routes", "--json", "--admin-socket", b_socket],
        "B without a route to A",
        |routes| {
            entries(routes, "routes")
                .iter()
                .all(|route| route["destination"] != 1)
        },
    )
    .await?;
    assert_eq!(routes, json!({"routes": []}));
    let waiting = answer_once(
        &["peers", "--json", "--admin-socket", b_socket],
        "B's address of A waiting",
        |peers| {
            entries(peers, "candidates")
                .iter()
                .any(|candidate| candidate["state"] == "CANDIDATE_STATE_WAITING")
        },
    )
    .await?;
    let [candidate] = entries(&waiting, "candidates") else {
        return Err(format!("not one candidate: {waiting}").into());
    };
    assert_eq!(candidate["peer"], 1, "{candidate}");
    assert_eq!(
        candidate["static_address"],
        json!({"index": 0}),
        "{candidate}"
    );
    let retry_in_ms = candidate["retry_in_ms"]
        .as_u64()
        .ok_or_else(|| format!("waiting without retry_in_ms: {candidate}"))?;
    assert!(retry_in_ms <= 8_000, "{candidate}");
    Ok(())
}

/// A is told to stop and lets go of its sockets before it exits, so B hears that the link
/// is closed: it does not wait for A until the dead interval has passed.
#[tokio::test]
async fn a_meshd_that_is_stopped_closes_its_links_before_it_exits() -> TestResult {
    let dir = Scratch::new("stopped")?;
    let ([mut a, mut b], _) = seeded(&dir, "").await?;
    b.line_with(&["INFO", "node reachable", "origin=1"]).await?;
    let pid = a.child.id().ok_or("A is gone")?.to_string();
    let told = Command::new("kill").args(["-TERM", &pid]).status().await?;
    assert!(told.success(), "{told:?}");
    let stopped = tokio::time::timeout(DEADLINE, a.child.wait()).await??;
    assert!(stopped.success(), "{stopped:?}");
    let (down, _) = b.line_with(&["link down"]).await?;
    assert!(!down.contains("reason=\"dead\""), "{down}");
    Ok(())
}

/// What an agent sees when a question cannot be answered: a failing status, an
/// empty stdout and one line on stderr that says why, whatever the command, and
/// whether the socket named does not exist or nobody listens on it any more, or
/// the file names none or does not parse. The line tells a wrong path from a
/// node that stopped.
#[tokio::test]
async fn a_question_meshd_cannot_answer_fails_with_one_line_on_stderr_and_nothing_on_stdout()
-> TestResult {
    let dir = Scratch::new("inspect-nobody")?;
    let nobody = dir.path("nobody.sock");
    let stopped = dir.path("stopped.sock");
    drop(std::os::unix::net::UnixListener::bind(&stopped)?);
    let without = dir.write("without.toml", "[node]\nlisten = \"127.0.0.1:0\"\n")?;
    let broken = dir.write("broken.toml", "[node]\nsocket =\n")?;
    let mut asked = Vec::new();
    for command in ["status", "links", "routes", "lsdb", "peers", "dump"] {
        for json in [false, true] {
            let mut args = vec![command, "--admin-socket", &nobody];
            if json {
                args.push("--json");
            }
            asked.push((args, "no meshd answers on"));
        }
    }
    asked.push((
        vec!["status", "--admin-socket", &nobody],
        "No such file or directory",
    ));
    asked.push((
        vec!["links", "--json", "--admin-socket", &stopped],
        "Connection refused",
    ));
    asked.push((
        vec!["links", "--json", "--config", &without],
        "no socket under [admin]",
    ));
    asked.push((vec!["dump", "--config", &broken], &broken));
    for (args, reason) in asked {
        let failed = meshd(&args).await?;
        assert!(!failed.status.success(), "{args:?}: {failed:?}");
        assert!(failed.stdout.is_empty(), "{args:?}: {failed:?}");
        let said = text(&failed.stderr);
        assert!(
            said.ends_with('\n') && said.lines().count() == 1,
            "{args:?} said more than one line: {said}"
        );
        assert!(said.contains(reason), "{args:?}: {said}");
    }
    Ok(())
}

/// `meshd dump` gives up, as `meshd status` does, on a socket that takes the
/// call and never answers, saying it had no answer within the bound.
#[tokio::test]
async fn dump_gives_up_on_a_socket_that_takes_the_call_and_never_answers() -> TestResult {
    let dir = Scratch::new("dump-silent")?;
    let socket = dir.path("silent.sock");
    let silent = std::os::unix::net::UnixListener::bind(&socket)?;
    let asked = tokio::time::timeout(DEADLINE, meshd(&["dump", "--admin-socket", &socket])).await;
    drop(silent);
    let asked = asked.map_err(|_| "meshd dump still waits for a socket that never answers")??;
    assert!(!asked.status.success(), "{asked:?}");
    assert!(asked.stdout.is_empty(), "{asked:?}");
    let reason = text(&asked.stderr);
    assert!(
        reason.contains(&socket) && reason.contains("within 5 s"),
        "{reason}"
    );
    Ok(())
}

/// How many notices messaging-runtime holds for whoever reads them; a notice past it
/// that no one has read is counted in `notices_dropped`.
const NOTICE_QUEUE: u64 = 64;

const ONE_NEIGHBOUR: &str = "
[discovery]
enabled = false
topology = 'fixed'
max_neighbors = 1
";

const REDIAL_AT_ONCE: &str = "
[discovery]
enabled = false
backoff_min_ms = 5
backoff_max_ms = 20
probe_max_ms = 20
";

/// A meshd whose neighbour limit is one, dialed by two others: it
/// refuses the links of the one it does not keep each time that one dials again,
/// logs each refusal, and counts none of them as a notice dropped, however many
/// more than its notice queue holds there are.
///
/// The runtime counts a refusal and logs it in one step, and the status is read
/// between steps, so the lines logged are never fewer than the count. Once the
/// count passes the queue the dialers stop, and the lines read catch up with the
/// count only if every refusal it counts was logged.
#[tokio::test]
async fn a_meshd_at_its_neighbour_limit_logs_each_refusal_and_drops_no_notice() -> TestResult {
    let dir = Scratch::new("limit")?;
    dir.admit("a", 1).await?;
    dir.admit("b", 2).await?;
    dir.admit("c", 3).await?;

    let a_config = dir.config("a", "", ONE_NEIGHBOUR)?;
    let mut a = Daemon::run(&["--config", &a_config], None)?;
    let a_listens = a.listen().await?;

    let mut dialers = Vec::new();
    for name in ["b", "c"] {
        let config = dir.config(name, "", REDIAL_AT_ONCE)?;
        dialers.push(Daemon::run(
            &["--config", &config, "--dial", &a_listens],
            Some("error"),
        )?);
    }

    let socket = PathBuf::from(dir.path("a-admin.sock"));
    let mut logged = 0;
    let counted = tokio::time::timeout(DEADLINE, async {
        loop {
            let status =
                inspect::answer(Target::Socket(socket.clone()), View::Json(Question::Status))
                    .await?;
            let messaging = serde_json::from_str::<Value>(&status)?["messaging"].take();
            let refused = messaging["links_refused"]
                .as_u64()
                .ok_or_else(|| format!("no links_refused: {messaging}"))?;
            if refused > NOTICE_QUEUE {
                dialers.clear();
                if logged == refused {
                    return Ok::<_, Box<dyn std::error::Error>>(messaging);
                }
            }
            a.line_with(&["WARN", "link refused", "neighbour-limit"])
                .await?;
            logged += 1;
        }
    })
    .await
    .map_err(|_| {
        format!("A never logged as many refusals as it counted past {NOTICE_QUEUE}: {logged}")
    })??;
    assert_eq!(counted["notices_dropped"], 0, "{counted}");
    Ok(())
}

/// The node's two sockets each serve one service: `meshd status` given a file
/// asks the socket under [admin] and answers, and given the socket of
/// applications instead it fails, as UNIMPLEMENTED, naming the socket.
#[tokio::test]
async fn the_operators_commands_ask_the_admin_socket_and_the_socket_of_applications_refuses_them()
-> TestResult {
    let dir = Scratch::new("admin-socket")?;
    dir.admit("a", 7).await?;
    let config = dir.config("a", "", FAST)?;
    let mut a = Daemon::run(&["--config", &config], None)?;
    a.line_with(&["INFO", "meshd is serving", "node_id=7"])
        .await?;

    let by_file = answer(&["status", "--json", "--config", &config]).await?;
    assert_eq!(by_file["id"], 7, "{by_file}");
    let by_flag = answer(&[
        "status",
        "--json",
        "--admin-socket",
        &dir.path("a-admin.sock"),
    ])
    .await?;
    assert_eq!(by_flag["id"], 7, "{by_flag}");

    let wrong = meshd(&["status", "--admin-socket", &dir.path("a.sock")]).await?;
    assert!(!wrong.status.success(), "{wrong:?}");
    assert!(wrong.stdout.is_empty(), "{wrong:?}");
    let said = text(&wrong.stderr);
    assert!(
        said.contains(&format!(
            "meshd refused GetStatus on {}",
            dir.path("a.sock")
        )) && said.contains("not implemented"),
        "{said}"
    );
    Ok(())
}

/// The groups of the user the tests run as, by number, and one that a file made in
/// `dir` does not get by default if the user has one, so that giving it is seen.
fn a_group_of_mine(dir: &Scratch) -> TestResult<u32> {
    use std::os::unix::fs::MetadataExt as _;
    let probe = dir.write("probe", "")?;
    let default = std::fs::metadata(&probe)?.gid();
    let listed = std::process::Command::new("id").arg("-G").output()?;
    assert!(listed.status.success(), "{listed:?}");
    let mine = text(&listed.stdout)
        .split_whitespace()
        .map(str::parse)
        .collect::<Result<Vec<u32>, _>>()?;
    Ok(mine
        .iter()
        .copied()
        .find(|gid| *gid != default)
        .unwrap_or(default))
}

/// A group given to each socket, by name under [node] and by number with
/// --admin-group, is the socket's group, and the socket's mode is 0660: the
/// group's members may connect and others may not, whatever the umask.
/// check-config names each group.
#[tokio::test]
async fn a_group_given_to_each_socket_is_its_group_and_its_mode_0660() -> TestResult {
    use std::os::unix::fs::MetadataExt as _;
    let dir = Scratch::new("socket-group")?;
    dir.admit("a", 7).await?;
    let gid = a_group_of_mine(&dir)?;
    let name = nix::unistd::Group::from_gid(nix::unistd::Gid::from_raw(gid))?
        .map_or_else(|| gid.to_string(), |group| group.name);
    let config = dir.config("a", &format!("socket_group = \"{name}\""), FAST)?;
    let gid_text = gid.to_string();

    let checked = meshd(&[
        "check-config",
        "--config",
        &config,
        "--admin-group",
        &gid_text,
    ])
    .await?;
    assert!(checked.status.success(), "{checked:?}");
    assert_eq!(
        text(&checked.stdout),
        format!(
            "ok: node 7 would listen on 127.0.0.1:0, serve applications on {} (group {name}) and its operator on {} (group {gid})\n",
            dir.path("a.sock"),
            dir.path("a-admin.sock")
        )
    );

    let mut a = Daemon::run(&["--config", &config, "--admin-group", &gid_text], None)?;
    a.line_with(&["INFO", "meshd is serving", "node_id=7"])
        .await?;
    for socket in [dir.path("a.sock"), dir.path("a-admin.sock")] {
        let made = std::fs::metadata(&socket)?;
        assert_eq!(made.gid(), gid, "{socket}");
        assert_eq!(made.mode() & 0o777, 0o660, "{socket}");
    }
    let status = answer(&["status", "--json", "--config", &config]).await?;
    assert_eq!(status["id"], 7, "{status}");
    Ok(())
}

/// A group meshd cannot give a socket to, one no group has the name of, the number
/// chown reads as leaving the group unchanged, or, unless meshd runs as root, a
/// number no group has or of a group its user is not in, stops `meshd run`
/// before the node starts, with one line naming the socket and the group, and
/// leaves neither socket behind.
#[tokio::test]
async fn a_group_meshd_cannot_give_a_socket_stops_run_before_the_node_starts_and_leaves_no_socket()
-> TestResult {
    let dir = Scratch::new("socket-group-refused")?;
    dir.admit("a", 7).await?;
    let unknown = "meshd-test-no-such-group";
    let given = dir.config("a", &format!("socket_group = \"{unknown}\""), FAST)?;
    let plain = dir.config("b", "", FAST)?;
    std::fs::copy(dir.path("a.seed"), dir.path("b.seed"))?;
    let mut refusals = vec![
        (
            given.clone(),
            Vec::new(),
            dir.path("a.sock"),
            unknown.to_owned(),
        ),
        (
            plain.clone(),
            vec!["--admin-group", unknown],
            dir.path("b-admin.sock"),
            unknown.to_owned(),
        ),
    ];
    if !nix::unistd::geteuid().is_root() {
        let foreign = "4000000";
        refusals.push((
            plain.clone(),
            vec!["--admin-group", foreign],
            dir.path("b-admin.sock"),
            foreign.to_owned(),
        ));
    }
    refusals.push((
        plain.clone(),
        vec!["--admin-group", UNCHANGED_GID],
        dir.path("b-admin.sock"),
        UNCHANGED_GID.to_owned(),
    ));
    if let Some(not_mine) = an_existing_group_not_mine(&dir)? {
        refusals.push((
            plain,
            vec!["--socket-group", not_mine],
            dir.path("b.sock"),
            not_mine.to_owned(),
        ));
    }
    for (config, flags, socket, group) in refusals {
        let mut args = vec!["run", "--config", &config];
        args.extend(flags);
        let run = tokio::time::timeout(DEADLINE, meshd(&args))
            .await
            .map_err(|_| format!("{args:?} started a node with group {group}"))??;
        assert!(!run.status.success(), "{args:?}: {run:?}");
        let said = text(&run.stderr);
        assert!(
            said.contains(&format!("cannot give {socket} to the group {group}")),
            "{args:?}: {said}"
        );
        assert!(!said.contains("meshd is serving"), "{args:?}: {said}");
        for name in ["a.sock", "a-admin.sock", "b.sock", "b-admin.sock"] {
            assert!(
                !Path::new(&dir.path(name)).exists(),
                "{args:?} left {name}: {said}"
            );
        }
    }
    Ok(())
}

/// The number chown reads as "leave the group as it is".
const UNCHANGED_GID: &str = "4294967295";

/// Group 0, which exists on every Unix, when meshd does not run as root, its
/// user is not in it and a file made in `dir` does not already have it, so that
/// chown to it is refused.
fn an_existing_group_not_mine(dir: &Scratch) -> TestResult<Option<&'static str>> {
    use std::os::unix::fs::MetadataExt as _;
    if nix::unistd::geteuid().is_root() {
        return Ok(None);
    }
    let probe = dir.write("probe-not-mine", "")?;
    if std::fs::metadata(&probe)?.gid() == 0 {
        return Ok(None);
    }
    let listed = std::process::Command::new("id").arg("-G").output()?;
    assert!(listed.status.success(), "{listed:?}");
    let mine = text(&listed.stdout);
    Ok((!mine.split_whitespace().any(|gid| gid == "0")).then_some("0"))
}

/// check-config refuses what run refuses: a group no group has the name or the
/// number of, and the number chown reads as leaving the group unchanged, for
/// either socket, with one line naming the socket and the group.
#[tokio::test]
async fn check_config_refuses_a_group_meshd_cannot_give_a_socket_naming_the_socket_and_the_group()
-> TestResult {
    let dir = Scratch::new("socket-group-checked")?;
    dir.admit("a", 7).await?;
    let config = dir.config("a", "", FAST)?;
    let mut refusals = vec![
        (
            "--admin-group",
            "meshd-test-no-such-group".to_owned(),
            "a-admin.sock",
        ),
        (
            "--socket-group",
            "meshd-test-no-such-group".to_owned(),
            "a.sock",
        ),
        ("--admin-group", "4000000".to_owned(), "a-admin.sock"),
        ("--socket-group", UNCHANGED_GID.to_owned(), "a.sock"),
        ("--admin-group", UNCHANGED_GID.to_owned(), "a-admin.sock"),
    ];
    let unchanged = nix::unistd::Gid::from_raw(u32::MAX);
    if let Some(named) = nix::unistd::Group::from_gid(unchanged)? {
        refusals.push(("--admin-group", named.name, "a-admin.sock"));
    }
    for (flag, group, socket) in refusals {
        let args = ["check-config", "--config", &config, flag, &group];
        let checked = meshd(&args).await?;
        assert!(!checked.status.success(), "{args:?}: {checked:?}");
        assert!(checked.stdout.is_empty(), "{args:?}: {checked:?}");
        let said = text(&checked.stderr);
        assert!(
            said.contains(&format!(
                "cannot give {} to the group {group}",
                dir.path(socket)
            )),
            "{args:?}: {said}"
        );
    }
    Ok(())
}

/// One file named for both sockets is refused by check-config and by run before
/// either binds, however its path is written: relative with and without `./`,
/// through a symlinked directory, through a symlink that does not lead to a
/// file yet, or with names that differ only in case, which a file system that
/// ignores case reads as one.
#[tokio::test]
async fn one_file_for_both_sockets_is_refused_however_its_path_is_written() -> TestResult {
    let dir = Scratch::new("one-socket-file")?;
    dir.admit("a", 7).await?;
    let config = dir.config("a", "", FAST)?;
    std::fs::create_dir(dir.0.join("real"))?;
    std::os::unix::fs::symlink(dir.0.join("real"), dir.0.join("link"))?;
    let real = dir.path("real/x.sock");
    let linked = dir.path("link/x.sock");
    std::os::unix::fs::symlink("x.sock", dir.0.join("named.sock"))?;
    let spellings = [
        ("./x.sock", "x.sock"),
        (real.as_str(), linked.as_str()),
        ("named.sock", "x.sock"),
        ("x.sock", "X.SOCK"),
    ];
    for (socket, admin) in spellings {
        for command in ["check-config", "run"] {
            let args = [
                command,
                "--config",
                &config,
                "--socket",
                socket,
                "--admin-socket",
                admin,
            ];
            let mut started = common::command(&args);
            started.current_dir(&dir.0);
            let refused = tokio::time::timeout(DEADLINE, Command::from(started).output())
                .await
                .map_err(|_| format!("{args:?} started a node"))??;
            assert!(!refused.status.success(), "{args:?}: {refused:?}");
            let said = text(&refused.stderr);
            assert!(
                said.contains("both the socket and the admin socket: give each its own path"),
                "{args:?}: {said}"
            );
            assert!(!said.contains("meshd is serving"), "{args:?}: {said}");
            for left in ["x.sock", "real/x.sock"] {
                assert!(!dir.0.join(left).exists(), "{args:?} left {left}: {said}");
            }
        }
    }
    Ok(())
}

//! Meshd as an operator runs it without writing Rust. `meshd keygen`
//! makes each node's seed and the issuer's, `meshd issue` admits each node to the
//! mesh, a TOML file says what `meshd run` is told and how the node
//! is tuned, `meshd check-config` says whether run would take it, and
//! `meshd status` prints what a running meshd sees.

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Output, Stdio};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt as _, BufReader, Lines};
use tokio::process::{Child, ChildStderr, Command};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const DEADLINE: Duration = Duration::from_secs(30);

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
        let dir = std::env::temp_dir().join(format!("meshd-op-{}-{name}", std::process::id()));
        drop(std::fs::remove_dir_all(&dir));
        std::fs::create_dir_all(&dir)?;
        Ok(Self(dir))
    }

    fn path(&self, name: &str) -> String {
        self.0.join(name).display().to_string()
    }

    fn write(&self, name: &str, text: &str) -> TestResult<String> {
        std::fs::write(self.0.join(name), text)?;
        Ok(self.path(name))
    }

    /// A configuration file `name`.toml for a node whose seed is `name`.seed and
    /// whose socket is `name`.sock, listening on a port the OS chooses, in the mesh
    /// whose issuer [`Scratch::admit`] made and whose records are its ledger.
    fn config(&self, name: &str, node: &str, rest: &str) -> TestResult<String> {
        let text = format!(
            "[node]\nseed_file = \"{}\"\nlisten = \"127.0.0.1:0\"\nsocket = \"{}\"\nmesh = \"{MESH}\"\nissuer = \"{}\"\nmembers_files = [\"{}\"]\n{node}\n{rest}",
            self.path(&format!("{name}.seed")),
            self.path(&format!("{name}.sock")),
            std::fs::read_to_string(self.0.join("issuer.pub"))?.trim(),
            self.path("ledger"),
        );
        self.write(&format!("{name}.toml"), &text)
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

async fn meshd(args: &[&str]) -> TestResult<Output> {
    Ok(Command::new(env!("CARGO_BIN_EXE_meshd"))
        .args(args)
        .env_remove("RUST_LOG")
        .stdin(Stdio::null())
        .output()
        .await?)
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

/// A `meshd run`, its stderr piped; killed when dropped.
struct Daemon {
    child: Child,
    stderr: Lines<BufReader<ChildStderr>>,
}

impl Daemon {
    fn run(args: &[&str], rust_log: Option<&str>) -> TestResult<Self> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_meshd"));
        command
            .arg("run")
            .args(args)
            .env_remove("RUST_LOG")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(filter) = rust_log {
            command.env("RUST_LOG", filter);
        }
        let mut child = command.spawn()?;
        let stderr = child.stderr.take().ok_or("no stderr")?;
        Ok(Self {
            child,
            stderr: BufReader::new(stderr).lines(),
        })
    }

    /// Reads stderr until a line holds every one of `needles`, and returns it with
    /// the lines before it.
    async fn line_with(&mut self, needles: &[&str]) -> TestResult<(String, String)> {
        let mut seen = String::new();
        let found = tokio::time::timeout(DEADLINE, async {
            while let Some(line) = self.stderr.next_line().await? {
                if needles.iter().all(|n| line.contains(n)) {
                    return Ok(Some(line));
                }
                seen.push_str(&line);
                seen.push('\n');
            }
            Ok::<_, std::io::Error>(None)
        })
        .await;
        match found {
            Ok(Ok(Some(line))) => Ok((line, seen)),
            Ok(Ok(None)) => Err(format!("stderr ended without {needles:?}:\n{seen}").into()),
            Ok(Err(e)) => Err(e.into()),
            Err(_) => Err(format!("no line with {needles:?} in time:\n{seen}").into()),
        }
    }

    /// The address the node listens on, from the line that says it serves.
    async fn listen(&mut self) -> TestResult<String> {
        let (serving, _) = self.line_with(&["meshd is serving"]).await?;
        let address = serving
            .split_whitespace()
            .find_map(|field| field.strip_prefix("listen="))
            .ok_or_else(|| format!("no listen address in {serving}"))?;
        Ok(address.to_owned())
    }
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
    Ok(())
}

#[tokio::test]
async fn status_gives_up_on_a_socket_that_takes_the_call_and_never_answers() -> TestResult {
    let dir = Scratch::new("status-silent")?;
    let socket = dir.path("silent.sock");
    let silent = std::os::unix::net::UnixListener::bind(&socket)?;
    let asked = tokio::time::timeout(DEADLINE, meshd(&["status", "--socket", &socket])).await;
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
            "ok: node 7 would listen on 127.0.0.1:0 and serve on {}\n",
            dir.path("a.sock")
        )
    );
    assert!(checked.stderr.is_empty(), "{checked:?}");
    assert!(!Path::new(&dir.path("a.sock")).exists());

    let with_flag = meshd(&[
        "check-config",
        "--config",
        &config,
        "--listen",
        "127.0.0.1:7399",
    ])
    .await?;
    assert!(
        text(&with_flag.stdout).contains("would listen on 127.0.0.1:7399"),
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
            .contains("node 7 would listen on [::]:7300 and serve on /run/meshd/meshd.sock"),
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

    std::fs::remove_file(dir.path("a.sock")).or_else(|e| match e.kind() {
        std::io::ErrorKind::NotFound => Ok(()),
        _ => Err(e),
    })?;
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
    std::fs::remove_file(&socket)?;

    let mut from_env = Daemon::run(&["--config", &config], Some("info"))?;
    let (serving, _) = from_env.line_with(&["meshd is serving"]).await?;
    assert!(
        serving.starts_with('{') && serving.contains("\"level\":\"INFO\""),
        "RUST_LOG wins over the file's filter, and the file's format holds: {serving}"
    );
    drop(from_env);
    wait_gone(&socket).await?;
    std::fs::remove_file(&socket)?;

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

/// The whole path of an operator: an issuer's seed and two nodes' from `keygen`,
/// a record for each from `issue`, the ledger named in both files, B's file dialing
/// A, timing from the files. `meshd status` on B
/// prints A as adjacent and reachable once the two are linked.
#[tokio::test]
async fn two_meshd_started_from_files_alone_link_and_status_prints_the_link() -> TestResult {
    let dir = Scratch::new("pair")?;
    dir.admit("a", 1).await?;
    dir.admit("b", 2).await?;

    let a_config = dir.config("a", "", FAST)?;
    let mut a = Daemon::run(&["--config", &a_config], None)?;
    let a_listens = a.listen().await?;

    let b_node = format!("dial = [\"{a_listens}\"]");
    let b_config = dir.config("b", &b_node, FAST)?;
    let checked = meshd(&["check-config", "--config", &b_config]).await?;
    assert!(checked.status.success(), "{checked:?}");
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
        printed.contains("nodes: 1 adjacent, 1 reachable, 2 known, 0 discovered\n"),
        "{printed}"
    );

    let by_socket = meshd(&["status", "--socket", &dir.path("a.sock")]).await?;
    assert!(by_socket.status.success(), "{by_socket:?}");
    let a_prints = text(&by_socket.stdout);
    assert!(a_prints.starts_with("node 1\n"), "{a_prints}");
    assert!(
        a_prints.contains("      2  adjacent  reachable\n"),
        "{a_prints}"
    );

    let nobody = meshd(&["status", "--socket", &dir.path("nobody.sock")]).await?;
    assert!(!nobody.status.success());
    assert!(nobody.stdout.is_empty());
    assert!(
        text(&nobody.stderr).contains("no meshd answers on"),
        "{nobody:?}"
    );
    Ok(())
}

/// How many notices messaging-runtime holds for whoever reads them; a notice past it
/// that no one has read is counted in `notices_dropped`.
const NOTICE_QUEUE: u64 = 64;

const ONE_NEIGHBOUR: &str = "
[discovery]
enabled = false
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

    let dial = format!("dial = [\"{a_listens}\"]");
    let mut dialers = Vec::new();
    for name in ["b", "c"] {
        let config = dir.config(name, &dial, REDIAL_AT_ONCE)?;
        dialers.push(Daemon::run(&["--config", &config], Some("error"))?);
    }

    let socket = dir.path("a.sock");
    let mut logged = 0;
    let counted = tokio::time::timeout(DEADLINE, async {
        loop {
            let status = meshd::status::fetch(Path::new(&socket)).await?;
            let messaging = status.messaging.unwrap_or_default();
            if messaging.links_refused > NOTICE_QUEUE {
                dialers.clear();
                if logged == messaging.links_refused {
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
    assert_eq!(counted.notices_dropped, 0, "{counted:?}");
    Ok(())
}

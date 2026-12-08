//! `meshd run` logs on stderr, through a `tracing_subscriber::fmt`
//! layer whose filter is `--log-filter`, else `RUST_LOG`, else `info`, as text
//! or, with `--log-format json`, as one JSON object a line; and `meshd logs`
//! streams a running meshd's log, at the level its own filter asks for, while it
//! runs and no longer.

pub mod common;

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use api_grpc::mesh::v1 as pb;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::unix::pipe;
use tokio::process::{Child, Command};

use common::{DEADLINE, MESH, SEED, TestResult, command, connect, hex, issuer, line_with, scratch};

/// ENXIO (6 on Linux and macOS): a FIFO opened to write, without blocking, that no
/// process has open to read.
const NO_READER: i32 = 6;

const OTHER_SEED: [u8; 32] = [0x42; 32];

/// The arguments that make the node of [`SEED`] node 7 of a mesh of its own.
fn membership() -> TestResult<Vec<String>> {
    membership_of(&[(SEED, 7)])
}

/// The arguments that make each seed of `nodes` the node of its number in one mesh.
fn membership_of(nodes: &[([u8; 32], u16)]) -> TestResult<Vec<String>> {
    let issuer = issuer();
    let mesh = MESH;
    let mut args = vec![
        "--mesh".to_owned(),
        mesh.to_string(),
        "--issuer".to_owned(),
        hex(&issuer.public_key()),
    ];
    for (seed, node) in nodes {
        let record = issuer.issue(
            mesh,
            coordination_node::NodeId::from_raw(*node),
            coordination_node::public_key(*seed),
            1,
        )?;
        args.extend(["--member".to_owned(), record.to_string()]);
    }
    Ok(args)
}

/// A `meshd run` on a socket and an admin socket in its own scratch directory, its
/// stderr piped.
struct Daemon {
    process: common::Daemon,
    socket: PathBuf,
    admin: PathBuf,
    dir: PathBuf,
}

impl Daemon {
    fn start(name: &str, rust_log: Option<&str>, extra: &[&str]) -> TestResult<Self> {
        let dir = scratch(name)?;
        std::fs::write(dir.join("seed"), hex(&SEED))?;
        Self::spawn(dir, rust_log, &membership()?, extra)
    }

    /// Starts the node of `seed` with the records `members`, logging at `info`.
    fn member(name: &str, seed: [u8; 32], members: &[String], extra: &[&str]) -> TestResult<Self> {
        let dir = scratch(name)?;
        std::fs::write(dir.join("seed"), hex(&seed))?;
        Self::spawn(dir, None, members, extra)
    }

    /// Starts meshd on a seed file that is a FIFO: meshd reads its seed until the
    /// writer [`Daemon::seed_writer`] returns is dropped.
    fn start_on_a_fifo(name: &str) -> TestResult<Self> {
        let dir = scratch(name)?;
        let made = std::process::Command::new("mkfifo")
            .arg(dir.join("seed"))
            .status()?;
        assert!(made.success());
        Self::spawn(dir, None, &membership()?, &[])
    }

    fn spawn(
        dir: PathBuf,
        rust_log: Option<&str>,
        members: &[String],
        extra: &[&str],
    ) -> TestResult<Self> {
        let seed = dir.join("seed");
        let socket = dir.join("meshd.sock");
        let admin = dir.join("admin.sock");
        let mut args = vec![
            OsStr::new("--seed-file"),
            seed.as_os_str(),
            OsStr::new("--listen"),
            OsStr::new("127.0.0.1:0"),
            OsStr::new("--socket"),
            socket.as_os_str(),
            OsStr::new("--admin-socket"),
            admin.as_os_str(),
            OsStr::new("--no-discover"),
        ];
        args.extend(members.iter().map(OsStr::new));
        args.extend(extra.iter().map(OsStr::new));
        let process = common::Daemon::run(&args, rust_log)?;
        Ok(Self {
            process,
            socket,
            admin,
            dir,
        })
    }

    /// Reads stderr until a line holds every one of `needles`, and returns it.
    async fn line_with(&mut self, needles: &[&str]) -> TestResult<String> {
        let (line, _) = self.process.line_with(needles).await?;
        Ok(line)
    }

    /// Opens the seed FIFO of [`Daemon::start_on_a_fifo`] and writes the seed in it.
    /// The open succeeds only once meshd has the FIFO open to read, and meshd reads
    /// until the writer is dropped: until then meshd is reading its seed.
    async fn seed_writer(&self) -> TestResult<pipe::Sender> {
        let fifo = self.dir.join("seed");
        let mut probe = tokio::time::interval(Duration::from_millis(20));
        let mut writer = tokio::time::timeout(DEADLINE, async {
            loop {
                match pipe::OpenOptions::new().open_sender(&fifo) {
                    Err(e) if e.raw_os_error() == Some(NO_READER) => {
                        probe.tick().await;
                    }
                    opened => return opened,
                }
            }
        })
        .await??;
        writer.write_all(hex(&SEED).as_bytes()).await?;
        Ok(writer)
    }

    /// Sends the signal `name` (`INT`, `TERM`) to meshd.
    fn kill(&self, name: &str) -> TestResult {
        let pid = self.process.child.id().ok_or("meshd already exited")?;
        let killed = std::process::Command::new("kill")
            .args([&format!("-{name}"), &pid.to_string()])
            .status()?;
        assert!(killed.success());
        Ok(())
    }

    /// Waits for meshd to exit, asserts that it exited successfully and removed its
    /// sockets, and returns what it wrote on stderr until then.
    async fn exit(mut self) -> TestResult<String> {
        let status = tokio::time::timeout(DEADLINE, self.process.child.wait()).await??;
        let mut rest = String::new();
        self.process
            .stderr
            .into_inner()
            .read_to_string(&mut rest)
            .await?;
        let socket_left = self.socket.exists();
        let admin_left = self.admin.exists();
        drop(std::fs::remove_dir_all(&self.dir));
        assert!(status.success(), "{status}: {rest}");
        assert!(!socket_left, "meshd left its socket: {rest}");
        assert!(!admin_left, "meshd left its admin socket: {rest}");
        Ok(rest)
    }

    /// Sends SIGTERM and returns what meshd writes on stderr until it exits.
    async fn terminate(self) -> TestResult<String> {
        self.kill("TERM")?;
        self.exit().await
    }
}

fn node_id() -> String {
    7.to_string()
}

fn path(path: &Path) -> String {
    path.display().to_string()
}

#[tokio::test]
async fn run_logs_its_node_id_and_socket_when_it_serves_and_its_signal_when_it_stops() -> TestResult
{
    let mut daemon = Daemon::start("text", None, &[])?;
    let socket = path(&daemon.socket);
    let id = node_id();
    let admin = path(&daemon.admin);
    let serving = daemon
        .line_with(&["INFO", "serving", &id, &socket, &admin])
        .await?;
    assert!(serving.contains("listen=127.0.0.1:"), "{serving}");
    let rest = daemon.terminate().await?;
    assert!(
        rest.lines()
            .any(|l| l.contains("INFO") && l.contains("stopping") && l.contains("SIGTERM")),
        "{rest}"
    );
    Ok(())
}

/// Meshd stops on SIGINT or SIGTERM and removes its socket. A signal
/// sent while meshd is still reading its seed, before it binds the socket, is taken
/// once it serves: it starts, then stops with the signal as the reason.
#[tokio::test]
async fn sigint_or_sigterm_while_run_reads_its_seed_stops_it_once_it_serves() -> TestResult {
    for signal in ["INT", "TERM"] {
        let daemon = Daemon::start_on_a_fifo(&format!("starting-{signal}"))?;
        let socket = path(&daemon.socket);
        let seed = daemon.seed_writer().await?;
        daemon.kill(signal)?;
        drop(seed);
        let rest = daemon.exit().await?;
        let reason = format!("SIG{signal}");
        assert!(
            rest.lines()
                .any(|l| l.contains("INFO") && l.contains("serving") && l.contains(&socket)),
            "{reason}: {rest}"
        );
        assert!(
            rest.lines()
                .any(|l| l.contains("INFO") && l.contains("stopping") && l.contains(&reason)),
            "{reason}: {rest}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn log_format_json_writes_one_object_a_line() -> TestResult {
    let mut daemon = Daemon::start("json", None, &["--log-format", "json"])?;
    let id = node_id();
    let serving = daemon
        .line_with(&["serving", &format!("\"node_id\":\"{id}\"")])
        .await?;
    assert!(
        serving.starts_with('{') && serving.ends_with('}'),
        "{serving}"
    );
    assert!(serving.contains("\"level\":\"INFO\""), "{serving}");
    daemon.terminate().await?;
    Ok(())
}

#[tokio::test]
async fn rust_log_at_debug_shows_each_client_stream_open_and_close() -> TestResult {
    let mut daemon = Daemon::start("streams", Some("meshd=debug"), &[])?;
    let socket = path(&daemon.socket);
    daemon.line_with(&["serving", &socket]).await?;
    let mut events = connect(&daemon.socket)
        .await?
        .subscribe(pb::SubscribeRequest {
            pattern: "drone/**".into(),
            known_types: vec![],
        })
        .await?
        .into_inner();
    events.message().await?;
    daemon
        .line_with(&["DEBUG", "stream opened", "Subscribe", "drone/**"])
        .await?;
    drop(events);
    daemon
        .line_with(&["DEBUG", "stream closed", "Subscribe", "drone/**"])
        .await?;
    daemon.terminate().await?;
    Ok(())
}

#[tokio::test]
async fn a_filter_meshd_cannot_read_ends_it_with_the_reason() -> TestResult {
    let mut daemon = Daemon::start("bad-filter", None, &["--log-filter", "meshd=loud"])?;
    let status = tokio::time::timeout(DEADLINE, daemon.process.child.wait()).await??;
    let mut reason = String::new();
    while let Some(line) = daemon.process.stderr.next_line().await? {
        reason.push_str(&line);
    }
    drop(std::fs::remove_dir_all(&daemon.dir));
    assert!(!status.success());
    assert!(reason.contains("--log-filter"), "{reason}");
    assert!(!daemon.socket.exists());
    assert!(!daemon.admin.exists());
    Ok(())
}

/// `meshd logs <args>` with its stdout and stderr piped; killed when dropped.
fn logs(args: &[&str]) -> TestResult<Child> {
    Ok(Command::from(command(&["logs"]))
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?)
}

/// What a `meshd logs --json` that ended printed, each line one JSON value.
fn printed(output: &std::process::Output) -> TestResult<Vec<Value>> {
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(|line| Ok(serde_json::from_str(line)?))
        .collect()
}

fn named<'a>(events: &'a [Value], name: &str) -> Vec<&'a Value> {
    events
        .iter()
        .filter(|event| event.pointer("/record/name").and_then(Value::as_str) == Some(name))
        .collect()
}

/// Two meshd of one mesh, B dialing A, each logging at info, once B holds a record
/// A published, so that A knows B subscribes; and B's subscription.
struct Pair {
    a: Daemon,
    b: Daemon,
    _subscription: tonic::Streaming<pb::EntityEvent>,
}

impl Pair {
    async fn start(name: &str) -> TestResult<Self> {
        let members = membership_of(&[(SEED, 7), (OTHER_SEED, 8)])?;
        let mut a = Daemon::member(&format!("{name}-a"), SEED, &members, &[])?;
        let listen = a.process.listen().await?;
        let mut b = Daemon::member(
            &format!("{name}-b"),
            OTHER_SEED,
            &members,
            &["--dial", &listen],
        )?;
        b.line_with(&["link up"]).await?;
        let mut subscription = connect(&b.socket)
            .await?
            .subscribe(pb::SubscribeRequest {
                pattern: "drone/**".into(),
                known_types: vec![],
            })
            .await?
            .into_inner();
        let mut publisher = connect(&a.socket).await?;
        let mut probe = tokio::time::interval(Duration::from_millis(100));
        tokio::time::timeout(DEADLINE, async {
            loop {
                tokio::select! {
                    _ = probe.tick() => {
                        publisher.publish_entity(drone()).await?;
                    }
                    event = subscription.message() => {
                        if let Some(pb::EntityEvent { event: Some(pb::entity_event::Event::Changed(_)) }) = event? {
                            return TestResult::Ok(());
                        }
                    }
                }
            }
        })
        .await
        .map_err(|_| "B never received what A published")??;
        Ok(Self {
            a,
            b,
            _subscription: subscription,
        })
    }
}

fn drone() -> pb::PublishEntityRequest {
    pb::PublishEntityRequest {
        id: "drone/7".into(),
        r#type: "acme.Drone".into(),
        lifetime_ms: 5_000,
        ..pb::PublishEntityRequest::default()
    }
}

/// What an agent runs to read DEBUG of one crate for a bounded time: the stream
/// holds A's DEBUG publish and nothing of another target, and A's stderr, at info,
/// holds no DEBUG line over the same time. Afterwards the events A kept from
/// before, its link up among them, are still there to read.
#[tokio::test]
async fn logs_prints_debug_of_its_filter_for_its_time_while_stderr_stays_at_info() -> TestResult {
    let pair = Pair::start("watch").await?;
    let a_admin = path(&pair.a.admin);
    let watching = logs(&[
        "--admin-socket",
        &a_admin,
        "--filter",
        "messaging_runtime=debug",
        "--for",
        "3s",
        "--json",
    ])?;
    let mut publisher = connect(&pair.a.socket).await?;
    let mut every = tokio::time::interval(Duration::from_millis(100));
    let output = tokio::time::timeout(DEADLINE, async {
        let ended = watching.wait_with_output();
        tokio::pin!(ended);
        loop {
            tokio::select! {
                output = &mut ended => return TestResult::Ok(output?),
                _ = every.tick() => {
                    publisher.publish_entity(drone()).await?;
                }
            }
        }
    })
    .await
    .map_err(|_| "meshd logs --for 3s did not end")??;
    let events = printed(&output)?;
    let sent = named(&events, "publish sent");
    let first = sent.first().ok_or_else(|| {
        format!(
            "no publish sent in {}",
            String::from_utf8_lossy(&output.stdout)
        )
    })?;
    assert_eq!(first["record"]["level"], "LOG_LEVEL_DEBUG", "{first}");
    assert_eq!(first["record"]["target"], "messaging_runtime", "{first}");
    assert_eq!(first["skipped"], Value::Null, "{first}");
    assert!(
        events
            .iter()
            .all(|event| event["record"]["target"] == "messaging_runtime"),
        "{events:?}"
    );

    let recent = logs(&[
        "--admin-socket",
        &a_admin,
        "--recent",
        "50",
        "--for",
        "1s",
        "--json",
    ])?
    .wait_with_output()
    .await?;
    let kept = printed(&recent)?;
    let up = named(&kept, "link up");
    let [up] = up.as_slice() else {
        return Err(format!("not one link up in {kept:?}").into());
    };
    assert_eq!(up["record"]["level"], "LOG_LEVEL_INFO", "{up}");
    assert!(
        up["record"]["spans"]
            .as_array()
            .is_some_and(|spans| spans.iter().any(|span| span["name"] == "link")),
        "{up}"
    );
    assert!(
        kept.iter()
            .all(|event| event["record"]["level"] != "LOG_LEVEL_DEBUG"),
        "the node keeps nothing below INFO: {kept:?}"
    );

    drop(pair.b);
    let stderr = pair.a.terminate().await?;
    assert!(
        !stderr.contains("DEBUG") && !stderr.contains("publish sent"),
        "{stderr}"
    );
    Ok(())
}

/// A `meshd logs` killed outright mid-stream leaves nothing behind: the node ends
/// its stream at once, which another client watching `meshd=debug` reads as the
/// stream closing, and a client that comes after at info reads no DEBUG.
#[tokio::test]
async fn a_logs_client_killed_mid_stream_takes_its_filter_with_it() -> TestResult {
    let mut daemon = Daemon::start("killed", None, &[])?;
    let socket = path(&daemon.socket);
    let admin = path(&daemon.admin);
    daemon.line_with(&["serving", &socket]).await?;
    let mut watcher = logs(&[
        "--admin-socket",
        &admin,
        "--filter",
        "meshd=debug",
        "--for",
        "20s",
    ])?;
    let mut heard = BufReader::new(watcher.stdout.take().ok_or("no stdout")?).lines();
    line_with(
        &mut heard,
        &["DEBUG", "stream opened", "call=WatchLog", "on=meshd=debug"],
    )
    .await?;

    let mut victim = logs(&[
        "--admin-socket",
        &admin,
        "--filter",
        "messaging_runtime=debug",
    ])?;
    line_with(
        &mut heard,
        &[
            "stream opened",
            "call=WatchLog",
            "on=messaging_runtime=debug",
        ],
    )
    .await?;
    victim.start_kill()?;
    let killed = victim.wait().await?;
    assert!(!killed.success(), "{killed}");
    line_with(
        &mut heard,
        &[
            "stream closed",
            "call=WatchLog",
            "on=messaging_runtime=debug",
        ],
    )
    .await?;
    drop(watcher);

    let after = logs(&[
        "--admin-socket",
        &admin,
        "--recent",
        "50",
        "--for",
        "1s",
        "--json",
    ])?
    .wait_with_output()
    .await?;
    let events = printed(&after)?;
    assert!(!named(&events, "meshd is serving").is_empty(), "{events:?}");
    assert!(
        events
            .iter()
            .all(|event| event["record"]["level"] != "LOG_LEVEL_DEBUG"),
        "{events:?}"
    );
    daemon.terminate().await?;
    Ok(())
}

/// The crates of the gRPC stack a `WatchLog` stream is sent over.
const CARRIERS: [&str; 5] = ["h2", "hyper", "hyper_util", "tonic", "tower"];

fn carried(target: &str) -> bool {
    CARRIERS.iter().any(|krate| {
        target
            .strip_prefix(krate)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with("::"))
    })
}

/// The most lines an idle node may print at a bare level in 2 s: the stream's own
/// `stream opened` and what the node's timers emit. A stream that matched the events
/// of its own transport printed hundreds of thousands, one for each frame it sent.
const IDLE_AT_MOST: usize = 50;

/// What an agent runs first to see everything a node says: a bare level. On an idle
/// node it prints a handful of lines and none from the gRPC stack it is carried over,
/// and the node keeps serving.
#[tokio::test]
async fn logs_at_a_bare_level_on_an_idle_node_prints_a_few_lines_and_none_of_the_stack_carrying_it()
-> TestResult {
    let mut daemon = Daemon::start("bare-level", None, &[])?;
    let socket = path(&daemon.socket);
    let admin = path(&daemon.admin);
    daemon.line_with(&["serving", &socket]).await?;
    for level in ["debug", "trace"] {
        let output = tokio::time::timeout(
            DEADLINE,
            logs(&[
                "--admin-socket",
                &admin,
                "--filter",
                level,
                "--for",
                "2s",
                "--json",
            ])?
            .wait_with_output(),
        )
        .await
        .map_err(|_| format!("meshd logs --filter {level} --for 2s did not end"))??;
        let stdout = String::from_utf8_lossy(&output.stdout);
        let lines: Vec<&str> = stdout.lines().collect();
        let carriers = lines
            .iter()
            .filter(|line| {
                serde_json::from_str::<Value>(line).is_ok_and(|event| {
                    event
                        .pointer("/record/target")
                        .and_then(Value::as_str)
                        .is_some_and(carried)
                })
            })
            .count();
        let first: Vec<&&str> = lines.iter().take(5).collect();
        assert!(
            lines.len() <= IDLE_AT_MOST && carriers == 0,
            "{level}: {} lines, {carriers} of them from the gRPC stack; the first: {first:#?}",
            lines.len()
        );
        let events = printed(&output)?;
        assert_eq!(
            named(&events, "stream opened").len(),
            1,
            "{level}: {events:?}"
        );
    }
    daemon.terminate().await?;
    Ok(())
}

#[tokio::test]
async fn logs_with_a_filter_the_node_cannot_read_fails_with_one_line_naming_the_directive()
-> TestResult {
    let mut daemon = Daemon::start("logs-bad-filter", None, &[])?;
    let socket = path(&daemon.socket);
    let admin = path(&daemon.admin);
    daemon.line_with(&["serving", &socket]).await?;
    for (filter, said) in [
        ("messaging_runtime=loud", "\"messaging_runtime=loud\""),
        ("messaging_runtime[link]=debug", "names a span or a field"),
    ] {
        let refused = logs(&["--admin-socket", &admin, "--filter", filter, "--for", "1s"])?
            .wait_with_output()
            .await?;
        assert!(!refused.status.success(), "{filter}: {refused:?}");
        assert!(refused.stdout.is_empty(), "{filter}: {refused:?}");
        let reason = String::from_utf8_lossy(&refused.stderr);
        assert!(
            reason.ends_with('\n') && reason.lines().count() == 1,
            "{filter}: {reason}"
        );
        assert!(
            reason.contains("WatchLog") && reason.contains(said),
            "{filter}: {reason}"
        );
    }
    daemon.terminate().await?;
    Ok(())
}

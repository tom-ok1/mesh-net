//! docs/adr/0029: `meshd run` logs on stderr, through a `tracing_subscriber::fmt`
//! subscriber whose filter is `--log-filter`, else `RUST_LOG`, else `info`, as text
//! or, with `--log-format json`, as one JSON object a line.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use api_grpc::mesh::v1 as pb;
use api_grpc::mesh::v1::mesh_client::MeshClient;
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader, Lines};
use tokio::net::unix::pipe;
use tokio::process::{Child, ChildStderr, Command};
use tonic::transport::Endpoint;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const DEADLINE: Duration = Duration::from_secs(30);

/// ENXIO (6 on Linux and macOS): a FIFO opened to write, without blocking, that no
/// process has open to read.
const NO_READER: i32 = 6;

const SEED: [u8; 32] = [
    0x9d, 0x61, 0xb1, 0x9d, 0xef, 0xfd, 0x5a, 0x60, 0xba, 0x84, 0x4a, 0xf4, 0x92, 0xec, 0x2c, 0xc4,
    0x44, 0x49, 0xc5, 0x69, 0x7b, 0x32, 0x69, 0x19, 0x70, 0x3b, 0xac, 0x03, 0x1c, 0xae, 0x7f, 0x60,
];

/// The arguments that make the node of [`SEED`] node 7 of a mesh of its own.
fn membership() -> TestResult<Vec<String>> {
    let issuer = coordination_node::Issuer::from_seed([0xee; 32]);
    let mesh = coordination_node::MeshId::from_bytes([0x4d; 16]);
    let record = issuer.issue(
        mesh,
        coordination_node::NodeId::from_raw(7),
        coordination_node::public_key(SEED),
        1,
    )?;
    Ok(vec![
        "--mesh".to_owned(),
        mesh.to_string(),
        "--issuer".to_owned(),
        hex(&issuer.public_key()),
        "--member".to_owned(),
        record.to_string(),
    ])
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut text, b| {
        let _ = write!(text, "{b:02x}");
        text
    })
}

/// A `meshd run` on a socket in its own scratch directory, its stderr piped.
struct Daemon {
    child: Child,
    stderr: Lines<BufReader<ChildStderr>>,
    socket: PathBuf,
    dir: PathBuf,
}

fn scratch(name: &str) -> TestResult<PathBuf> {
    let dir = std::env::temp_dir().join(format!("meshd-logs-{}-{name}", std::process::id()));
    drop(std::fs::remove_dir_all(&dir));
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}

impl Daemon {
    fn start(name: &str, rust_log: Option<&str>, extra: &[&str]) -> TestResult<Self> {
        let dir = scratch(name)?;
        std::fs::write(dir.join("seed"), hex(&SEED))?;
        Self::spawn(dir, rust_log, extra)
    }

    /// Starts meshd on a seed file that is a FIFO: meshd reads its seed until the
    /// writer [`Daemon::seed_writer`] returns is dropped.
    fn start_on_a_fifo(name: &str) -> TestResult<Self> {
        let dir = scratch(name)?;
        let made = std::process::Command::new("mkfifo")
            .arg(dir.join("seed"))
            .status()?;
        assert!(made.success());
        Self::spawn(dir, None, &[])
    }

    fn spawn(dir: PathBuf, rust_log: Option<&str>, extra: &[&str]) -> TestResult<Self> {
        let seed = dir.join("seed");
        let socket = dir.join("meshd.sock");
        let mut command = Command::new(env!("CARGO_BIN_EXE_meshd"));
        command
            .args(["run", "--seed-file"])
            .arg(&seed)
            .args(["--listen", "127.0.0.1:0", "--socket"])
            .arg(&socket)
            .arg("--no-discover")
            .args(membership()?)
            .args(extra)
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
            socket,
            dir,
        })
    }

    /// Reads stderr until a line holds every one of `needles`, and returns it.
    async fn line_with(&mut self, needles: &[&str]) -> TestResult<String> {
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
            Ok(Ok(Some(line))) => Ok(line),
            Ok(Ok(None)) => Err(format!("stderr ended without {needles:?}:\n{seen}").into()),
            Ok(Err(e)) => Err(e.into()),
            Err(_) => Err(format!("no line with {needles:?} in time:\n{seen}").into()),
        }
    }

    async fn wait_for_socket(&self) -> TestResult {
        let mut probe = tokio::time::interval(Duration::from_millis(20));
        tokio::time::timeout(DEADLINE, async {
            while !self.socket.exists() {
                probe.tick().await;
            }
        })
        .await?;
        Ok(())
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
        let pid = self.child.id().ok_or("meshd already exited")?;
        let killed = std::process::Command::new("kill")
            .args([&format!("-{name}"), &pid.to_string()])
            .status()?;
        assert!(killed.success());
        Ok(())
    }

    /// Waits for meshd to exit, asserts that it exited successfully and removed its
    /// socket, and returns what it wrote on stderr until then.
    async fn exit(mut self) -> TestResult<String> {
        let status = tokio::time::timeout(DEADLINE, self.child.wait()).await??;
        let mut rest = String::new();
        self.stderr.into_inner().read_to_string(&mut rest).await?;
        let socket_left = self.socket.exists();
        drop(std::fs::remove_dir_all(&self.dir));
        assert!(status.success(), "{status}: {rest}");
        assert!(!socket_left, "meshd left its socket: {rest}");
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
    let serving = daemon.line_with(&["INFO", "serving", &id, &socket]).await?;
    assert!(serving.contains("listen=127.0.0.1:"), "{serving}");
    let rest = daemon.terminate().await?;
    assert!(
        rest.lines()
            .any(|l| l.contains("INFO") && l.contains("stopping") && l.contains("SIGTERM")),
        "{rest}"
    );
    Ok(())
}

/// docs/adr/0027: meshd stops on SIGINT or SIGTERM and removes its socket. A signal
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
async fn log_filter_on_the_command_line_wins_over_rust_log() -> TestResult {
    let daemon = Daemon::start("filter", Some("debug"), &["--log-filter", "warn"])?;
    daemon.wait_for_socket().await?;
    let rest = daemon.terminate().await?;
    assert!(!rest.contains("INFO") && !rest.contains("DEBUG"), "{rest}");
    Ok(())
}

#[tokio::test]
async fn rust_log_at_debug_shows_each_client_stream_open_and_close() -> TestResult {
    let mut daemon = Daemon::start("streams", Some("meshd=debug"), &[])?;
    let socket = path(&daemon.socket);
    daemon.line_with(&["serving", &socket]).await?;
    let channel = Endpoint::from_shared(format!("unix:{socket}"))?
        .connect()
        .await?;
    let mut client = MeshClient::new(channel);
    let mut events = client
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
    let status = tokio::time::timeout(DEADLINE, daemon.child.wait()).await??;
    let mut reason = String::new();
    while let Some(line) = daemon.stderr.next_line().await? {
        reason.push_str(&line);
    }
    drop(std::fs::remove_dir_all(&daemon.dir));
    assert!(!status.success());
    assert!(reason.contains("--log-filter"), "{reason}");
    assert!(!daemon.socket.exists());
    Ok(())
}

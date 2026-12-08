//! What the tests of meshd share: their result, their deadline, a seed and its
//! hex, the mesh of their nodes and its issuer, a scratch directory of their own,
//! the binary `meshd` as a command or as a running daemon, and a gRPC client of
//! either socket.

use std::ffi::OsStr;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Output, Stdio};
use std::time::Duration;

use api_grpc::mesh::admin::v1::admin_client::AdminClient;
use api_grpc::mesh::v1::mesh_client::MeshClient;
use tokio::io::{AsyncBufReadExt as _, AsyncRead, BufReader, Lines};
use tokio::process::{Child, ChildStderr, Command};
use tonic::transport::{Channel, Endpoint};

pub type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

pub const DEADLINE: Duration = Duration::from_secs(30);

/// RFC 8032's first test secret.
pub const SEED: [u8; 32] = [
    0x9d, 0x61, 0xb1, 0x9d, 0xef, 0xfd, 0x5a, 0x60, 0xba, 0x84, 0x4a, 0xf4, 0x92, 0xec, 0x2c, 0xc4,
    0x44, 0x49, 0xc5, 0x69, 0x7b, 0x32, 0x69, 0x19, 0x70, 0x3b, 0xac, 0x03, 0x1c, 0xae, 0x7f, 0x60,
];

pub use messaging_testkit::{ISSUER_SEED, MESH, issuer};

#[must_use]
pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut text, b| {
        let _ = write!(text, "{b:02x}");
        text
    })
}

/// An empty directory `name` of this test process, under the system's temporary one.
pub fn scratch(name: &str) -> TestResult<PathBuf> {
    let dir = std::env::temp_dir().join(format!("meshd-{}-{name}", std::process::id()));
    drop(std::fs::remove_dir_all(&dir));
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}

/// `meshd <args>` with no `RUST_LOG` and nothing on stdin.
pub fn command<S: AsRef<OsStr>>(args: &[S]) -> std::process::Command {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_meshd"));
    command
        .args(args)
        .env_remove("RUST_LOG")
        .stdin(Stdio::null());
    command
}

/// What [`command`] wrote and how it exited, awaited without blocking the runtime.
pub async fn meshd<S: AsRef<OsStr>>(args: &[S]) -> TestResult<Output> {
    Ok(Command::from(command(args)).output().await?)
}

/// A `meshd run`, its stderr piped; killed when dropped.
#[derive(Debug)]
pub struct Daemon {
    pub child: Child,
    pub stderr: Lines<BufReader<ChildStderr>>,
}

impl Daemon {
    /// `meshd run <args>`, with `RUST_LOG` set to `rust_log` if given.
    pub fn run<S: AsRef<OsStr>>(args: &[S], rust_log: Option<&str>) -> TestResult<Self> {
        let mut command = Command::from(command(&["run"]));
        command
            .args(args)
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
    pub async fn line_with(&mut self, needles: &[&str]) -> TestResult<(String, String)> {
        line_with(&mut self.stderr, needles).await
    }

    /// The address the node listens on, from the line that says it serves.
    pub async fn listen(&mut self) -> TestResult<String> {
        let (serving, _) = self.line_with(&["meshd is serving"]).await?;
        let address = serving
            .split_whitespace()
            .find_map(|field| field.strip_prefix("listen="))
            .ok_or_else(|| format!("no listen address in {serving}"))?;
        Ok(address.to_owned())
    }
}

/// Reads `lines` until one holds every one of `needles`, and returns it with the
/// lines before it.
pub async fn line_with<R: AsyncRead + Unpin>(
    lines: &mut Lines<BufReader<R>>,
    needles: &[&str],
) -> TestResult<(String, String)> {
    let mut seen = String::new();
    let found = tokio::time::timeout(DEADLINE, async {
        while let Some(line) = lines.next_line().await? {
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
        Ok(Ok(None)) => Err(format!("the output ended without {needles:?}:\n{seen}").into()),
        Ok(Err(e)) => Err(e.into()),
        Err(_) => Err(format!("no line with {needles:?} in time:\n{seen}").into()),
    }
}

async fn channel(socket: &Path) -> TestResult<Channel> {
    Ok(Endpoint::from_shared(format!("unix:{}", socket.display()))?
        .connect()
        .await?)
}

/// A client of the service of applications of the meshd whose socket is `socket`.
pub async fn connect(socket: &Path) -> TestResult<MeshClient<Channel>> {
    Ok(MeshClient::new(channel(socket).await?))
}

/// A client of the operator's service of the meshd whose admin socket is `socket`.
pub async fn connect_admin(socket: &Path) -> TestResult<AdminClient<Channel>> {
    Ok(AdminClient::new(channel(socket).await?))
}

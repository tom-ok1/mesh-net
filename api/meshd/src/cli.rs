//! The command line of the binary `meshd` (docs/adr/0027, docs/adr/0045): what a
//! node must be told to join a mesh and the socket it serves on, as flags, in a
//! configuration file ([`crate::config`]) or both; the commands an operator runs
//! beside the daemon; and the two commands of whoever runs the mesh: the public key
//! of a seed and the member record an issuer signs (docs/adr/0044).
//!
//! ```
//! use meshd::cli::{Command, parse};
//!
//! let args = ["public-key", "--seed-file", "/var/lib/meshd/seed"].map(String::from);
//! assert_eq!(
//!     parse(args),
//!     Ok(Command::PublicKey { seed_file: "/var/lib/meshd/seed".into() })
//! );
//! ```

use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use coordination_node::{Issuer, MemberRecord, MeshId, NodeId, Tuning, public_key};

/// How to call `meshd`.
pub const USAGE: &str = "\
usage:
  meshd run [--config <file>] [--seed-file <path>] [--listen <addr>] [--socket <path>]
            [--mesh <mesh id>] [--issuer <public key>]
            [--member <record>]... [--members-file <path>]...
            [--dial <addr>]... [--discover | --no-discover]
            [--log-filter <directives>] [--log-format text|json]
  meshd check-config --config <file> [any other flag of run]
  meshd keygen --out <file>
  meshd status --socket <path> | --config <file>
  meshd public-key --seed-file <path>
  meshd issue --issuer-seed-file <path> --mesh <mesh id> --node <number>
              --key <public key> --ledger <path> [--revision <n>] [--rotate]

  --config            a TOML file that says what the flags say, and what tunes the
                      node; a flag wins over the file, and --member, --members-file
                      and --dial add to its lists
  --seed-file         a file holding a 32-byte key seed as 64 hex digits
  --listen            the QUIC listen address, such as [::]:7300
  --socket            the Unix domain socket to serve gRPC on; it must not exist
  --mesh              the mesh's id, 32 hex digits
  --issuer            the issuer's public key, 64 hex digits (`meshd public-key`)
  --member           a member record in hex (`meshd issue`), this node's own or
                      another's; the record of the highest revision of a node counts
  --members-file      a file of member records, one a line
  --dial              an address to keep a link to regardless of discovery
  --no-discover       link only to --dial and to whoever dials this node
  --discover          find neighbours on every interface, whatever the file says
  --log-filter        what to log on stderr, as RUST_LOG takes it (info, meshd=debug);
                      without it RUST_LOG, then the file, and without those info
  --log-format        text (the default) or json, one object a line
  --out               the seed file to create; it must not exist
  --issuer-seed-file  a file holding the issuer's key seed as 64 hex digits
  --node              the number the record gives the node, 0 to 65535
  --key               the node's public key, 64 hex digits (`meshd public-key`)
  --ledger            the file of every record issued, one a line; created if absent
  --revision          the record's revision, 1 by default
  --rotate            give the node a new key, at a revision above its last

Without --config, run needs --seed-file, --listen, --socket, --mesh and --issuer.
`meshd check-config` reads what `meshd run` would, starts nothing, and says
whether run would take it.
`meshd keygen` writes a fresh seed in a file only its owner can read, and prints
its public key, which `meshd issue --key` takes.
`meshd status` prints what a running meshd sees of the mesh, and what it dropped.
`meshd public-key` prints the hex public key of the seed in the file, a node's or
an issuer's. `meshd issue` prints the record on stdout and appends it to the
ledger. For a node the ledger shows, it issues without --rotate only a record the
ledger holds, and refuses a --rotate whose revision is not above the ledger's for
the node; it refuses a second key for one revision of a node, a key the ledger
shows under another node, and the revision 18446744073709551615, after which the
node could never be rotated.";

/// What the command line asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// Start a node and serve it on a socket.
    Run(RunArgs),
    /// Say whether `run` would take the same arguments, and start nothing.
    CheckConfig(RunArgs),
    /// Write a fresh seed in a new file and print its public key.
    Keygen {
        /// The file to create.
        out: PathBuf,
    },
    /// Print the status of the meshd that serves on a socket.
    Status {
        /// The socket, if the command line names it.
        socket: Option<PathBuf>,
        /// The configuration file that names the socket otherwise.
        config: Option<PathBuf>,
    },
    /// Print the public key of the seed in this file.
    PublicKey {
        /// The seed file.
        seed_file: PathBuf,
    },
    /// Sign a member record and add it to the ledger.
    Issue(Issue),
    /// Print [`USAGE`].
    Help,
}

/// What the command line of `meshd run` says, before the configuration file is
/// read: [`crate::config::load`] turns it into a [`Run`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunArgs {
    /// The configuration file.
    pub config: Option<PathBuf>,
    /// The file holding the node's key seed.
    pub seed_file: Option<PathBuf>,
    /// The QUIC listen address.
    pub listen: Option<SocketAddr>,
    /// The Unix domain socket to serve on.
    pub socket: Option<PathBuf>,
    /// The mesh the node joins.
    pub mesh: Option<MeshId>,
    /// The public key of the mesh's issuer.
    pub issuer: Option<[u8; 32]>,
    /// Member records, besides the file's.
    pub members: Vec<MemberRecord>,
    /// Files of member records, besides the file's.
    pub members_files: Vec<PathBuf>,
    /// Addresses to keep a link to, besides the file's.
    pub dial: Vec<SocketAddr>,
    /// `--discover` or `--no-discover`, if either was given; the last one wins.
    pub discover: Option<bool>,
    /// `--log-filter`.
    pub log_filter: Option<String>,
    /// `--log-format`.
    pub log_format: Option<LogFormat>,
}

/// What `meshd run` does: the command line over the configuration file over the
/// defaults (docs/adr/0045).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Run {
    /// The file holding the node's key seed.
    pub seed_file: PathBuf,
    /// The QUIC listen address.
    pub listen: SocketAddr,
    /// The Unix domain socket to serve on.
    pub socket: PathBuf,
    /// The mesh the node joins.
    pub mesh: MeshId,
    /// The public key of the mesh's issuer.
    pub issuer: [u8; 32],
    /// The member records given on the command line.
    pub members: Vec<MemberRecord>,
    /// The files of member records, one a line.
    pub members_files: Vec<PathBuf>,
    /// Addresses to keep a link to.
    pub dial: Vec<SocketAddr>,
    /// Whether to find neighbours on every non-loopback interface.
    pub discover: bool,
    /// What `--log-filter` says to log, in `RUST_LOG`'s syntax; `None` leaves it
    /// to `RUST_LOG`.
    pub log_filter: Option<String>,
    /// What the configuration file says to log, which holds when neither
    /// `--log-filter` nor `RUST_LOG` says.
    pub file_log_filter: Option<String>,
    /// How each line on stderr is written.
    pub log_format: LogFormat,
    /// Timing, limits and the send window of a link.
    pub tuning: Tuning,
}

/// What `meshd issue` is told.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Issue {
    /// The file holding the issuer's key seed.
    pub issuer_seed_file: PathBuf,
    /// The mesh the record admits the node to.
    pub mesh: MeshId,
    /// The number the record gives the node.
    pub node: NodeId,
    /// The node's public key.
    pub key: [u8; 32],
    /// The file of every record issued.
    pub ledger: PathBuf,
    /// The record's revision.
    pub revision: u64,
    /// Whether the record gives the node a new key.
    pub rotate: bool,
}

/// How `meshd run` writes its log lines on stderr (docs/adr/0029).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LogFormat {
    /// One readable line an event.
    #[default]
    Text,
    /// One JSON object a line.
    Json,
}

/// A command line, seed, record or ledger `meshd` cannot use. Its `Debug` is its
/// message, so `main` exits with a readable error.
#[derive(Clone, PartialEq, Eq)]
pub struct Failure(String);

impl Failure {
    /// A failure with this message.
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Debug for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Failure {}

/// The flags of a command line, before the command decides which it takes.
#[derive(Default)]
struct Flags {
    config: Option<PathBuf>,
    out: Option<PathBuf>,
    seed_file: Option<PathBuf>,
    listen: Option<SocketAddr>,
    socket: Option<PathBuf>,
    mesh: Option<MeshId>,
    issuer: Option<[u8; 32]>,
    members: Vec<MemberRecord>,
    members_files: Vec<PathBuf>,
    dial: Vec<SocketAddr>,
    discover: Option<bool>,
    log_filter: Option<String>,
    log_format: Option<LogFormat>,
    issuer_seed_file: Option<PathBuf>,
    node: Option<NodeId>,
    key: Option<[u8; 32]>,
    ledger: Option<PathBuf>,
    revision: Option<u64>,
    rotate: bool,
    given: Vec<String>,
}

impl Flags {
    fn only(&self, command: &str, allowed: &[&str]) -> Result<(), Failure> {
        match self
            .given
            .iter()
            .find(|flag| !allowed.contains(&flag.as_str()))
        {
            Some(flag) => Err(usage(&format!("{command} does not take {flag}"))),
            None => Ok(()),
        }
    }
}

/// The flags that may be given more than once: those that add to a list, and
/// the two of discovery, of which the last one counts.
const REPEATABLE: [&str; 6] = [
    "--member",
    "--members-file",
    "--dial",
    "--discover",
    "--no-discover",
    "--rotate",
];

/// Reads the command line, without the program's name. It reads no file: a `run`
/// is complete only once [`crate::config::load`] has read its configuration file.
///
/// ```
/// use meshd::cli::{Command, parse};
///
/// let mesh = "4d".repeat(16);
/// let issuer = "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a";
/// let args = format!(
///     "run --seed-file s --listen 127.0.0.1:7300 --socket m.sock --mesh {mesh} --issuer {issuer} --no-discover"
/// );
/// let Ok(Command::Run(run)) = parse(args.split(' ').map(String::from)) else {
///     panic!("not a run");
/// };
/// assert_eq!(run.discover, Some(false));
/// assert!(run.members.is_empty());
///
/// let args = "run --config /etc/meshd/meshd.toml --listen [::]:7400";
/// let Ok(Command::Run(run)) = parse(args.split(' ').map(String::from)) else {
///     panic!("not a run");
/// };
/// assert_eq!(run.config, Some("/etc/meshd/meshd.toml".into()));
/// assert_eq!(run.mesh, None);
/// ```
///
/// # Errors
///
/// A [`Failure`] that names the argument and shows [`USAGE`].
pub fn parse(args: impl IntoIterator<Item = String>) -> Result<Command, Failure> {
    let mut args = args.into_iter();
    let command = args.next();
    let mut flags = Flags::default();
    while let Some(flag) = args.next() {
        if !REPEATABLE.contains(&flag.as_str()) && flags.given.contains(&flag) {
            return Err(usage(&format!("{flag} is given twice")));
        }
        let mut value = || {
            args.next()
                .ok_or_else(|| usage(&format!("{flag} needs a value")))
        };
        match flag.as_str() {
            "--config" => flags.config = Some(PathBuf::from(value()?)),
            "--out" => flags.out = Some(PathBuf::from(value()?)),
            "--seed-file" => flags.seed_file = Some(PathBuf::from(value()?)),
            "--listen" => flags.listen = Some(address(&value()?)?),
            "--socket" => flags.socket = Some(PathBuf::from(value()?)),
            "--mesh" => flags.mesh = Some(mesh(&value()?)?),
            "--issuer" => flags.issuer = Some(key(&flag, &value()?)?),
            "--member" => flags
                .members
                .push(record(&value()?).map_err(|e| usage(&e.0))?),
            "--members-file" => flags.members_files.push(PathBuf::from(value()?)),
            "--dial" => flags.dial.push(address(&value()?)?),
            "--discover" => flags.discover = Some(true),
            "--no-discover" => flags.discover = Some(false),
            "--log-filter" => flags.log_filter = Some(value()?),
            "--log-format" => flags.log_format = Some(format(&value()?)?),
            "--issuer-seed-file" => flags.issuer_seed_file = Some(PathBuf::from(value()?)),
            "--node" => flags.node = Some(node(&value()?)?),
            "--key" => flags.key = Some(key(&flag, &value()?)?),
            "--ledger" => flags.ledger = Some(PathBuf::from(value()?)),
            "--revision" => flags.revision = Some(revision(&value()?)?),
            "--rotate" => flags.rotate = true,
            "-h" | "--help" => return Ok(Command::Help),
            other => return Err(usage(&format!("unknown argument {other:?}"))),
        }
        flags.given.push(flag);
    }
    match command.as_deref() {
        Some("run") => Ok(Command::Run(run("run", flags)?)),
        Some("check-config") => Ok(Command::CheckConfig(run("check-config", flags)?)),
        Some("keygen") => {
            flags.only("keygen", &["--out"])?;
            Ok(Command::Keygen {
                out: required(flags.out, "--out")?,
            })
        }
        Some("status") => {
            flags.only("status", &["--socket", "--config"])?;
            if flags.socket.is_none() && flags.config.is_none() {
                return Err(usage("status needs --socket or --config"));
            }
            Ok(Command::Status {
                socket: flags.socket,
                config: flags.config,
            })
        }
        Some("public-key") => {
            flags.only("public-key", &["--seed-file"])?;
            Ok(Command::PublicKey {
                seed_file: required(flags.seed_file, "--seed-file")?,
            })
        }
        Some("issue") => issue(flags),
        Some("-h" | "--help" | "help") => Ok(Command::Help),
        Some(other) => Err(usage(&format!("unknown command {other:?}"))),
        None => Err(usage("no command")),
    }
}

fn run(command: &str, flags: Flags) -> Result<RunArgs, Failure> {
    flags.only(
        command,
        &[
            "--config",
            "--seed-file",
            "--listen",
            "--socket",
            "--mesh",
            "--issuer",
            "--member",
            "--members-file",
            "--dial",
            "--discover",
            "--no-discover",
            "--log-filter",
            "--log-format",
        ],
    )?;
    if flags.config.is_none() {
        for (flag, given) in [
            ("--seed-file", flags.seed_file.is_some()),
            ("--listen", flags.listen.is_some()),
            ("--socket", flags.socket.is_some()),
            ("--mesh", flags.mesh.is_some()),
            ("--issuer", flags.issuer.is_some()),
        ] {
            if !given {
                return Err(usage(&format!("{flag} is required without --config")));
            }
        }
    }
    Ok(RunArgs {
        config: flags.config,
        seed_file: flags.seed_file,
        listen: flags.listen,
        socket: flags.socket,
        mesh: flags.mesh,
        issuer: flags.issuer,
        members: flags.members,
        members_files: flags.members_files,
        dial: flags.dial,
        discover: flags.discover,
        log_filter: flags.log_filter,
        log_format: flags.log_format,
    })
}

fn issue(flags: Flags) -> Result<Command, Failure> {
    flags.only(
        "issue",
        &[
            "--issuer-seed-file",
            "--mesh",
            "--node",
            "--key",
            "--ledger",
            "--revision",
            "--rotate",
        ],
    )?;
    Ok(Command::Issue(Issue {
        issuer_seed_file: required(flags.issuer_seed_file, "--issuer-seed-file")?,
        mesh: required(flags.mesh, "--mesh")?,
        node: required(flags.node, "--node")?,
        key: required(flags.key, "--key")?,
        ledger: required(flags.ledger, "--ledger")?,
        revision: flags.revision.unwrap_or(1),
        rotate: flags.rotate,
    }))
}

fn required<T>(value: Option<T>, flag: &str) -> Result<T, Failure> {
    value.ok_or_else(|| usage(&format!("{flag} is required")))
}

fn usage(what: &str) -> Failure {
    Failure::new(format!("{what}\n\n{USAGE}"))
}

fn format(text: &str) -> Result<LogFormat, Failure> {
    match text {
        "text" => Ok(LogFormat::Text),
        "json" => Ok(LogFormat::Json),
        other => Err(usage(&format!(
            "--log-format is text or json, not {other:?}"
        ))),
    }
}

fn address(text: &str) -> Result<SocketAddr, Failure> {
    text.parse()
        .map_err(|e| usage(&format!("{text:?} is not a socket address: {e}")))
}

fn mesh(text: &str) -> Result<MeshId, Failure> {
    text.parse()
        .map_err(|e| usage(&format!("{text:?} is not a mesh id: {e}")))
}

fn key(flag: &str, text: &str) -> Result<[u8; 32], Failure> {
    bytes32(text).ok_or_else(|| usage(&format!("{flag} {text:?} is not 64 hex digits")))
}

fn node(text: &str) -> Result<NodeId, Failure> {
    text.parse::<u16>()
        .map(NodeId::from_raw)
        .map_err(|_| usage(&format!("--node {text:?} is not a number from 0 to 65535")))
}

fn revision(text: &str) -> Result<u64, Failure> {
    text.parse()
        .map_err(|_| usage(&format!("--revision {text:?} is not a number")))
}

/// Reads a member record written in hex, as `meshd issue` prints it.
///
/// # Errors
///
/// A [`Failure`] if the text is not a record.
pub fn record(text: &str) -> Result<MemberRecord, Failure> {
    text.parse()
        .map_err(|e| Failure::new(format!("{text:?}: {e}")))
}

/// Reads member records, one a line; blank lines are skipped.
///
/// ```
/// let records = meshd::cli::parse_members("\n  \n")?;
/// assert!(records.is_empty());
/// # Ok::<(), meshd::cli::Failure>(())
/// ```
///
/// # Errors
///
/// A [`Failure`] that names the first line that is not a record.
pub fn parse_members(text: &str) -> Result<Vec<MemberRecord>, Failure> {
    text.lines()
        .enumerate()
        .filter(|(_, line)| !line.trim().is_empty())
        .map(|(n, line)| {
            record(line.trim()).map_err(|e| Failure::new(format!("line {}: {e}", n + 1)))
        })
        .collect()
}

/// Reads the member records in the file at `path`.
///
/// # Errors
///
/// A [`Failure`] if the file cannot be read or a line is not a record.
pub fn read_members(path: &Path) -> Result<Vec<MemberRecord>, Failure> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| Failure::new(format!("cannot read {}: {e}", path.display())))?;
    parse_members(&text).map_err(|e| Failure::new(format!("{}: {e}", path.display())))
}

/// Reads 32 bytes written as 64 hex digits, with any whitespace around them.
///
/// ```
/// let seed = meshd::cli::parse_seed(&format!("  {}\n", "0a".repeat(32)))?;
/// assert_eq!(seed, [10; 32]);
/// # Ok::<(), meshd::cli::Failure>(())
/// ```
///
/// # Errors
///
/// A [`Failure`] if the text is not 64 hex digits.
pub fn parse_seed(text: &str) -> Result<[u8; 32], Failure> {
    bytes32(text.trim())
        .ok_or_else(|| Failure::new("a seed is 64 hex digits (32 bytes)".to_owned()))
}

/// Reads the seed in the file at `path`.
///
/// # Errors
///
/// A [`Failure`] if the file cannot be read or does not hold a seed.
pub fn read_seed(path: &Path) -> Result<[u8; 32], Failure> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| Failure::new(format!("cannot read {}: {e}", path.display())))?;
    parse_seed(&text).map_err(|e| Failure::new(format!("{}: {e}", path.display())))
}

/// The public key of `seed` in hex, as `meshd public-key` prints it.
///
/// ```
/// let key = meshd::cli::public_key_text([0; 32]);
/// assert_eq!(key.len(), 64);
/// ```
#[must_use]
pub fn public_key_text(seed: [u8; 32]) -> String {
    hex(&public_key(seed))
}

/// A public key in hex, as `meshd keygen` prints the key of the seed it made.
///
/// ```
/// assert_eq!(meshd::cli::key_text(&[0xab; 32]), "ab".repeat(32));
/// ```
#[must_use]
pub fn key_text(key: &[u8; 32]) -> String {
    hex(key)
}

/// The record `issue` asks for, signed by the issuer whose seed is `issuer_seed`,
/// once the records already issued, `ledger` (one a line, as [`parse_members`]
/// reads them), allow it: a key the ledger shows under another node is refused, and
/// so is the highest revision, `u64::MAX`, which no rotation could follow. For a
/// node the ledger shows, a key other than the one the ledger holds for the node at
/// that revision is refused; without `rotate` only a record the ledger holds is
/// issued again, and a `rotate` needs a revision above the ledger's for the node.
/// Only the ledger's records of `issue.mesh` count.
///
/// # Errors
///
/// A [`Failure`] that says which rule refused the record, if the ledger holds a line
/// that is not a record, or if the key is not usable.
pub fn issue_record(
    issue: &Issue,
    issuer_seed: [u8; 32],
    ledger: &str,
) -> Result<MemberRecord, Failure> {
    let issued: Vec<MemberRecord> = parse_members(ledger)
        .map_err(|e| Failure::new(format!("the ledger: {e}")))?
        .into_iter()
        .filter(|r| r.mesh == issue.mesh)
        .collect();
    if let Some(other) = issued
        .iter()
        .find(|r| r.public_key == issue.key && r.node != issue.node)
    {
        return Err(Failure::new(format!(
            "the ledger shows the key {} under node {}",
            hex(&issue.key),
            other.node
        )));
    }
    if issue.revision == u64::MAX {
        return Err(Failure::new(format!(
            "--revision {} is the highest there is: a node given it could never be rotated",
            u64::MAX
        )));
    }
    let of_node = || issued.iter().filter(|r| r.node == issue.node);
    if let Some(last) = of_node().map(|r| r.revision).max() {
        let rotate_above = format!("give --rotate and a --revision above {last}");
        if of_node().any(|r| r.revision == issue.revision && r.public_key != issue.key) {
            return Err(Failure::new(format!(
                "the ledger shows node {} at revision {} with another key; {rotate_above} to give it a new key",
                issue.node, issue.revision
            )));
        }
        if !issue.rotate
            && !of_node().any(|r| r.revision == issue.revision && r.public_key == issue.key)
        {
            return Err(Failure::new(format!(
                "the ledger shows node {} up to revision {last}, and without --rotate only a record it holds is issued again; {rotate_above} to give it a new record",
                issue.node
            )));
        }
        if issue.rotate && issue.revision <= last {
            return Err(Failure::new(format!(
                "--rotate needs a revision above {last}, node {}'s last in the ledger",
                issue.node
            )));
        }
    }
    Issuer::from_seed(issuer_seed)
        .issue(issue.mesh, issue.node, issue.key, issue.revision)
        .map_err(|e| Failure::new(format!("--key: {e}")))
}

fn hex(bytes: &[u8]) -> String {
    bytes
        .iter()
        .flat_map(|b| [b >> 4, b & 0x0f])
        .filter_map(|digit| char::from_digit(u32::from(digit), 16))
        .collect()
}

pub(crate) fn bytes32(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut bytes = [0; 32];
    for (byte, pair) in bytes.iter_mut().zip(text.as_bytes().chunks(2)) {
        let pair = std::str::from_utf8(pair).ok()?;
        *byte = u8::from_str_radix(pair, 16).ok()?;
    }
    Some(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(line: &str) -> Vec<String> {
        line.split_whitespace().map(String::from).collect()
    }

    const ISSUER_SEED: [u8; 32] = [0xee; 32];

    fn mesh_id() -> MeshId {
        MeshId::from_bytes([0x4d; 16])
    }

    fn issued(node: u16, seed: u8, revision: u64) -> MemberRecord {
        Issuer::from_seed(ISSUER_SEED)
            .issue(
                mesh_id(),
                NodeId::from_raw(node),
                public_key([seed; 32]),
                revision,
            )
            .unwrap()
    }

    fn asking(node: u16, seed: u8, revision: u64, rotate: bool) -> Issue {
        Issue {
            issuer_seed_file: "/i".into(),
            mesh: mesh_id(),
            node: NodeId::from_raw(node),
            key: public_key([seed; 32]),
            ledger: "/l".into(),
            revision,
            rotate,
        }
    }

    fn ledger(records: &[MemberRecord]) -> String {
        records
            .iter()
            .flat_map(|r| [r.to_string(), "\n".to_owned()])
            .collect()
    }

    #[test]
    fn run_takes_every_flag_and_repeats_members_and_dial() {
        let (a, b) = (issued(1, 1, 1), issued(2, 2, 1));
        let issuer = hex(&Issuer::from_seed(ISSUER_SEED).public_key());
        let line = format!(
            "run --seed-file /s --listen [::]:7300 --socket /m.sock --mesh {} --issuer {issuer} --member {a} --dial 10.0.0.1:7300 --member {b} --members-file /members --dial [::1]:7301 --no-discover",
            "4D".repeat(16)
        );
        let resolved = parse(args(&line)).and_then(|command| match command {
            Command::Run(run) => crate::config::resolve(run, None),
            other => Err(Failure::new(format!("not a run: {other:?}"))),
        });
        assert_eq!(
            resolved,
            Ok(Run {
                seed_file: "/s".into(),
                listen: "[::]:7300".parse().unwrap(),
                socket: "/m.sock".into(),
                mesh: mesh_id(),
                issuer: Issuer::from_seed(ISSUER_SEED).public_key(),
                members: vec![a, b],
                members_files: vec!["/members".into()],
                dial: vec![
                    "10.0.0.1:7300".parse().unwrap(),
                    "[::1]:7301".parse().unwrap()
                ],
                discover: false,
                log_filter: None,
                file_log_filter: None,
                log_format: LogFormat::Text,
                tuning: Tuning::default(),
            })
        );
    }

    #[test]
    fn run_takes_a_log_filter_and_a_log_format() {
        let line = format!(
            "run --seed-file /s --listen [::]:7300 --socket /m.sock --mesh {} --issuer {} --log-filter meshd=debug,warn --log-format json",
            "4d".repeat(16),
            "ab".repeat(32)
        );
        let Ok(Command::Run(run)) = parse(args(&line)) else {
            panic!("not a run");
        };
        assert_eq!(run.log_filter.as_deref(), Some("meshd=debug,warn"));
        assert_eq!(run.log_format, Some(LogFormat::Json));
    }

    #[test]
    fn run_with_a_config_file_needs_no_other_flag_and_keeps_the_ones_given() {
        assert_eq!(
            parse(args("run --config /etc/meshd/meshd.toml")),
            Ok(Command::Run(RunArgs {
                config: Some("/etc/meshd/meshd.toml".into()),
                ..RunArgs::default()
            }))
        );
        let line =
            "check-config --config m.toml --listen [::]:7301 --discover --no-discover --discover";
        assert_eq!(
            parse(args(line)),
            Ok(Command::CheckConfig(RunArgs {
                config: Some("m.toml".into()),
                listen: Some("[::]:7301".parse().unwrap()),
                discover: Some(true),
                ..RunArgs::default()
            }))
        );
    }

    #[test]
    fn keygen_takes_the_file_to_create_and_status_a_socket_or_a_config_file() {
        assert_eq!(
            parse(args("keygen --out /var/lib/meshd/seed")),
            Ok(Command::Keygen {
                out: "/var/lib/meshd/seed".into()
            })
        );
        assert_eq!(
            parse(args("status --socket /run/meshd/meshd.sock")),
            Ok(Command::Status {
                socket: Some("/run/meshd/meshd.sock".into()),
                config: None
            })
        );
        assert_eq!(
            parse(args("status --config /etc/meshd/meshd.toml")),
            Ok(Command::Status {
                socket: None,
                config: Some("/etc/meshd/meshd.toml".into())
            })
        );
    }

    #[test]
    fn a_missing_or_malformed_argument_is_a_failure_that_shows_the_usage() {
        let mesh = "4d".repeat(16);
        let key = "ab".repeat(32);
        let run =
            format!("run --seed-file s --listen [::]:1 --socket m --mesh {mesh} --issuer {key}");
        let bad = [
            String::new(),
            "start --seed-file s".to_owned(),
            "run --listen [::]:1 --socket m".to_owned(),
            format!("run --seed-file s --socket m --mesh {mesh} --issuer {key}"),
            format!("run --seed-file s --listen [::]:1 --mesh {mesh} --issuer {key}"),
            format!("run --seed-file s --listen [::]:1 --socket m --issuer {key}"),
            format!("run --seed-file s --listen [::]:1 --socket m --mesh {mesh}"),
            format!("run --seed-file s --listen nowhere --socket m --mesh {mesh} --issuer {key}"),
            format!("{run} --member abcd"),
            format!("{run} --trust {key}"),
            format!("{run} --name 1={key}"),
            format!("{run} --colour"),
            format!("run --seed-file s --listen [::]:1 --socket m --mesh 4d4d --issuer {key}"),
            format!("run --seed-file s --listen [::]:1 --socket m --mesh {mesh} --issuer abcd"),
            "run --seed-file".to_owned(),
            "public-key".to_owned(),
            "node-id --seed-file s".to_owned(),
            "public-key --seed-file s --listen [::]:1".to_owned(),
            "public-key --seed-file s --log-format json".to_owned(),
            format!("{run} --log-format yaml"),
            format!("{run} --log-filter"),
            format!("{run} --rotate"),
            format!("{run} --out k"),
            "run --config".to_owned(),
            "check-config".to_owned(),
            "check-config --listen [::]:1".to_owned(),
            "keygen".to_owned(),
            "keygen --out".to_owned(),
            "keygen --out k --seed-file s".to_owned(),
            "public-key --seed-file s --no-discover".to_owned(),
            "status".to_owned(),
            "status --socket m --listen [::]:1".to_owned(),
        ];
        for line in bad {
            let failure = parse(args(&line)).expect_err(&line);
            assert!(failure.to_string().ends_with(USAGE), "{line}: {failure}");
        }
        assert_eq!(parse(args("--help")), Ok(Command::Help));
        assert_eq!(parse(args("run -h")), Ok(Command::Help));
    }

    #[test]
    fn a_flag_that_takes_one_value_is_refused_when_given_twice() {
        let mesh = "4d".repeat(16);
        let key = "ab".repeat(32);
        let run =
            format!("run --seed-file s --listen [::]:1 --socket m --mesh {mesh} --issuer {key}");
        for (line, flag) in [
            ("run --config a.toml --config b.toml".to_owned(), "--config"),
            (
                "check-config --config a.toml --config b.toml".to_owned(),
                "--config",
            ),
            (format!("{run} --seed-file t"), "--seed-file"),
            (format!("{run} --listen [::]:2"), "--listen"),
            (format!("{run} --socket n"), "--socket"),
            (format!("{run} --mesh {mesh}"), "--mesh"),
            (format!("{run} --issuer {key}"), "--issuer"),
            (
                format!("{run} --log-filter info --log-filter debug"),
                "--log-filter",
            ),
            (
                format!("{run} --log-format text --log-format json"),
                "--log-format",
            ),
            ("keygen --out a --out b".to_owned(), "--out"),
            ("status --socket a --socket b".to_owned(), "--socket"),
            (
                "public-key --seed-file a --seed-file b".to_owned(),
                "--seed-file",
            ),
        ] {
            let failure = parse(args(&line)).expect_err(&line).to_string();
            assert!(
                failure.starts_with(&format!("{flag} is given twice")),
                "{line}: {failure}"
            );
            assert!(failure.ends_with(USAGE), "{line}: {failure}");
        }
        let repeated = format!(
            "{run} --dial [::]:2 --dial [::]:3 --members-file a --members-file b --no-discover --discover"
        );
        let Ok(Command::Run(taken)) = parse(args(&repeated)) else {
            panic!("{repeated}");
        };
        assert_eq!(taken.dial.len(), 2);
        assert_eq!(taken.members_files.len(), 2);
        assert_eq!(taken.discover, Some(true));
    }

    #[test]
    fn public_key_takes_a_seed_file_and_prints_the_key_of_rfc_8032s_first_secret() {
        assert_eq!(
            parse(args("public-key --seed-file /k")),
            Ok(Command::PublicKey {
                seed_file: "/k".into()
            })
        );
        let seed =
            parse_seed("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60").unwrap();
        assert_eq!(
            public_key_text(seed),
            "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
        );
    }

    #[test]
    fn issue_takes_its_flags_with_revision_1_by_default() {
        let key = hex(&public_key([1; 32]));
        let line = format!(
            "issue --issuer-seed-file /i --mesh {} --node 65535 --key {key} --ledger /l",
            "4d".repeat(16)
        );
        assert_eq!(
            parse(args(&line)),
            Ok(Command::Issue(Issue {
                issuer_seed_file: "/i".into(),
                mesh: mesh_id(),
                node: NodeId::from_raw(65_535),
                key: public_key([1; 32]),
                ledger: "/l".into(),
                revision: 1,
                rotate: false,
            }))
        );
        let Ok(Command::Issue(rotated)) = parse(args(&format!("{line} --revision 7 --rotate")))
        else {
            panic!("not an issue");
        };
        assert_eq!((rotated.revision, rotated.rotate), (7, true));
        for bad in [
            format!("{line} --node 65536"),
            format!("{line} --node -1"),
            format!("{line} --revision x"),
            format!("{line} --listen [::]:1"),
            line.replace("--ledger /l", ""),
            line.replace("--issuer-seed-file /i", ""),
        ] {
            let failure = parse(args(&bad)).expect_err(&bad);
            assert!(failure.to_string().ends_with(USAGE), "{bad}: {failure}");
        }
    }

    #[test]
    fn issue_signs_the_record_of_a_node_the_ledger_does_not_show() {
        let record = issue_record(&asking(3, 3, 1, false), ISSUER_SEED, "").unwrap();
        assert_eq!(record, issued(3, 3, 1));
        let with_others = ledger(&[issued(1, 1, 1), issued(2, 2, 1)]);
        assert_eq!(
            issue_record(&asking(3, 3, 1, false), ISSUER_SEED, &with_others),
            Ok(record)
        );
    }

    #[test]
    fn issue_refuses_a_node_the_ledger_shows_with_another_key_unless_rotating() {
        let shown = ledger(&[issued(1, 1, 1)]);
        let refused = issue_record(&asking(1, 9, 2, false), ISSUER_SEED, &shown).unwrap_err();
        assert!(refused.to_string().contains("--rotate"), "{refused}");
        assert_eq!(
            issue_record(&asking(1, 9, 2, true), ISSUER_SEED, &shown),
            Ok(issued(1, 9, 2))
        );
        assert_eq!(
            issue_record(&asking(1, 1, 1, false), ISSUER_SEED, &shown),
            Ok(issued(1, 1, 1)),
            "the same record issued again"
        );
    }

    #[test]
    fn a_rotation_needs_a_revision_above_the_ledgers_for_the_node() {
        let shown = ledger(&[issued(1, 1, 1), issued(1, 2, 4)]);
        for revision in [1, 4] {
            let refused =
                issue_record(&asking(1, 9, revision, true), ISSUER_SEED, &shown).unwrap_err();
            assert!(refused.to_string().contains("above 4"), "{refused}");
        }
        assert_eq!(
            issue_record(&asking(1, 9, 5, true), ISSUER_SEED, &shown),
            Ok(issued(1, 9, 5))
        );
    }

    #[test]
    fn issue_refuses_a_second_key_for_a_revision_of_a_node_the_ledger_holds_even_after_a_rotation()
    {
        let shown = ledger(&[issued(1, 1, 1), issued(1, 2, 2)]);
        for asked in [asking(1, 2, 1, false), asking(1, 3, 1, true)] {
            let refused = issue_record(&asked, ISSUER_SEED, &shown).unwrap_err();
            assert!(
                refused.to_string().contains("revision 1 with another key"),
                "{asked:?}: {refused}"
            );
        }
    }

    #[test]
    fn without_rotate_a_node_the_ledger_shows_is_issued_only_a_record_the_ledger_holds() {
        let shown = ledger(&[issued(1, 1, 1)]);
        for asked in [asking(1, 1, 2, false), asking(1, 9, 2, false)] {
            let refused = issue_record(&asked, ISSUER_SEED, &shown).unwrap_err();
            assert!(
                refused
                    .to_string()
                    .contains("--rotate and a --revision above 1"),
                "{asked:?}: {refused}"
            );
        }
        assert_eq!(
            issue_record(&asking(1, 1, 1, false), ISSUER_SEED, &shown),
            Ok(issued(1, 1, 1))
        );
    }

    #[test]
    fn issue_refuses_the_highest_revision_as_it_leaves_no_revision_to_rotate_to() {
        let refused = issue_record(&asking(1, 1, u64::MAX, false), ISSUER_SEED, "").unwrap_err();
        assert!(
            refused.to_string().contains("could never be rotated"),
            "{refused}"
        );
        assert_eq!(
            issue_record(&asking(1, 1, u64::MAX - 1, false), ISSUER_SEED, ""),
            Ok(issued(1, 1, u64::MAX - 1))
        );
    }

    #[test]
    fn issue_refuses_a_key_the_ledger_shows_under_another_node_even_when_rotating() {
        let shown = ledger(&[issued(1, 1, 1), issued(2, 2, 1)]);
        for rotate in [false, true] {
            let refused = issue_record(&asking(2, 1, 2, rotate), ISSUER_SEED, &shown).unwrap_err();
            assert!(refused.to_string().contains("under node 1"), "{refused}");
        }
        let elsewhere = MemberRecord {
            mesh: MeshId::from_bytes([0x4e; 16]),
            ..issued(1, 1, 1)
        };
        assert_eq!(
            issue_record(&asking(2, 1, 1, false), ISSUER_SEED, &ledger(&[elsewhere])),
            Ok(issued(2, 1, 1)),
            "a record of another mesh does not count"
        );
    }

    #[test]
    fn issue_refuses_a_ledger_with_a_line_that_is_not_a_record_and_a_key_that_is_not_usable() {
        let broken = format!("{}\nnot a record\n", issued(1, 1, 1));
        let refused = issue_record(&asking(2, 2, 1, false), ISSUER_SEED, &broken).unwrap_err();
        assert!(refused.to_string().contains("line 2"), "{refused}");
        let mut unusable = asking(2, 2, 1, false);
        unusable.key = [0; 32];
        assert!(issue_record(&unusable, ISSUER_SEED, "").is_err());
    }

    #[test]
    fn members_are_read_one_a_line_and_a_bad_line_is_named() {
        let (a, b) = (issued(1, 1, 1), issued(2, 2, 1));
        assert_eq!(parse_members(&format!("{a}\n\n  {b}  \n")), Ok(vec![a, b]));
        let failure = parse_members(&format!("{a}\n{}\n", "00".repeat(5))).unwrap_err();
        assert!(failure.to_string().starts_with("line 2"), "{failure}");
    }

    #[test]
    fn a_seed_is_sixty_four_hex_digits_with_whitespace_around() {
        assert_eq!(
            parse_seed(&format!("\n {}\t\n", "01".repeat(32))),
            Ok([1; 32])
        );
        assert_eq!(parse_seed(&"Ff".repeat(32)), Ok([0xff; 32]));
        for bad in [
            "01".repeat(31),
            "01".repeat(33),
            format!("+1{}", "01".repeat(31)),
            format!("0g{}", "01".repeat(31)),
            format!("01 {}", "01".repeat(31)),
            String::new(),
        ] {
            assert!(parse_seed(&bad).is_err(), "{bad:?}");
        }
    }
}

//! The command line of the binary `meshd` (docs/adr/0027): what a node must be told
//! to join a mesh, and the socket it serves on.
//!
//! ```
//! use meshd::cli::{Command, parse};
//!
//! let args = ["node-id", "--seed-file", "/etc/meshd/seed"].map(String::from);
//! assert_eq!(
//!     parse(args),
//!     Ok(Command::NodeId { seed_file: "/etc/meshd/seed".into() })
//! );
//! ```

use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use coordination_node::{NodeId, NodeName};

/// How to call `meshd`.
pub const USAGE: &str = "\
usage:
  meshd run --seed-file <path> --listen <addr> --socket <path>
            [--trust <node id>]... [--name <number>=<node id>]...
            [--dial <addr>]... [--no-discover]
            [--log-filter <directives>] [--log-format text|json]
  meshd node-id --seed-file <path>

  --seed-file    a file holding the node's 32-byte key seed as 64 hex digits
  --listen       the QUIC listen address, such as [::]:7300
  --socket       the Unix domain socket to serve gRPC on; it must not exist
  --trust        the hex id of another node of the mesh (`meshd node-id`)
  --name         a short name, 0 to 65535, for a node of the mesh, this one too;
                 two nodes that were given the same names send two bytes for a
                 node in place of its 32, so give every node the whole list
  --dial         an address to keep a link to regardless of discovery
  --no-discover  link only to --dial and to whoever dials this node
  --log-filter   what to log on stderr, as RUST_LOG takes it (info, meshd=debug);
                 without it RUST_LOG, and without that info
  --log-format   text (the default) or json, one object a line

`meshd node-id` prints the hex id of the node whose key has the seed.";

/// What the command line asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// Start a node and serve it on a socket.
    Run(Run),
    /// Print the id of the node whose key has the seed in this file.
    NodeId {
        /// The seed file.
        seed_file: PathBuf,
    },
    /// Print [`USAGE`].
    Help,
}

/// What `meshd run` is told.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Run {
    /// The file holding the node's key seed.
    pub seed_file: PathBuf,
    /// The QUIC listen address.
    pub listen: SocketAddr,
    /// The Unix domain socket to serve on.
    pub socket: PathBuf,
    /// The other trusted nodes.
    pub trust: Vec<NodeId>,
    /// The short names of nodes, this node's own among them (docs/adr/0043).
    pub names: Vec<(NodeName, NodeId)>,
    /// Addresses to keep a link to.
    pub dial: Vec<SocketAddr>,
    /// Whether to find neighbours on every non-loopback interface.
    pub discover: bool,
    /// What to log, in `RUST_LOG`'s syntax; `None` leaves it to `RUST_LOG`.
    pub log_filter: Option<String>,
    /// How each line on stderr is written.
    pub log_format: LogFormat,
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

/// A command line, seed or id `meshd` cannot use. Its `Debug` is its message, so
/// `main` exits with a readable error.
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

/// Reads the command line, without the program's name.
///
/// ```
/// use meshd::cli::{Command, parse};
///
/// let args = "run --seed-file s --listen 127.0.0.1:7300 --socket m.sock --no-discover";
/// let Ok(Command::Run(run)) = parse(args.split(' ').map(String::from)) else {
///     panic!("not a run");
/// };
/// assert!(!run.discover);
/// assert!(run.trust.is_empty());
/// ```
///
/// # Errors
///
/// A [`Failure`] that names the argument and shows [`USAGE`].
pub fn parse(args: impl IntoIterator<Item = String>) -> Result<Command, Failure> {
    let mut args = args.into_iter();
    let command = args.next();
    let mut seed_file = None;
    let mut listen = None;
    let mut socket = None;
    let mut trust = Vec::new();
    let mut names = Vec::new();
    let mut dial = Vec::new();
    let mut discover = true;
    let mut log_filter = None;
    let mut log_format = None;
    while let Some(flag) = args.next() {
        let mut value = || {
            args.next()
                .ok_or_else(|| usage(&format!("{flag} needs a value")))
        };
        match flag.as_str() {
            "--seed-file" => seed_file = Some(PathBuf::from(value()?)),
            "--listen" => listen = Some(address(&value()?)?),
            "--socket" => socket = Some(PathBuf::from(value()?)),
            "--trust" => trust.push(parse_node_id(&value()?)?),
            "--name" => names.push(parse_name(&value()?)?),
            "--dial" => dial.push(address(&value()?)?),
            "--no-discover" => discover = false,
            "--log-filter" => log_filter = Some(value()?),
            "--log-format" => log_format = Some(format(&value()?)?),
            "-h" | "--help" => return Ok(Command::Help),
            other => return Err(usage(&format!("unknown argument {other:?}"))),
        }
    }
    let seed_file = seed_file.ok_or_else(|| usage("--seed-file is required"));
    match command.as_deref() {
        Some("run") => Ok(Command::Run(Run {
            seed_file: seed_file?,
            listen: listen.ok_or_else(|| usage("--listen is required"))?,
            socket: socket.ok_or_else(|| usage("--socket is required"))?,
            trust,
            names,
            dial,
            discover,
            log_filter,
            log_format: log_format.unwrap_or_default(),
        })),
        Some("node-id")
            if listen.is_none()
                && socket.is_none()
                && trust.is_empty()
                && names.is_empty()
                && log_filter.is_none()
                && log_format.is_none() =>
        {
            Ok(Command::NodeId {
                seed_file: seed_file?,
            })
        }
        Some("node-id") => Err(usage("node-id takes --seed-file only")),
        Some("-h" | "--help" | "help") => Ok(Command::Help),
        Some(other) => Err(usage(&format!("unknown command {other:?}"))),
        None => Err(usage("no command")),
    }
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

/// Reads a node id written as 64 hex digits, as `meshd node-id` prints it.
///
/// # Errors
///
/// A [`Failure`] if the text is not 64 hex digits.
pub fn parse_node_id(text: &str) -> Result<NodeId, Failure> {
    bytes32(text)
        .map(NodeId::from_bytes)
        .ok_or_else(|| usage(&format!("{text:?} is not a node id: 64 hex digits")))
}

/// Reads `<number>=<node id>`, a short name and the node it is for.
fn parse_name(text: &str) -> Result<(NodeName, NodeId), Failure> {
    let wrong = || {
        usage(&format!(
            "{text:?} is not a name: a number from 0 to 65535, =, and a node id"
        ))
    };
    let (number, id) = text.split_once('=').ok_or_else(wrong)?;
    let number = number.parse().map_err(|_| wrong())?;
    Ok((NodeName::from_raw(number), parse_node_id(id)?))
}

fn bytes32(text: &str) -> Option<[u8; 32]> {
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

    #[test]
    fn run_takes_every_flag_and_repeats_trust_and_dial() {
        let a = "ab".repeat(32);
        let b = "CD".repeat(32);
        let line = format!(
            "run --seed-file /s --listen [::]:7300 --socket /m.sock --trust {a} --dial 10.0.0.1:7300 --trust {b} --dial [::1]:7301 --no-discover"
        );
        assert_eq!(
            parse(args(&line)),
            Ok(Command::Run(Run {
                seed_file: "/s".into(),
                listen: "[::]:7300".parse().unwrap(),
                socket: "/m.sock".into(),
                trust: vec![
                    NodeId::from_bytes([0xab; 32]),
                    NodeId::from_bytes([0xcd; 32])
                ],
                names: vec![],
                dial: vec![
                    "10.0.0.1:7300".parse().unwrap(),
                    "[::1]:7301".parse().unwrap()
                ],
                discover: false,
                log_filter: None,
                log_format: LogFormat::Text,
            }))
        );
    }

    #[test]
    fn run_takes_a_name_for_each_node_and_refuses_one_that_is_not_a_number_and_an_id() {
        let a = "ab".repeat(32);
        let line = format!(
            "run --seed-file /s --listen [::]:7300 --socket /m.sock --name 7={a} --name 65535={a}"
        );
        let Ok(Command::Run(run)) = parse(args(&line)) else {
            panic!("not a run");
        };
        let id = NodeId::from_bytes([0xab; 32]);
        assert_eq!(
            run.names,
            vec![
                (NodeName::from_raw(7), id),
                (NodeName::from_raw(65_535), id)
            ]
        );
        for wrong in [
            format!("7:{a}"),
            format!("65536={a}"),
            format!("x={a}"),
            "7=ab".into(),
        ] {
            let line = format!("run --seed-file /s --listen [::]:1 --socket m --name {wrong}");
            assert!(parse(args(&line)).is_err(), "{wrong}");
        }
        let line = format!("node-id --seed-file /s --name 7={a}");
        assert!(parse(args(&line)).is_err());
    }

    #[test]
    fn run_takes_a_log_filter_and_a_log_format() {
        let line = "run --seed-file /s --listen [::]:7300 --socket /m.sock --log-filter meshd=debug,warn --log-format json";
        let Ok(Command::Run(run)) = parse(args(line)) else {
            panic!("not a run");
        };
        assert_eq!(run.log_filter.as_deref(), Some("meshd=debug,warn"));
        assert_eq!(run.log_format, LogFormat::Json);
    }

    #[test]
    fn a_missing_or_malformed_argument_is_a_failure_that_shows_the_usage() {
        let bad = [
            "",
            "start --seed-file s",
            "run --listen [::]:1 --socket m",
            "run --seed-file s --socket m",
            "run --seed-file s --listen [::]:1",
            "run --seed-file s --listen nowhere --socket m",
            "run --seed-file s --listen [::]:1 --socket m --trust abcd",
            "run --seed-file s --listen [::]:1 --socket m --colour",
            "run --seed-file",
            "node-id",
            "node-id --seed-file s --listen [::]:1",
            "node-id --seed-file s --log-format json",
            "run --seed-file s --listen [::]:1 --socket m --log-format yaml",
            "run --seed-file s --listen [::]:1 --socket m --log-filter",
        ];
        for line in bad {
            let failure = parse(args(line)).expect_err(line);
            assert!(failure.to_string().ends_with(USAGE), "{line}: {failure}");
        }
        assert_eq!(parse(args("--help")), Ok(Command::Help));
        assert_eq!(parse(args("run -h")), Ok(Command::Help));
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

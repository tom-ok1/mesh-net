use std::fmt::Display;
use std::net::SocketAddr;
use std::num::{IntErrorKind, ParseIntError};
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use coordination_node::{Issuer, MemberRecord, MeshId, NodeId, public_key};

use crate::Failure;
use crate::inspect::{Question, View};
use crate::members::{parse_members, record};
use crate::settings::{Layer, LogFilter, LogFormat, Seed};
use crate::text::{bytes32, hex};

pub const USAGE: &str = "\
usage:
  meshd run [--config <file>] [--seed-file <path>] [--listen <addr>]
            [--socket <path>] [--socket-group <group>]
            [--admin-socket <path>] [--admin-group <group>]
            [--mesh <mesh id>] [--issuer <public key>]
            [--member <record>]... [--members-file <path>]...
            [--dial [<network>=]<addr>]... [--discover | --no-discover]
            [--log-filter <directives>] [--log-format text|json]
            [--metrics-listen <addr>|off]
  meshd check-config --config <file> [any other flag of run]
  meshd keygen --out <file>
  meshd status|links|routes|lsdb|peers (--admin-socket <path> | --config <file>)
                                       [--json]
  meshd dump (--admin-socket <path> | --config <file>)
  meshd logs (--admin-socket <path> | --config <file>) [--filter <directives>]
             [--for <duration>] [--recent <n>] [--json]
  meshd public-key --seed-file <path>
  meshd issue --issuer-seed-file <path> --mesh <mesh id> --node <number>
              --key <public key> --ledger <path> [--revision <n>] [--rotate]

  --config            a TOML file that says what the flags say, and what tunes the
                      node, and lists the networks it may be on; a flag wins over
                      the file, and --member, --members-file and --dial add to its
                      lists; a command that asks a running
                      meshd takes the socket under [admin] in it
  --seed-file         a file holding a 32-byte key seed as 64 hex digits
  --listen            the QUIC listen address, such as [::]:7300
  --socket            the Unix domain socket of the gRPC service of applications,
                      mesh.v1.Mesh in mesh.proto: the node's entities and tasks;
                      run serves on it, and it must not exist
  --socket-group      a group, by name or number, to give the socket to: run makes
                      it the socket's group and the socket's mode 0660, so its
                      members may use the node; without it the mode follows the
                      umask
  --admin-socket      the Unix domain socket of the operator's gRPC service,
                      mesh.admin.v1.Admin in admin.proto: the node's links,
                      routes, link state, peers, counts and log; run serves on
                      it, and it must not exist; status, links, routes, lsdb,
                      peers, dump and logs ask the meshd that serves on it
  --admin-group       as --socket-group, for the admin socket; without it the
                      admin socket is meshd's user's alone, mode 0600
  --json              print JSON, for a program, instead of text: one value, and
                      for logs one value a line
  --mesh              the mesh's id, 32 hex digits
  --issuer            the issuer's public key, 64 hex digits (`meshd public-key`)
  --member           a member record in hex (`meshd issue`), this node's own or
                      another's; the record of the highest revision of a node counts
  --members-file      a file of member records, one a line
  --dial              a seed: an address the node dials to find its way into the
                      network named, as `seeds` of that [[network]] in the file;
                      without a name, the network default, which every interface
                      but loopback is on when the file lists no [[network]]
  --no-discover       multicast on no network, whatever the file says: link only to
                      the seeds and to whoever dials this node
  --discover          discover each network the way the file says, even when it says
                      enabled = false under [discovery]
  --log-filter        what to log on stderr, as RUST_LOG takes it (info, meshd=debug);
                      without it RUST_LOG, then the file, and without those info
  --log-format        text (the default) or json, one object a line
  --metrics-listen    serve GET /metrics on this TCP address, such as
                      127.0.0.1:9464, over HTTP in Prometheus' text format: the
                      node's counts and numbers, read only and with no
                      credential; off (the default) opens no listener
  --filter            the events logs prints, as directives target=level separated
                      by commas, such as messaging_runtime=debug,info; info
                      without it
  --for               how long logs prints, such as 30s, 500ms or 2m, from when
                      the node took the call; without it, until interrupted
  --recent            how many of the events the node kept logs prints first
  --out               the seed file to create; it must not exist
  --issuer-seed-file  a file holding the issuer's key seed as 64 hex digits
  --node              the number the record gives the node, 0 to 65535
  --key               the node's public key, 64 hex digits (`meshd public-key`)
  --ledger            the file of every record issued, one a line; created if absent
  --revision          the record's revision, 1 by default
  --rotate            give the node a new key, at a revision above its last

Without --config, run needs --seed-file, --listen, --socket, --admin-socket,
--mesh and --issuer. Each socket answers its own service only: a call of the
other fails with UNIMPLEMENTED. run refuses a socket others than its user and
its group may write to, and a group it cannot give a socket to: meshd may give
a socket only to a group its user is a member of, unless it runs as root.
`meshd check-config` reads what `meshd run` would, starts nothing, and says
whether run would take it, but for two things that only run finds out, before
the node starts: whether meshd's user may give a socket to its group, and
whether an interface of the machine is on two networks of the file.
`meshd keygen` writes a fresh seed in a file only its owner can read, and prints
its public key, which `meshd issue --key` takes.
`meshd status`, `links`, `routes`, `lsdb` and `peers` ask a running meshd what it
holds: its nodes, its counts of what it dropped and the digest of its link
state; its links, each with what its transport measures; the first hop toward
each node it reaches; the link state it holds; and the peers it may link to,
each with what holds its dial back. Each prints text for a person, whose shape
may change; with --json it prints instead the answer of its call in admin.proto
(GetStatus, ListLinks, ListRoutes, GetLinkState, ListPeerCandidates) as one JSON
value on one line, for a program. `meshd dump` prints the five answers, asked
one after another, in one JSON object under the names of their commands,
indented, to paste into a report.
In that JSON every field of an answer is there, under its name in admin.proto;
an enum is the name of its value; a uint64 is a plain number, exact as written
(a reader that keeps numbers as doubles, as JavaScript and jq before 1.7 do,
rounds one above 2^53, such as link_state_digest); a field that may be absent,
being optional, a message or a member of a oneof, is null when absent, and any
other holds its value, or its default when the node sent none.
Each of them answers or fails within 5 s, asks nothing and pages nothing; when
it fails it prints one line on stderr, nothing on stdout, and exits with a
failing status. A command line meshd does not take is a failure too, but, as
for every command, the line saying what is wrong is followed by this usage.
`meshd logs` prints a running meshd's log as it happens (WatchLog): first the
last --recent events that --filter matches of those the node kept, its last
1024 at INFO and above, then each event it emits that --filter matches, DEBUG
and TRACE included. Nothing restarts and nothing is left on: the filter holds
only while logs runs, what the node writes on stderr does not change, and when
logs ends, killed or not, the node stops evaluating what it asked for. An agent
always gives --for, or logs never ends; with it, logs exits with success once
that time has passed. Each event is a line: text like the log of meshd run, or
with --json the LogEvent of WatchLog in admin.proto, written as the answers of
the other commands are. A reader slower than the node misses events, and a
line (skipped) says where and how many. logs connects within 5 s; the node
refuses a filter it cannot read and names the directive; that, a node it
cannot reach and a node that stops while logs prints are failures, each one
line on stderr and a failing status. No filter prints what the gRPC stack that
carries the stream emits (h2, hyper, hyper_util, tonic, tower), each frame of
which would be another event: a bare level such as debug means every other
target, and a directive that names one of those crates is refused.
`meshd public-key` prints the hex public key of the seed in the file, a node's or
an issuer's. `meshd issue` prints the record on stdout and appends it to the
ledger. For a node the ledger shows, it issues without --rotate only a record the
ledger holds, and refuses a --rotate whose revision is not above the ledger's for
the node; it refuses a second key for one revision of a node, a key the ledger
shows under another node, and the revision 18446744073709551615, after which the
node could never be rotated.";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Run(RunArgs),
    CheckConfig(RunArgs),
    Keygen { out: PathBuf },
    Inspect { target: Target, view: View },
    Logs(Logs),
    PublicKey { seed_file: PathBuf },
    Issue(Issue),
    Help,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    Socket(PathBuf),
    Config(PathBuf),
}

impl Target {
    pub fn socket(self) -> Result<PathBuf, Failure> {
        match self {
            Self::Socket(socket) => Ok(socket),
            Self::Config(file) => crate::config::read(&file)?.admin_socket().ok_or_else(|| {
                Failure::new(format!("no socket under [admin] in {}", file.display()))
            }),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Logs {
    pub target: Target,
    pub filter: String,
    pub lasting: Option<Duration>,
    pub recent: u32,
    pub json: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunArgs {
    pub config: Option<PathBuf>,
    pub flags: Layer,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Issue {
    pub issuer_seed_file: PathBuf,
    pub mesh: MeshId,
    pub node: NodeId,
    pub key: [u8; 32],
    pub ledger: PathBuf,
    pub revision: u64,
    pub rotate: bool,
}

#[derive(Default)]
struct Flags {
    config: Option<PathBuf>,
    out: Option<PathBuf>,
    layer: Layer,
    issuer_seed_file: Option<PathBuf>,
    node: Option<NodeId>,
    key: Option<[u8; 32]>,
    ledger: Option<PathBuf>,
    revision: Option<u64>,
    rotate: bool,
    json: bool,
    filter: Option<String>,
    lasting: Option<Duration>,
    recent: Option<u32>,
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

const REPEATABLE: [&str; 6] = [
    "--member",
    "--members-file",
    "--dial",
    "--discover",
    "--no-discover",
    "--rotate",
];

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
            "--seed-file" => flags.layer.seed_file = Some(PathBuf::from(value()?)),
            "--listen" => flags.layer.listen = Some(address(&value()?)?),
            "--socket" => flags.layer.socket = Some(PathBuf::from(value()?)),
            "--socket-group" => flags.layer.socket_group = Some(value()?),
            "--admin-socket" => flags.layer.admin_socket = Some(PathBuf::from(value()?)),
            "--admin-group" => flags.layer.admin_group = Some(value()?),
            "--mesh" => flags.layer.mesh = Some(mesh(&value()?)?),
            "--issuer" => flags.layer.issuer = Some(key(&flag, &value()?)?),
            "--member" => flags
                .layer
                .members
                .push(record(&value()?).map_err(|e| usage(&e.to_string()))?),
            "--members-file" => flags.layer.members_files.push(PathBuf::from(value()?)),
            "--dial" => flags.layer.dial.push(seed(&value()?)?),
            "--discover" => flags.layer.discover = Some(true),
            "--no-discover" => flags.layer.discover = Some(false),
            "--log-filter" => {
                flags.layer.log_filter = Some(LogFilter {
                    said_by: "--log-filter",
                    directives: value()?,
                });
            }
            "--log-format" => flags.layer.log_format = Some(format(&value()?)?),
            "--metrics-listen" => {
                flags.layer.metrics = Some(value()?.parse().map_err(|e: String| usage(&e))?);
            }
            "--issuer-seed-file" => flags.issuer_seed_file = Some(PathBuf::from(value()?)),
            "--node" => flags.node = Some(node(&value()?)?),
            "--key" => flags.key = Some(key(&flag, &value()?)?),
            "--ledger" => flags.ledger = Some(PathBuf::from(value()?)),
            "--revision" => flags.revision = Some(revision(&value()?)?),
            "--rotate" => flags.rotate = true,
            "--json" => flags.json = true,
            "--filter" => flags.filter = Some(value()?),
            "--for" => flags.lasting = Some(lasting(&value()?)?),
            "--recent" => flags.recent = Some(recent(&value()?)?),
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
        Some("dump") => inspect("dump", &flags, View::Dump),
        Some("logs") => logs(flags),
        Some("public-key") => {
            flags.only("public-key", &["--seed-file"])?;
            Ok(Command::PublicKey {
                seed_file: required(flags.layer.seed_file, "--seed-file")?,
            })
        }
        Some("issue") => issue(flags),
        Some("-h" | "--help" | "help") => Ok(Command::Help),
        Some(other) => match Question::named(other) {
            Some(question) => {
                let view = if flags.json {
                    View::Json(question)
                } else {
                    View::Text(question)
                };
                inspect(other, &flags, view)
            }
            None => Err(usage(&format!("unknown command {other:?}"))),
        },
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
            "--socket-group",
            "--admin-socket",
            "--admin-group",
            "--mesh",
            "--issuer",
            "--member",
            "--members-file",
            "--dial",
            "--discover",
            "--no-discover",
            "--log-filter",
            "--log-format",
            "--metrics-listen",
        ],
    )?;
    Ok(RunArgs {
        config: flags.config,
        flags: flags.layer,
    })
}

fn inspect(command: &str, flags: &Flags, view: View) -> Result<Command, Failure> {
    let target = target(command, flags, &["--json"])?;
    Ok(Command::Inspect { target, view })
}

fn logs(flags: Flags) -> Result<Command, Failure> {
    let target = target("logs", &flags, &["--filter", "--for", "--recent", "--json"])?;
    Ok(Command::Logs(Logs {
        target,
        filter: flags.filter.unwrap_or_default(),
        lasting: flags.lasting,
        recent: flags.recent.unwrap_or(0),
        json: flags.json,
    }))
}

fn target(command: &str, flags: &Flags, others: &[&str]) -> Result<Target, Failure> {
    if flags.given.iter().any(|flag| flag == "--socket") {
        return Err(usage(&format!(
            "{command} asks the admin socket, not --socket, the socket of applications: give --admin-socket"
        )));
    }
    let allowed: Vec<&str> = ["--admin-socket", "--config"]
        .into_iter()
        .chain(others.iter().copied())
        .collect();
    flags.only(command, &allowed)?;
    match (flags.layer.admin_socket.clone(), flags.config.clone()) {
        (Some(socket), _) => Ok(Target::Socket(socket)),
        (None, Some(config)) => Ok(Target::Config(config)),
        (None, None) => Err(usage(&format!(
            "{command} needs --admin-socket or --config"
        ))),
    }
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
        mesh: required(flags.layer.mesh, "--mesh")?,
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

pub(crate) fn usage(what: &str) -> Failure {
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

fn seed(text: &str) -> Result<Seed, Failure> {
    text.parse().map_err(|e: String| usage(&e))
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

fn lasting(text: &str) -> Result<Duration, Failure> {
    let digits = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (number, unit) = text.split_at(digits);
    let unit = match unit {
        "ms" => Duration::from_millis(1),
        "s" => Duration::from_secs(1),
        "m" => Duration::from_mins(1),
        "h" => Duration::from_hours(1),
        _ => Duration::ZERO,
    };
    number
        .parse::<u32>()
        .ok()
        .filter(|_| !unit.is_zero())
        .and_then(|count| unit.checked_mul(count))
        .ok_or_else(|| {
            usage(&format!(
                "--for {text:?} is not a duration: a number and ms, s, m or h, such as 30s"
            ))
        })
}

fn recent(text: &str) -> Result<u32, Failure> {
    count("--recent", text, u32::MAX)
}

fn revision(text: &str) -> Result<u64, Failure> {
    count("--revision", text, u64::MAX)
}

fn count<T>(flag: &str, text: &str, most: T) -> Result<T, Failure>
where
    T: FromStr<Err = ParseIntError> + Display + Copy,
{
    text.parse().map_err(|e: ParseIntError| {
        usage(&match e.kind() {
            IntErrorKind::PosOverflow => format!("{flag} {text:?} is more than {most}"),
            _ => format!("{flag} {text:?} is not a number"),
        })
    })
}

#[must_use]
pub fn public_key_text(seed: [u8; 32]) -> String {
    hex(&public_key(seed))
}

#[must_use]
pub fn key_text(key: &[u8; 32]) -> String {
    hex(key)
}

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

#[cfg(test)]
mod tests {
    use coordination_node::NetworkName;
    use messaging_testkit::{ISSUER_SEED, MESH};

    use super::*;
    use crate::fixture::issued;
    use crate::keys::parse_seed;
    use crate::settings::MetricsListen;

    fn args(line: &str) -> Vec<String> {
        line.split_whitespace().map(String::from).collect()
    }

    fn taken(line: &str) -> Result<Command, Failure> {
        let command = parse(args(line))?;
        if let Command::Run(run) | Command::CheckConfig(run) = &command {
            crate::config::load(run.clone(), None)?;
        }
        Ok(command)
    }

    fn asking(node: u16, seed: u8, revision: u64, rotate: bool) -> Issue {
        Issue {
            issuer_seed_file: "/i".into(),
            mesh: MESH,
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
    fn a_seed_that_names_no_network_or_no_address_is_refused_with_what_is_wrong() {
        for (seed, needle) in [
            ("nowhere", "\"nowhere\" is not a socket address"),
            ("wan-a=10.0.0.1", "\"10.0.0.1\" is not a socket address"),
            ("WAN=10.0.0.1:7300", "\"WAN\" cannot name a network"),
            ("=10.0.0.1:7300", "\"\" cannot name a network"),
        ] {
            let line = format!("run --dial {seed}");
            let refused = parse(line.split_whitespace().map(String::from))
                .expect_err(seed)
                .to_string();
            assert!(refused.contains(needle), "{seed}: {refused}");
        }
    }

    #[test]
    fn run_takes_every_flag_and_repeats_members_and_dial() {
        let (a, b) = (issued(1, 1, 1), issued(2, 2, 1));
        let issuer = hex(&messaging_testkit::issuer().public_key());
        let line = format!(
            "run --seed-file /s --listen [::]:7300 --socket /m.sock --mesh {} --issuer {issuer} --member {a} --dial 10.0.0.1:7300 --member {b} --members-file /members --dial wan-a=[::1]:7301 --no-discover",
            "4D".repeat(16)
        );
        assert_eq!(
            parse(args(&line)),
            Ok(Command::Run(RunArgs {
                config: None,
                flags: Layer {
                    seed_file: Some("/s".into()),
                    listen: Some("[::]:7300".parse().unwrap()),
                    socket: Some("/m.sock".into()),
                    mesh: Some(MESH),
                    issuer: Some(messaging_testkit::issuer().public_key()),
                    members: vec![a, b],
                    members_files: vec!["/members".into()],
                    dial: vec![
                        Seed {
                            network: NetworkName::DEFAULT,
                            addr: "10.0.0.1:7300".parse().unwrap()
                        },
                        Seed {
                            network: NetworkName::new("wan-a").unwrap(),
                            addr: "[::1]:7301".parse().unwrap()
                        }
                    ],
                    discover: Some(false),
                    ..Layer::default()
                },
            }))
        );
    }

    #[test]
    fn run_and_check_config_take_the_admin_socket_and_a_group_for_each_socket() {
        let line = format!(
            "--socket /m.sock --socket-group apps --admin-socket /admin.sock --admin-group 20 --mesh {} --issuer {}",
            "4d".repeat(16),
            "ab".repeat(32)
        );
        for command in ["run", "check-config"] {
            let flags = match parse(args(&format!("{command} {line}"))) {
                Ok(Command::Run(run) | Command::CheckConfig(run)) => run.flags,
                other => panic!("{command}: {other:?}"),
            };
            assert_eq!(
                (
                    flags.socket,
                    flags.socket_group,
                    flags.admin_socket,
                    flags.admin_group
                ),
                (
                    Some("/m.sock".into()),
                    Some("apps".to_owned()),
                    Some("/admin.sock".into()),
                    Some("20".to_owned())
                ),
                "{command}"
            );
        }
        for flag in ["--socket-group apps", "--admin-group 20"] {
            let refused = parse(args(&format!("status --admin-socket /a.sock {flag}")))
                .unwrap_err()
                .to_string();
            let name = flag.split_whitespace().next().unwrap();
            assert!(
                refused.starts_with(&format!("status does not take {name}")),
                "{refused}"
            );
        }
    }

    #[test]
    fn a_command_that_asks_the_admin_socket_refuses_the_socket_of_applications_and_names_the_flag()
    {
        for command in ["status", "links", "routes", "lsdb", "peers", "dump", "logs"] {
            for line in [
                format!("{command} --socket /run/meshd/meshd.sock"),
                format!("{command} --config /m.toml --socket /run/meshd/meshd.sock"),
            ] {
                assert_eq!(
                    parse(args(&line)),
                    Err(Failure::new(format!(
                        "{command} asks the admin socket, not --socket, the socket of applications: give --admin-socket\n\n{USAGE}"
                    ))),
                    "{line}"
                );
            }
        }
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
        assert_eq!(
            run.flags.log_filter,
            Some(LogFilter {
                said_by: "--log-filter",
                directives: "meshd=debug,warn".to_owned()
            })
        );
        assert_eq!(run.flags.log_format, Some(LogFormat::Json));
    }

    #[test]
    fn run_and_check_config_take_a_metrics_address_or_off_and_nothing_else_does() {
        let taken = |line: &str| match parse(args(line)) {
            Ok(Command::Run(run) | Command::CheckConfig(run)) => Ok(run.flags.metrics),
            Ok(other) => panic!("{other:?}"),
            Err(e) => Err(e.to_string()),
        };
        assert_eq!(
            taken("run --config m.toml --metrics-listen 127.0.0.1:9464"),
            Ok(Some(MetricsListen::At("127.0.0.1:9464".parse().unwrap())))
        );
        assert_eq!(
            taken("check-config --config m.toml --metrics-listen off"),
            Ok(Some(MetricsListen::Off))
        );
        assert_eq!(taken("run --config m.toml"), Ok(None));
        let refused = taken("run --config m.toml --metrics-listen 9464").unwrap_err();
        assert!(
            refused.starts_with("\"9464\" is neither off nor a socket address")
                && refused.contains("usage:"),
            "{refused}"
        );
        let refused = parse(args(
            "status --admin-socket /m.sock --metrics-listen 127.0.0.1:1",
        ))
        .unwrap_err();
        assert!(
            refused
                .to_string()
                .starts_with("status does not take --metrics-listen"),
            "{refused}"
        );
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
                flags: Layer {
                    listen: Some("[::]:7301".parse().unwrap()),
                    discover: Some(true),
                    ..Layer::default()
                },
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
            parse(args("status --admin-socket /run/meshd/meshd.sock")),
            Ok(Command::Inspect {
                target: Target::Socket("/run/meshd/meshd.sock".into()),
                view: View::Text(Question::Status)
            })
        );
        assert_eq!(
            parse(args("status --config /etc/meshd/meshd.toml")),
            Ok(Command::Inspect {
                target: Target::Config("/etc/meshd/meshd.toml".into()),
                view: View::Text(Question::Status)
            })
        );
        assert_eq!(
            parse(args(
                "status --config /etc/meshd/meshd.toml --admin-socket /m.sock"
            )),
            Ok(Command::Inspect {
                target: Target::Socket("/m.sock".into()),
                view: View::Text(Question::Status)
            })
        );
    }

    #[test]
    fn each_question_takes_a_socket_or_a_config_file_and_json_and_dump_prints_json_either_way() {
        for (command, question) in [
            ("status", Question::Status),
            ("links", Question::Links),
            ("routes", Question::Routes),
            ("lsdb", Question::LinkState),
            ("peers", Question::Peers),
        ] {
            assert_eq!(
                parse(args(&format!("{command} --admin-socket /m.sock"))),
                Ok(Command::Inspect {
                    target: Target::Socket("/m.sock".into()),
                    view: View::Text(question)
                }),
                "{command}"
            );
            assert_eq!(
                parse(args(&format!("{command} --json --config /m.toml"))),
                Ok(Command::Inspect {
                    target: Target::Config("/m.toml".into()),
                    view: View::Json(question)
                }),
                "{command}"
            );
        }
        for line in [
            "dump --admin-socket /m.sock",
            "dump --admin-socket /m.sock --json",
        ] {
            assert_eq!(
                parse(args(line)),
                Ok(Command::Inspect {
                    target: Target::Socket("/m.sock".into()),
                    view: View::Dump
                }),
                "{line}"
            );
        }
        assert_eq!(
            parse(args(
                "links --config /m.toml --admin-socket /other.sock --json"
            )),
            Ok(Command::Inspect {
                target: Target::Socket("/other.sock".into()),
                view: View::Json(Question::Links)
            }),
            "the flag wins over the file"
        );
    }

    #[test]
    fn logs_takes_a_socket_or_a_config_file_a_filter_a_duration_a_count_and_json() {
        assert_eq!(
            parse(args("logs --admin-socket /m.sock")),
            Ok(Command::Logs(Logs {
                target: Target::Socket("/m.sock".into()),
                filter: String::new(),
                lasting: None,
                recent: 0,
                json: false,
            }))
        );
        assert_eq!(
            parse(args(
                "logs --config /m.toml --filter messaging_runtime=debug,info --for 30s --recent 50 --json"
            )),
            Ok(Command::Logs(Logs {
                target: Target::Config("/m.toml".into()),
                filter: "messaging_runtime=debug,info".into(),
                lasting: Some(Duration::from_secs(30)),
                recent: 50,
                json: true,
            }))
        );
        for (text, lasting) in [
            ("500ms", Duration::from_millis(500)),
            ("2m", Duration::from_mins(2)),
            ("1h", Duration::from_hours(1)),
            ("0s", Duration::ZERO),
        ] {
            let Ok(Command::Logs(logs)) =
                parse(args(&format!("logs --admin-socket m --for {text}")))
            else {
                panic!("{text}");
            };
            assert_eq!(logs.lasting, Some(lasting), "{text}");
        }
    }

    #[test]
    fn a_missing_or_malformed_argument_is_a_failure_that_shows_the_usage() {
        let mesh = "4d".repeat(16);
        let key = "ab".repeat(32);
        let run = format!(
            "run --seed-file s --listen [::]:1 --socket m --admin-socket a --mesh {mesh} --issuer {key}"
        );
        let bad = [
            String::new(),
            "start --seed-file s".to_owned(),
            "run --listen [::]:1 --socket m".to_owned(),
            format!("run --seed-file s --socket m --mesh {mesh} --issuer {key}"),
            format!("run --seed-file s --listen [::]:1 --mesh {mesh} --issuer {key}"),
            format!("run --seed-file s --listen [::]:1 --socket m --mesh {mesh} --issuer {key}"),
            format!("{run} --admin-socket"),
            format!("{run} --socket-group"),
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
            "status --admin-socket m --listen [::]:1".to_owned(),
            "links".to_owned(),
            "routes --json".to_owned(),
            "lsdb --admin-socket".to_owned(),
            "peers --config m.toml --rotate".to_owned(),
            "dump".to_owned(),
            "dump --json".to_owned(),
            "dump --admin-socket m --log-format json".to_owned(),
            "link --socket m".to_owned(),
            "public-key --seed-file s --json".to_owned(),
            format!("{run} --json"),
            "keygen --out k --json".to_owned(),
            "logs".to_owned(),
            "logs --filter info --for 1s".to_owned(),
            "logs --admin-socket m --for 10".to_owned(),
            "logs --admin-socket m --for soon".to_owned(),
            "logs --admin-socket m --for 10 s".to_owned(),
            "logs --admin-socket m --for -1s".to_owned(),
            "logs --admin-socket m --for 1.5s".to_owned(),
            "logs --admin-socket m --for 1d".to_owned(),
            "logs --admin-socket m --recent -1".to_owned(),
            "logs --admin-socket m --recent many".to_owned(),
            "logs --admin-socket m --filter".to_owned(),
            "logs --admin-socket m --listen [::]:1".to_owned(),
            "status --admin-socket m --for 10s".to_owned(),
            "links --admin-socket m --filter info".to_owned(),
            "dump --admin-socket m --recent 5".to_owned(),
            format!("{run} --filter info"),
        ];
        for line in bad {
            let failure = taken(&line).expect_err(&line);
            assert!(failure.to_string().ends_with(USAGE), "{line}: {failure}");
        }
        assert_eq!(parse(args("--help")), Ok(Command::Help));
        assert_eq!(parse(args("run -h")), Ok(Command::Help));
    }

    #[test]
    fn a_count_too_large_is_refused_as_too_large_and_a_word_as_no_number() {
        let mesh = "4d".repeat(16);
        let key = "ab".repeat(32);
        let issue =
            format!("issue --issuer-seed-file i --mesh {mesh} --node 1 --key {key} --ledger l");
        for (line, said) in [
            (
                "logs --admin-socket m --recent 4294967296".to_owned(),
                "--recent \"4294967296\" is more than 4294967295",
            ),
            (
                format!("{issue} --revision 18446744073709551616"),
                "--revision \"18446744073709551616\" is more than 18446744073709551615",
            ),
            (
                "logs --admin-socket m --recent many".to_owned(),
                "--recent \"many\" is not a number",
            ),
            (
                format!("{issue} --revision first"),
                "--revision \"first\" is not a number",
            ),
        ] {
            let failure = parse(args(&line)).expect_err(&line).to_string();
            assert!(failure.starts_with(said), "{line}: {failure}");
            assert!(failure.ends_with(USAGE), "{line}: {failure}");
        }
    }

    #[test]
    fn a_command_line_parse_refuses_is_refused_with_the_reason_of_its_first_fault_then_the_usage() {
        let issue = format!(
            "issue --issuer-seed-file /i --mesh {} --node 1 --key {} --ledger /l",
            "4d".repeat(16),
            "ab".repeat(32)
        );
        for (line, reason) in [
            (String::new(), "no command".to_owned()),
            ("start".to_owned(), "unknown command \"start\"".to_owned()),
            (
                "start --colour".to_owned(),
                "unknown argument \"--colour\"".to_owned(),
            ),
            (
                "keygen --out k --listen nowhere".to_owned(),
                "\"nowhere\" is not a socket address: invalid socket address syntax".to_owned(),
            ),
            (
                "keygen --out k --listen [::]:1".to_owned(),
                "keygen does not take --listen".to_owned(),
            ),
            (
                "status --config c --rotate".to_owned(),
                "status does not take --rotate".to_owned(),
            ),
            (
                "run --config c --out k".to_owned(),
                "run does not take --out".to_owned(),
            ),
            (
                "check-config --config c --node 1".to_owned(),
                "check-config does not take --node".to_owned(),
            ),
            (
                "public-key --seed-file s --socket m".to_owned(),
                "public-key does not take --socket".to_owned(),
            ),
            (
                format!("{issue} --dial [::]:1"),
                "issue does not take --dial".to_owned(),
            ),
            (
                "status --admin-socket a --admin-socket b".to_owned(),
                "--admin-socket is given twice".to_owned(),
            ),
            ("keygen --out".to_owned(), "--out needs a value".to_owned()),
            (
                "status".to_owned(),
                "status needs --admin-socket or --config".to_owned(),
            ),
            ("keygen".to_owned(), "--out is required".to_owned()),
            (
                "public-key".to_owned(),
                "--seed-file is required".to_owned(),
            ),
            (
                issue.replace("--ledger /l", ""),
                "--ledger is required".to_owned(),
            ),
            (
                "run --config c --log-format yaml".to_owned(),
                "--log-format is text or json, not \"yaml\"".to_owned(),
            ),
            (
                "run --config c --issuer abcd".to_owned(),
                "--issuer \"abcd\" is not 64 hex digits".to_owned(),
            ),
            (
                format!("{issue} --node 65536").replace("--node 1 ", ""),
                "--node \"65536\" is not a number from 0 to 65535".to_owned(),
            ),
            (
                format!("{issue} --revision x"),
                "--revision \"x\" is not a number".to_owned(),
            ),
        ] {
            assert_eq!(
                parse(args(&line)),
                Err(Failure::new(format!("{reason}\n\n{USAGE}"))),
                "{line}"
            );
        }
        assert_eq!(parse(args("start -h")), Ok(Command::Help));
        assert_eq!(parse(args("help")), Ok(Command::Help));
    }

    #[test]
    fn a_flag_that_takes_one_value_is_refused_when_given_twice() {
        let mesh = "4d".repeat(16);
        let key = "ab".repeat(32);
        let run = format!(
            "run --seed-file s --listen [::]:1 --socket m --admin-socket a --mesh {mesh} --issuer {key}"
        );
        for (line, flag) in [
            ("run --config a.toml --config b.toml".to_owned(), "--config"),
            (
                "check-config --config a.toml --config b.toml".to_owned(),
                "--config",
            ),
            (format!("{run} --seed-file t"), "--seed-file"),
            (format!("{run} --listen [::]:2"), "--listen"),
            (format!("{run} --socket n"), "--socket"),
            (format!("{run} --admin-socket b"), "--admin-socket"),
            (
                format!("{run} --socket-group a --socket-group b"),
                "--socket-group",
            ),
            (
                format!("{run} --admin-group a --admin-group b"),
                "--admin-group",
            ),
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
            (
                "status --admin-socket a --admin-socket b".to_owned(),
                "--admin-socket",
            ),
            (
                "logs --admin-socket a --for 1s --for 2s".to_owned(),
                "--for",
            ),
            (
                "logs --admin-socket a --filter info --filter warn".to_owned(),
                "--filter",
            ),
            ("links --admin-socket a --json --json".to_owned(), "--json"),
            (
                "dump --config a.toml --config b.toml".to_owned(),
                "--config",
            ),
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
        assert_eq!(taken.flags.dial.len(), 2);
        assert_eq!(taken.flags.members_files.len(), 2);
        assert_eq!(taken.flags.discover, Some(true));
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
                mesh: MESH,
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
}

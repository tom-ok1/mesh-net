//! The command line of both roles, parsed without touching the system.

use std::net::SocketAddr;
use std::path::PathBuf;

use coordination_node::MemberRecord;
use tracing::level_filters::LevelFilter;

use super::plan::Partition;

pub(crate) const USAGE: &str = "\
usage:
  ddil_netns [--local | --in-process] [--node PATH] [--report DIR] [--log LEVEL]
             [--scenario NAME]... [--profile NAME]... [--partition K/N] [--seed N]
             [--base-port N]
      Plays the scenarios of the netns run (docs/adr/0023) and judges them.
      default     Linux only, as root or with CAP_NET_ADMIN: one network namespace
                  per node, a veth pair per link, links shaped with tc netem.
      --local     any system: every node on 127.0.0.1, static dials along the links,
                  clear links only; a shaped profile is refused.
      --in-process  the in-process player of the tests, under a paused clock, to put
                  its verdicts beside the others (V2).
      --node      the ddil_node example (default: this program).
      --report    where transcripts, tables and node logs go, and on namespaces
                  each cell's link layer: the neighbour tables, qdiscs and counters
                  of every namespace (default: target/verify/ddil-netns).
      --log       the level of this repository's events in each node's log: off,
                  error, warn, info, debug or trace (default info). --in-process
                  writes no log.
      --scenario, --profile  play only these (repeatable); `--list` shows them.
      --partition  play only share K of N (1 <= K <= N) of the cells selected (a
                  cell is a scenario on a profile), dealt out in turn in the order
                  of the run: cell i, from 0, goes to share i mod N + 1. A share
                  that holds no cell exits with 2.
      --seed      the seed of every scenario (default 1).
      --base-port --local only: node i listens on base+i (default 47300).
  ddil_netns --list       the scenarios and profiles of the run
  ddil_netns --cleanup    removes the namespaces and processes a crashed run left
  ddil_netns node --index I --members RECORD,RECORD,... (--seed HEX | --seed-file PATH)
             --listen ADDR [--dial ADDR,...] [--no-discover] [--log LEVEL]
      One node: prints `ready id=… listen=…`, then reads `clock MS` and one
      command a line on stdin, and writes one record a line on stdout. Its log
      on stderr is one event a line, stamped with the time of the run: this
      repository's from LEVEL up (default info), quinn's from warn up.
exit codes: 0 every verdict as expected, 1 a verdict differs, 2 usage,
  3 not Linux (use --local), 4 this system cannot make namespaces or shape links,
  5 a scenario could not be played, 6 a node failed, 130 interrupted";

/// What the program was asked to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Mode {
    Help,
    List,
    Cleanup,
    Play(Options),
    Node(NodeArgs),
}

/// Who plays the scenarios.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Backend {
    Netns,
    Local,
    InProcess,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Options {
    pub(crate) backend: Backend,
    /// The node program; `None` for this program.
    pub(crate) node: Option<PathBuf>,
    pub(crate) report: PathBuf,
    /// Only these scenarios, when not empty.
    pub(crate) scenarios: Vec<String>,
    /// Only these profiles, when not empty.
    pub(crate) profiles: Vec<String>,
    /// Only this share of the cells the filters select, when given.
    pub(crate) partition: Option<Partition>,
    pub(crate) seed: u64,
    pub(crate) base_port: u16,
    /// The level every node process logs this repository's events from.
    pub(crate) log: LevelFilter,
}

/// Where a node's key seed comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Seed {
    Hex(String),
    File(PathBuf),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NodeArgs {
    /// The node's index in the scenario.
    pub(crate) index: usize,
    /// Every node's member record, by index, in hex (docs/adr/0044).
    pub(crate) members: Vec<MemberRecord>,
    pub(crate) seed: Seed,
    pub(crate) listen: SocketAddr,
    pub(crate) dial: Vec<SocketAddr>,
    pub(crate) discover: bool,
    /// The level the process logs this repository's events from, on stderr.
    pub(crate) log: LevelFilter,
}

/// The default directory of the reports, under the target directory.
pub(crate) const DEFAULT_REPORT: &str = "target/verify/ddil-netns";
const DEFAULT_BASE_PORT: u16 = 47_300;
const DEFAULT_LOG: LevelFilter = LevelFilter::INFO;

pub(crate) fn parse(args: impl IntoIterator<Item = String>) -> Result<Mode, String> {
    let mut args = args.into_iter().peekable();
    if args.peek().map(String::as_str) == Some("node") {
        args.next();
        return node(args).map(Mode::Node);
    }
    let mut options = Options {
        backend: Backend::Netns,
        node: None,
        report: PathBuf::from(DEFAULT_REPORT),
        scenarios: Vec::new(),
        profiles: Vec::new(),
        partition: None,
        seed: 1,
        base_port: DEFAULT_BASE_PORT,
        log: DEFAULT_LOG,
    };
    let mut mode = None;
    while let Some(arg) = args.next() {
        let mut value = || args.next().ok_or_else(|| format!("`{arg}` needs a value"));
        match arg.as_str() {
            "-h" | "--help" => mode = Some(Mode::Help),
            "--list" => mode = Some(Mode::List),
            "--cleanup" => mode = Some(Mode::Cleanup),
            "--local" => options.backend = Backend::Local,
            "--in-process" => options.backend = Backend::InProcess,
            "--node" => options.node = Some(PathBuf::from(value()?)),
            "--report" => options.report = PathBuf::from(value()?),
            "--scenario" => options.scenarios.push(value()?),
            "--profile" => options.profiles.push(value()?),
            "--partition" => options.partition = Some(partition(&value()?)?),
            "--seed" => options.seed = number(&arg, &value()?)?,
            "--base-port" => options.base_port = number(&arg, &value()?)?,
            "--log" => options.log = level(&value()?)?,
            other => return Err(format!("unknown argument `{other}`")),
        }
    }
    Ok(mode.unwrap_or(Mode::Play(options)))
}

fn node(mut args: impl Iterator<Item = String>) -> Result<NodeArgs, String> {
    let (mut index, mut members, mut seed, mut listen) = (None, None, None, None);
    let (mut dial, mut discover, mut log) = (Vec::new(), true, DEFAULT_LOG);
    while let Some(arg) = args.next() {
        let mut value = || args.next().ok_or_else(|| format!("`{arg}` needs a value"));
        match arg.as_str() {
            "--index" => index = Some(number(&arg, &value()?)?),
            "--members" => {
                members = Some(
                    value()?
                        .split(',')
                        .map(record)
                        .collect::<Result<Vec<_>, _>>()?,
                );
            }
            "--seed" => seed = Some(Seed::Hex(value()?)),
            "--seed-file" => seed = Some(Seed::File(PathBuf::from(value()?))),
            "--listen" => listen = Some(address(&value()?)?),
            "--dial" => {
                dial = value()?
                    .split(',')
                    .filter(|a| !a.is_empty())
                    .map(address)
                    .collect::<Result<_, _>>()?;
            }
            "--no-discover" => discover = false,
            "--log" => log = level(&value()?)?,
            other => return Err(format!("unknown node argument `{other}`")),
        }
    }
    let index: usize = index.ok_or("a node needs `--index`")?;
    let members: Vec<MemberRecord> = members.ok_or("a node needs `--members`")?;
    if index >= members.len() {
        return Err(format!(
            "`--index {index}` is not one of the {} nodes",
            members.len()
        ));
    }
    Ok(NodeArgs {
        index,
        members,
        seed: seed.ok_or("a node needs `--seed` or `--seed-file`")?,
        listen: listen.ok_or("a node needs `--listen`")?,
        dial,
        discover,
        log,
    })
}

fn number<T: std::str::FromStr>(arg: &str, text: &str) -> Result<T, String> {
    text.parse()
        .map_err(|_| format!("`{arg} {text}`: not a number in range"))
}

fn partition(text: &str) -> Result<Partition, String> {
    text.split_once('/')
        .and_then(|(k, n)| Partition::new(k.parse().ok()?, n.parse().ok()?))
        .ok_or_else(|| format!("`--partition {text}`: K/N with 1 <= K <= N"))
}

fn level(text: &str) -> Result<LevelFilter, String> {
    text.parse()
        .map_err(|_| format!("`--log {text}`: off, error, warn, info, debug or trace"))
}

fn address(text: &str) -> Result<SocketAddr, String> {
    text.parse()
        .map_err(|_| format!("`{text}` is not an address such as [::]:7300"))
}

/// 32 bytes from 64 hex digits.
pub(crate) fn bytes32(text: &str) -> Result<[u8; 32], String> {
    let text = text.trim();
    let bad = || format!("`{text}` is not 64 hex digits");
    if text.len() != 64 || !text.is_ascii() {
        return Err(bad());
    }
    let mut bytes = [0; 32];
    for (byte, pair) in bytes.iter_mut().zip(text.as_bytes().chunks(2)) {
        let pair = std::str::from_utf8(pair).map_err(|_| bad())?;
        *byte = u8::from_str_radix(pair, 16).map_err(|_| bad())?;
    }
    Ok(bytes)
}

fn record(text: &str) -> Result<MemberRecord, String> {
    text.parse()
        .map_err(|e| format!("`{text}` is not a member record: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(line: &str) -> Vec<String> {
        line.split_whitespace().map(str::to_owned).collect()
    }

    #[test]
    fn the_harness_defaults_to_namespaces_and_takes_filters() {
        let Ok(Mode::Play(options)) = parse(words(
            "--node x/ddil_node --report r --scenario restart --profile clear --seed 9 --log trace",
        )) else {
            panic!("not a play");
        };
        assert_eq!(options.backend, Backend::Netns);
        assert_eq!(options.node, Some(PathBuf::from("x/ddil_node")));
        assert_eq!(options.report, PathBuf::from("r"));
        assert_eq!(options.scenarios, ["restart"]);
        assert_eq!(options.profiles, ["clear"]);
        assert_eq!(options.seed, 9);
        assert_eq!(options.base_port, DEFAULT_BASE_PORT);
        assert_eq!(options.log, LevelFilter::TRACE);
        let Ok(Mode::Play(local)) = parse(words("--local --base-port 5000")) else {
            panic!("not a play");
        };
        assert_eq!((local.backend, local.base_port), (Backend::Local, 5000));
        assert_eq!(local.log, LevelFilter::INFO);
        assert_eq!(parse(words("--cleanup")), Ok(Mode::Cleanup));
        assert_eq!(parse(words("--local --help")), Ok(Mode::Help));
        assert!(parse(words("--seed")).is_err());
        assert!(parse(words("--seed x")).is_err());
        assert!(parse(words("--bogus")).is_err());
        assert!(parse(words("--log loud")).is_err());
    }

    #[test]
    fn a_share_is_k_of_n_from_one_and_without_one_every_cell_plays() {
        let Ok(Mode::Play(share)) = parse(words("--local --profile clear --partition 2/4")) else {
            panic!("not a play");
        };
        assert_eq!(share.partition, Partition::new(2, 4));
        assert_eq!(share.profiles, ["clear"]);
        let Ok(Mode::Play(whole)) = parse(words("--local")) else {
            panic!("not a play");
        };
        assert_eq!(whole.partition, None);
        for bad in ["0/4", "5/4", "1/0", "4", "a/b", "1/2/3", "", "-1/4", "1 /4"] {
            let refused = parse(["--partition".to_owned(), bad.to_owned()]);
            assert!(
                matches!(&refused, Err(why) if why.contains("--partition") && why.contains("K/N")),
                "{bad}: {refused:?}"
            );
        }
        assert!(parse(words("--partition")).is_err());
    }

    #[test]
    fn a_node_needs_its_index_among_the_members_a_seed_and_an_address() {
        let records = super::super::player::members(&[[0xab; 32], [0x0c; 32]]).unwrap();
        let (a, b) = (records[0].to_string(), records[1].to_string());
        let line = format!(
            "node --index 1 --members {a},{b} --seed {a} --listen [::]:7300 --dial 127.0.0.1:1,127.0.0.1:2 --no-discover --log debug"
        );
        let Ok(Mode::Node(node)) = parse(words(&line)) else {
            panic!("not a node");
        };
        assert_eq!(node.index, 1);
        assert_eq!(node.members, records);
        assert_eq!(node.seed, Seed::Hex(a.clone()));
        assert_eq!(node.listen, "[::]:7300".parse().unwrap());
        assert_eq!(node.dial.len(), 2);
        assert!(!node.discover);
        assert_eq!(node.log, LevelFilter::DEBUG);
        let file = parse(words(&format!(
            "node --index 0 --members {a} --seed-file k --listen 127.0.0.1:0"
        )));
        assert!(matches!(
            file,
            Ok(Mode::Node(NodeArgs {
                seed: Seed::File(_),
                discover: true,
                log: LevelFilter::INFO,
                ..
            }))
        ));
        assert!(
            parse(words(&format!(
                "node --index 2 --members {a},{b} --seed {a} --listen [::]:1"
            )))
            .is_err()
        );
        assert!(
            parse(words(&format!(
                "node --index 0 --members {a} --listen [::]:1"
            )))
            .is_err()
        );
        assert!(
            parse(words(
                "node --index 0 --members abc --seed x --listen [::]:1"
            ))
            .is_err()
        );
        assert!(
            parse(words(&format!(
                "node --index 0 --nodes {a} --seed {a} --listen [::]:1"
            )))
            .is_err()
        );
    }

    #[test]
    fn hex_is_64_digits() {
        assert_eq!(bytes32(&"0f".repeat(32)), Ok([0x0f; 32]));
        assert!(bytes32(&"0f".repeat(31)).is_err());
        assert!(bytes32(&"zz".repeat(32)).is_err());
        assert!(bytes32(&"é".repeat(32)).is_err());
    }
}

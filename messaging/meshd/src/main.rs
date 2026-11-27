//! Node daemon: a thin command-line wrapper over messaging-node, which composes the node.
//!
//! ```text
//! meshd id <seed-file>
//! meshd run --seed-file <path> --trust <id>[,<id>...] [--port <port>]
//!           [--interface <name>]... [--beacon-port <port>] [--max-neighbors <n>]
//!           [--dial <ip:port>]... [--no-discovery]
//! ```
//!
//! meshd listens for QUIC on `[::]:--port` (7300, dual-stack). By default it announces
//! itself by IPv6 link-local multicast (`ff02::114`, UDP `--beacon-port` 7700) on every
//! non-loopback interface, or on each `--interface` named (loopback included), follows
//! interfaces as they come and go, and links to the trusted neighbours it hears there,
//! first come first served up to `--max-neighbors` (10); the rest are reached through
//! relays (docs/adr/0007). A link beyond the limit is refused and logged. `--dial` adds
//! static links, for peers discovery cannot reach; they are never refused.
//!
//! A seed file holds 64 hex characters (32 random bytes), for example from
//! `head -c 32 /dev/urandom | xxd -p -c 64`. While running, meshd reads commands from
//! stdin (`send <node-id> <text>`, `publish <topic> <text>`, `subscribe <pattern>`,
//! `unsubscribe <pattern>`, `status`) and writes events to stdout (`deliver <src> <text>`,
//! `deliver <src> topic=<topic> <text>`, `status ...`, `error ...`). A topic is 1 to 64
//! bytes; a pattern ending in `**` is a prefix (`drone**`), any other is exact. A publish
//! reaches the nodes that subscribe to its topic, along the delivery tree
//! (docs/adr/0013); one nobody subscribes to is sent nowhere and counted in `status` as
//! `unheard`.

use std::io::Write;
use std::net::{Ipv6Addr, SocketAddr};
use std::path::Path;

use messaging_node::{
    DEFAULT_BEACON_PORT, Deliveries, Delivery, Discovery, InterfaceSelection, MessagingHandle,
    NodeConfig, NodeId, Notices, Pattern, Status, Topic, node_id,
};
use tokio::io::{AsyncBufReadExt, BufReader};

type Error = Box<dyn std::error::Error>;

#[derive(Debug, Default)]
struct RunArgs {
    seed_file: Option<String>,
    port: Option<u16>,
    trust: Vec<NodeId>,
    dial: Vec<SocketAddr>,
    interfaces: Vec<String>,
    beacon_port: Option<u16>,
    max_neighbors: Option<usize>,
    no_discovery: bool,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.split_first() {
        Some((command, rest)) if command == "id" => {
            let path = rest.first().ok_or("usage: meshd id <seed-file>")?;
            emit(&format!("{}", node_id(read_seed(Path::new(path))?)))
        }
        Some((command, rest)) if command == "run" => run(parse_run(rest)?).await,
        _ => Err("usage: meshd id <seed-file> | meshd run --seed-file <path> --trust <ids> [--port <port>] [--interface <name>]... [--beacon-port <port>] [--max-neighbors <n>] [--dial <addr>]... [--no-discovery]".into()),
    }
}

fn parse_run(args: &[String]) -> Result<RunArgs, Error> {
    let mut out = RunArgs::default();
    let mut it = args.iter();
    while let Some(flag) = it.next() {
        if flag == "--no-discovery" {
            out.no_discovery = true;
            continue;
        }
        let value = it.next().ok_or_else(|| format!("{flag} needs a value"))?;
        match flag.as_str() {
            "--seed-file" => out.seed_file = Some(value.clone()),
            "--port" => out.port = Some(value.parse()?),
            "--dial" => out.dial.push(value.parse()?),
            "--interface" => out.interfaces.push(value.clone()),
            "--beacon-port" => out.beacon_port = Some(value.parse()?),
            "--max-neighbors" => out.max_neighbors = Some(value.parse()?),
            "--trust" => {
                for id in value.split(',').filter(|s| !s.is_empty()) {
                    out.trust.push(NodeId::from_bytes(parse_hex32(id)?));
                }
            }
            other => return Err(format!("unknown flag {other}").into()),
        }
    }
    Ok(out)
}

async fn run(args: RunArgs) -> Result<(), Error> {
    let seed = read_seed(Path::new(&args.seed_file.ok_or("--seed-file is required")?))?;
    let listen = SocketAddr::from((Ipv6Addr::UNSPECIFIED, args.port.unwrap_or(DEFAULT_PORT)));
    let mut config = NodeConfig::new(seed, listen, args.trust);
    config.dial = args.dial;
    if let Some(max) = args.max_neighbors {
        config.neighbours.max_neighbors = max;
    }
    let beacon_port = args.beacon_port.unwrap_or(DEFAULT_BEACON_PORT);
    let interfaces = if args.interfaces.is_empty() {
        InterfaceSelection::All
    } else {
        InterfaceSelection::Named(args.interfaces.clone())
    };
    config.discovery = if args.no_discovery {
        Discovery::Off
    } else {
        Discovery::LinkLocal {
            interfaces,
            port: beacon_port,
        }
    };
    let node = messaging_node::start(config)?;
    let me = node.node_id;
    let local = node.local_addr;
    if args.no_discovery {
        emit(&format!("ready {me} {local}"))?;
    } else {
        let on = if args.interfaces.is_empty() {
            "all".to_owned()
        } else {
            args.interfaces.join(",")
        };
        emit(&format!(
            "ready {me} {local} interfaces={on} beacon-port={beacon_port}"
        ))?;
    }
    tokio::select! {
        result = node.runner.run() => result.map_err(Error::from),
        result = console(node.handle, node.deliveries, node.notices) => result,
    }
}

const DEFAULT_PORT: u16 = 7_300;

async fn console(
    handle: MessagingHandle,
    mut deliveries: Deliveries,
    mut notices: Notices,
) -> Result<(), Error> {
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    loop {
        tokio::select! {
            line = lines.next_line() => match line? {
                None => return Ok(()),
                Some(line) => {
                    let reply = command(&handle, line.trim()).await;
                    emit(&reply.unwrap_or_else(|e| format!("error {e}")))?;
                }
            },
            delivery = deliveries.next() => match delivery {
                None => return Ok(()),
                Some(d) => emit(&describe_delivery(&d))?,
            },
            Some(notice) = notices.next() => emit(&notice.to_string())?,
        }
    }
}

fn describe_delivery(d: &Delivery) -> String {
    let text = String::from_utf8_lossy(&d.payload);
    let node = d.from.claimed();
    match d.from.topic() {
        Some(topic) => format!("deliver {node} topic={topic} {text}"),
        None => format!("deliver {node} {text}"),
    }
}

async fn command(handle: &MessagingHandle, line: &str) -> Result<String, Error> {
    let mut parts = line.splitn(3, ' ');
    match (parts.next(), parts.next(), parts.next()) {
        (Some("send"), Some(dst), Some(text)) => {
            let dst = NodeId::from_bytes(parse_hex32(dst)?);
            handle.send(dst, text.as_bytes().to_vec()).await?;
            Ok(format!("sent {dst}"))
        }
        (Some("publish"), Some(topic), Some(text)) => {
            let topic = Topic::new(topic.as_bytes())?;
            let reply = format!("published topic={topic}");
            handle.publish(topic, text.as_bytes().to_vec()).await?;
            Ok(reply)
        }
        (Some("subscribe"), Some(pattern), None) => {
            let pattern: Pattern = pattern.parse()?;
            handle.subscribe(pattern.clone()).await?;
            Ok(format!("subscribed {pattern}"))
        }
        (Some("unsubscribe"), Some(pattern), None) => {
            let pattern: Pattern = pattern.parse()?;
            handle.unsubscribe(pattern.clone()).await?;
            Ok(format!("unsubscribed {pattern}"))
        }
        (Some("status"), None, None) => Ok(describe(&handle.status().await?)),
        _ => Err("commands: send <node-id> <text> | publish <topic> <text> | subscribe <pattern> | unsubscribe <pattern> | status".into()),
    }
}

fn describe(status: &Status) -> String {
    let list = |ids: &[NodeId]| {
        ids.iter()
            .map(|id| short(*id))
            .collect::<Vec<_>>()
            .join(",")
    };
    format!(
        "status {} adjacent=[{}] reachable=[{}] known={} discovered=[{}] refused={} subscriptions={} unheard={} publishes_dropped={} deliveries_dropped={}",
        short(status.node_id),
        list(&status.adjacent),
        list(&status.reachable),
        status.known.len(),
        list(&status.discovered),
        status.links_refused,
        status.subscriptions,
        status.publishes_without_subscriber,
        status.publishes_dropped,
        status.deliveries_dropped
    )
}

fn short(id: NodeId) -> String {
    id.to_string().chars().take(8).collect()
}

fn emit(line: &str) -> Result<(), Error> {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{line}")?;
    out.flush()?;
    Ok(())
}

fn read_seed(path: &Path) -> Result<[u8; 32], Error> {
    let text = std::fs::read_to_string(path)?;
    parse_hex32(text.trim())
}

fn parse_hex32(hex: &str) -> Result<[u8; 32], Error> {
    let mut out = [0u8; 32];
    if hex.len() != 64 {
        return Err(format!("expected 64 hex characters, got {}", hex.len()).into());
    }
    for (i, byte) in out.iter_mut().enumerate() {
        let pair = hex.get(2 * i..2 * i + 2).ok_or("invalid hex")?;
        *byte = u8::from_str_radix(pair, 16)?;
    }
    Ok(out)
}

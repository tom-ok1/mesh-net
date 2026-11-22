//! Node daemon. The composition root: the only place that picks a concrete link.
//!
//! ```text
//! meshd id <seed-file>
//! meshd run --seed-file <path> --listen <ip:port> --trust <id>[,<id>...]
//!           [--dial <ip:port>]... [--group <ip:port> | --no-discovery]
//! ```
//!
//! By default meshd announces `--listen` to the L2 segment by UDP multicast on
//! `--group` (239.255.77.1:7700) and links to the trusted nodes it finds there
//! (docs/adr/0004); `--listen` must then be a concrete IPv4 address. `--dial` adds
//! static links, for peers discovery cannot reach.
//!
//! A seed file holds 64 hex characters (32 random bytes), for example from
//! `head -c 32 /dev/urandom | xxd -p -c 64`. While running, meshd reads commands from
//! stdin (`send <node-id> <text>`, `publish <topic> <text>`, `status`) and writes events
//! to stdout (`deliver <src> <text>`, `deliver <src> topic=<topic> <text>`, `status ...`,
//! `error ...`). A publish reaches every node with a path from this one (docs/adr/0005).

use std::io::Write;
use std::net::SocketAddr;
use std::path::Path;

use mesh_identity::{NodeKey, TrustedKeys};
use std::net::SocketAddrV4;

use mesh_link::Beacon;
use mesh_link_quinn::{DEFAULT_GROUP, MulticastBeacon, QuinnTransport};
use mesh_proto::{Config, Discovery, DiscoveryConfig, Node, Time};
use mesh_runtime::{
    Addressed, Deliveries, Delivery, MeshHandle, Runtime, RuntimeConfig, Status, Topic,
    wall_clock_ms,
};
use mesh_wire::{AddrList, NodeId};
use tokio::io::{AsyncBufReadExt, BufReader};

type Error = Box<dyn std::error::Error>;

#[derive(Debug, Default)]
struct RunArgs {
    seed_file: Option<String>,
    listen: Option<SocketAddr>,
    trust: Vec<NodeId>,
    dial: Vec<SocketAddr>,
    group: Option<SocketAddrV4>,
    no_discovery: bool,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.split_first() {
        Some((command, rest)) if command == "id" => {
            let path = rest.first().ok_or("usage: meshd id <seed-file>")?;
            let id = NodeKey::from_seed(read_seed(Path::new(path))?).node_id();
            emit(&format!("{id}"))
        }
        Some((command, rest)) if command == "run" => run(parse_run(rest)?).await,
        _ => Err("usage: meshd id <seed-file> | meshd run --seed-file <path> --listen <addr> --trust <ids> [--dial <addr>]... [--group <addr> | --no-discovery]".into()),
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
            "--listen" => out.listen = Some(value.parse()?),
            "--dial" => out.dial.push(value.parse()?),
            "--group" => out.group = Some(value.parse()?),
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
    let listen = args.listen.ok_or("--listen is required")?;
    let key = NodeKey::from_seed(seed);
    let me = key.node_id();
    let trusted = TrustedKeys::new(args.trust.iter().copied().chain([me]))?;
    let transport = QuinnTransport::bind(listen, seed, &trusted)?;
    let started = wall_clock_ms();
    let node = Node::new(key, trusted.clone(), Config::default(), started, Time::ZERO)?;
    if args.no_discovery {
        let (runtime, handle, deliveries) =
            Runtime::new(node, transport, args.dial, RuntimeConfig::default());
        emit(&format!("ready {me} {listen}"))?;
        return tokio::select! {
            result = runtime.run() => result.map_err(Error::from),
            result = console(handle, deliveries) => result,
        };
    }
    let group = args.group.unwrap_or(DEFAULT_GROUP);
    let beacon = MulticastBeacon::join(group, listen)?;
    let discovery = Discovery::new(
        NodeKey::from_seed(seed),
        trusted,
        DiscoveryConfig::default(),
        AddrList::new(beacon.local_addrs())?,
        started,
        started ^ u64::from_be_bytes(*me.as_bytes().first_chunk().unwrap_or(&[0; 8])),
        Time::ZERO,
    )?;
    let (runtime, handle, deliveries) = Runtime::with_discovery(
        node,
        transport,
        args.dial,
        discovery,
        beacon,
        RuntimeConfig::default(),
    );
    emit(&format!("ready {me} {listen} group={group}"))?;
    tokio::select! {
        result = runtime.run() => result.map_err(Error::from),
        result = console(handle, deliveries) => result,
    }
}

async fn console(handle: MeshHandle, mut deliveries: Deliveries) -> Result<(), Error> {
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
        }
    }
}

fn describe_delivery(d: &Delivery) -> String {
    let text = String::from_utf8_lossy(&d.payload);
    match d.to {
        Addressed::Topic(topic) => format!("deliver {} topic={} {text}", d.src, topic.as_raw()),
        _ => format!("deliver {} {text}", d.src),
    }
}

async fn command(handle: &MeshHandle, line: &str) -> Result<String, Error> {
    let mut parts = line.splitn(3, ' ');
    match (parts.next(), parts.next(), parts.next()) {
        (Some("send"), Some(dst), Some(text)) => {
            let dst = NodeId::from_bytes(parse_hex32(dst)?);
            handle.send(dst, text.as_bytes().to_vec()).await?;
            Ok(format!("sent {dst}"))
        }
        (Some("publish"), Some(topic), Some(text)) => {
            let topic = Topic::from_raw(topic.parse()?);
            handle.publish(topic, text.as_bytes().to_vec()).await?;
            Ok(format!("published topic={}", topic.as_raw()))
        }
        (Some("status"), None, None) => Ok(describe(&handle.status().await?)),
        _ => Err("commands: send <node-id> <text> | publish <topic> <text> | status".into()),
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
        "status {} adjacent=[{}] reachable=[{}] known={} discovered=[{}] floods_dropped={} deliveries_dropped={}",
        short(status.node_id),
        list(&status.adjacent),
        list(&status.reachable),
        status.known.len(),
        list(&status.discovered),
        status.floods_dropped,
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

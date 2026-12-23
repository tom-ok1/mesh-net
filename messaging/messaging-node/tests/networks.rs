//! Nodes on two networks at once. The first tests give each node a host that is made
//! up: its interfaces hold addresses of loopback, and a socket on one is a plain socket
//! on its address. The ignored one runs the real thing, link-local multicast and
//! sockets bound to devices, over two veth pairs in a network namespace it may change,
//! as `cargo xtask link-local` gives each test binary: Linux only.

mod common;

use std::collections::BTreeSet;
use std::io;
use std::net::{SocketAddr, UdpSocket};
use std::process::Command;
use std::sync::{Arc, Mutex, PoisonError};

use common::{MESH, TestResult, issuer, records};
use messaging_node::{
    Attached, Attachment, AttachmentId, BeaconEvent, Cost, DEFAULT_BEACON_PORT, Discovery, Host,
    Interface, InterfaceAddress, LinkBeacon, LinkError, LinkErrorKind, ListedNetwork, MeshConfig,
    NetworkName, Networks, NodeId, QuicConfig, Seed, ThisHost, addresses, discovered, link_local,
    no_beacon, start,
};
use model_testkit::capture::Capture;
use model_testkit::running::Running;

const SEEDS: [[u8; 32]; 3] = [[61; 32], [62; 32], [63; 32]];
const IDS: [NodeId; 3] = [
    NodeId::from_raw(1),
    NodeId::from_raw(2),
    NodeId::from_raw(3),
];
const WAIT_MS: u64 = 10_000;

/// A host with `wlan0` at 127.0.0.1 and `wwan0` at `::1`, both flagged loopback, since
/// only there other nodes dial such addresses. The one `down` names is not there yet.
#[derive(Clone, Default)]
struct TwoInterfaces {
    down: Arc<Mutex<Option<&'static str>>>,
}

impl Host for TwoInterfaces {
    fn interfaces(&self) -> io::Result<Vec<Interface>> {
        let interface = |index, name: &str, ip: [u8; 4], v6: bool| Interface {
            index,
            name: name.to_owned(),
            loopback: true,
            multicast: true,
            addresses: vec![InterfaceAddress {
                ip: if v6 {
                    std::net::Ipv6Addr::LOCALHOST.into()
                } else {
                    ip.into()
                },
                prefix: 32,
            }],
        };
        let down = *self.down.lock().map_err(|_| io::ErrorKind::Other)?;
        Ok([
            interface(3, "wlan0", [127, 0, 0, 1], false),
            interface(5, "wwan0", [0; 4], true),
        ]
        .into_iter()
        .filter(|interface| down != Some(interface.name.as_str()))
        .collect())
    }

    fn binds(&self, on: &Attachment, listen: SocketAddr) -> Vec<SocketAddr> {
        addresses(on, listen)
    }

    fn bind(&self, _on: &Attachment, addr: SocketAddr) -> io::Result<UdpSocket> {
        UdpSocket::bind(addr)
    }
}

fn network(name: &str, interface: &str) -> TestResult<ListedNetwork> {
    let mut network = ListedNetwork::new(NetworkName::new(name)?);
    network.interfaces = vec![interface.parse()?];
    Ok(network)
}

fn seed(network: &ListedNetwork, addr: SocketAddr) -> Seed {
    let network = network.name;
    Seed { network, addr }
}

/// Discovers each network as `choices` says, and one it does not name not at all.
fn each<const N: usize>(choices: [(&str, Discovery); N]) -> impl Fn(NetworkName) -> Discovery {
    move |network| {
        let named = choices.iter().find(|(name, _)| *name == network.as_str());
        named.map_or(Discovery::None, |(_, how)| how.clone())
    }
}

fn config(node: usize) -> MeshConfig {
    let members: Vec<_> = IDS.into_iter().zip(SEEDS).collect();
    let seed = SEEDS.get(node).copied().unwrap_or_default();
    let mut config = MeshConfig::new(seed, MESH, issuer(), records(&members));
    config.neighbours.announce_interval_ms = 1_000;
    config.neighbours.select_hold_ms = 100;
    config.runtime.interface_poll_ms = 100;
    config
}

/// A free port of both 127.0.0.1 and `::1`.
fn free_port() -> io::Result<u16> {
    Ok(UdpSocket::bind("[::]:0")?.local_addr()?.port())
}

/// The networks node `node` of `running` has links on.
fn on(running: &Running, node: usize) -> BTreeSet<String> {
    let links = running.nodes.get(node).map(|node| node.links());
    links
        .iter()
        .flatten()
        .filter(|link| link.two_way)
        .map(|link| link.network.to_string())
        .collect()
}

async fn linked_on(running: &mut Running, names: &[&str]) -> TestResult {
    let both: BTreeSet<String> = names.iter().map(|&name| name.to_owned()).collect();
    for _ in 0..WAIT_MS / 100 {
        if on(running, 0) == both && on(running, 1) == both {
            return Ok(());
        }
        running.advance(100).await?;
    }
    let links: Vec<_> = running.nodes.iter().map(|node| node.links()).collect();
    Err(format!("not linked on {both:?}: {links:?}").into())
}

/// The seeds are one list, the same on both nodes, as in the file of a fleet: each node
/// dials the other's and its own. The interface of the cheaper network comes up while the
/// nodes are linked on the other, and takes over what they send.
#[tokio::test]
async fn nodes_link_on_each_network_they_share_from_one_list_and_send_over_the_cheaper()
-> TestResult {
    for (radio_cost, wan_cost, late, first, carries) in [
        (10, 50, "wlan0", "wan", "radio"),
        (50, 10, "wwan0", "radio", "wan"),
    ] {
        let host = TwoInterfaces {
            down: Arc::new(Mutex::new(Some(late))),
        };
        let mut running = Running::default();
        let ports = [free_port()?, free_port()?];
        for (node, port) in ports.into_iter().enumerate() {
            let mut radio = network("radio", "wlan0")?;
            radio.cost = Cost::new(radio_cost)?;
            let mut wan = network("wan", "wwan0")?;
            wan.cost = Cost::new(wan_cost)?;
            let mut seeds = Vec::new();
            for port in ports {
                seeds.push(seed(&radio, SocketAddr::from(([127, 0, 0, 1], port))));
                seeds.push(seed(&wan, (std::net::Ipv6Addr::LOCALHOST, port).into()));
            }
            let mut quic = QuicConfig::new(format!("[::]:{port}").parse()?);
            quic.networks = Networks::Listed(vec![radio, wan]);
            let link = quic.on(host.clone());
            running.start(start(&config(node), link, seeds, no_beacon)?.node);
        }
        linked_on(&mut running, &[first]).await?;
        for node in 0..2 {
            assert!(routed_over(&mut running, node, first).await?, "{first}");
        }
        *host.down.lock().map_err(|_| "poisoned")? = None;
        linked_on(&mut running, &["radio", "wan"]).await?;
        for node in 0..2 {
            assert!(
                routed_over(&mut running, node, carries).await?,
                "node {node} does not send over {carries}, at costs {radio_cost} and {wan_cost}"
            );
        }
    }
    Ok(())
}

/// Whether the only route of node `node` takes a link on `network` within the wait.
async fn routed_over(running: &mut Running, node: usize, network: &str) -> TestResult<bool> {
    for _ in 0..WAIT_MS / 100 {
        let at = running.nodes.get(node).ok_or("no such node")?;
        let routes = at.routes();
        let over = at
            .links()
            .into_iter()
            .find(|link| routes.first().is_some_and(|route| route.link == link.link));
        if over.is_some_and(|link| link.network.as_str() == network) {
            return Ok(true);
        }
        running.advance(100).await?;
    }
    Ok(false)
}

/// Tells whom to find once, and drops what it is given to send.
struct Told(Mutex<Option<BeaconEvent>>);

impl LinkBeacon for Told {
    type Addr = SocketAddr;

    fn decode_addr(&self, _attachment: AttachmentId, bytes: &[u8]) -> Option<SocketAddr> {
        std::str::from_utf8(bytes).ok()?.parse().ok()
    }

    async fn send(&self, _attachment: AttachmentId, _datagram: Vec<u8>) -> Result<(), LinkError> {
        Ok(())
    }

    async fn rescan(&self) -> Result<(), LinkError> {
        Ok(())
    }

    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        let told = self.0.lock().ok().and_then(|mut told| told.take());
        match told {
            Some(event) => Ok(event),
            None => std::future::pending().await,
        }
    }
}

/// A beacon of the embedder's own finds a peer on one network; the other network keeps
/// its seeds. What the beacon found is linked on its network, whatever number it gave.
#[tokio::test]
async fn an_embedder_discovers_one_network_its_own_way_and_the_other_keeps_its_own() -> TestResult {
    let found = Arc::new(Mutex::new(None));
    let mut running = Running::default();
    let port = free_port()?;

    let wan = network("wan", "wwan0")?;
    let mut quic = QuicConfig::new(format!("[::]:{port}").parse()?);
    quic.networks = Networks::Listed(vec![wan.clone()]);
    let link = quic.on(TwoInterfaces::default());
    running.start(start(&config(2), link, Vec::new(), no_beacon)?.node);

    let radio = network("radio", "wlan0")?;
    let here = Arc::clone(&found);
    let on_radio = Discovery::custom(move |on: &Attached| {
        *here.lock().map_err(|_| "poisoned")? = on.addrs.first().copied();
        Ok::<_, &str>(Told(Mutex::new(None)))
    });
    let mut quic = QuicConfig::new("[::]:0".parse()?);
    quic.networks = Networks::Listed(vec![radio.clone()]);
    let link = quic.on(TwoInterfaces::default());
    let beacon = discovered(each([("radio", on_radio)]));
    running.start(start(&config(1), link, Vec::new(), beacon)?.node);

    let on_radio = Discovery::custom(move |_: &Attached| {
        let there = found.lock().map_err(|_| "poisoned")?.ok_or("not started")?;
        Ok::<_, &str>(Told(Mutex::new(Some(BeaconEvent::PeerFound {
            attachment: AttachmentId::from_raw(99),
            peer: NodeId::from_raw(2),
            addrs: vec![there.to_string().into_bytes()],
        }))))
    });
    let seeds = vec![seed(&wan, (std::net::Ipv6Addr::LOCALHOST, port).into())];
    let mut quic = QuicConfig::new("[::]:0".parse()?);
    quic.networks = Networks::Listed(vec![radio, wan]);
    let link = quic.on(TwoInterfaces::default());
    let beacon = discovered(each([("radio", on_radio)]));
    running.start(start(&config(0), link, seeds, beacon)?.node);

    let expected: BTreeSet<_> = [("radio", 2), ("wan", 3)]
        .map(|(network, peer)| (network.to_owned(), NodeId::from_raw(peer)))
        .into();
    let mut links = BTreeSet::new();
    for _ in 0..WAIT_MS / 100 {
        links = running
            .nodes
            .last()
            .ok_or("no node")?
            .links()
            .iter()
            .map(|link| (link.network.to_string(), link.peer))
            .collect();
        if links == expected {
            return Ok(());
        }
        running.advance(100).await?;
    }
    Err(format!("linked {links:?}").into())
}

/// A node on IPv4 alone has no address that link-local multicast could tell of, and none
/// to dial what it tells. It starts all the same, since it has its seeds, and says it once
/// for all its networks.
#[tokio::test]
async fn a_node_that_multicast_cannot_help_starts_and_says_so_once() -> TestResult {
    let (capture, _guard) = Capture::install();
    let networks = vec![network("radio", "wlan0")?, network("wan", "wwan0")?];
    let mut quic = QuicConfig::new("0.0.0.0:0".parse()?);
    quic.networks = Networks::Listed(networks);
    let link = quic.on(TwoInterfaces::default());
    let beacon = link_local(DEFAULT_BEACON_PORT);
    let mut running = Running::default();
    running.start(start(&config(0), link, Vec::new(), beacon)?.node);
    running.advance(1_000).await?;
    let seen = capture.seen();
    let warned: Vec<_> = seen
        .events
        .iter()
        .filter(|on| on.level.as_str() == "WARN")
        .collect();
    let [warned] = warned.as_slice() else {
        return Err(format!("{warned:?}").into());
    };
    let said = warned.field("message").ok_or("it says nothing")?;
    for needle in ["on radio, wan:", "IPv4 alone", "[::]:0"] {
        assert!(said.contains(needle), "{needle}: {said}");
    }
    Ok(())
}

/// The beacon says on which interface, by its number, since the node has no list of
/// networks to say it. Both nodes are on one host, so its loopback interface will do.
#[tokio::test]
#[ignore = "needs a loopback interface with fe80::1: cargo xtask link-local, or lo0 of macOS"]
async fn a_peer_found_at_a_link_local_address_is_linked_without_a_list_of_networks() -> TestResult {
    let held = ThisHost.interfaces()?;
    let loopback = held.iter().find(|on| on.loopback).ok_or("no loopback")?;
    for (host, linked) in [
        (format!("fe80::1%{}", loopback.index), true),
        ("fe80::1".to_owned(), false),
    ] {
        let mut running = Running::default();
        let there = start(
            &config(1),
            QuicConfig::new("[::]:0".parse()?),
            Vec::new(),
            no_beacon,
        )?;
        let at = format!("[{host}]:{}", there.bound.local_addr.port());
        running.start(there.node);
        let finds = Discovery::custom(move |_: &Attached| {
            Ok::<_, &str>(Told(Mutex::new(Some(BeaconEvent::PeerFound {
                attachment: AttachmentId::from_raw(99),
                peer: NodeId::from_raw(2),
                addrs: vec![at.clone().into_bytes()],
            }))))
        });
        let quic = QuicConfig::new("[::]:0".parse()?);
        let here = start(&config(0), quic, Vec::new(), discovered(|_| finds.clone()))?;
        running.start(here.node);
        running.advance(5_000).await?;
        assert_eq!(!on(&running, 0).is_empty(), linked, "{host}");
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Asked {
    Rescan,
    Send,
    Recv,
}

/// A beacon that never finds anyone, and counts what it is asked in `asked`. What `fault`
/// names it does wrong: it fails at once if told so, or else never answers.
struct Faulty {
    fault: Option<(Asked, bool)>,
    asked: Arc<Mutex<Vec<Asked>>>,
}

impl Faulty {
    fn discovering(fault: Option<(Asked, bool)>, asked: &Arc<Mutex<Vec<Asked>>>) -> Discovery {
        let asked = Arc::clone(asked);
        Discovery::custom(move |_: &Attached| {
            Ok::<_, &str>(Self {
                fault,
                asked: Arc::clone(&asked),
            })
        })
    }

    async fn ask(&self, what: Asked) -> Result<(), LinkError> {
        self.asked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(what);
        match self.fault {
            Some((fault, true)) if fault == what => Err(LinkError::new(LinkErrorKind::Transport)),
            Some((fault, false)) if fault == what => std::future::pending().await,
            _ => Ok(()),
        }
    }
}

impl LinkBeacon for Faulty {
    type Addr = SocketAddr;

    fn decode_addr(&self, _attachment: AttachmentId, _bytes: &[u8]) -> Option<SocketAddr> {
        None
    }

    async fn send(&self, _attachment: AttachmentId, _datagram: Vec<u8>) -> Result<(), LinkError> {
        self.ask(Asked::Send).await
    }

    async fn rescan(&self) -> Result<(), LinkError> {
        self.ask(Asked::Rescan).await
    }

    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        self.ask(Asked::Recv).await?;
        std::future::pending().await
    }
}

fn times(asked: &Mutex<Vec<Asked>>, what: Asked) -> usize {
    let asked = asked.lock().unwrap_or_else(PoisonError::into_inner);
    asked.iter().filter(|&&each| each == what).count()
}

/// Runs `running` until `there` holds.
async fn until(running: &mut Running, what: &str, there: impl Fn() -> bool) -> TestResult {
    for _ in 0..WAIT_MS / 100 {
        if there() {
            return Ok(());
        }
        running.advance(100).await?;
    }
    Err(format!("not {what}").into())
}

/// The beacon of `wan` does one thing wrong from the start. The interface of `radio`
/// comes up after that, and the node announces itself there at its usual pace. The
/// beacon goes with its interface, whatever it is in the middle of.
#[tokio::test]
async fn a_faulty_discovery_on_one_network_changes_nothing_on_another() -> TestResult {
    for fault in [Asked::Rescan, Asked::Send, Asked::Recv] {
        for fails in [false, true] {
            let host = TwoInterfaces {
                down: Arc::new(Mutex::new(Some("wlan0"))),
            };
            let (on_radio, on_wan) = (Arc::default(), Arc::default());
            let radio = network("radio", "wlan0")?;
            let wan = network("wan", "wwan0")?;
            let mut quic = QuicConfig::new("[::]:0".parse()?);
            quic.networks = Networks::Listed(vec![radio, wan]);
            let beacon = discovered(each([
                ("radio", Faulty::discovering(None, &on_radio)),
                ("wan", Faulty::discovering(Some((fault, fails)), &on_wan)),
            ]));
            let mut running = Running::default();
            let link = quic.on(host.clone());
            running.start(start(&config(0), link, Vec::new(), beacon)?.node);
            let case = format!("{fault:?}, fails: {fails}");
            until(&mut running, &format!("at fault: {case}"), || {
                times(&on_wan, fault) > 0
            })
            .await?;

            *host.down.lock().map_err(|_| "poisoned")? = None;
            until(&mut running, &format!("announced on radio: {case}"), || {
                times(&on_radio, Asked::Send) >= 4
            })
            .await?;
            let (recvs, rescans) = (
                times(&on_wan, Asked::Recv),
                times(&on_wan, Asked::Rescan).max(times(&on_radio, Asked::Rescan)),
            );
            assert!(
                recvs <= rescans + 2,
                "{case}: heard {recvs} times in {rescans} rescans"
            );

            *host.down.lock().map_err(|_| "poisoned")? = Some("wwan0");
            until(&mut running, &format!("rid of the beacon: {case}"), || {
                Arc::strong_count(&on_wan) == 2
            })
            .await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_list_of_networks_no_node_can_start_with_is_refused_with_the_reason() -> TestResult {
    let every_address = "[::]:7300";
    for (listen, at, needle) in [
        (every_address, "10.0.0.1:0", "has no port"),
        (every_address, "0.0.0.0:7300", "is no address of a node"),
        (every_address, "[ff02::1]:7300", "is no address of a node"),
        (
            every_address,
            "255.255.255.255:7300",
            "is no address of a node",
        ),
        (
            every_address,
            "[::ffff:0.0.0.0]:7300",
            "is no address of a node",
        ),
        (
            every_address,
            "[::ffff:224.0.0.1]:7300",
            "is no address of a node",
        ),
        (
            every_address,
            "[fe80::1%3]:7300",
            "differs from machine to machine",
        ),
        (
            "0.0.0.0:7300",
            "[2001:db8::1]:7300",
            "listens on IPv4 alone",
        ),
        ("10.0.0.7:7300", "10.0.0.1:7300", "[::]:7300"),
    ] {
        let radio = network("radio", "wlan0")?;
        let seeds = vec![seed(&radio, at.parse()?)];
        let mut quic = QuicConfig::new(listen.parse()?);
        quic.networks = Networks::Listed(vec![radio]);
        refused_with(quic, seeds, needle)?;
    }
    let radio = network("radio", "wlan0")?;
    let seeds = ["10.0.0.1:7300".parse()?, "[fe80::1]:7300".parse()?].map(|at| seed(&radio, at));
    let mut quic = QuicConfig::new(every_address.parse()?);
    quic.networks = Networks::Listed(vec![radio]);
    quic.validate(&seeds)?;
    Ok(())
}

fn refused_with(quic: QuicConfig, seeds: Vec<Seed>, needle: &str) -> TestResult {
    let said = quic.validate(&seeds).err().ok_or("valid")?.to_string();
    assert!(said.contains(needle), "{seeds:?}: {said}");
    let refused = start(&config(0), quic, seeds, no_beacon);
    let refused = refused.err().ok_or("started")?.to_string();
    assert!(refused.contains(&said), "{refused}");
    Ok(())
}

/// Without a list a seed is this node's own, so it may name an interface by its number.
#[tokio::test]
async fn a_seed_no_node_has_is_refused_without_a_list_of_networks_too() -> TestResult {
    for (listen, at, needle) in [
        ("[::]:7300", "0.0.0.0:0", "has no port"),
        ("[::]:7300", "0.0.0.0:7300", "is no address of a node"),
        (
            "[::]:7300",
            "255.255.255.255:7300",
            "is no address of a node",
        ),
        (
            "10.0.0.7:7300",
            "[2001:db8::1]:7300",
            "listens on IPv4 alone",
        ),
    ] {
        let at: SocketAddr = at.parse()?;
        let quic = QuicConfig::new(listen.parse()?);
        refused_with(quic, vec![at.into()], needle)?;
    }
    let scoped: SocketAddr = "[fe80::1%3]:7300".parse()?;
    QuicConfig::new("[::]:7300".parse()?).validate(&[scoped.into()])?;
    Ok(())
}

/// A seed is given beside the list, so it may name a network that is not on it.
#[tokio::test]
async fn a_seed_of_a_network_the_node_does_not_know_is_refused() -> TestResult {
    let at = "10.0.0.1:7300".parse()?;
    let (radio, wan) = (network("radio", "wlan0")?, network("wan", "wwan0")?);
    let unlisted = QuicConfig::new("[::]:0".parse()?);
    let mut listed = unlisted.clone();
    listed.networks = Networks::Listed(vec![radio]);
    let needle = "network wan is on none of the networks of the node";
    refused_with(unlisted, vec![seed(&wan, at)], needle)?;
    refused_with(listed.clone(), vec![seed(&wan, at)], needle)?;
    refused_with(listed, vec![at.into()], "network default is on none")
}

fn ip(arguments: &str) -> TestResult {
    let ran = Command::new("ip").args(arguments.split(' ')).output()?;
    if ran.status.success() {
        return Ok(());
    }
    let said = String::from_utf8_lossy(&ran.stderr);
    Err(format!("ip {arguments}: {said}").into())
}

/// Both nodes listen on the same port of one host, each on devices of its own, and find
/// each other by multicast alone on each network.
#[tokio::test]
#[ignore = "needs a Linux network namespace it may change: cargo xtask link-local"]
async fn nodes_that_multicast_on_two_networks_link_on_each_over_its_own_device() -> TestResult {
    for network in ["radio", "wire"] {
        ip(&format!(
            "link add {network}0 type veth peer name {network}1"
        ))?;
        for end in 0..2 {
            ip(&format!("link set {network}{end} addrgenmode none"))?;
            ip(&format!(
                "-6 addr add fe80::{}/64 dev {network}{end} nodad",
                end + 1
            ))?;
            ip(&format!("link set {network}{end} up"))?;
        }
    }
    let mut running = Running::default();
    for node in 0..2 {
        let networks = ["radio", "wire"]
            .map(|name| -> TestResult<_> { network(name, &format!("{name}{node}")) })
            .into_iter()
            .collect::<TestResult<_>>()?;
        let mut quic = QuicConfig::new("[::]:7300".parse()?);
        quic.networks = Networks::Listed(networks);
        let beacon = link_local(DEFAULT_BEACON_PORT);
        running.start(start(&config(node), quic, Vec::new(), beacon)?.node);
    }
    linked_on(&mut running, &["radio", "wire"]).await
}

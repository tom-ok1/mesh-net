//! Nodes on two networks at once. The first tests give each node a host that is made
//! up: its interfaces hold addresses of loopback, and a socket on one is a plain socket
//! on its address. The ignored ones run the real thing, link-local multicast and sockets
//! bound to devices: with no configuration over the interfaces this machine has, and over
//! two veth pairs in a network namespace it may change, as `cargo xtask link-local` gives
//! each test binary, Linux only.

mod common;

use std::collections::BTreeSet;
use std::io;
use std::net::{Ipv6Addr, SocketAddr, UdpSocket};
use std::process::Command;
use std::sync::{Arc, Mutex, PoisonError};

use common::{MESH, TestResult, issuer, records};
use messaging_node::{
    Attached, Attachment, AttachmentId, BeaconEvent, DEFAULT_BEACON_PORT, Discovery, ExtraCost,
    Host, Interface, InterfaceAddress, InterfaceRule, LinkBeacon, LinkError, LinkErrorKind,
    MeshConfig, NodeId, QuicConfig, Status, ThisHost, addresses, discovered, link_local, no_beacon,
    start,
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
const WLAN: AttachmentId = AttachmentId::from_raw(3);
const WWAN: AttachmentId = AttachmentId::from_raw(5);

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
                    Ipv6Addr::LOCALHOST.into()
                } else {
                    ip.into()
                },
                prefix: 32,
            }],
        };
        let down = *self.down.lock().map_err(|_| io::ErrorKind::Other)?;
        Ok([
            interface(WLAN.as_raw(), "wlan0", [127, 0, 0, 1], false),
            interface(WWAN.as_raw(), "wwan0", [0; 4], true),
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

/// The rule for the interfaces `pattern` names, whose links cost `extra_cost` more. A
/// node says of loopback only what a rule that names it in full lets it.
fn rule(pattern: &str, extra_cost: u16) -> TestResult<InterfaceRule> {
    let mut rule = InterfaceRule::new(pattern.parse()?);
    rule.extra_cost = ExtraCost::new(extra_cost)?;
    Ok(rule)
}

fn unused(pattern: &str) -> TestResult<InterfaceRule> {
    let mut rule = InterfaceRule::new(pattern.parse()?);
    rule.used = false;
    Ok(rule)
}

fn on_wlan(port: u16) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], port))
}

fn on_wwan(port: u16) -> SocketAddr {
    SocketAddr::from((Ipv6Addr::LOCALHOST, port))
}

/// Discovers each interface as `choices` says, by a beacon that `make` makes of what it
/// says.
fn each<T, B, const N: usize>(
    choices: [(&'static str, T); N],
    make: impl Fn(&T, &Attached) -> Result<B, &'static str> + Send + Sync + 'static,
) -> Discovery
where
    T: Send + Sync + 'static,
    B: LinkBeacon<Addr = SocketAddr>,
{
    Discovery::custom(move |on: &Attached| {
        let named = choices.iter().find(|(name, _)| *name == on.interface);
        let (_, choice) = named.ok_or("no such interface")?;
        make(choice, on)
    })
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

/// The attachments node `node` of `running` has links on.
fn on(running: &Running, node: usize) -> BTreeSet<AttachmentId> {
    let links = running.nodes.get(node).map(|node| node.links());
    links
        .iter()
        .flatten()
        .filter(|link| link.two_way)
        .map(|link| link.attachment)
        .collect()
}

async fn linked_on(running: &mut Running, expected: [&[AttachmentId]; 2]) -> TestResult {
    let expected = expected.map(|on| on.iter().copied().collect::<BTreeSet<_>>());
    for _ in 0..WAIT_MS / 100 {
        if [on(running, 0), on(running, 1)] == expected {
            return Ok(());
        }
        running.advance(100).await?;
    }
    let links: Vec<_> = running.nodes.iter().map(|node| node.links()).collect();
    Err(format!("not linked on {expected:?}: {links:?}").into())
}

/// The cost node `of` states of its link on `attachment`, in the link state node `at` has.
fn stated(running: &Running, at: usize, of: usize, attachment: AttachmentId) -> Option<u16> {
    let records = running.nodes.get(at)?.link_state();
    let record = records.iter().find(|on| IDS.get(of) == Some(&on.origin))?;
    let mut stated = record.attachments.iter();
    let there = stated.find(|on| on.attachment == attachment)?;
    let [link] = there.links.as_slice() else {
        return None;
    };
    Some(link.cost.as_raw())
}

/// The seeds are one list, the same on both nodes, as in the file of a fleet: each node
/// dials the other's and its own. The cheaper interface comes up while the nodes are
/// linked on the other, and takes over what they send. What the rules add to the cost of
/// each is in the link state both hold.
#[tokio::test]
async fn nodes_link_on_each_interface_from_one_list_of_seeds_and_send_over_the_cheaper()
-> TestResult {
    for (wlan_extra, wwan_extra, late, first, carries) in
        [(0, 40, "wlan0", WWAN, WLAN), (40, 0, "wwan0", WLAN, WWAN)]
    {
        let host = TwoInterfaces {
            down: Arc::new(Mutex::new(Some(late))),
        };
        let mut running = Running::default();
        let ports = [free_port()?, free_port()?];
        for (node, port) in ports.into_iter().enumerate() {
            let seeds = ports
                .into_iter()
                .flat_map(|port| [on_wlan(port), on_wwan(port)]);
            let mut quic = QuicConfig::new(format!("[::]:{port}").parse()?);
            quic.interfaces = vec![rule("wlan0", wlan_extra)?, rule("wwan0", wwan_extra)?];
            let link = quic.on(host.clone());
            running.start(start(&config(node), link, seeds.collect(), no_beacon)?.node);
        }
        linked_on(&mut running, [&[first]; 2]).await?;
        for node in 0..2 {
            assert!(routed_over(&mut running, node, first).await?, "{first:?}");
        }
        *host.down.lock().map_err(|_| "poisoned")? = None;
        linked_on(&mut running, [&[WLAN, WWAN]; 2]).await?;
        for node in 0..2 {
            assert!(
                routed_over(&mut running, node, carries).await?,
                "node {node} does not send over {carries:?}, at {wlan_extra} and {wwan_extra} more"
            );
        }
        for (at, of) in [(0, 0), (0, 1), (1, 0), (1, 1)] {
            let expected = [wlan_extra, wwan_extra].map(|extra| Some(10 + extra));
            let mut costs = [None; 2];
            for _ in 0..WAIT_MS / 100 {
                costs = [WLAN, WWAN].map(|on| stated(&running, at, of, on));
                if costs == expected {
                    break;
                }
                running.advance(100).await?;
            }
            assert_eq!(costs, expected, "node {of}, as node {at} holds it");
        }
    }
    Ok(())
}

/// Whether the only route of node `node` takes a link on `attachment` within the wait.
async fn routed_over(
    running: &mut Running,
    node: usize,
    attachment: AttachmentId,
) -> TestResult<bool> {
    for _ in 0..WAIT_MS / 100 {
        let at = running.nodes.get(node).ok_or("no such node")?;
        let routes = at.routes();
        let over = at
            .links()
            .into_iter()
            .find(|link| routes.first().is_some_and(|route| route.link == link.link));
        if over.is_some_and(|link| link.attachment == attachment) {
            return Ok(true);
        }
        running.advance(100).await?;
    }
    Ok(false)
}

/// Node 0 may not use `wwan0`. Neither node links there, though both are given the seeds
/// of both interfaces, and node 0 states nothing of it.
#[tokio::test]
async fn an_interface_a_rule_leaves_out_has_no_link_and_is_not_stated() -> TestResult {
    let mut running = Running::default();
    let ports = [free_port()?, free_port()?];
    for (node, port) in ports.into_iter().enumerate() {
        let seeds = ports
            .into_iter()
            .flat_map(|port| [on_wlan(port), on_wwan(port)]);
        let mut quic = QuicConfig::new(format!("[::]:{port}").parse()?);
        quic.interfaces = vec![rule("wlan0", 0)?, rule("wwan0", 0)?];
        if node == 0 {
            quic.interfaces.insert(0, unused("ww*")?);
        }
        let link = quic.on(TwoInterfaces::default());
        running.start(start(&config(node), link, seeds.collect(), no_beacon)?.node);
    }
    linked_on(&mut running, [&[WLAN]; 2]).await?;
    running.advance(3_000).await?;
    linked_on(&mut running, [&[WLAN]; 2]).await?;
    let records = running.nodes.first().ok_or("no node")?.link_state();
    let own = records.iter().find(|on| on.origin == IDS[0]);
    let own = own.ok_or("it states nothing")?;
    let stated: Vec<_> = own.attachments.iter().map(|on| on.attachment).collect();
    assert_eq!(stated, [WLAN]);
    Ok(())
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

/// A beacon of the embedder's own finds a peer on one interface and no one on the other,
/// where the node has a seed. What the beacon found is linked on its interface, whatever
/// number it gave.
#[tokio::test]
async fn an_embedder_discovers_one_interface_its_own_way_and_a_seed_is_dialed_on_the_other()
-> TestResult {
    let found = Arc::new(Mutex::new(None));
    let mut running = Running::default();
    let port = free_port()?;

    let mut quic = QuicConfig::new(format!("[::]:{port}").parse()?);
    quic.interfaces = vec![unused("wlan0")?, rule("wwan0", 0)?];
    let link = quic.on(TwoInterfaces::default());
    running.start(start(&config(2), link, Vec::new(), no_beacon)?.node);

    let here = Arc::clone(&found);
    let on_wlan_alone = each([("wlan0", ())], move |(), on| {
        *here.lock().map_err(|_| "poisoned")? = on.addrs.first().copied();
        Ok(Told(Mutex::new(None)))
    });
    let mut quic = QuicConfig::new("[::]:0".parse()?);
    quic.interfaces = vec![rule("wlan0", 0)?, unused("wwan0")?];
    let link = quic.on(TwoInterfaces::default());
    let beacon = discovered(on_wlan_alone);
    running.start(start(&config(1), link, Vec::new(), beacon)?.node);

    let finds = [("wlan0", true), ("wwan0", false)];
    let on_both = each(finds, move |finds, _| {
        let there = found.lock().map_err(|_| "poisoned")?.ok_or("not started")?;
        Ok(Told(Mutex::new(finds.then(|| BeaconEvent::PeerFound {
            attachment: AttachmentId::from_raw(99),
            peer: NodeId::from_raw(2),
            addrs: vec![there.to_string().into_bytes()],
        }))))
    });
    let mut quic = QuicConfig::new("[::]:0".parse()?);
    quic.interfaces = vec![rule("wlan0", 0)?, rule("wwan0", 0)?];
    let link = quic.on(TwoInterfaces::default());
    let beacon = discovered(on_both);
    running.start(start(&config(0), link, vec![on_wwan(port)], beacon)?.node);

    let expected: BTreeSet<_> = [(WLAN, 2), (WWAN, 3)]
        .map(|(on, peer)| (on, NodeId::from_raw(peer)))
        .into();
    let mut links = BTreeSet::new();
    for _ in 0..WAIT_MS / 100 {
        links = running
            .nodes
            .last()
            .ok_or("no node")?
            .links()
            .iter()
            .map(|link| (link.attachment, link.peer))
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
/// for all its interfaces.
#[tokio::test]
async fn a_node_that_multicast_cannot_help_starts_and_says_so_once() -> TestResult {
    let (capture, _guard) = Capture::install();
    let quic = QuicConfig::new("0.0.0.0:0".parse()?);
    let link = quic.on(TwoInterfaces::default());
    let beacon = link_local(DEFAULT_BEACON_PORT);
    let mut running = Running::default();
    let started = start(&config(0), link, Vec::new(), beacon)?;
    let instead = format!("[::]:{}", started.bound.local_addr.port());
    running.start(started.node);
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
    for needle in ["IPv4 alone", &instead] {
        assert!(said.contains(needle), "{needle}: {said}");
    }
    Ok(())
}

/// A link-local address is dialed on the interface its beacon heard it on, whether or not
/// the address names one. Both nodes are on one host, so its loopback interface will do.
#[tokio::test]
#[ignore = "needs a loopback interface with fe80::1: cargo xtask link-local, or lo0 of macOS"]
async fn a_peer_found_at_a_link_local_address_is_linked_on_the_interface_it_was_found_on()
-> TestResult {
    let held = ThisHost.interfaces()?;
    let loopback = held.iter().find(|on| on.loopback).ok_or("no loopback")?;
    let named = |quic: &mut QuicConfig| -> TestResult {
        quic.interfaces = vec![rule(&loopback.name, 0)?, unused("*")?];
        Ok(())
    };
    let on_loopback = AttachmentId::from_raw(loopback.index);
    for host in [format!("fe80::1%{}", loopback.index), "fe80::1".to_owned()] {
        let mut running = Running::default();
        let mut quic = QuicConfig::new("[::]:0".parse()?);
        named(&mut quic)?;
        let there = start(&config(1), quic, Vec::new(), no_beacon)?;
        let at = format!("[{host}]:{}", there.bound.local_addr.port());
        running.start(there.node);
        let finds = Discovery::custom(move |_: &Attached| {
            Ok::<_, &str>(Told(Mutex::new(Some(BeaconEvent::PeerFound {
                attachment: AttachmentId::from_raw(99),
                peer: NodeId::from_raw(2),
                addrs: vec![at.clone().into_bytes()],
            }))))
        });
        let mut quic = QuicConfig::new("[::]:0".parse()?);
        named(&mut quic)?;
        let here = start(&config(0), quic, Vec::new(), discovered(finds))?;
        running.start(here.node);
        linked_on(&mut running, [&[on_loopback]; 2])
            .await
            .map_err(|error| format!("{host}: {error}"))?;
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

/// What a `Faulty` does wrong, and where it counts.
type Fault = (Option<(Asked, bool)>, Arc<Mutex<Vec<Asked>>>);

impl Faulty {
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

/// The beacon of `wwan0` does one thing wrong from the start. `wlan0` comes up after that,
/// and the node announces itself there at its usual pace. The beacon goes with its
/// interface, whatever it is in the middle of.
#[tokio::test]
async fn a_faulty_discovery_on_one_interface_changes_nothing_on_another() -> TestResult {
    for fault in [Asked::Rescan, Asked::Send, Asked::Recv] {
        for fails in [false, true] {
            let host = TwoInterfaces {
                down: Arc::new(Mutex::new(Some("wlan0"))),
            };
            let (healthy, at_fault) = (Arc::default(), Arc::default());
            let mut quic = QuicConfig::new("[::]:0".parse()?);
            quic.interfaces = vec![rule("wlan0", 0)?, rule("wwan0", 0)?];
            let faults: [(_, Fault); 2] = [
                ("wlan0", (None, Arc::clone(&healthy))),
                ("wwan0", (Some((fault, fails)), Arc::clone(&at_fault))),
            ];
            let beacon = discovered(each(faults, |(fault, asked), _| {
                Ok(Faulty {
                    fault: *fault,
                    asked: Arc::clone(asked),
                })
            }));
            let mut running = Running::default();
            let link = quic.on(host.clone());
            running.start(start(&config(0), link, Vec::new(), beacon)?.node);
            let case = format!("{fault:?}, fails: {fails}");
            until(&mut running, &format!("at fault: {case}"), || {
                times(&at_fault, fault) > 0
            })
            .await?;

            *host.down.lock().map_err(|_| "poisoned")? = None;
            until(&mut running, &format!("announced on wlan0: {case}"), || {
                times(&healthy, Asked::Send) >= 4
            })
            .await?;
            let (recvs, rescans) = (
                times(&at_fault, Asked::Recv),
                times(&at_fault, Asked::Rescan).max(times(&healthy, Asked::Rescan)),
            );
            assert!(
                recvs <= rescans + 2,
                "{case}: heard {recvs} times in {rescans} rescans"
            );

            *host.down.lock().map_err(|_| "poisoned")? = Some("wwan0");
            until(&mut running, &format!("rid of the beacon: {case}"), || {
                Arc::strong_count(&at_fault) == 2
            })
            .await?;
        }
    }
    Ok(())
}

/// A seed may name an interface of this machine by its number.
#[tokio::test]
async fn a_seed_no_node_has_is_refused_with_the_reason() -> TestResult {
    const ONE_IPV6: &str = "listens on one IPv6 address alone";
    const IS_GLOBAL: &str = "is no link-local address";
    let every_address = "[::]:7300";
    for (listen, at, needle) in [
        (every_address, "10.0.0.1:0", "has no port"),
        (every_address, "0.0.0.0:0", "has no port"),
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
            "0.0.0.0:7300",
            "[2001:db8::1]:7300",
            "listens on IPv4 alone",
        ),
        (
            "10.0.0.7:7300",
            "[2001:db8::1]:7300",
            "listens on IPv4 alone",
        ),
        (
            "[::ffff:0.0.0.0]:7300",
            "[2001:db8::1]:7300",
            "listens on IPv4 alone",
        ),
        ("[::1]:7300", "10.0.0.2:7300", ONE_IPV6),
        ("[2001:db8::7]:7300", "10.0.0.2:7300", ONE_IPV6),
        ("[::1]:7300", "[::ffff:10.0.0.2]:7300", ONE_IPV6),
        (
            "[2001:db8::7]:7300",
            "[fe80::2]:7300",
            "is a link-local address",
        ),
        ("[fe80::1]:7300", "[2001:db8::2]:7300", IS_GLOBAL),
        ("[fe80::1]:7300", "[::1]:7300", IS_GLOBAL),
    ] {
        let quic = QuicConfig::new(listen.parse()?);
        let fine = match listen {
            "[::1]:7300" | "[2001:db8::7]:7300" => "[2001:db8::2]:7300",
            "[fe80::1]:7300" => "[fe80::3]:7300",
            _ => "10.0.0.1:7300",
        };
        let seeds = vec![fine.parse()?, at.parse()?];
        let said = quic.validate(&seeds).err().ok_or("valid")?.to_string();
        assert!(said.contains(&format!("the seed {at} ")), "{at}: {said}");
        assert!(said.contains(needle), "{at}: {said}");
        let refused = start(&config(0), quic, seeds, no_beacon);
        let refused = refused.err().ok_or("started")?.to_string();
        assert!(refused.contains(&said), "{refused}");
    }
    let mapped = "[::ffff:10.0.0.1]:7300";
    for (listen, seeds) in [
        (
            every_address,
            &[
                "10.0.0.1:7300",
                mapped,
                "[fe80::1]:7300",
                "[fe80::1%3]:7300",
            ][..],
        ),
        ("0.0.0.0:7300", &["10.0.0.1:7300", mapped]),
        ("10.0.0.7:7300", &["10.0.0.1:7300", mapped]),
        ("[::ffff:0.0.0.0]:7300", &["10.0.0.1:7300", mapped]),
        ("[::1]:7300", &["[2001:db8::1]:7300"]),
        ("[fe80::1]:7300", &["[fe80::2]:7300", "[fe80::2%3]:7300"]),
    ] {
        let seeds: Vec<SocketAddr> = seeds
            .iter()
            .map(|seed| seed.parse())
            .collect::<Result<_, _>>()?;
        QuicConfig::new(listen.parse()?).validate(&seeds)?;
    }
    Ok(())
}

/// An IPv4 address that is written as an IPv6 one is that address.
#[tokio::test]
async fn a_node_on_ipv4_links_to_a_seed_whose_ipv4_address_is_written_as_ipv6() -> TestResult {
    let mut running = Running::default();
    let on_ipv4 = || -> TestResult<_> {
        Ok(QuicConfig::new("0.0.0.0:0".parse()?).on(TwoInterfaces::default()))
    };
    let there = start(&config(1), on_ipv4()?, Vec::new(), no_beacon)?;
    let port = there.bound.local_addr.port();
    running.start(there.node);
    let seed = format!("[::ffff:127.0.0.1]:{port}").parse()?;
    running.start(start(&config(0), on_ipv4()?, vec![seed], no_beacon)?.node);
    linked_on(&mut running, [&[WLAN]; 2]).await
}

/// Two nodes given nothing but an address to listen on find each other by multicast on
/// the interfaces this machine has, whichever they are, link and deliver. Neither links on
/// loopback, which every machine has.
#[tokio::test]
#[ignore = "needs an interface beside loopback with an IPv6 link-local address that carries \
            multicast: cargo xtask link-local, or a machine that is on a network"]
async fn two_nodes_with_no_configuration_link_and_deliver() -> TestResult {
    let mut running = Running::default();
    for node in 0..2 {
        let quic = QuicConfig::new("[::]:0".parse()?);
        let beacon = link_local(DEFAULT_BEACON_PORT);
        running.start(start(&config(node), quic, Vec::new(), beacon)?.node);
    }
    let reaches = |there: NodeId| move |on: &Status| on.reachable.contains(&there);
    for (node, there) in [(0, IDS[1]), (1, IDS[0])] {
        assert!(running.advance_until(node, WAIT_MS, reaches(there)).await?);
    }
    let loopback: Vec<_> = ThisHost
        .interfaces()?
        .into_iter()
        .filter(|on| on.loopback)
        .collect();
    for node in 0..2 {
        let linked = on(&running, node);
        let has = running.nodes.get(node).map(|on| (on.links(), on.peering()));
        assert!(!linked.is_empty(), "node {node}: {has:?}");
        assert!(
            !loopback
                .iter()
                .any(|lo| linked.contains(&AttachmentId::from_raw(lo.index))),
            "{linked:?}"
        );
    }
    for (from, to) in [(0, 1), (1, 0)] {
        let payload = format!("from {from}").into_bytes();
        let node = running.nodes.get_mut(from).ok_or("no such node")?;
        node.notify(IDS[to], None, payload.clone())?;
        let delivered = running.delivery(to, WAIT_MS).await?;
        assert_eq!(delivered.map(|on| on.payload), Some(payload));
    }
    Ok(())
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
        let mut quic = QuicConfig::new("[::]:7300".parse()?);
        quic.interfaces = vec![rule(&format!("*{node}"), 0)?, unused("*")?];
        let beacon = link_local(DEFAULT_BEACON_PORT);
        running.start(start(&config(node), quic, Vec::new(), beacon)?.node);
    }
    let held = ThisHost.interfaces()?;
    let index = |name: &str| -> TestResult<_> {
        let held = held.iter().find(|on| on.name == name);
        Ok(AttachmentId::from_raw(
            held.ok_or("no such interface")?.index,
        ))
    };
    linked_on(
        &mut running,
        [
            &[index("radio0")?, index("wire0")?],
            &[index("radio1")?, index("wire1")?],
        ],
    )
    .await
}

//! IPv6 link-local beacons. Two beacons that hear each other over a real link are
//! played by the netns run (`cargo xtask ddil-netns`), where every link comes up
//! through them. The ignored tests need an interface with `fe80::1` that carries
//! multicast, named by `MESH_LINK_LOCAL_INTERFACE`, and a loopback interface with a
//! link-local address that carries multicast: `cargo xtask link-local` runs them in a
//! network namespace it gives both, and on macOS `lo0` is both.

use std::net::{Ipv6Addr, SocketAddr, SocketAddrV6, UdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use messaging_identity::Membership;
use messaging_link::{AttachmentId, Beacon, BeaconEvent, ExtraCost};
use messaging_link_quinn::{
    Attachment, Attachments, Closes, Discovery, Host, Interface, InterfaceRule, LinkLocalBeacon,
    QuicAddr, QuinnConfig, QuinnTransport, ThisHost, decode_addr, encode_addr,
};
use nix::net::if_::{InterfaceFlags, if_nametoindex};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PATIENCE: Duration = Duration::from_secs(5);

const LINK_LOCAL: Ipv6Addr = Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1);

fn members() -> TestResult<Membership> {
    messaging_testkit::members(&[1, 2])
}

/// A node on the interfaces `rules` leave it, discovered as said, listening on `listen`.
fn node(
    listen: &str,
    rules: Vec<InterfaceRule>,
    discovery: Discovery,
) -> TestResult<(QuinnTransport, Attachments)> {
    let config = QuinnConfig::default();
    let (transport, listening) = QuinnTransport::listening(
        listen.parse()?,
        [1; 32],
        &members()?,
        &config,
        rules,
        ThisHost,
    )?;
    Ok((transport, listening.discovered(discovery)?))
}

/// The interface `interface` alone, named in full.
fn alone(interface: &str) -> TestResult<Vec<InterfaceRule>> {
    let mut others = InterfaceRule::new("*".parse()?);
    others.used = false;
    Ok(vec![InterfaceRule::new(interface.parse()?), others])
}

/// The name of the interface with `fe80::1` that carries multicast.
fn interface() -> TestResult<String> {
    std::env::var("MESH_LINK_LOCAL_INTERFACE").map_err(|_| {
        "MESH_LINK_LOCAL_INTERFACE names no interface: run cargo xtask link-local".into()
    })
}

/// The name of the first interface the system flags loopback.
fn loopback() -> TestResult<String> {
    nix::ifaddrs::getifaddrs()?
        .find(|entry| entry.flags.contains(InterfaceFlags::IFF_LOOPBACK))
        .map(|entry| entry.interface_name)
        .ok_or_else(|| "no loopback interface".into())
}

fn attachment(interface: &str) -> TestResult<AttachmentId> {
    Ok(AttachmentId::from_raw(if_nametoindex(interface)?))
}

/// A port no socket holds now, for beacons that send to their group port.
fn free_port() -> std::io::Result<u16> {
    Ok(std::net::UdpSocket::bind("[::]:0")?.local_addr()?.port())
}

async fn next(beacon: &impl Beacon) -> TestResult<BeaconEvent> {
    Ok(tokio::time::timeout(PATIENCE, beacon.recv()).await??)
}

async fn next_datagram(beacon: &impl Beacon) -> TestResult<(AttachmentId, Vec<u8>)> {
    match next(beacon).await? {
        BeaconEvent::Datagram { attachment, bytes } => Ok((attachment, bytes)),
        other => Err(format!("expected a datagram, got {other:?}").into()),
    }
}

async fn drain(beacon: &impl Beacon) -> TestResult<Vec<BeaconEvent>> {
    let mut events = Vec::new();
    while let Ok(event) = tokio::time::timeout(Duration::from_millis(300), beacon.recv()).await {
        events.push(event?);
    }
    Ok(events)
}

#[tokio::test]
#[ignore = "needs an interface with fe80::1 that carries multicast: cargo xtask link-local"]
async fn rescan_reports_an_interface_with_its_link_local_address_and_the_quic_port_once()
-> TestResult {
    let by = Discovery::LinkLocal { port: free_port()? };
    let (_transport, beacon) = node("[::]:0", alone(&interface()?)?, by)?;
    beacon.rescan().await?;
    let event = next(&beacon).await?;
    let BeaconEvent::AttachmentUp {
        attachment, addrs, ..
    } = event
    else {
        return Err(format!("expected AttachmentUp, got {event:?}").into());
    };
    assert_eq!(attachment, self::attachment(&interface()?)?);
    let [addr] = addrs.as_slice() else {
        return Err(format!("announced {addrs:?}").into());
    };
    let announced = decode_addr(addr).ok_or("an address nobody can read")?;
    assert_eq!(announced.ip(), LINK_LOCAL);
    assert_ne!(announced.port(), 0);
    assert_eq!(
        beacon.decode_addr(attachment, addr),
        Some(QuicAddr {
            over: Some(attachment),
            addr: announced
        })
    );

    beacon.rescan().await?;
    beacon.send(attachment, b"marker".to_vec()).await?;
    assert_eq!(
        next_datagram(&beacon).await?,
        (attachment, b"marker".to_vec()),
        "an unchanged interface was reported again"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "needs an interface with fe80::1 that carries multicast: cargo xtask link-local"]
async fn a_unicast_datagram_to_the_group_port_is_not_received() -> TestResult {
    let port = free_port()?;
    let interface = attachment(&interface()?)?;
    let beacon = LinkLocalBeacon::bind(interface, port)?;
    let sender = std::net::UdpSocket::bind("[::1]:0")?;
    sender.send_to(b"unicast", ("::1", port))?;
    sender.send_to(
        b"unicast",
        SocketAddrV6::new(LINK_LOCAL, port, 0, interface.as_raw()),
    )?;
    beacon.send(interface, b"multicast".to_vec()).await?;
    assert_eq!(
        next_datagram(&beacon).await?,
        (interface, b"multicast".to_vec()),
        "a unicast datagram was received"
    );
    Ok(())
}

/// Several beacons of one host share the group port, and the system hands each what
/// came in on any interface one of them joined the group on.
#[tokio::test]
#[ignore = "needs two interfaces that carry multicast: cargo xtask link-local"]
async fn a_beacon_hears_only_what_comes_in_on_its_own_interface() -> TestResult {
    let (one, other) = (interface()?, loopback()?);
    if one == other {
        return Ok(());
    }
    let port = free_port()?;
    let (one, other) = (attachment(&one)?, attachment(&other)?);
    let here = LinkLocalBeacon::bind(one, port)?;
    let there = LinkLocalBeacon::bind(other, port)?;
    there.send(other, b"there".to_vec()).await?;
    assert_eq!(next_datagram(&there).await?, (other, b"there".to_vec()));
    here.send(one, b"here".to_vec()).await?;
    assert_eq!(next_datagram(&here).await?, (one, b"here".to_vec()));
    Ok(())
}

/// The interfaces of this machine, until they are hidden. A socket the node is done with is
/// held for a while on every system, as where a filter watches it, so each QUIC socket has a
/// port of its own.
#[derive(Clone, Default)]
struct Hiding(Arc<AtomicBool>);

impl Host for Hiding {
    fn interfaces(&self) -> std::io::Result<Vec<Interface>> {
        if self.0.load(Ordering::Relaxed) {
            return Ok(Vec::new());
        }
        ThisHost.interfaces()
    }

    fn binds(&self, on: &Attachment, listen: SocketAddr) -> Vec<SocketAddr> {
        ThisHost.binds(on, listen)
    }

    fn bind(&self, on: &Attachment, mut addr: SocketAddr) -> std::io::Result<UdpSocket> {
        addr.set_port(0);
        ThisHost.bind(on, addr)
    }

    fn end(&self, socket: &UdpSocket) -> Closes {
        ThisHost.end(socket);
        Closes::SoonAfter
    }
}

/// The group port is still held by the beacon the node let go of.
#[tokio::test]
#[ignore = "needs an interface with fe80::1 that carries multicast: cargo xtask link-local"]
async fn a_beacon_made_while_another_ends_hears_each_datagram_once() -> TestResult {
    let (host, port) = (Hiding::default(), free_port()?);
    let on = attachment(&interface()?)?;
    let (_transport, listening) = QuinnTransport::listening(
        "[::]:0".parse()?,
        [1; 32],
        &members()?,
        &QuinnConfig::default(),
        alone(&interface()?)?,
        host.clone(),
    )?;
    let node = listening.discovered(Discovery::LinkLocal { port })?;
    drain(&node).await?;
    host.0.store(true, Ordering::Relaxed);
    node.rescan().await?;
    assert_eq!(
        next(&node).await?,
        BeaconEvent::AttachmentDown { attachment: on }
    );
    host.0.store(false, Ordering::Relaxed);
    node.rescan().await?;
    let other = LinkLocalBeacon::bind(on, port)?;
    other.send(on, b"once".to_vec()).await?;
    let heard = drain(&node).await?;
    let datagrams = heard
        .iter()
        .filter(|event| matches!(event, BeaconEvent::Datagram { .. }));
    assert_eq!(datagrams.count(), 1, "{heard:?}");
    Ok(())
}

/// The loopback interface carries multicast here and is heard on when named, so a node with
/// no rule leaves it out by choice.
#[tokio::test]
#[ignore = "needs a loopback interface with a link-local address and multicast: cargo xtask link-local"]
async fn a_node_is_discovered_on_every_interface_but_loopback_unless_it_is_named() -> TestResult {
    let loopback = loopback()?;
    let on_loopback = attachment(&loopback)?;
    let port = free_port()?;
    let by = Discovery::LinkLocal { port };
    let (_named, named) = node("[::]:0", alone(&loopback)?, by.clone())?;
    assert!(matches!(
        next(&named).await?,
        BeaconEvent::AttachmentUp { attachment, addrs, .. }
            if attachment == on_loopback && !addrs.is_empty()
    ));
    let (_any, any) = node("[::]:0", Vec::new(), by)?;
    let up = drain(&any).await?;
    let on = |event: &&BeaconEvent| matches!(event, BeaconEvent::AttachmentUp { attachment, .. } if *attachment == on_loopback);
    let expected = BeaconEvent::AttachmentUp {
        attachment: on_loopback,
        addrs: Vec::new(),
        routable: Vec::new(),
        extra_cost: ExtraCost::default(),
    };
    assert_eq!(up.iter().filter(on).collect::<Vec<_>>(), [&expected]);

    any.send(
        on_loopback,
        b"from a node that has no beacon there".to_vec(),
    )
    .await?;
    LinkLocalBeacon::bind(on_loopback, port)?
        .send(on_loopback, b"multicast".to_vec())
        .await?;
    assert_eq!(
        next_datagram(&named).await?,
        (on_loopback, b"multicast".to_vec())
    );
    let heard = drain(&any).await?;
    assert!(
        !heard.iter().any(|event| matches!(event, BeaconEvent::Datagram { attachment, .. } if *attachment == on_loopback)),
        "{heard:?}"
    );
    Ok(())
}

#[tokio::test]
async fn an_unknown_interface_name_never_comes_up() -> TestResult {
    let by = Discovery::LinkLocal { port: 0 };
    let (_transport, unknown) = node("[::]:0", alone("no-such-if0")?, by)?;
    unknown.rescan().await?;
    let events = drain(&unknown).await?;
    assert!(events.is_empty(), "{events:?}");
    Ok(())
}

/// The scope of a link-local address is this host's number of the interface, which the
/// sender cannot know: the attachment carries it. An IPv4 address decodes too, since a
/// peer that is out of the reach of multicast may be known by one.
#[tokio::test]
async fn decode_addr_scopes_link_local_addresses_to_the_interface_heard_on() -> TestResult {
    let (_transport, beacon) = node("[::]:0", Vec::new(), Discovery::None)?;
    let on = AttachmentId::from_raw(7);
    for addr in ["[fe80::abcd]:7101", "[2001:db8::1]:7101", "192.0.2.1:7101"] {
        let addr: SocketAddr = addr.parse()?;
        assert_eq!(
            beacon.decode_addr(on, &encode_addr(addr)),
            Some(QuicAddr {
                over: Some(on),
                addr
            })
        );
    }
    assert_eq!(beacon.decode_addr(on, &[6; 18]), None);
    Ok(())
}

/// Nothing but the interface of the address is an attachment, whatever others the host has.
/// It states no address of loopback, which nobody else can dial.
#[tokio::test]
async fn a_node_that_listens_on_one_address_of_loopback_is_on_loopback_alone() -> TestResult {
    for listen in ["127.0.0.1:0", "[::1]:0"] {
        let (transport, beacon) = node(listen, Vec::new(), Discovery::None)?;
        assert_eq!(
            drain(&beacon).await?,
            [BeaconEvent::AttachmentUp {
                attachment: attachment(&loopback()?)?,
                addrs: Vec::new(),
                routable: Vec::new(),
                extra_cost: ExtraCost::default(),
            }],
            "{listen}"
        );
        assert_ne!(transport.local_addr().port(), 0, "{listen}");
    }
    Ok(())
}

#[test]
fn addresses_round_trip_and_garbage_decodes_to_none() {
    for addr in ["10.1.2.3:1", "[fe80::1]:65535", "127.0.0.1:7101"] {
        let addr: SocketAddr = addr.parse().unwrap();
        assert_eq!(decode_addr(&encode_addr(addr)), Some(addr));
    }
    for garbage in [
        &[][..],
        &[4, 1, 2, 3],
        &[4, 1, 2, 3, 4, 5, 6, 7],
        &[9, 0, 0],
        &[6; 18],
    ] {
        assert_eq!(decode_addr(garbage), None, "{garbage:?}");
    }
}

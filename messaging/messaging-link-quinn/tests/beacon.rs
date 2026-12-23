//! IPv6 link-local beacons. Two beacons that hear each other over a real link are
//! played by the netns run (`cargo xtask ddil-netns`), where every link comes up
//! through them. The ignored tests need an interface with `fe80::1` that carries
//! multicast, named by `MESH_LINK_LOCAL_INTERFACE`, and a loopback interface with a
//! link-local address that carries multicast: `cargo xtask link-local` runs them in a
//! network namespace it gives both, and on macOS `lo0` is both.

use std::net::{Ipv6Addr, SocketAddr, SocketAddrV6};
use std::time::Duration;

use messaging_identity::Membership;
use messaging_link::{AttachmentId, Beacon, BeaconEvent, NetworkName};
use messaging_link_quinn::{
    Attachments, Coverage, Discovery, LinkLocalBeacon, Network, Over, QuicAddr, QuinnConfig,
    QuinnTransport, ThisHost, decode_addr, encode_addr,
};
use nix::net::if_::{InterfaceFlags, if_nametoindex};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PATIENCE: Duration = Duration::from_secs(5);

const LINK_LOCAL: Ipv6Addr = Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1);

const ANY_LINK: AttachmentId = AttachmentId::from_raw(0);

fn members() -> TestResult<Membership> {
    messaging_testkit::members(&[1, 2])
}

/// The networks of a node and how it discovers each of them.
type Discovered = (Coverage, Discovery);

/// A node on networks that are discovered as said, listening on any port, and what follows its attachments.
fn node((coverage, discovery): Discovered) -> TestResult<(QuinnTransport, Attachments)> {
    let listen = "[::]:0".parse()?;
    let config = QuinnConfig::default();
    let (transport, listening) =
        QuinnTransport::listening(listen, [1; 32], &members()?, &config, coverage, ThisHost)?;
    Ok((transport, listening.discovered(|_| discovery.clone())?))
}

/// The network `radio` on the interface `interface`, discovered by multicast to `port`.
fn radio(interface: &str, port: u16) -> TestResult<Discovered> {
    let mut network = Network::new(NetworkName::new("radio")?);
    network.interfaces = vec![interface.parse()?];
    let coverage = Coverage::Networks(vec![network]);
    Ok((coverage, Discovery::LinkLocal { port }))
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
    let coverage = radio(&interface()?, free_port()?)?;
    let (_transport, beacon) = node(coverage)?;
    beacon.rescan().await?;
    let event = next(&beacon).await?;
    let BeaconEvent::AttachmentUp {
        attachment,
        network,
        addrs,
        ..
    } = event
    else {
        return Err(format!("expected AttachmentUp, got {event:?}").into());
    };
    assert_eq!(attachment, self::attachment(&interface()?)?);
    assert_eq!(network, NetworkName::new("radio")?);
    let [addr] = addrs.as_slice() else {
        return Err(format!("announced {addrs:?}").into());
    };
    let announced = decode_addr(addr).ok_or("an address nobody can read")?;
    assert_eq!(announced.ip(), LINK_LOCAL);
    assert_ne!(announced.port(), 0);
    assert_eq!(
        beacon.decode_addr(attachment, addr),
        Some(QuicAddr {
            over: Over::Attachment(attachment),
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

/// The loopback interface comes up when named, so a node with no list leaves it out by
/// choice.
#[tokio::test]
#[ignore = "needs a loopback interface with a link-local address and multicast: cargo xtask link-local"]
async fn all_interfaces_skip_loopback() -> TestResult {
    let loopback = loopback()?;
    let on_loopback = attachment(&loopback)?;
    let (_named, named) = node(radio(&loopback, 0)?)?;
    assert!(matches!(
        next(&named).await?,
        BeaconEvent::AttachmentUp { attachment, .. } if attachment == on_loopback
    ));
    let port = free_port()?;
    let (_any, any) = node((Coverage::AnyInterface, Discovery::LinkLocal { port }))?;
    let up = drain(&any).await?;
    assert!(
        up.iter().all(|event| matches!(
            event,
            BeaconEvent::AttachmentUp { attachment, network: NetworkName::DEFAULT, routable, .. }
                if *attachment != on_loopback && routable.is_empty()
        )),
        "{up:?}"
    );
    Ok(())
}

#[tokio::test]
async fn an_unknown_interface_name_never_comes_up() -> TestResult {
    let (_transport, unknown) = node(radio("no-such-if0", 0)?)?;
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
    let (_transport, beacon) = node((Coverage::AnyInterface, Discovery::None))?;
    let on = AttachmentId::from_raw(7);
    for addr in ["[fe80::abcd]:7101", "[2001:db8::1]:7101", "192.0.2.1:7101"] {
        let addr: SocketAddr = addr.parse()?;
        assert_eq!(
            beacon.decode_addr(on, &encode_addr(addr)),
            Some(QuicAddr {
                over: Over::Attachment(on),
                addr
            })
        );
    }
    assert_eq!(beacon.decode_addr(on, &[6; 18]), None);
    Ok(())
}

/// Without a list the one endpoint dials over any interface, whether or not the host has
/// one besides loopback, so the node is on its network from the start.
#[tokio::test]
async fn a_node_with_no_list_of_networks_is_on_the_default_one_whatever_its_interfaces()
-> TestResult {
    let (_transport, beacon) = node((Coverage::AnyInterface, Discovery::None))?;
    assert_eq!(
        drain(&beacon).await?,
        [BeaconEvent::AttachmentUp {
            attachment: ANY_LINK,
            network: NetworkName::DEFAULT,
            addrs: Vec::new(),
            routable: Vec::new(),
        }]
    );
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

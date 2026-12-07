//! IPv6 link-local beacons. Two beacons that hear each other over a real link are
//! played by the netns run (`cargo xtask ddil-netns`), where every link comes up
//! through them. The ignored tests need an interface with `fe80::1` that carries
//! multicast, named by `MESH_LINK_LOCAL_INTERFACE`, and a loopback interface with a
//! link-local address that carries multicast: `cargo xtask link-local` runs them in a
//! network namespace it gives both, and on macOS `lo0` is both.

use std::net::{Ipv6Addr, SocketAddr, SocketAddrV6};
use std::time::Duration;

use messaging_link::{AttachmentId, Beacon, BeaconEvent, Preference};
use messaging_link_quinn::{
    BeaconConfig, InterfaceSelection, LinkLocalBeacon, decode_addr, encode_addr,
};
use nix::net::if_::InterfaceFlags;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PATIENCE: Duration = Duration::from_secs(5);

const LINK_LOCAL: Ipv6Addr = Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1);

fn config(interfaces: &[&str], port: u16, quic_port: u16) -> BeaconConfig {
    BeaconConfig {
        interfaces: InterfaceSelection::Named(interfaces.iter().map(|s| (*s).to_owned()).collect()),
        port,
        ..BeaconConfig::new(quic_port)
    }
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

/// A port no socket holds now, for beacons that send to their group port.
fn free_port() -> std::io::Result<u16> {
    Ok(std::net::UdpSocket::bind("[::]:0")?.local_addr()?.port())
}

async fn next(beacon: &LinkLocalBeacon) -> TestResult<BeaconEvent> {
    Ok(tokio::time::timeout(PATIENCE, beacon.recv()).await??)
}

async fn on(interface: &str, port: u16) -> TestResult<(LinkLocalBeacon, AttachmentId)> {
    let beacon = LinkLocalBeacon::bind(config(&[interface], port, 7_101))?;
    beacon.rescan().await?;
    let event = tokio::time::timeout(PATIENCE, beacon.recv())
        .await
        .map_err(|_| format!("{interface} did not come up"))??;
    match event {
        BeaconEvent::AttachmentUp { attachment, .. } => Ok((beacon, attachment)),
        other => Err(format!("expected {interface} to come up first, got {other:?}").into()),
    }
}

async fn next_datagram(beacon: &LinkLocalBeacon) -> TestResult<(AttachmentId, Vec<u8>)> {
    match next(beacon).await? {
        BeaconEvent::Datagram { attachment, bytes } => Ok((attachment, bytes)),
        other => Err(format!("expected a datagram, got {other:?}").into()),
    }
}

async fn drain(beacon: &LinkLocalBeacon) -> TestResult<Vec<BeaconEvent>> {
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
    let beacon = LinkLocalBeacon::bind(config(&[&interface()?], free_port()?, 7_101))?;
    beacon.rescan().await?;
    let event = next(&beacon).await?;
    let BeaconEvent::AttachmentUp {
        attachment,
        addrs,
        preference,
    } = event
    else {
        return Err(format!("expected AttachmentUp, got {event:?}").into());
    };
    assert_ne!(attachment.as_raw(), 0);
    assert_eq!(preference, Preference::default());
    assert_eq!(
        addrs,
        vec![encode_addr(SocketAddr::from((LINK_LOCAL, 7_101)))]
    );
    assert_eq!(
        addrs
            .first()
            .and_then(|addr| beacon.decode_addr(attachment, addr)),
        Some(SocketAddr::V6(SocketAddrV6::new(
            LINK_LOCAL,
            7_101,
            0,
            attachment.as_raw()
        )))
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

/// The preference an attachment comes up with is the one the beacon's table gives
/// its interface by name, as a link over it gets, else the default.
#[tokio::test]
#[ignore = "needs an interface with fe80::1 that carries multicast: cargo xtask link-local"]
async fn rescan_reports_an_interface_with_the_preference_the_table_gives_it_by_name() -> TestResult
{
    let interface = interface()?;
    for (table, expected) in [
        (
            vec![(interface.as_str(), 7), ("en0", 3)],
            Preference::from_raw(7),
        ),
        (vec![("en0", 3)], Preference::default()),
    ] {
        let beacon = LinkLocalBeacon::bind(BeaconConfig {
            interface_preference: table
                .iter()
                .map(|&(name, preference)| (name.to_owned(), Preference::from_raw(preference)))
                .collect(),
            ..config(&[&interface], 0, 7_101)
        })?;
        beacon.rescan().await?;
        let event = next(&beacon).await?;
        let BeaconEvent::AttachmentUp { preference, .. } = event else {
            return Err(format!("expected AttachmentUp, got {event:?}").into());
        };
        assert_eq!(preference, expected, "table {table:?}");
    }
    Ok(())
}

#[tokio::test]
#[ignore = "needs an interface with fe80::1 that carries multicast: cargo xtask link-local"]
async fn a_unicast_datagram_to_the_group_port_is_not_received() -> TestResult {
    let port = free_port()?;
    let (beacon, interface) = on(&interface()?, port).await?;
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

/// The loopback interface comes up when named, so `All` leaves it out by choice.
#[tokio::test]
#[ignore = "needs a loopback interface with a link-local address and multicast: cargo xtask link-local"]
async fn all_interfaces_skip_loopback() -> TestResult {
    let all = LinkLocalBeacon::bind(BeaconConfig {
        port: 0,
        ..BeaconConfig::new(7_101)
    })?;
    let (_named, loopback) = on(&loopback()?, 0).await?;
    all.rescan().await?;
    let all_events = drain(&all).await?;
    assert!(
        all_events.iter().all(|event| matches!(
            event,
            BeaconEvent::AttachmentUp { attachment, .. } if *attachment != loopback
        )),
        "{all_events:?}"
    );
    Ok(())
}

#[tokio::test]
async fn an_unknown_interface_name_never_comes_up() {
    let unknown = LinkLocalBeacon::bind(config(&["no-such-if0"], 0, 7_101)).unwrap();
    unknown.rescan().await.unwrap();
    let event = tokio::time::timeout(Duration::from_millis(300), unknown.recv()).await;
    assert!(event.is_err(), "{event:?}");
}

#[tokio::test]
async fn decode_addr_scopes_link_local_addresses_to_the_interface_heard_on() {
    let beacon = LinkLocalBeacon::bind(config(&[], 0, 7_101)).unwrap();
    let on = AttachmentId::from_raw(7);
    let link_local: SocketAddr = "[fe80::abcd]:7101".parse().unwrap();
    assert_eq!(
        beacon.decode_addr(on, &encode_addr(link_local)),
        Some("[fe80::abcd%7]:7101".parse().unwrap())
    );
    let global: SocketAddr = "[2001:db8::1]:7101".parse().unwrap();
    assert_eq!(beacon.decode_addr(on, &encode_addr(global)), Some(global));
    let v4: SocketAddr = "192.0.2.1:7101".parse().unwrap();
    assert_eq!(beacon.decode_addr(on, &encode_addr(v4)), None);
    assert_eq!(beacon.decode_addr(on, &[6; 18]), None);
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

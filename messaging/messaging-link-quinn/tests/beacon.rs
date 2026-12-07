//! IPv6 link-local beacons. Socket tests run over macOS `lo0`, which has `fe80::1` and
//! carries multicast; Linux `lo` has neither.

use std::net::SocketAddr;
#[cfg(target_os = "macos")]
use std::net::{Ipv6Addr, SocketAddrV6};

use messaging_link::{AttachmentId, Beacon};
#[cfg(target_os = "macos")]
use messaging_link::{BeaconEvent, Preference};
use messaging_link_quinn::{
    BeaconConfig, InterfaceSelection, LinkLocalBeacon, decode_addr, encode_addr,
};

#[cfg(target_os = "macos")]
const PATIENCE: std::time::Duration = std::time::Duration::from_secs(5);

#[cfg(target_os = "macos")]
const LO0_LINK_LOCAL: Ipv6Addr = Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1);

fn config(interfaces: &[&str], port: u16, quic_port: u16) -> BeaconConfig {
    BeaconConfig {
        interfaces: InterfaceSelection::Named(interfaces.iter().map(|s| (*s).to_owned()).collect()),
        port,
        ..BeaconConfig::new(quic_port)
    }
}

#[cfg(target_os = "macos")]
type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

/// A port no socket holds now, for beacons that send to their group port.
#[cfg(target_os = "macos")]
fn free_port() -> std::io::Result<u16> {
    Ok(std::net::UdpSocket::bind("[::]:0")?.local_addr()?.port())
}

#[cfg(target_os = "macos")]
async fn next(beacon: &LinkLocalBeacon) -> TestResult<BeaconEvent> {
    Ok(tokio::time::timeout(PATIENCE, beacon.recv()).await??)
}

#[cfg(target_os = "macos")]
async fn on_lo0(port: u16, quic_port: u16) -> TestResult<(LinkLocalBeacon, AttachmentId)> {
    let beacon = LinkLocalBeacon::bind(config(&["lo0"], port, quic_port))?;
    beacon.rescan().await?;
    match next(&beacon).await? {
        BeaconEvent::AttachmentUp { attachment, .. } => Ok((beacon, attachment)),
        other => Err(format!("expected lo0 to come up first, got {other:?}").into()),
    }
}

#[cfg(target_os = "macos")]
async fn next_datagram(beacon: &LinkLocalBeacon) -> TestResult<(AttachmentId, Vec<u8>)> {
    match next(beacon).await? {
        BeaconEvent::Datagram { attachment, bytes } => Ok((attachment, bytes)),
        other => Err(format!("expected a datagram, got {other:?}").into()),
    }
}

#[cfg(target_os = "macos")]
async fn drain(beacon: &LinkLocalBeacon) -> TestResult<Vec<BeaconEvent>> {
    let mut events = Vec::new();
    while let Ok(event) =
        tokio::time::timeout(std::time::Duration::from_millis(300), beacon.recv()).await
    {
        events.push(event?);
    }
    Ok(events)
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn rescan_reports_lo0_with_its_link_local_address_and_the_quic_port_once() {
    let beacon = LinkLocalBeacon::bind(config(&["lo0"], free_port().unwrap(), 7_101)).unwrap();
    beacon.rescan().await.unwrap();
    let BeaconEvent::AttachmentUp {
        attachment,
        addrs,
        preference,
    } = next(&beacon).await.unwrap()
    else {
        panic!("expected AttachmentUp");
    };
    assert_ne!(attachment.as_raw(), 0);
    assert_eq!(preference, Preference::default());
    assert_eq!(
        addrs,
        vec![encode_addr(SocketAddr::from((LO0_LINK_LOCAL, 7_101)))]
    );
    assert_eq!(
        beacon.decode_addr(attachment, &addrs[0]),
        Some(SocketAddr::V6(SocketAddrV6::new(
            LO0_LINK_LOCAL,
            7_101,
            0,
            attachment.as_raw()
        )))
    );

    beacon.rescan().await.unwrap();
    beacon.send(attachment, b"marker".to_vec()).await.unwrap();
    assert_eq!(
        next_datagram(&beacon).await.unwrap(),
        (attachment, b"marker".to_vec()),
        "an unchanged interface was reported again"
    );
}

/// The preference an attachment comes up with is the one the beacon's table gives
/// its interface by name, as a link over it gets, else the default.
#[cfg(target_os = "macos")]
#[tokio::test]
async fn rescan_reports_lo0_with_the_preference_the_table_gives_it_by_name() -> TestResult<()> {
    for (table, expected) in [
        (&[("lo0", 7), ("en0", 3)][..], Preference::from_raw(7)),
        (&[("en0", 3)][..], Preference::default()),
    ] {
        let beacon = LinkLocalBeacon::bind(BeaconConfig {
            interface_preference: table
                .iter()
                .map(|&(name, preference)| (name.to_owned(), Preference::from_raw(preference)))
                .collect(),
            ..config(&["lo0"], 0, 7_101)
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

#[cfg(target_os = "macos")]
#[tokio::test]
async fn two_beacons_on_lo0_hear_each_other_with_the_arrival_interface() {
    let port = free_port().unwrap();
    let (a, lo0) = on_lo0(port, 7_101).await.unwrap();
    let (b, b_lo0) = on_lo0(port, 7_102).await.unwrap();
    assert_eq!(lo0, b_lo0);

    a.send(lo0, b"from a".to_vec()).await.unwrap();
    assert_eq!(next_datagram(&b).await.unwrap(), (lo0, b"from a".to_vec()));
    assert_eq!(next_datagram(&a).await.unwrap(), (lo0, b"from a".to_vec()));

    b.send(lo0, b"from b".to_vec()).await.unwrap();
    assert_eq!(next_datagram(&a).await.unwrap(), (lo0, b"from b".to_vec()));
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn a_unicast_datagram_to_the_group_port_is_not_received() {
    let port = free_port().unwrap();
    let (beacon, lo0) = on_lo0(port, 7_101).await.unwrap();
    let sender = std::net::UdpSocket::bind("[::1]:0").unwrap();
    sender.send_to(b"unicast", ("::1", port)).unwrap();
    sender
        .send_to(
            b"unicast",
            SocketAddrV6::new(LO0_LINK_LOCAL, port, 0, lo0.as_raw()),
        )
        .unwrap();
    beacon.send(lo0, b"multicast".to_vec()).await.unwrap();
    assert_eq!(
        next_datagram(&beacon).await.unwrap(),
        (lo0, b"multicast".to_vec()),
        "a unicast datagram was received"
    );
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn all_interfaces_skip_loopback_and_unknown_names_never_come_up() {
    let all = LinkLocalBeacon::bind(BeaconConfig {
        port: 0,
        ..BeaconConfig::new(7_101)
    })
    .unwrap();
    let unknown = LinkLocalBeacon::bind(config(&["no-such-if0"], 0, 7_101)).unwrap();
    let (_lo0_beacon, lo0) = on_lo0(0, 7_101).await.unwrap();
    all.rescan().await.unwrap();
    unknown.rescan().await.unwrap();
    let all_events = drain(&all).await.unwrap();
    assert!(
        all_events.iter().all(|event| matches!(
            event,
            BeaconEvent::AttachmentUp { attachment, .. } if *attachment != lo0
        )),
        "{all_events:?}"
    );
    assert_eq!(drain(&unknown).await.unwrap(), vec![]);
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

//! IPv6 link-local beacons: what holds without an interface that carries link-local
//! multicast. Two beacons that hear each other over a real link are played by the
//! netns run (`cargo xtask ddil-netns`), where every link comes up through them.

use std::net::SocketAddr;
use std::time::Duration;

use messaging_link::{AttachmentId, Beacon};
use messaging_link_quinn::{
    BeaconConfig, InterfaceSelection, LinkLocalBeacon, decode_addr, encode_addr,
};

fn config(interfaces: &[&str], port: u16, quic_port: u16) -> BeaconConfig {
    BeaconConfig {
        interfaces: InterfaceSelection::Named(interfaces.iter().map(|s| (*s).to_owned()).collect()),
        port,
        ..BeaconConfig::new(quic_port)
    }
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

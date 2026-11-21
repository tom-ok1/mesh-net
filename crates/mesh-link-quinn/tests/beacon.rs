use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::Duration;

use mesh_link::Beacon;
use mesh_link_quinn::{MulticastBeacon, decode_addr, encode_addr};

const GROUP: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::new(239, 255, 77, 9), 47_709);

fn local(port: u16) -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, port))
}

#[tokio::test]
async fn beacons_on_one_host_hear_each_other_and_report_their_listen_address() {
    let a = MulticastBeacon::join(GROUP, local(7_101)).unwrap();
    let b = MulticastBeacon::join(GROUP, local(7_102)).unwrap();
    a.send(b"from a".to_vec()).await.unwrap();
    let heard = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let datagram = b.recv().await.unwrap();
            if datagram == b"from a" {
                return datagram;
            }
        }
    })
    .await
    .expect("b never heard a");
    assert_eq!(heard, b"from a");
    assert_eq!(a.local_addrs(), vec![encode_addr(local(7_101))]);
    assert_eq!(b.decode_addr(&a.local_addrs()[0]), Some(local(7_101)));
}

#[tokio::test]
async fn an_unspecified_or_ipv6_listen_address_cannot_be_announced() {
    assert!(
        MulticastBeacon::join(GROUP, SocketAddr::from((Ipv4Addr::UNSPECIFIED, 7_101))).is_err()
    );
    assert!(MulticastBeacon::join(GROUP, "[::1]:7101".parse().unwrap()).is_err());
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

#[tokio::test]
async fn a_unicast_datagram_to_the_group_port_is_not_received() {
    let group = SocketAddrV4::new(Ipv4Addr::new(239, 255, 77, 10), 47_710);
    let beacon = MulticastBeacon::join(group, local(7_103)).unwrap();
    let sender = std::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    sender
        .send_to(b"unicast", (Ipv4Addr::LOCALHOST, group.port()))
        .unwrap();
    let got = tokio::time::timeout(Duration::from_millis(500), beacon.recv()).await;
    assert!(got.is_err(), "beacon accepted a unicast datagram: {got:?}");
}

//! Real QUIC handshakes over 127.0.0.1. The scoped ones run over an interface with
//! `fe80::1`, named by `MESH_LINK_LOCAL_INTERFACE`: `cargo xtask link-local` runs them in
//! a network namespace with such an interface, and on macOS `lo0` is one.

use std::net::SocketAddr;

use messaging_identity::public_key;
use messaging_link::{
    Lane, LaneSender, LinkErrorKind, LinkReceiver, LinkSender, MAX_MESSAGE_LEN, PeerKey, Transport,
};
use messaging_link_quinn::{Over, QuicAddr, QuinnTransport};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PATIENCE: std::time::Duration = std::time::Duration::from_secs(3);

fn key(seed: u8) -> PeerKey {
    PeerKey::from_bytes(public_key([seed; 32]))
}

fn transport(seed: u8, trusted: &[u8]) -> TestResult<QuinnTransport> {
    let addr: SocketAddr = "127.0.0.1:0".parse()?;
    let trusted = messaging_testkit::members(trusted)?;
    Ok(QuinnTransport::bind(addr, [seed; 32], &trusted)?)
}

#[tokio::test]
async fn trusted_peers_authenticate_and_exchange_messages_both_ways() {
    let a = transport(1, &[1, 2]).unwrap();
    let b = transport(2, &[1, 2]).unwrap();
    let b_addr = b.local_addr().unwrap();

    let (dialed, accepted) = tokio::join!(async { a.connect(&b_addr.into()).await }, b.accept());
    let mut at_a = dialed.unwrap();
    let mut at_b = accepted.unwrap();
    assert_eq!(at_a.peer, key(2));
    assert_eq!(at_b.peer, key(1));

    at_a.sender
        .lane(Lane::new(0).unwrap())
        .send(b"ping".to_vec())
        .await
        .unwrap();
    at_a.sender
        .lane(Lane::new(0).unwrap())
        .send(vec![7; MAX_MESSAGE_LEN])
        .await
        .unwrap();
    assert_eq!(at_b.receiver.recv().await.unwrap(), b"ping");
    assert_eq!(
        at_b.receiver.recv().await.unwrap(),
        vec![7; MAX_MESSAGE_LEN]
    );
    at_b.sender
        .lane(Lane::new(0).unwrap())
        .send(b"pong".to_vec())
        .await
        .unwrap();
    assert_eq!(at_a.receiver.recv().await.unwrap(), b"pong");
}

/// Each end of a link samples what QUIC measures on its path: a round trip measured
/// on loopback, so shorter than the one second QUIC assumes before it has measured
/// one, the packets it sent, which grow with the messages it sends, and a window and
/// a datagram size no smaller than the 1 200 bytes every QUIC path carries.
#[tokio::test]
async fn each_end_samples_its_path_and_its_sent_packets_grow_with_traffic() -> TestResult {
    const INITIAL_RTT: std::time::Duration = std::time::Duration::from_secs(1);
    const QUIC_MIN_DATAGRAM: u64 = 1_200;
    let a = transport(1, &[1, 2])?;
    let b = transport(2, &[1, 2])?;
    let b_addr = b.local_addr()?;
    let (dialed, accepted) = tokio::join!(async { a.connect(&b_addr.into()).await }, b.accept());
    let (mut at_a, mut at_b) = (dialed?, accepted?);
    let before = at_a.sender.sample().ok_or("a QUIC link sampled nothing")?;

    let mut lane = at_a.sender.lane(Lane::new(0).ok_or("no lane 0")?);
    for _ in 0..8 {
        lane.send(vec![7; 4 * 1024]).await?;
        assert_eq!(at_b.receiver.recv().await?.len(), 4 * 1024);
    }
    at_b.sender
        .lane(Lane::new(0).ok_or("no lane 0")?)
        .send(b"done".to_vec())
        .await?;
    assert_eq!(at_a.receiver.recv().await?, b"done");

    let after = at_a.sender.sample().ok_or("a QUIC link sampled nothing")?;
    let accepting = at_b.sender.sample().ok_or("a QUIC link sampled nothing")?;
    for sample in [after, accepting] {
        assert!(
            sample.rtt > std::time::Duration::ZERO && sample.rtt < INITIAL_RTT,
            "{sample:?}"
        );
        assert!(sample.lost_packets <= sample.sent_packets, "{sample:?}");
        assert!(sample.mtu >= QUIC_MIN_DATAGRAM, "{sample:?}");
        assert!(sample.congestion_window >= sample.mtu, "{sample:?}");
    }
    assert!(
        after.sent_packets >= before.sent_packets + 8 * 4 * 1024 / after.mtu,
        "before {before:?}, after {after:?}"
    );
    Ok(())
}

#[tokio::test]
async fn server_refuses_an_untrusted_dialer() {
    let stranger = transport(9, &[1, 9]).unwrap();
    let b = transport(1, &[1, 2]).unwrap();
    let b_addr = b.local_addr().unwrap();
    let (_dialed, accepted) = tokio::join!(
        async { stranger.connect(&b_addr.into()).await },
        tokio::time::timeout(PATIENCE, b.accept())
    );
    assert!(
        !matches!(accepted, Ok(Ok(_))),
        "server accepted an untrusted dialer"
    );
}

/// A dial whose handshake one end refuses for the other's key fails as untrusted,
/// whichever end refused: the dialer tells it from an address that reached no one.
#[tokio::test]
async fn a_dial_refused_for_a_key_fails_as_untrusted_at_either_end() -> TestResult {
    for (dialer, server) in [((1, [1, 2]), (9, [1, 9])), ((1, [1, 9]), (9, [9, 2]))] {
        let a = transport(dialer.0, &dialer.1)?;
        let b = transport(server.0, &server.1)?;
        let addr = b.local_addr()?;
        let (dialed, _accepted) = tokio::join!(
            tokio::time::timeout(PATIENCE, async { a.connect(&addr.into()).await }),
            tokio::time::timeout(PATIENCE, b.accept())
        );
        let refused = dialed?
            .err()
            .ok_or("a dial whose handshake an end refused took a link")?;
        assert_eq!(
            refused.kind(),
            LinkErrorKind::Untrusted,
            "dialer {dialer:?}, server {server:?}: {refused}"
        );
    }
    Ok(())
}

/// The acceptor never holds a connection that was meant for another member: it would take
/// it for a new link of the dialer and close the one it has.
#[tokio::test]
async fn a_dial_meant_for_another_member_gives_neither_end_a_link() -> TestResult {
    let members = [1, 2, 3];
    let a = transport(1, &members)?;
    let b = transport(2, &members)?;
    let addr = b.local_addr()?;
    let (meant, there) = (key(3), key(2));
    let (dialed, accepted) = tokio::join!(
        tokio::time::timeout(PATIENCE, async { a.connect_to(&addr.into(), &meant).await }),
        tokio::time::timeout(PATIENCE, b.accept())
    );
    let refused = dialed?.err().ok_or("reached 2 and took it for 3")?;
    assert_eq!(refused.kind(), LinkErrorKind::Untrusted, "{refused}");
    assert!(accepted.is_err(), "the acceptor took a link");
    for _ in 0..2 {
        let (dialed, accepted) = tokio::join!(
            tokio::time::timeout(PATIENCE, async { a.connect_to(&addr.into(), &there).await }),
            tokio::time::timeout(PATIENCE, b.accept())
        );
        assert_eq!((dialed??.peer, accepted??.peer), (there, key(1)));
    }
    let (dialed, _) = tokio::join!(
        tokio::time::timeout(PATIENCE, async { a.connect_to(&addr.into(), &meant).await }),
        tokio::time::timeout(PATIENCE, b.accept())
    );
    assert!(dialed?.is_err(), "a session with 2 passed for 3");
    Ok(())
}

#[tokio::test]
async fn oversized_message_is_refused_before_sending() {
    let a = transport(1, &[1, 2]).unwrap();
    let b = transport(2, &[1, 2]).unwrap();
    let b_addr = b.local_addr().unwrap();
    let (dialed, _accepted) = tokio::join!(async { a.connect(&b_addr.into()).await }, b.accept());
    let err = dialed
        .unwrap()
        .sender
        .lane(Lane::new(0).unwrap())
        .send(vec![0; MAX_MESSAGE_LEN + 1])
        .await
        .unwrap_err();
    assert_eq!(err.kind(), LinkErrorKind::MessageTooLarge);
}

fn transport_at(addr: &str, seed: u8, trusted: &[u8]) -> TestResult<QuinnTransport> {
    let trusted = messaging_testkit::members(trusted)?;
    Ok(QuinnTransport::bind(addr.parse()?, [seed; 32], &trusted)?)
}

async fn exchange(from: &QuinnTransport, listener: &QuinnTransport, to: SocketAddr) -> TestResult {
    let (dialed, accepted) = tokio::join!(
        tokio::time::timeout(PATIENCE, async { from.connect(&to.into()).await }),
        tokio::time::timeout(PATIENCE, listener.accept())
    );
    let mut at_dialer = dialed??;
    let mut at_listener = accepted??;
    at_dialer
        .sender
        .lane(Lane::new(0).ok_or("no lane 0")?)
        .send(b"ping".to_vec())
        .await?;
    assert_eq!(at_listener.receiver.recv().await?, b"ping", "{to}");
    at_listener
        .sender
        .lane(Lane::new(0).ok_or("no lane 0")?)
        .send(b"pong".to_vec())
        .await?;
    assert_eq!(at_dialer.receiver.recv().await?, b"pong", "{to}");
    Ok(())
}

#[tokio::test]
async fn a_dual_stack_listener_accepts_ipv4_and_ipv6_dials() {
    let listener = transport_at("[::]:0", 2, &[1, 2]).unwrap();
    let port = listener.local_addr().unwrap().port();
    let v4_dialer = transport_at("127.0.0.1:0", 1, &[1, 2]).unwrap();
    let dual_dialer = transport_at("[::]:0", 1, &[1, 2]).unwrap();
    exchange(
        &v4_dialer,
        &listener,
        SocketAddr::from(([127, 0, 0, 1], port)),
    )
    .await
    .unwrap();
    exchange(
        &dual_dialer,
        &listener,
        SocketAddr::from(([127, 0, 0, 1], port)),
    )
    .await
    .unwrap();
    exchange(
        &dual_dialer,
        &listener,
        SocketAddr::from((std::net::Ipv6Addr::LOCALHOST, port)),
    )
    .await
    .unwrap();
}

/// The index of the interface with `fe80::1`.
fn interface_index() -> TestResult<u32> {
    let name = std::env::var("MESH_LINK_LOCAL_INTERFACE")
        .map_err(|_| "MESH_LINK_LOCAL_INTERFACE names no interface: run cargo xtask link-local")?;
    Ok(nix::net::if_::if_nametoindex(name.as_str())?)
}

#[tokio::test]
#[ignore = "needs an interface with fe80::1: cargo xtask link-local"]
async fn a_dual_stack_listener_accepts_a_dial_to_a_scoped_link_local_address() {
    let interface = interface_index().unwrap();
    let listener = transport_at("[::]:0", 2, &[1, 2]).unwrap();
    let port = listener.local_addr().unwrap().port();
    let dialer = transport_at("[::]:0", 1, &[1, 2]).unwrap();
    let scoped = SocketAddr::V6(std::net::SocketAddrV6::new(
        std::net::Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1),
        port,
        0,
        interface,
    ));
    assert_eq!(scoped.to_string(), format!("[fe80::1%{interface}]:{port}"));
    exchange(&dialer, &listener, scoped).await.unwrap();
}

/// An announcement holds the address without a scope, which the sender cannot know: the
/// attachment it was heard on says over which interface to dial.
#[tokio::test]
#[ignore = "needs an interface with fe80::1: cargo xtask link-local"]
async fn a_link_local_address_is_dialed_on_the_attachment_it_was_heard_on() -> TestResult {
    let interface = messaging_link::AttachmentId::from_raw(interface_index()?);
    let listener = transport_at("[::]:0", 2, &[1, 2])?;
    let port = listener.local_addr()?.port();
    let from = transport_at("[::]:0", 1, &[1, 2])?;
    let heard = QuicAddr {
        over: Over::Attachment(interface),
        addr: format!("[fe80::1]:{port}").parse()?,
    };
    let (dialed, _accepted) = tokio::join!(
        tokio::time::timeout(PATIENCE, from.connect(&heard)),
        tokio::time::timeout(PATIENCE, listener.accept())
    );
    assert_eq!(dialed??.attachment, Some(interface));
    Ok(())
}

#[tokio::test]
#[ignore = "needs an interface with fe80::1: cargo xtask link-local"]
async fn a_link_to_a_scoped_link_local_address_reports_the_scope_as_its_attachment_at_both_ends() {
    let interface = interface_index().unwrap();
    let listener = transport_at("[::]:0", 2, &[1, 2]).unwrap();
    let port = listener.local_addr().unwrap().port();
    let from = transport_at("[::]:0", 1, &[1, 2]).unwrap();
    let scoped = SocketAddr::V6(std::net::SocketAddrV6::new(
        std::net::Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1),
        port,
        0,
        interface,
    ));
    let (dialed, accepted) = tokio::join!(
        tokio::time::timeout(PATIENCE, async { from.connect(&scoped.into()).await }),
        tokio::time::timeout(PATIENCE, listener.accept())
    );
    let on_interface = Some(messaging_link::AttachmentId::from_raw(interface));
    assert_eq!(dialed.unwrap().unwrap().attachment, on_interface, "dialer");
    assert_eq!(
        accepted.unwrap().unwrap().attachment,
        on_interface,
        "listener"
    );
}

#[tokio::test]
async fn a_link_to_an_address_without_a_scope_reports_no_attachment() {
    let listener = transport_at("[::]:0", 2, &[1, 2]).unwrap();
    let port = listener.local_addr().unwrap().port();
    let from = transport_at("[::]:0", 1, &[1, 2]).unwrap();
    for to in [
        SocketAddr::from(([127, 0, 0, 1], port)),
        SocketAddr::from((std::net::Ipv6Addr::LOCALHOST, port)),
    ] {
        let (dialed, accepted) = tokio::join!(
            tokio::time::timeout(PATIENCE, async { from.connect(&to.into()).await }),
            tokio::time::timeout(PATIENCE, listener.accept())
        );
        assert_eq!(dialed.unwrap().unwrap().attachment, None, "dialer to {to}");
        assert_eq!(
            accepted.unwrap().unwrap().attachment,
            None,
            "listener from {to}"
        );
    }
}

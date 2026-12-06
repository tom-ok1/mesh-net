//! Real QUIC handshakes over 127.0.0.1.

mod common;

use std::net::SocketAddr;

use messaging_identity::public_key;
use messaging_link::{
    Lane, LaneSender, LinkErrorKind, LinkReceiver, LinkSender, MAX_MESSAGE_LEN, PeerKey, Transport,
};
use messaging_link_quinn::QuinnTransport;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PATIENCE: std::time::Duration = std::time::Duration::from_secs(3);

fn key(seed: u8) -> PeerKey {
    PeerKey::from_bytes(public_key([seed; 32]))
}

fn transport(seed: u8, trusted: &[u8]) -> TestResult<QuinnTransport> {
    let addr: SocketAddr = "127.0.0.1:0".parse()?;
    let trusted = common::members(trusted)?;
    Ok(QuinnTransport::bind(addr, [seed; 32], &trusted)?)
}

#[tokio::test]
async fn trusted_peers_authenticate_and_exchange_messages_both_ways() {
    let a = transport(1, &[1, 2]).unwrap();
    let b = transport(2, &[1, 2]).unwrap();
    let b_addr = b.local_addr().unwrap();

    let (dialed, accepted) = tokio::join!(a.connect(&b_addr), b.accept());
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

#[tokio::test]
async fn server_refuses_an_untrusted_dialer() {
    let stranger = transport(9, &[1, 9]).unwrap();
    let b = transport(1, &[1, 2]).unwrap();
    let b_addr = b.local_addr().unwrap();
    let (_dialed, accepted) = tokio::join!(
        stranger.connect(&b_addr),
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
            tokio::time::timeout(PATIENCE, a.connect(&addr)),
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

#[tokio::test]
async fn oversized_message_is_refused_before_sending() {
    let a = transport(1, &[1, 2]).unwrap();
    let b = transport(2, &[1, 2]).unwrap();
    let b_addr = b.local_addr().unwrap();
    let (dialed, _accepted) = tokio::join!(a.connect(&b_addr), b.accept());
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
    let trusted = common::members(trusted)?;
    Ok(QuinnTransport::bind(addr.parse()?, [seed; 32], &trusted)?)
}

async fn exchange(from: &QuinnTransport, listener: &QuinnTransport, to: SocketAddr) -> TestResult {
    let (dialed, accepted) = tokio::join!(
        tokio::time::timeout(PATIENCE, from.connect(&to)),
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

#[cfg(target_os = "macos")]
#[tokio::test]
async fn a_dual_stack_listener_accepts_a_dial_to_a_scoped_link_local_address() {
    let lo0 = nix::net::if_::if_nametoindex("lo0").unwrap();
    let listener = transport_at("[::]:0", 2, &[1, 2]).unwrap();
    let port = listener.local_addr().unwrap().port();
    let dialer = transport_at("[::]:0", 1, &[1, 2]).unwrap();
    let scoped = SocketAddr::V6(std::net::SocketAddrV6::new(
        std::net::Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1),
        port,
        0,
        lo0,
    ));
    assert_eq!(scoped.to_string(), format!("[fe80::1%{lo0}]:{port}"));
    exchange(&dialer, &listener, scoped).await.unwrap();
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn a_link_to_a_scoped_link_local_address_reports_the_scope_as_its_attachment_at_both_ends() {
    let lo0 = nix::net::if_::if_nametoindex("lo0").unwrap();
    let listener = transport_at("[::]:0", 2, &[1, 2]).unwrap();
    let port = listener.local_addr().unwrap().port();
    let from = transport_at("[::]:0", 1, &[1, 2]).unwrap();
    let scoped = SocketAddr::V6(std::net::SocketAddrV6::new(
        std::net::Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1),
        port,
        0,
        lo0,
    ));
    let (dialed, accepted) = tokio::join!(
        tokio::time::timeout(PATIENCE, from.connect(&scoped)),
        tokio::time::timeout(PATIENCE, listener.accept())
    );
    let on_lo0 = Some(messaging_link::Attachment::from_index(lo0));
    assert_eq!(dialed.unwrap().unwrap().attachment, on_lo0, "dialer");
    assert_eq!(accepted.unwrap().unwrap().attachment, on_lo0, "listener");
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
            tokio::time::timeout(PATIENCE, from.connect(&to)),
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

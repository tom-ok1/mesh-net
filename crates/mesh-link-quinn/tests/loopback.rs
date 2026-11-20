//! Real QUIC handshakes over 127.0.0.1.

use std::net::SocketAddr;

use mesh_identity::{NodeKey, TrustedKeys};
use mesh_link::{LinkErrorKind, LinkReceiver, LinkSender, MAX_MESSAGE_LEN, PeerKey, Transport};
use mesh_link_quinn::QuinnTransport;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PATIENCE: std::time::Duration = std::time::Duration::from_secs(3);

fn key(seed: u8) -> PeerKey {
    PeerKey::from_bytes(*NodeKey::from_seed([seed; 32]).node_id().as_bytes())
}

fn transport(seed: u8, trusted: &[u8]) -> TestResult<QuinnTransport> {
    let addr: SocketAddr = "127.0.0.1:0".parse()?;
    let trusted = TrustedKeys::new(
        trusted
            .iter()
            .map(|s| NodeKey::from_seed([*s; 32]).node_id()),
    )?;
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

    at_a.sender.send(b"ping".to_vec()).await.unwrap();
    at_a.sender.send(vec![7; MAX_MESSAGE_LEN]).await.unwrap();
    assert_eq!(at_b.receiver.recv().await.unwrap(), b"ping");
    assert_eq!(
        at_b.receiver.recv().await.unwrap(),
        vec![7; MAX_MESSAGE_LEN]
    );
    at_b.sender.send(b"pong".to_vec()).await.unwrap();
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

#[tokio::test]
async fn dialer_refuses_an_untrusted_server() {
    let a = transport(1, &[1, 2]).unwrap();
    let stranger = transport(9, &[1, 9]).unwrap();
    let addr = stranger.local_addr().unwrap();
    let (dialed, _accepted) = tokio::join!(
        a.connect(&addr),
        tokio::time::timeout(PATIENCE, stranger.accept())
    );
    assert!(dialed.is_err(), "dialer accepted an untrusted server");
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
        .send(vec![0; MAX_MESSAGE_LEN + 1])
        .await
        .unwrap_err();
    assert_eq!(err.kind(), LinkErrorKind::MessageTooLarge);
}

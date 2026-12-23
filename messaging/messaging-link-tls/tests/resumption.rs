//! The TLS configs of a node, driven in memory by rustls alone: a link set up again with
//! the same member resumes the session, which saves bytes on a slow link, and a session
//! with one member never passes for another.

use std::sync::Arc;

use messaging_identity::public_key;
use messaging_link::PeerKey;
use messaging_link_tls::{TlsConfigs, tls_configs};
use rustls::{ClientConfig, ClientConnection, HandshakeKind, ServerConfig, ServerConnection};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn configs(seed: u8) -> TestResult<TlsConfigs> {
    let members = messaging_testkit::members(&[1, 2, 3])?;
    Ok(tls_configs([seed; 32], &members, b"test")?)
}

/// Runs a handshake and hands the client the tickets of the server.
fn handshake(
    client: &Arc<ClientConfig>,
    server: &Arc<ServerConfig>,
) -> TestResult<Option<HandshakeKind>> {
    let mut client = ClientConnection::new(Arc::clone(client), "mesh".try_into()?)?;
    let mut server = ServerConnection::new(Arc::clone(server))?;
    while client.wants_write() || server.wants_write() {
        let (mut to_server, mut to_client) = (Vec::new(), Vec::new());
        while client.wants_write() {
            client.write_tls(&mut to_server)?;
        }
        let mut unread = to_server.as_slice();
        while !unread.is_empty() {
            server.read_tls(&mut unread)?;
            server.process_new_packets()?;
        }
        while server.wants_write() {
            server.write_tls(&mut to_client)?;
        }
        let mut unread = to_client.as_slice();
        while !unread.is_empty() {
            client.read_tls(&mut unread)?;
            client.process_new_packets()?;
        }
    }
    Ok(client.handshake_kind())
}

#[test]
fn a_member_dialed_again_resumes_its_session_and_no_other_member_passes_with_it() -> TestResult {
    let mut client_of = configs(1)?.client_of;
    let mut to = |seed: u8| {
        client_of
            .remove(&PeerKey::from_bytes(public_key([seed; 32])))
            .map(Arc::new)
            .ok_or("no config for a member")
    };
    let (to_2, to_3) = (to(2)?, to(3)?);
    let (at_2, at_3) = (Arc::new(configs(2)?.server), Arc::new(configs(3)?.server));
    for (to, at) in [(&to_2, &at_2), (&to_3, &at_3)] {
        assert_eq!(handshake(to, at)?, Some(HandshakeKind::Full));
        assert_eq!(handshake(to, at)?, Some(HandshakeKind::Resumed));
    }
    assert!(handshake(&to_3, &at_2).is_err(), "2 passed for 3");
    assert!(handshake(&to_2, &at_3).is_err(), "3 passed for 2");
    Ok(())
}

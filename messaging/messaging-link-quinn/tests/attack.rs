//! Hostile peers built from raw quinn/rustls, aimed at a real `QuinnTransport`.

mod common;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use messaging_identity::public_key;
use messaging_link::{LinkErrorKind, LinkReceiver, Transport};
use messaging_link_quinn::QuinnTransport;
use messaging_link_tls::{TlsConfigs, tls_configs};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
use rustls::sign::CertifiedKey;
use rustls::{DigitallySignedStruct, Error, SignatureScheme};
use tokio::sync::oneshot;
use tokio::time::timeout;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PKCS8_PREFIX: [u8; 16] = [
    0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04, 0x20,
];
const SPKI_PREFIX: [u8; 12] = [
    0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00,
];
const PREAMBLE: u8 = 0x6d;
const PATIENCE: Duration = Duration::from_secs(3);

#[derive(Debug)]
struct TrustAnyServer;

impl ServerCertVerifier for TrustAnyServer {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        Ok(ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        Ok(HandshakeSignatureValid::assertion())
    }
    fn verify_tls13_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        Ok(HandshakeSignatureValid::assertion())
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![SignatureScheme::ED25519]
    }
    fn requires_raw_public_keys(&self) -> bool {
        true
    }
}

fn public(seed: u8) -> [u8; 32] {
    public_key([seed; 32])
}

fn server(seed: u8, trusted: &[u8]) -> TestResult<QuinnTransport> {
    let trusted = common::members(trusted)?;
    Ok(QuinnTransport::bind(
        "127.0.0.1:0".parse()?,
        [seed; 32],
        &trusted,
    )?)
}

fn raw_client(presented_key: [u8; 32], signing_seed: u8) -> TestResult<quinn::Endpoint> {
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse()?)?;
    endpoint.set_default_client_config(raw_client_config(presented_key, signing_seed)?);
    Ok(endpoint)
}

fn raw_client_config(presented_key: [u8; 32], signing_seed: u8) -> TestResult<quinn::ClientConfig> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let pkcs8 = [PKCS8_PREFIX.as_slice(), &[signing_seed; 32]].concat();
    let signing = provider
        .key_provider
        .load_private_key(PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(pkcs8)))?;
    let spki = [SPKI_PREFIX.as_slice(), &presented_key].concat();
    let key = Arc::new(CertifiedKey::new(vec![CertificateDer::from(spki)], signing));
    let mut config = rustls::ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(TrustAnyServer))
        .with_client_cert_resolver(Arc::new(
            rustls::client::AlwaysResolvesClientRawPublicKeys::new(key),
        ));
    config.alpn_protocols = vec![b"mesh/3".to_vec()];
    Ok(quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(config)?,
    )))
}

/// A raw link: the connection and both halves of its stream.
type RawLink = (quinn::Connection, quinn::SendStream, quinn::RecvStream);

/// Dials `to` from `endpoint` and takes the stream the acceptor opens, once it has
/// read the acceptor's preamble.
async fn open_link(endpoint: &quinn::Endpoint, to: SocketAddr) -> TestResult<RawLink> {
    let connection = endpoint.connect(to, "mesh")?.await?;
    let (send, mut recv) = connection.accept_bi().await?;
    let mut preamble = [0u8; 1];
    recv.read_exact(&mut preamble).await?;
    assert_eq!(preamble, [PREAMBLE]);
    Ok((connection, send, recv))
}

#[tokio::test]
async fn dialer_presenting_a_trusted_key_it_does_not_hold_is_refused() {
    let b = server(1, &[1, 2]).unwrap();
    let b_addr = b.local_addr().unwrap();
    let impostor = raw_client(public(2), 9).unwrap();
    let attack = async {
        if let Ok((connection, _send, _recv)) = open_link(&impostor, b_addr).await {
            connection.closed().await;
        }
    };
    let ((), accepted) = tokio::join!(attack, timeout(PATIENCE, b.accept()));
    assert!(
        !matches!(accepted, Ok(Ok(_))),
        "accepted an impostor: {:?}",
        accepted.map(|r| r.map(|l| l.peer))
    );
}

#[tokio::test]
async fn length_prefix_above_the_limit_is_refused_without_allocating() {
    let b = server(1, &[1, 2]).unwrap();
    let b_addr = b.local_addr().unwrap();
    let peer = raw_client(public(2), 2).unwrap();
    let (opened, accepted) = tokio::join!(open_link(&peer, b_addr), b.accept());
    let (_connection, mut send, _recv) = opened.unwrap();
    let mut link = accepted.unwrap();
    send.write_all(&u32::MAX.to_be_bytes()).await.unwrap();
    let received = timeout(PATIENCE, link.receiver.recv()).await;
    assert!(
        matches!(&received, Ok(Err(e)) if e.kind() == LinkErrorKind::MessageTooLarge),
        "got {received:?}"
    );
}

#[tokio::test]
async fn stalled_handshake_from_a_stranger_does_not_block_trusted_peers() {
    let b = server(1, &[1, 2]).unwrap();
    let b_addr = b.local_addr().unwrap();
    let proxy = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy.local_addr().unwrap();
    let (forwarded, first_packet_through) = oneshot::channel();
    let black_hole = async {
        let mut buf = [0u8; 2048];
        if let Ok((n, _)) = proxy.recv_from(&mut buf).await {
            drop(
                proxy
                    .send_to(buf.get(..n).unwrap_or_default(), b_addr)
                    .await,
            );
        }
        let _ = forwarded.send(());
        while proxy.recv_from(&mut buf).await.is_ok() {}
    };
    let stranger = server(9, &[9]).unwrap();
    let stalled = async {
        drop(stranger.connect(None, &proxy_addr).await);
        std::future::pending::<()>().await;
    };
    let a = server(2, &[1, 2]).unwrap();
    let trusted = async {
        first_packet_through.await.unwrap();
        tokio::join!(
            timeout(PATIENCE, a.connect(None, &b_addr)),
            timeout(PATIENCE, b.accept())
        )
    };
    let (dialed, accepted) = tokio::select! {
        () = black_hole => unreachable!("proxy stopped"),
        () = stalled => unreachable!("stranger finished"),
        result = trusted => result,
    };
    assert!(
        matches!(dialed, Ok(Ok(_))),
        "trusted dial blocked by a stranger"
    );
    assert!(
        matches!(accepted, Ok(Ok(_))),
        "accept blocked by a stranger"
    );
}

#[tokio::test]
async fn trusted_peers_that_stall_after_tls_give_their_handshake_slots_back() {
    const SLOTS: usize = 64;
    const QUINN_IDLE_TIMEOUT: Duration = Duration::from_secs(10);
    let b = server(1, &[1, 2]).unwrap();
    let b_addr = b.local_addr().unwrap();
    let mut transport = quinn::TransportConfig::default();
    transport.max_concurrent_bidi_streams(0u32.into());
    transport.keep_alive_interval(Some(Duration::from_secs(2)));
    let mut stalling = raw_client_config(public(2), 2).unwrap();
    stalling.transport_config(Arc::new(transport));
    let attacker = raw_client(public(2), 2).unwrap();
    let a = server(2, &[1, 2]).unwrap();
    let scenario = async {
        let stalled = futures_util::future::try_join_all((0..SLOTS).map(|_| async {
            attacker
                .connect_with(stalling.clone(), b_addr, "mesh")?
                .await
                .map_err(Box::<dyn std::error::Error>::from)
        }))
        .await
        .unwrap();
        let released = timeout(
            QUINN_IDLE_TIMEOUT + Duration::from_secs(2),
            futures_util::future::join_all(stalled.iter().map(quinn::Connection::closed)),
        )
        .await
        .is_ok();
        (released, timeout(PATIENCE, a.connect(None, &b_addr)).await)
    };
    let (accepted, (released, dialed)) = tokio::join!(
        timeout(QUINN_IDLE_TIMEOUT + PATIENCE * 3, b.accept()),
        scenario
    );
    assert!(
        matches!(dialed, Ok(Ok(_))),
        "a dial after the stall failed: {:?}",
        dialed.map(|r| r.map(|l| l.peer))
    );
    assert!(
        matches!(accepted, Ok(Ok(_))),
        "accept yielded no link after the stall"
    );
    assert!(
        released,
        "the acceptor still holds {SLOTS} stalled handshakes after more than 10 s"
    );
}

#[tokio::test]
async fn a_dial_to_a_trusted_acceptor_that_never_opens_the_stream_ends() {
    let trusted = common::members(&[1, 2]).unwrap();
    let TlsConfigs { server, .. } = tls_configs([2; 32], &trusted, b"mesh/3").unwrap();
    let mut server = quinn::ServerConfig::with_crypto(Arc::new(
        quinn::crypto::rustls::QuicServerConfig::try_from(server).unwrap(),
    ));
    let mut transport = quinn::TransportConfig::default();
    transport.keep_alive_interval(Some(Duration::from_secs(2)));
    server.transport_config(Arc::new(transport));
    let acceptor = quinn::Endpoint::server(server, "127.0.0.1:0".parse().unwrap()).unwrap();
    let to = acceptor.local_addr().unwrap();
    let client = QuinnTransport::bind("127.0.0.1:0".parse().unwrap(), [1; 32], &trusted).unwrap();
    let silent = async {
        let _connection = acceptor.accept().await.unwrap().await.unwrap();
        std::future::pending::<()>().await;
    };
    let dialed = tokio::select! {
        () = silent => unreachable!("the silent acceptor finished"),
        dialed = timeout(Duration::from_secs(20), client.connect(None, &to)) => dialed,
    };
    assert!(
        matches!(dialed, Ok(Err(_))),
        "the dial did not end within 20 s: {:?}",
        dialed.map(|r| r.map(|l| l.peer))
    );
}

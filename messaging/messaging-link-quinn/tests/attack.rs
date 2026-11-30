//! Hostile peers built from raw quinn/rustls, aimed at a real `QuinnTransport`.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use messaging_identity::{NodeKey, TrustedKeys};
use messaging_link::{LinkErrorKind, LinkReceiver, Transport};
use messaging_link_quinn::QuinnTransport;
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
    *NodeKey::from_seed([seed; 32]).node_id().as_bytes()
}

fn server(seed: u8, trusted: &[u8]) -> TestResult<QuinnTransport> {
    let trusted = TrustedKeys::new(
        trusted
            .iter()
            .map(|s| NodeKey::from_seed([*s; 32]).node_id()),
    )?;
    Ok(QuinnTransport::bind(
        "127.0.0.1:0".parse()?,
        [seed; 32],
        &trusted,
    )?)
}

fn raw_client(presented_key: [u8; 32], signing_seed: u8) -> TestResult<quinn::Endpoint> {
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
    config.alpn_protocols = vec![b"mesh/2".to_vec()];
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse()?)?;
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(config)?,
    )));
    Ok(endpoint)
}

/// A raw link: the connection and both halves of its stream. The receiving half is
/// kept open, so the acceptor can write its confirmation.
type RawLink = (quinn::Connection, quinn::SendStream, quinn::RecvStream);

async fn open_link(
    endpoint: &quinn::Endpoint,
    to: SocketAddr,
    preamble: u8,
) -> TestResult<RawLink> {
    let connection = endpoint.connect(to, "mesh")?.await?;
    let (mut send, recv) = connection.open_bi().await?;
    send.write_all(&[preamble]).await?;
    Ok((connection, send, recv))
}

#[tokio::test]
async fn dialer_presenting_a_trusted_key_it_does_not_hold_is_refused() {
    let b = server(1, &[1, 2]).unwrap();
    let b_addr = b.local_addr().unwrap();
    let impostor = raw_client(public(2), 9).unwrap();
    let attack = async {
        if let Ok((connection, _send, _recv)) = open_link(&impostor, b_addr, PREAMBLE).await {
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
async fn wrong_stream_preamble_never_yields_a_link() {
    let b = server(1, &[1, 2]).unwrap();
    let b_addr = b.local_addr().unwrap();
    let peer = raw_client(public(2), 2).unwrap();
    let attack = async {
        if let Ok((connection, _send, _recv)) = open_link(&peer, b_addr, 0x00).await {
            connection.closed().await;
        }
    };
    let accepted = tokio::select! {
        () = attack => None,
        accepted = timeout(PATIENCE, b.accept()) => Some(accepted),
    };
    assert!(
        !matches!(accepted, Some(Ok(Ok(_)))),
        "accepted a link with a bad preamble"
    );
}

#[tokio::test]
async fn length_prefix_above_the_limit_is_refused_without_allocating() {
    let b = server(1, &[1, 2]).unwrap();
    let b_addr = b.local_addr().unwrap();
    let peer = raw_client(public(2), 2).unwrap();
    let (opened, accepted) = tokio::join!(open_link(&peer, b_addr, PREAMBLE), b.accept());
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
        drop(stranger.connect(&proxy_addr).await);
        std::future::pending::<()>().await;
    };
    let a = server(2, &[1, 2]).unwrap();
    let trusted = async {
        first_packet_through.await.unwrap();
        tokio::join!(
            timeout(PATIENCE, a.connect(&b_addr)),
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

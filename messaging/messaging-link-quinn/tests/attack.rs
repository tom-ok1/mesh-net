//! Hostile peers built from raw quinn/rustls, aimed at a real `QuinnTransport`.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use messaging_identity::public_key;
use messaging_link::{Lane, LinkErrorKind, LinkReceiver, MAX_MESSAGE_LEN, Transport};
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
const STALL: Duration = Duration::from_millis(500);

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
    let trusted = messaging_testkit::members(trusted)?;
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
    #[expect(
        deprecated,
        reason = "the attacker uses ring's provider, as messaging-link-tls does"
    )]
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
    config.alpn_protocols = vec![b"mesh/4".to_vec()];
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
        drop(stranger.connect(&proxy_addr.into()).await);
        std::future::pending::<()>().await;
    };
    let a = server(2, &[1, 2]).unwrap();
    let trusted = async {
        first_packet_through.await.unwrap();
        tokio::join!(
            timeout(PATIENCE, async { a.connect(&b_addr.into()).await }),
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
        (
            released,
            timeout(PATIENCE, async { a.connect(&b_addr.into()).await }).await,
        )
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
    let trusted = messaging_testkit::members(&[1, 2]).unwrap();
    let TlsConfigs { server, .. } = tls_configs([2; 32], &trusted, b"mesh/4").unwrap();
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
        dialed = timeout(Duration::from_secs(20), async { client.connect(&to.into()).await }) => dialed,
    };
    assert!(
        matches!(dialed, Ok(Err(_))),
        "the dial did not end within 20 s: {:?}",
        dialed.map(|r| r.map(|l| l.peer))
    );
}

/// Links a raw dialer to `b`: the raw end, its endpoint, and the link `b` accepted.
async fn raw_dialer_of(
    b: &QuinnTransport,
) -> TestResult<(
    RawLink,
    quinn::Endpoint,
    messaging_link::Link<messaging_link_quinn::QuinnSender, messaging_link_quinn::QuinnReceiver>,
)> {
    let peer = raw_client(public(2), 2)?;
    let (opened, accepted) = tokio::join!(open_link(&peer, b.local_addr()?), b.accept());
    Ok((opened?, peer, accepted?))
}

/// Opens a unidirectional stream on `connection` and writes `bytes` to it.
async fn lane_stream(
    connection: &quinn::Connection,
    bytes: &[u8],
) -> TestResult<quinn::SendStream> {
    let mut stream = connection.open_uni().await?;
    stream.write_all(bytes).await?;
    Ok(stream)
}

fn on_lane(lane: u8, message: &[u8]) -> Vec<u8> {
    let len = u32::try_from(message.len()).unwrap_or(u32::MAX);
    [&[lane][..], &len.to_be_bytes(), message].concat()
}

/// What `receiver` received within [`PATIENCE`] before it failed, and its error, or
/// `None` if it did not fail.
async fn received_until_it_fails(
    receiver: &mut impl LinkReceiver,
) -> Option<(Vec<Vec<u8>>, messaging_link::LinkError)> {
    let mut heard = Vec::new();
    timeout(PATIENCE, async {
        loop {
            match receiver.recv().await {
                Ok(message) => heard.push(message),
                Err(error) => return error,
            }
        }
    })
    .await
    .ok()
    .map(|error| (heard, error))
}

#[tokio::test]
async fn a_stream_naming_a_lane_past_the_last_ends_the_link() -> TestResult {
    let b = server(1, &[1, 2])?;
    let ((connection, _send, _recv), _peer, mut link) = raw_dialer_of(&b).await?;
    let _stream = lane_stream(&connection, &on_lane(Lane::COUNT, b"past the last")).await?;
    let (heard, _) = received_until_it_fails(&mut link.receiver)
        .await
        .ok_or("the link took a stream for a lane past the last")?;
    assert!(heard.is_empty(), "received {heard:?}");
    assert!(
        timeout(PATIENCE, connection.closed()).await.is_ok(),
        "the link stayed open"
    );
    Ok(())
}

#[tokio::test]
async fn a_second_stream_claiming_a_lane_already_open_ends_the_link() -> TestResult {
    let b = server(1, &[1, 2])?;
    for (lane, earlier_claims) in [(0u8, 0usize), (1, 1)] {
        let ((connection, _send, _recv), _peer, mut link) = raw_dialer_of(&b).await?;
        let mut streams = Vec::new();
        for _ in 0..earlier_claims {
            streams.push(lane_stream(&connection, &on_lane(lane, b"first claim")).await?);
        }
        streams.push(lane_stream(&connection, &on_lane(lane, b"second claim")).await?);
        let (heard, _) = received_until_it_fails(&mut link.receiver)
            .await
            .ok_or(format!("lane {lane}: the link took a second stream for it"))?;
        assert!(
            !heard.contains(&b"second claim".to_vec()),
            "lane {lane}: the second stream's message was delivered"
        );
        assert!(
            timeout(PATIENCE, connection.closed()).await.is_ok(),
            "lane {lane}: the link stayed open"
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_length_above_the_limit_on_a_lane_stream_is_refused() -> TestResult {
    let b = server(1, &[1, 2])?;
    let ((connection, _send, _recv), _peer, mut link) = raw_dialer_of(&b).await?;
    let over = u32::try_from(MAX_MESSAGE_LEN + 1)?;
    let _stream = lane_stream(&connection, &[&[3][..], &over.to_be_bytes()].concat()).await?;
    let received = timeout(PATIENCE, link.receiver.recv()).await;
    assert!(
        matches!(&received, Ok(Err(e)) if e.kind() == LinkErrorKind::MessageTooLarge),
        "got {received:?}"
    );
    Ok(())
}

#[tokio::test]
async fn a_peer_opens_one_stream_for_each_lane_and_no_more() -> TestResult {
    let b = server(1, &[1, 2])?;
    let ((connection, _send, _recv), _peer, mut link) = raw_dialer_of(&b).await?;
    let mut streams = Vec::new();
    for index in 1..Lane::COUNT {
        let opened = timeout(STALL, lane_stream(&connection, &on_lane(index, &[index]))).await;
        streams.push(opened.map_err(|_| format!("could not open the stream of lane {index}"))??);
    }
    let mut heard = Vec::new();
    for _ in 1..Lane::COUNT {
        heard.push(timeout(PATIENCE, link.receiver.recv()).await??);
    }
    heard.sort();
    assert_eq!(heard, (1..Lane::COUNT).map(|i| vec![i]).collect::<Vec<_>>());
    assert!(
        timeout(STALL, connection.open_uni()).await.is_err(),
        "the peer opened a unidirectional stream beyond one for each lane"
    );
    assert!(
        timeout(STALL, connection.open_bi()).await.is_err(),
        "the dialer opened a bidirectional stream"
    );
    Ok(())
}

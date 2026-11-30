//! QUIC links (quinn) implementing the messaging-link contract.
//!
//! Each link is one QUIC connection authenticated with TLS 1.3 raw public keys
//! (RFC 7250): both ends present their node's Ed25519 key and accept the other only if
//! it is in the static trust list (docs/adr/0002-swappable-links.md). Messages travel
//! on one bidirectional stream, each prefixed with its length as a big-endian `u32`.
//! The dialer opens the stream with a preamble byte. The acceptor, once it has read
//! and checked it, answers with a confirmation byte and reports the link; the dialer
//! reports the link only once it has read that byte, because in TLS 1.3 the client
//! finishes before the server has checked the client's key. A link sends no MTU
//! probes: it keeps to QUIC's initial 1200-byte datagrams.
//! A link holds no more unacknowledged than [`QuinnConfig::send_window`] bytes
//! (docs/adr/0026, L17), and no more than its congestion window and one datagram: its
//! congestion controller follows the delay of the path, so on a slow path a message
//! spends seconds in the link, not the send window's worth (docs/adr/0039).
//!
//! [`LinkLocalBeacon`] announces a transport's IPv6 link-local address on every
//! selected interface by multicast so trusted neighbours find each other
//! (docs/adr/0004, docs/adr/0007).

mod beacon;
mod congestion;
mod interfaces;

pub use beacon::{
    BeaconConfig, DEFAULT_PORT, GROUP, InterfaceSelection, LinkLocalBeacon, decode_addr,
    encode_addr,
};

use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;

use messaging_identity::TrustedKeys;
use messaging_link::{
    Link, LinkError, LinkErrorKind, LinkReceiver, LinkSender, MAX_MESSAGE_LEN, PeerKey, Transport,
};
use messaging_link_tls::{TlsConfigs, peer_key, tls_configs};
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use quinn::{Connection, Endpoint, RecvStream, SendStream};
use rustls::pki_types::CertificateDer;

use congestion::QueueDelayFactory;

const SERVER_NAME: &str = "mesh";
const ALPN: &[u8] = b"mesh/2";
const STREAM_PREAMBLE: u8 = 0x6d;
const LINK_CONFIRMATION: u8 = 0x6d;
const MAX_PENDING_HANDSHAKES: usize = 64;
const IDLE_TIMEOUT: Duration = Duration::from_secs(10);
/// The round trip a link assumes until it has measured one (docs/adr/0038).
const INITIAL_RTT: Duration = Duration::from_secs(1);

type Handshake = Pin<Box<dyn Future<Output = Result<QuinnLink, LinkError>> + Send>>;
type QuinnLink = Link<QuinnSender, QuinnReceiver>;

/// Why a [`QuinnTransport`] could not be set up.
#[derive(Debug)]
pub struct SetupError {
    detail: String,
}

impl SetupError {
    fn new(detail: impl fmt::Display) -> Self {
        Self {
            detail: detail.to_string(),
        }
    }
}

impl fmt::Display for SetupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "cannot set up QUIC transport: {}", self.detail)
    }
}

impl std::error::Error for SetupError {}

/// The most bytes a QUIC link holds unacknowledged by default: 16 KiB.
pub const DEFAULT_SEND_WINDOW: u64 = 16 * 1024;

/// The bytes a new link takes before its peer has acknowledged any, when its send
/// window is larger: its initial congestion window of four datagrams and one datagram
/// more, of QUIC's initial 1 200 bytes (docs/adr/0039).
pub const INITIAL_UNACKNOWLEDGED: u64 = (congestion::INITIAL_DATAGRAMS + 1) * QUIC_DATAGRAM;

const QUIC_DATAGRAM: u64 = 1_200;

/// How a [`QuinnTransport`] sets up its links. Build it with
/// [`QuinnConfig::default`] and adjust the public fields.
///
/// ```
/// use messaging_link_quinn::{DEFAULT_SEND_WINDOW, QuinnConfig};
///
/// let mut config = QuinnConfig::default();
/// assert_eq!(config.send_window, DEFAULT_SEND_WINDOW);
/// config.send_window = 64 * 1024;
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct QuinnConfig {
    /// The most bytes a link may hold that it took and the peer has not acknowledged,
    /// whether sent or not: while it holds that many, [`LinkSender::send`] waits
    /// (docs/adr/0026, L17). [`DEFAULT_SEND_WINDOW`] by default.
    ///
    /// Below it a link holds no more than its congestion window and one datagram,
    /// which follows what the path carries (docs/adr/0039): [`INITIAL_UNACKNOWLEDGED`]
    /// when it starts, and the send window once a fast path has shown it carries
    /// that much. A small value bounds how stale a message can get inside the link
    /// on any path, and costs throughput on a fast path with a long delay, which can
    /// carry no more than this many bytes per round trip.
    pub send_window: u64,
}

impl Default for QuinnConfig {
    fn default() -> Self {
        Self {
            send_window: DEFAULT_SEND_WINDOW,
        }
    }
}

/// A UDP endpoint that accepts and dials authenticated QUIC links.
///
/// A dialer reports its link only after the acceptor confirms it, because in TLS 1.3
/// the client finishes before the server has checked the client's key.
///
/// Inbound handshakes run concurrently (up to 64 at a time) inside [`Transport::accept`],
/// so a peer that stalls its handshake cannot hold up others; quinn's idle timeout
/// (10 s) bounds how long a stalled one is kept.
pub struct QuinnTransport {
    endpoint: Endpoint,
    send_window: u64,
    pending: tokio::sync::Mutex<FuturesUnordered<Handshake>>,
}

impl fmt::Debug for QuinnTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QuinnTransport")
            .field("local_addr", &self.endpoint.local_addr().ok())
            .finish_non_exhaustive()
    }
}

impl QuinnTransport {
    /// Binds a UDP socket at `addr` and prepares TLS with the node key derived from
    /// `seed`, accepting only peers in `trusted`. Must be called inside a tokio runtime.
    ///
    /// An IPv6 `addr` is dual-stack: bound to `[::]`, the transport accepts and dials
    /// IPv4 as well as IPv6, including link-local addresses with a scope.
    ///
    /// # Errors
    ///
    /// Returns [`SetupError`] if the socket cannot be bound or TLS cannot be configured.
    pub fn bind(
        addr: SocketAddr,
        seed: [u8; 32],
        trusted: &TrustedKeys,
    ) -> Result<Self, SetupError> {
        Self::bind_with(addr, seed, trusted, QuinnConfig::default())
    }

    /// Binds as [`QuinnTransport::bind`] does, with the links set up by `config`.
    ///
    /// # Errors
    ///
    /// Returns [`SetupError`] if the socket cannot be bound or TLS cannot be configured.
    pub fn bind_with(
        addr: SocketAddr,
        seed: [u8; 32],
        trusted: &TrustedKeys,
        config: QuinnConfig,
    ) -> Result<Self, SetupError> {
        let TlsConfigs { client, server, .. } =
            tls_configs(seed, trusted, ALPN).map_err(SetupError::new)?;
        let mut transport_config = quinn::TransportConfig::default();
        transport_config.max_idle_timeout(Some(IDLE_TIMEOUT.try_into().map_err(SetupError::new)?));
        transport_config.send_window(config.send_window);
        transport_config.mtu_discovery_config(None);
        transport_config.initial_rtt(INITIAL_RTT);
        transport_config.congestion_controller_factory(Arc::new(QueueDelayFactory));
        let transport_config = Arc::new(transport_config);
        let mut server = quinn::ServerConfig::with_crypto(Arc::new(
            QuicServerConfig::try_from(server).map_err(SetupError::new)?,
        ));
        server.transport_config(Arc::clone(&transport_config));
        let mut client = quinn::ClientConfig::new(Arc::new(
            QuicClientConfig::try_from(client).map_err(SetupError::new)?,
        ));
        client.transport_config(transport_config);
        let socket = dual_stack_socket(addr).map_err(SetupError::new)?;
        let mut endpoint = Endpoint::new(
            quinn::EndpointConfig::default(),
            Some(server),
            socket,
            Arc::new(quinn::TokioRuntime),
        )
        .map_err(SetupError::new)?;
        endpoint.set_default_client_config(client);
        Ok(Self {
            endpoint,
            send_window: config.send_window,
            pending: tokio::sync::Mutex::new(FuturesUnordered::new()),
        })
    }

    /// The address the endpoint is bound to.
    ///
    /// # Errors
    ///
    /// Returns [`SetupError`] if the socket cannot report its address.
    pub fn local_addr(&self) -> Result<SocketAddr, SetupError> {
        self.endpoint.local_addr().map_err(SetupError::new)
    }

    /// Closes every connection and stops accepting.
    pub fn close(&self) {
        self.endpoint.close(0u32.into(), b"shutdown");
    }
}

fn dual_stack_socket(addr: SocketAddr) -> std::io::Result<std::net::UdpSocket> {
    let domain = socket2::Domain::for_address(addr);
    let socket = socket2::Socket::new(domain, socket2::Type::DGRAM, Some(socket2::Protocol::UDP))?;
    if addr.is_ipv6() {
        socket.set_only_v6(false)?;
    }
    socket.bind(&addr.into())?;
    Ok(socket.into())
}

fn transport_error(error: impl std::error::Error + Send + Sync + 'static) -> LinkError {
    LinkError::with_source(LinkErrorKind::Transport, error)
}

fn authenticated_peer(connection: &Connection) -> Result<PeerKey, LinkError> {
    connection
        .peer_identity()
        .and_then(|identity| identity.downcast::<Vec<CertificateDer<'static>>>().ok())
        .and_then(|certs| certs.first().and_then(peer_key))
        .ok_or_else(|| LinkError::new(LinkErrorKind::Untrusted))
}

impl Transport for QuinnTransport {
    type Addr = SocketAddr;
    type Sender = QuinnSender;
    type Receiver = QuinnReceiver;

    async fn accept(&self) -> Result<QuinnLink, LinkError> {
        let mut pending = self.pending.lock().await;
        loop {
            tokio::select! {
                incoming = self.endpoint.accept(), if pending.len() < MAX_PENDING_HANDSHAKES => {
                    let incoming = incoming.ok_or_else(|| LinkError::new(LinkErrorKind::Closed))?;
                    pending.push(Box::pin(inbound_handshake(incoming, self.send_window)));
                }
                Some(finished) = pending.next(), if !pending.is_empty() => {
                    if let Ok(link) = finished {
                        return Ok(link);
                    }
                }
            }
        }
    }

    async fn connect(
        &self,
        addr: &SocketAddr,
    ) -> Result<Link<QuinnSender, QuinnReceiver>, LinkError> {
        let connection = self
            .endpoint
            .connect(*addr, SERVER_NAME)
            .map_err(transport_error)?
            .await
            .map_err(transport_error)?;
        let peer = authenticated_peer(&connection)?;
        let (mut send, mut recv) = connection.open_bi().await.map_err(transport_error)?;
        send.write_all(&[STREAM_PREAMBLE])
            .await
            .map_err(transport_error)?;
        let mut confirmation = [0u8; 1];
        recv.read_exact(&mut confirmation)
            .await
            .map_err(transport_error)?;
        if confirmation != [LINK_CONFIRMATION] {
            return Err(LinkError::new(LinkErrorKind::Transport));
        }
        Ok(link(peer, connection, send, recv, self.send_window))
    }
}

async fn inbound_handshake(
    incoming: quinn::Incoming,
    send_window: u64,
) -> Result<QuinnLink, LinkError> {
    let connection = incoming.await.map_err(transport_error)?;
    let peer = authenticated_peer(&connection)?;
    let (mut send, mut recv) = connection.accept_bi().await.map_err(transport_error)?;
    let mut preamble = [0u8; 1];
    recv.read_exact(&mut preamble)
        .await
        .map_err(transport_error)?;
    if preamble != [STREAM_PREAMBLE] {
        return Err(LinkError::new(LinkErrorKind::Transport));
    }
    send.write_all(&[LINK_CONFIRMATION])
        .await
        .map_err(transport_error)?;
    Ok(link(peer, connection, send, recv, send_window))
}

fn link(
    peer: PeerKey,
    connection: Connection,
    send: SendStream,
    recv: RecvStream,
    send_window: u64,
) -> Link<QuinnSender, QuinnReceiver> {
    Link {
        peer,
        sender: QuinnSender {
            stream: send,
            connection: connection.clone(),
            send_window,
        },
        receiver: QuinnReceiver {
            stream: recv,
            _connection: connection,
        },
    }
}

/// The sending half of a QUIC link.
#[derive(Debug)]
pub struct QuinnSender {
    stream: SendStream,
    connection: Connection,
    send_window: u64,
}

impl QuinnSender {
    fn follow_the_path(&self) {
        let path = self.connection.stats().path;
        self.connection.set_send_window(
            path.cwnd
                .saturating_add(u64::from(path.current_mtu))
                .min(self.send_window),
        );
    }
}

impl LinkSender for QuinnSender {
    async fn send(&mut self, message: Vec<u8>) -> Result<(), LinkError> {
        if message.len() > MAX_MESSAGE_LEN {
            return Err(LinkError::new(LinkErrorKind::MessageTooLarge));
        }
        let len = u32::try_from(message.len())
            .map_err(|_| LinkError::new(LinkErrorKind::MessageTooLarge))?;
        let mut framed = Vec::with_capacity(message.len() + 4);
        framed.extend_from_slice(&len.to_be_bytes());
        framed.extend_from_slice(&message);
        let mut rest = framed.as_slice();
        while !rest.is_empty() {
            self.follow_the_path();
            let written = self.stream.write(rest).await.map_err(transport_error)?;
            rest = rest.get(written..).unwrap_or_default();
        }
        Ok(())
    }
}

/// The receiving half of a QUIC link.
#[derive(Debug)]
pub struct QuinnReceiver {
    stream: RecvStream,
    _connection: Connection,
}

impl LinkReceiver for QuinnReceiver {
    async fn recv(&mut self) -> Result<Vec<u8>, LinkError> {
        let mut len = [0u8; 4];
        self.stream
            .read_exact(&mut len)
            .await
            .map_err(transport_error)?;
        let len = usize::try_from(u32::from_be_bytes(len))
            .map_err(|_| LinkError::new(LinkErrorKind::MessageTooLarge))?;
        if len > MAX_MESSAGE_LEN {
            return Err(LinkError::new(LinkErrorKind::MessageTooLarge));
        }
        let mut message = vec![0u8; len];
        self.stream
            .read_exact(&mut message)
            .await
            .map_err(transport_error)?;
        Ok(message)
    }
}

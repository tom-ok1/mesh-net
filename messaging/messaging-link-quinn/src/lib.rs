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

use messaging_identity::Membership;
use messaging_link::{
    Attachment, Lane, LaneSender, Link, LinkError, LinkErrorKind, LinkReceiver, LinkSender,
    MAX_MESSAGE_LEN, PeerKey, Transport,
};
use messaging_link_tls::{TlsConfigs, peer_key, tls_configs};
use nix::errno::Errno;
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use quinn::{Connection, Endpoint, RecvStream, SendStream};
use rustls::pki_types::CertificateDer;

use congestion::{Gate, QueueDelayFactory};

const SERVER_NAME: &str = "mesh";
const ALPN: &[u8] = b"mesh/3";
const STREAM_PREAMBLE: u8 = 0x6d;
const MAX_PENDING_HANDSHAKES: usize = 64;
const IDLE_TIMEOUT: Duration = Duration::from_secs(10);
const STREAM_DEADLINE: Duration = IDLE_TIMEOUT;
const INITIAL_RTT: Duration = Duration::from_secs(1);
const LISTEN_WITHOUT_IPV6: &str = "listen on an IPv4 address such as 0.0.0.0:7300";

type Handshake = Pin<Box<dyn Future<Output = Result<QuinnLink, LinkError>> + Send>>;
type QuinnLink = Link<QuinnSender, QuinnReceiver>;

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

    fn ipv6_socket(error: &std::io::Error, any_address: bool, remedy: &str) -> Self {
        let no_family = error.raw_os_error().map(Errno::from_raw) == Some(Errno::EAFNOSUPPORT);
        let no_address = any_address && error.kind() == std::io::ErrorKind::AddrNotAvailable;
        if no_family || no_address {
            Self::new(format_args!("this host has no IPv6 ({error}); {remedy}"))
        } else {
            Self::new(error)
        }
    }
}

impl fmt::Display for SetupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "cannot set up QUIC transport: {}", self.detail)
    }
}

impl std::error::Error for SetupError {}

pub const DEFAULT_SEND_WINDOW: u64 = 1024 * 1024;

pub const INITIAL_UNACKNOWLEDGED: u64 = (congestion::INITIAL_DATAGRAMS - 1) * QUIC_DATAGRAM;

const QUIC_DATAGRAM: u64 = 1_200;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct QuinnConfig {
    pub send_window: u64,
}

impl Default for QuinnConfig {
    fn default() -> Self {
        Self {
            send_window: DEFAULT_SEND_WINDOW,
        }
    }
}

pub struct QuinnTransport {
    endpoint: Endpoint,
    links: Links,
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
    pub fn bind(
        addr: SocketAddr,
        seed: [u8; 32],
        members: &Membership,
    ) -> Result<Self, SetupError> {
        Self::bind_with(addr, seed, members, QuinnConfig::default())
    }

    pub fn bind_with(
        addr: SocketAddr,
        seed: [u8; 32],
        members: &Membership,
        config: QuinnConfig,
    ) -> Result<Self, SetupError> {
        let TlsConfigs { client, server, .. } =
            tls_configs(seed, members, ALPN).map_err(SetupError::new)?;
        let idle_timeout = IDLE_TIMEOUT.try_into().map_err(SetupError::new)?;
        let server_crypto = Arc::new(QuicServerConfig::try_from(server).map_err(SetupError::new)?);
        let client_crypto = Arc::new(QuicClientConfig::try_from(client).map_err(SetupError::new)?);
        let links = Links {
            server_crypto,
            client_crypto,
            idle_timeout,
            send_window: config.send_window,
        };
        let socket = dual_stack_socket(addr).map_err(|error| match addr {
            SocketAddr::V6(v6) => {
                SetupError::ipv6_socket(&error, v6.ip().is_unspecified(), LISTEN_WITHOUT_IPV6)
            }
            SocketAddr::V4(_) => SetupError::new(error),
        })?;
        let endpoint = Endpoint::new(
            quinn::EndpointConfig::default(),
            Some(links.server().1),
            socket,
            Arc::new(quinn::TokioRuntime),
        )
        .map_err(SetupError::new)?;
        Ok(Self {
            endpoint,
            links,
            pending: tokio::sync::Mutex::new(FuturesUnordered::new()),
        })
    }

    pub fn local_addr(&self) -> Result<SocketAddr, SetupError> {
        self.endpoint.local_addr().map_err(SetupError::new)
    }

    pub fn close(&self) {
        self.endpoint.close(0u32.into(), b"shutdown");
    }
}

#[derive(Clone)]
struct Links {
    server_crypto: Arc<QuicServerConfig>,
    client_crypto: Arc<QuicClientConfig>,
    idle_timeout: quinn::IdleTimeout,
    send_window: u64,
}

impl Links {
    fn transport(&self, factory: QueueDelayFactory) -> Arc<quinn::TransportConfig> {
        let mut transport = quinn::TransportConfig::default();
        transport.max_idle_timeout(Some(self.idle_timeout));
        transport.send_window(self.send_window);
        transport.mtu_discovery_config(None);
        transport.initial_rtt(INITIAL_RTT);
        transport.congestion_controller_factory(Arc::new(factory));
        let mut ack_frequency = quinn::AckFrequencyConfig::default();
        ack_frequency.max_ack_delay(Some(congestion::MAX_ACK_DELAY));
        transport.ack_frequency_config(Some(ack_frequency));
        Arc::new(transport)
    }

    fn server(&self) -> (Arc<Gate>, quinn::ServerConfig) {
        let factory = QueueDelayFactory::default();
        let gate = factory.gate();
        let mut server = quinn::ServerConfig::with_crypto(self.server_crypto.clone());
        server.transport_config(self.transport(factory));
        (gate, server)
    }

    fn client(&self) -> (Arc<Gate>, quinn::ClientConfig) {
        let factory = QueueDelayFactory::default();
        let gate = factory.gate();
        let mut client = quinn::ClientConfig::new(self.client_crypto.clone());
        client.transport_config(self.transport(factory));
        (gate, client)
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
                    pending.push(Box::pin(inbound_handshake(incoming, self.links.clone())));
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
        let (gate, client) = self.links.client();
        let connection = self
            .endpoint
            .connect_with(client, *addr, SERVER_NAME)
            .map_err(transport_error)?
            .await
            .map_err(transport_error)?;
        let peer = authenticated_peer(&connection)?;
        let (send, recv) = while_quinn_keeps(&connection, take_stream(&connection)).await?;
        Ok(link(peer, connection, send, recv, gate))
    }
}

fn quinn_idle_timeout(rtt: Duration) -> Duration {
    let pto = rtt
        .saturating_add(rtt.saturating_mul(2))
        .saturating_add(congestion::MAX_ACK_DELAY);
    IDLE_TIMEOUT.max(pto.saturating_mul(3))
}

async fn while_quinn_keeps<T>(
    connection: &Connection,
    step: impl Future<Output = Result<T, LinkError>>,
) -> Result<T, LinkError> {
    tokio::pin!(step);
    let mut waited = Duration::ZERO;
    loop {
        let allowed = quinn_idle_timeout(connection.rtt());
        if allowed <= waited {
            return Err(LinkError::new(LinkErrorKind::Transport));
        }
        if let Ok(done) = tokio::time::timeout(allowed.saturating_sub(waited), &mut step).await {
            return done;
        }
        waited = allowed;
    }
}

async fn take_stream(connection: &Connection) -> Result<(SendStream, RecvStream), LinkError> {
    let (send, mut recv) = connection.accept_bi().await.map_err(transport_error)?;
    let mut preamble = [0u8; 1];
    recv.read_exact(&mut preamble)
        .await
        .map_err(transport_error)?;
    if preamble != [STREAM_PREAMBLE] {
        return Err(LinkError::new(LinkErrorKind::Transport));
    }
    Ok((send, recv))
}

async fn open_stream(connection: &Connection) -> Result<(SendStream, RecvStream), LinkError> {
    let (mut send, recv) = connection.open_bi().await.map_err(transport_error)?;
    send.write_all(&[STREAM_PREAMBLE])
        .await
        .map_err(transport_error)?;
    Ok((send, recv))
}

async fn inbound_handshake(
    incoming: quinn::Incoming,
    links: Links,
) -> Result<QuinnLink, LinkError> {
    let (gate, server) = links.server();
    let connection = incoming
        .accept_with(Arc::new(server))
        .map_err(transport_error)?
        .await
        .map_err(transport_error)?;
    let peer = authenticated_peer(&connection)?;
    let (send, recv) = tokio::time::timeout(STREAM_DEADLINE, open_stream(&connection))
        .await
        .map_err(transport_error)??;
    Ok(link(peer, connection, send, recv, gate))
}

fn link(
    peer: PeerKey,
    connection: Connection,
    send: SendStream,
    recv: RecvStream,
    gate: Arc<Gate>,
) -> Link<QuinnSender, QuinnReceiver> {
    Link {
        peer,
        attachment: attachment_of(connection.remote_address()),
        sender: QuinnSender {
            stream: Arc::new(tokio::sync::Mutex::new(Outgoing {
                stream: send,
                connection: connection.clone(),
                gate,
            })),
        },
        receiver: QuinnReceiver {
            stream: recv,
            _connection: connection,
        },
    }
}

fn attachment_of(remote: SocketAddr) -> Option<Attachment> {
    match remote {
        SocketAddr::V6(addr) if addr.ip().is_unicast_link_local() && addr.scope_id() != 0 => {
            Some(Attachment::from_index(addr.scope_id()))
        }
        _ => None,
    }
}

#[derive(Debug)]
pub struct QuinnSender {
    stream: Arc<tokio::sync::Mutex<Outgoing>>,
}

#[derive(Debug)]
pub struct QuinnLane {
    stream: Arc<tokio::sync::Mutex<Outgoing>>,
}

impl LinkSender for QuinnSender {
    type Lane = QuinnLane;

    fn lane(&self, _lane: Lane) -> QuinnLane {
        QuinnLane {
            stream: Arc::clone(&self.stream),
        }
    }
}

impl LaneSender for QuinnLane {
    async fn send(&mut self, message: Vec<u8>) -> Result<(), LinkError> {
        self.stream.lock().await.send(message).await
    }
}

#[derive(Debug)]
struct Outgoing {
    stream: SendStream,
    connection: Connection,
    gate: Arc<Gate>,
}

impl Outgoing {
    async fn until<T>(&self, ready: impl Fn(&Gate) -> Option<T>) -> Result<T, LinkError> {
        loop {
            let changed = self.gate.changed();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if let Some(ready) = ready(&self.gate) {
                return Ok(ready);
            }
            tokio::select! {
                () = &mut changed => {}
                closed = self.connection.closed() => return Err(transport_error(closed)),
            }
        }
    }

    async fn send(&mut self, message: Vec<u8>) -> Result<(), LinkError> {
        if message.len() > MAX_MESSAGE_LEN {
            return Err(LinkError::new(LinkErrorKind::MessageTooLarge));
        }
        let len = u32::try_from(message.len())
            .map_err(|_| LinkError::new(LinkErrorKind::MessageTooLarge))?;
        let mut framed = Vec::with_capacity(message.len() + 4);
        framed.extend_from_slice(&len.to_be_bytes());
        framed.extend_from_slice(&message);
        let mtu = u64::from(self.connection.stats().path.current_mtu);
        let mut rest = framed.as_slice();
        while !rest.is_empty() {
            let wanted = u64::try_from(rest.len()).unwrap_or(u64::MAX);
            let taken = self
                .until(|gate| Some(gate.take(wanted, mtu)).filter(|&taken| taken > 0))
                .await?;
            let (piece, after) = rest.split_at(usize::try_from(taken).unwrap_or(rest.len()));
            let sent = self.gate.sent();
            self.stream
                .write_all(piece)
                .await
                .map_err(transport_error)?;
            self.until(|gate| (gate.sent() >= sent.saturating_add(taken)).then_some(()))
                .await?;
            rest = after;
        }
        Ok(())
    }
}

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

#[cfg(test)]
mod tests {
    use std::io;

    use nix::errno::Errno;

    use super::SetupError;

    #[test]
    fn a_host_without_the_ipv6_address_family_is_named_with_the_remedy() {
        let error = SetupError::ipv6_socket(&io::Error::from(Errno::EAFNOSUPPORT), false, "do X");
        let text = error.to_string();
        assert!(text.contains("this host has no IPv6"), "{text}");
        assert!(text.contains("do X"), "{text}");
    }

    #[test]
    fn no_address_for_the_ipv6_wildcard_means_the_host_has_no_ipv6() {
        let error = io::Error::from(Errno::EADDRNOTAVAIL);
        let text = SetupError::ipv6_socket(&error, true, "do X").to_string();
        assert!(text.contains("this host has no IPv6"), "{text}");
    }

    #[test]
    fn other_socket_failures_are_reported_as_they_are() {
        let missing = io::Error::from(Errno::EADDRNOTAVAIL);
        let taken = io::Error::from(Errno::EADDRINUSE);
        for (error, any_address) in [(&missing, false), (&taken, true), (&taken, false)] {
            let text = SetupError::ipv6_socket(error, any_address, "do X").to_string();
            assert!(!text.contains("IPv6"), "{text}");
            assert!(text.contains(&error.to_string()), "{text}");
        }
    }
}

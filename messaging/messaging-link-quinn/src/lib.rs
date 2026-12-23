mod beacon;
mod congestion;
mod interfaces;
mod pieces;

pub use beacon::{
    BeaconConfig, DEFAULT_PORT, GROUP, InterfaceSelection, LinkLocalBeacon, decode_addr,
    encode_addr,
};

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;

use messaging_identity::Membership;
use messaging_link::{
    AttachmentId, Lane, LaneSender, Link, LinkError, LinkErrorKind, LinkReceiver, LinkSample,
    LinkSender, MAX_MESSAGE_LEN, PeerKey, Preference, Transport,
};
use messaging_link_tls::{TlsConfigs, peer_key, tls_configs};
use nix::errno::Errno;
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use quinn::{Connection, Endpoint, RecvStream, SendStream, VarInt};
use rustls::pki_types::CertificateDer;

use congestion::{Gate, QueueDelayFactory};
use pieces::{Pieces, Step};

const TARGET: &str = "messaging_link_quinn";
const SERVER_NAME: &str = "mesh";
const ALPN: &[u8] = b"mesh/4";
const STREAM_PREAMBLE: u8 = 0x6d;
const HANDSHAKE_LANE: Lane = match Lane::new(0) {
    Some(lane) => lane,
    None => panic!("a link has a lane 0"),
};
const LENGTH_PREFIX: usize = 4;
const LINK_ENDED: VarInt = VarInt::from_u32(1);
const MAX_PENDING_HANDSHAKES: usize = 64;
const IDLE_TIMEOUT: Duration = Duration::from_secs(10);
const STREAM_DEADLINE: Duration = IDLE_TIMEOUT;
const TLS_ALERTS: std::ops::RangeInclusive<u64> = 0x100..=0x1ff;
const INITIAL_RTT: Duration = Duration::from_secs(1);
const NO_REORDERING_LIMIT: u32 = u32::MAX;
const REORDERING_TIME: f32 = 3.0 / 2.0;
const FRESH_DIAL_AFTER: Duration = Duration::from_secs(8);
const DIALS: usize = 3;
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

pub const DEFAULT_SEND_WINDOW: NonZeroU64 = NonZeroU64::new(1024 * 1024).unwrap();

pub const INITIAL_UNACKNOWLEDGED: u64 = (congestion::INITIAL_DATAGRAMS - 1) * QUIC_DATAGRAM;

const QUIC_DATAGRAM: u64 = 1_200;

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct QuinnConfig {
    pub send_window: NonZeroU64,
    pub interface_preference: BTreeMap<String, Preference>,
}

impl Default for QuinnConfig {
    fn default() -> Self {
        Self {
            send_window: DEFAULT_SEND_WINDOW,
            interface_preference: BTreeMap::new(),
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
        let TlsConfigs {
            client,
            client_of,
            server,
            ..
        } = tls_configs(seed, members, ALPN).map_err(SetupError::new)?;
        let idle_timeout = IDLE_TIMEOUT.try_into().map_err(SetupError::new)?;
        let server_crypto = Arc::new(QuicServerConfig::try_from(server).map_err(SetupError::new)?);
        let quic = |client| {
            QuicClientConfig::try_from(client)
                .map(Arc::new)
                .map_err(SetupError::new)
        };
        let client_crypto = quic(client)?;
        let client_crypto_of = client_of
            .into_iter()
            .map(|(peer, client)| Ok((peer, quic(client)?)))
            .collect::<Result<_, SetupError>>()?;
        let links = Links {
            server_crypto,
            client_crypto,
            client_crypto_of: Arc::new(client_crypto_of),
            idle_timeout,
            send_window: config.send_window,
            interface_preference: Arc::new(config.interface_preference),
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
}

#[derive(Clone)]
struct Links {
    server_crypto: Arc<QuicServerConfig>,
    client_crypto: Arc<QuicClientConfig>,
    client_crypto_of: Arc<BTreeMap<PeerKey, Arc<QuicClientConfig>>>,
    idle_timeout: quinn::IdleTimeout,
    send_window: NonZeroU64,
    interface_preference: Arc<BTreeMap<String, Preference>>,
}

impl Links {
    fn preference(&self, connection: &Connection) -> Preference {
        attachment_of(connection.remote_address()).map_or_else(Preference::default, |attachment| {
            interfaces::preference(&self.interface_preference, attachment.as_raw())
        })
    }

    fn transport(
        &self,
        factory: QueueDelayFactory,
        handshake_streams_from_peer: u8,
    ) -> Arc<quinn::TransportConfig> {
        let mut transport = quinn::TransportConfig::default();
        transport.max_concurrent_bidi_streams(handshake_streams_from_peer.into());
        transport.max_concurrent_uni_streams((Lane::COUNT - 1).into());
        transport.max_idle_timeout(Some(self.idle_timeout));
        transport.send_window(self.send_window.get());
        transport.mtu_discovery_config(None);
        transport.initial_rtt(INITIAL_RTT);
        transport.packet_threshold(NO_REORDERING_LIMIT);
        transport.time_threshold(REORDERING_TIME);
        transport.congestion_controller_factory(Arc::new(factory));
        let mut ack_frequency = quinn::AckFrequencyConfig::default();
        ack_frequency.max_ack_delay(Some(congestion::MAX_ACK_DELAY));
        ack_frequency.reordering_threshold(VarInt::from_u32(0));
        transport.ack_frequency_config(Some(ack_frequency));
        Arc::new(transport)
    }

    fn server(&self) -> (Arc<Gate>, quinn::ServerConfig) {
        let factory = QueueDelayFactory::default();
        let gate = factory.gate();
        let mut server = quinn::ServerConfig::with_crypto(self.server_crypto.clone());
        server.transport_config(self.transport(factory, 0));
        (gate, server)
    }

    fn client(&self, crypto: &Arc<QuicClientConfig>) -> (Arc<Gate>, quinn::ClientConfig) {
        let factory = QueueDelayFactory::default();
        let gate = factory.gate();
        let mut client = quinn::ClientConfig::new(crypto.clone());
        client.transport_config(self.transport(factory, 1));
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

fn handshake_error(error: quinn::ConnectionError) -> LinkError {
    let code = match &error {
        quinn::ConnectionError::TransportError(error) => Some(error.code),
        quinn::ConnectionError::ConnectionClosed(close) => Some(close.error_code),
        _ => None,
    };
    if code.is_some_and(|code| TLS_ALERTS.contains(&u64::from(code))) {
        LinkError::with_source(LinkErrorKind::Untrusted, error)
    } else {
        transport_error(error)
    }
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

    async fn connect(&self, addr: &SocketAddr) -> Result<QuinnLink, LinkError> {
        self.reach(*addr, &self.links.client_crypto).await
    }

    async fn connect_to(&self, addr: &SocketAddr, peer: &PeerKey) -> Result<QuinnLink, LinkError> {
        let crypto = self
            .links
            .client_crypto_of
            .get(peer)
            .ok_or_else(|| LinkError::new(LinkErrorKind::Untrusted))?;
        self.reach(*addr, crypto).await
    }
}

impl QuinnTransport {
    async fn reach(
        &self,
        addr: SocketAddr,
        crypto: &Arc<QuicClientConfig>,
    ) -> Result<QuinnLink, LinkError> {
        let mut dials = FuturesUnordered::new();
        dials.push(self.dial(addr, crypto));
        let mut started = 1;
        let mut wait = FRESH_DIAL_AFTER;
        loop {
            let finished = if started < DIALS {
                tokio::time::timeout(wait, dials.next()).await
            } else {
                Ok(dials.next().await)
            };
            match finished {
                Ok(Some(Ok(link))) => return Ok(link),
                Ok(Some(Err(error)))
                    if error.kind() == LinkErrorKind::Untrusted || dials.is_empty() =>
                {
                    return Err(error);
                }
                Ok(Some(Err(_))) => {}
                Ok(None) => return Err(LinkError::new(LinkErrorKind::Transport)),
                Err(_) => {
                    dials.push(self.dial(addr, crypto));
                    started += 1;
                    wait = wait.saturating_mul(2);
                }
            }
        }
    }

    async fn dial(
        &self,
        addr: SocketAddr,
        crypto: &Arc<QuicClientConfig>,
    ) -> Result<QuinnLink, LinkError> {
        let (gate, client) = self.links.client(crypto);
        let connection = self
            .endpoint
            .connect_with(client, addr, SERVER_NAME)
            .map_err(transport_error)?
            .await
            .map_err(handshake_error)?;
        let peer = authenticated_peer(&connection)?;
        let (send, recv) = while_quinn_keeps(&connection, take_stream(&connection)).await?;
        Ok(link(&self.links, peer, connection, send, recv, gate))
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
    let (send, mut recv) = connection.accept_bi().await.map_err(handshake_error)?;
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
    Ok(link(&links, peer, connection, send, recv, gate))
}

fn link(
    links: &Links,
    peer: PeerKey,
    connection: Connection,
    send: SendStream,
    recv: RecvStream,
    gate: Arc<Gate>,
) -> Link<QuinnSender, QuinnReceiver> {
    let handshake_lane = Arc::new(tokio::sync::Mutex::new(Some(send)));
    Link {
        peer,
        attachment: attachment_of(connection.remote_address()),
        preference: links.preference(&connection),
        sender: QuinnSender {
            outgoing: Arc::new(Outgoing {
                connection: connection.clone(),
                gate,
                lanes: Mutex::new(BTreeMap::from([(HANDSHAKE_LANE, handshake_lane)])),
            }),
        },
        receiver: QuinnReceiver {
            connection,
            streams: vec![Incoming {
                stream: recv,
                reading: Reading::length(),
            }],
            lanes: BTreeSet::from([HANDSHAKE_LANE]),
            first: 0,
        },
    }
}

fn attachment_of(remote: SocketAddr) -> Option<AttachmentId> {
    match remote {
        SocketAddr::V6(addr) if addr.ip().is_unicast_link_local() && addr.scope_id() != 0 => {
            Some(AttachmentId::from_raw(addr.scope_id()))
        }
        _ => None,
    }
}

type LaneStream = Arc<tokio::sync::Mutex<Option<SendStream>>>;

#[derive(Debug)]
pub struct QuinnSender {
    outgoing: Arc<Outgoing>,
}

#[derive(Debug)]
pub struct QuinnLane {
    lane: Lane,
    stream: LaneStream,
    outgoing: Arc<Outgoing>,
}

impl LinkSender for QuinnSender {
    type Lane = QuinnLane;

    fn lane(&self, lane: Lane) -> QuinnLane {
        let stream = {
            let mut lanes = self
                .outgoing
                .lanes
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            Arc::clone(lanes.entry(lane).or_default())
        };
        QuinnLane {
            lane,
            stream,
            outgoing: Arc::clone(&self.outgoing),
        }
    }

    fn sample(&self) -> Option<LinkSample> {
        let path = self.outgoing.connection.stats().path;
        Some(LinkSample {
            rtt: path.rtt,
            sent_packets: path.sent_packets,
            lost_packets: path.lost_packets,
            congestion_window: path.cwnd,
            mtu: u64::from(path.current_mtu),
        })
    }
}

impl LaneSender for QuinnLane {
    async fn send(&mut self, message: Vec<u8>) -> Result<(), LinkError> {
        let len = u32::try_from(message.len())
            .ok()
            .filter(|_| message.len() <= MAX_MESSAGE_LEN)
            .ok_or_else(|| LinkError::new(LinkErrorKind::MessageTooLarge))?;
        let mut stream = self.stream.lock().await;
        let (stream, announce) = if let Some(open) = &mut *stream {
            (open, None)
        } else {
            let opened = self
                .outgoing
                .connection
                .open_uni()
                .await
                .map_err(transport_error)?;
            (stream.insert(opened), Some(self.lane.index()))
        };
        let framed: Vec<u8> = announce
            .into_iter()
            .chain(len.to_be_bytes())
            .chain(message)
            .collect();
        self.outgoing.write(self.lane, stream, &framed).await
    }
}

#[derive(Debug)]
struct Outgoing {
    connection: Connection,
    gate: Arc<Gate>,
    lanes: Mutex<BTreeMap<Lane, LaneStream>>,
}

impl Outgoing {
    async fn write(
        &self,
        lane: Lane,
        stream: &mut SendStream,
        framed: &[u8],
    ) -> Result<(), LinkError> {
        let mtu = u64::from(self.connection.stats().path.current_mtu);
        let mut pieces = Pieces::new(&self.gate, lane, mtu, framed);
        loop {
            let changed = self.gate.changed();
            tokio::pin!(changed);
            changed.as_mut().enable();
            match pieces.step() {
                Step::Write(piece) => stream.write_all(piece).await.map_err(transport_error)?,
                Step::Done => return Ok(()),
                Step::WaitForRoom | Step::WaitForSent => tokio::select! {
                    () = &mut changed => {}
                    closed = self.connection.closed() => return Err(transport_error(closed)),
                },
            }
        }
    }
}

#[derive(Debug)]
pub struct QuinnReceiver {
    connection: Connection,
    streams: Vec<Incoming>,
    lanes: BTreeSet<Lane>,
    first: usize,
}

#[derive(Debug)]
struct Incoming {
    stream: RecvStream,
    reading: Reading,
}

#[derive(Debug)]
enum Reading {
    Lane,
    Length {
        prefix: [u8; LENGTH_PREFIX],
        filled: usize,
    },
    Message {
        message: Vec<u8>,
        filled: usize,
    },
}

impl Reading {
    fn length() -> Self {
        Self::Length {
            prefix: [0; LENGTH_PREFIX],
            filled: 0,
        }
    }
}

impl Incoming {
    fn poll_message(
        &mut self,
        cx: &mut Context<'_>,
        lanes: &mut BTreeSet<Lane>,
    ) -> Poll<Result<Vec<u8>, LinkError>> {
        loop {
            let next = match &mut self.reading {
                Reading::Lane => {
                    let mut index = [0u8];
                    ready!(poll_fill(&mut self.stream, cx, &mut index, &mut 0))?;
                    let [index] = index;
                    if !Lane::new(index).is_some_and(|lane| lanes.insert(lane)) {
                        return Poll::Ready(Err(LinkError::new(LinkErrorKind::Transport)));
                    }
                    Reading::length()
                }
                Reading::Length { prefix, filled } => {
                    ready!(poll_fill(&mut self.stream, cx, prefix, filled))?;
                    let len = usize::try_from(u32::from_be_bytes(*prefix))
                        .ok()
                        .filter(|&len| len <= MAX_MESSAGE_LEN)
                        .ok_or_else(|| LinkError::new(LinkErrorKind::MessageTooLarge))?;
                    Reading::Message {
                        message: vec![0; len],
                        filled: 0,
                    }
                }
                Reading::Message { message, filled } => {
                    ready!(poll_fill(&mut self.stream, cx, message, filled))?;
                    let message = std::mem::take(message);
                    self.reading = Reading::length();
                    return Poll::Ready(Ok(message));
                }
            };
            self.reading = next;
        }
    }
}

fn poll_fill(
    stream: &mut RecvStream,
    cx: &mut Context<'_>,
    buffer: &mut [u8],
    filled: &mut usize,
) -> Poll<Result<(), LinkError>> {
    while let Some(rest) = buffer.get_mut(*filled..).filter(|rest| !rest.is_empty()) {
        match ready!(stream.poll_read(cx, rest)) {
            Ok(0) => return Poll::Ready(Err(LinkError::new(LinkErrorKind::Transport))),
            Ok(read) => *filled = filled.saturating_add(read),
            Err(error) => return Poll::Ready(Err(transport_error(error))),
        }
    }
    Poll::Ready(Ok(()))
}

impl QuinnReceiver {
    async fn receive(&mut self) -> Result<Vec<u8>, LinkError> {
        let Self {
            connection,
            streams,
            lanes,
            first,
        } = self;
        let accepting = connection.accept_uni();
        tokio::pin!(accepting);
        std::future::poll_fn(|cx| {
            while let Poll::Ready(accepted) = accepting.as_mut().poll(cx) {
                streams.push(Incoming {
                    stream: accepted.map_err(transport_error)?,
                    reading: Reading::Lane,
                });
                accepting.set(connection.accept_uni());
            }
            let count = streams.len();
            for offset in 0..count {
                let index = first.wrapping_add(offset) % count;
                let Some(incoming) = streams.get_mut(index) else {
                    continue;
                };
                if let Poll::Ready(message) = incoming.poll_message(cx, lanes) {
                    *first = index.wrapping_add(1);
                    return Poll::Ready(message);
                }
            }
            Poll::Pending
        })
        .await
    }
}

impl LinkReceiver for QuinnReceiver {
    async fn recv(&mut self) -> Result<Vec<u8>, LinkError> {
        let received = self.receive().await;
        if received.is_err() {
            self.connection.close(LINK_ENDED, b"link ended");
        }
        received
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

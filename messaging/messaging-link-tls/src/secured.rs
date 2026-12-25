use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::io::{ErrorKind, Read, Write};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use messaging_identity::Membership;
use messaging_link::{
    AttachmentId, Lane, LaneSender, Link, LinkError, LinkErrorKind, LinkReceiver, LinkSender,
    MAX_MESSAGE_LEN, PeerKey, RawTransport, Transport,
};
use rustls::pki_types::ServerName;
use rustls::{ClientConnection, Connection, ServerConnection};

use crate::config::{TlsConfigs, peer_key, tls_configs};

const ALPN: &[u8] = b"mesh-raw/2";
const SERVER_NAME: &str = "mesh";
const MAX_PENDING_HANDSHAKES: usize = 64;
const LENGTH_PREFIX: usize = 4;
const PIECE_HEADER: usize = 3;
const PIECE_LEN: usize = 512;
const READ_CHUNK: usize = 16 * 1024;
const ACCEPTED: u8 = 0x6d;

type SecuredLink<R> = Link<SecuredSender<<R as RawTransport>::Sender>, SecuredReceiver<R>>;
type Handshake<R> = Pin<Box<dyn Future<Output = Result<SecuredLink<R>, LinkError>> + Send>>;

#[derive(Debug)]
pub struct SetupError(rustls::Error);

impl fmt::Display for SetupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "cannot set up TLS over a raw transport: {}", self.0)
    }
}

impl std::error::Error for SetupError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

pub struct Secured<R: RawTransport> {
    raw: R,
    client: Arc<rustls::ClientConfig>,
    client_of: BTreeMap<PeerKey, Arc<rustls::ClientConfig>>,
    server: Arc<rustls::ServerConfig>,
    pending: tokio::sync::Mutex<FuturesUnordered<Handshake<R>>>,
    knocks: tokio::sync::Notify,
}

impl<R: RawTransport> fmt::Debug for Secured<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Secured").finish_non_exhaustive()
    }
}

impl<R: RawTransport> Secured<R> {
    pub fn new(raw: R, seed: [u8; 32], members: &Membership) -> Result<Self, SetupError> {
        let TlsConfigs {
            client,
            client_of,
            mut server,
        } = tls_configs(seed, members, ALPN).map_err(SetupError)?;
        server.send_tls13_tickets = 0;
        Ok(Self {
            raw,
            client: Arc::new(client),
            client_of: client_of
                .into_iter()
                .map(|(peer, client)| (peer, Arc::new(client)))
                .collect(),
            server: Arc::new(server),
            pending: tokio::sync::Mutex::new(FuturesUnordered::new()),
            knocks: tokio::sync::Notify::new(),
        })
    }

    async fn dial(
        &self,
        addr: &R::Addr,
        client: &Arc<rustls::ClientConfig>,
    ) -> Result<SecuredLink<R>, LinkError> {
        let (tx, rx) = self.raw.connect(addr).await?;
        let name = ServerName::try_from(SERVER_NAME).map_err(untrusted)?;
        let tls = ClientConnection::new(Arc::clone(client), name).map_err(untrusted)?;
        handshake::<R>(Connection::Client(tls), tx, rx).await
    }
}

impl<R: RawTransport> Transport for Secured<R> {
    type Addr = R::Addr;
    type Sender = SecuredSender<R::Sender>;
    type Receiver = SecuredReceiver<R>;

    async fn accept(&self) -> Result<SecuredLink<R>, LinkError> {
        let mut pending = self.pending.lock().await;
        loop {
            tokio::select! {
                biased;
                Some(finished) = pending.next(), if !pending.is_empty() => {
                    if let Ok(link) = finished {
                        return Ok(link);
                    }
                }
                raw = self.raw.accept(), if pending.len() < MAX_PENDING_HANDSHAKES => {
                    let (tx, rx) = raw?;
                    self.knocks.notify_one();
                    let tls = ServerConnection::new(Arc::clone(&self.server)).map_err(untrusted)?;
                    pending.push(Box::pin(handshake::<R>(Connection::Server(tls), tx, rx)));
                }
            }
        }
    }

    async fn knocked(&self) -> AttachmentId {
        self.knocks.notified().await;
        AttachmentId::ONLY
    }

    async fn connect(&self, addr: &R::Addr) -> Result<SecuredLink<R>, LinkError> {
        self.dial(addr, &self.client).await
    }

    async fn connect_to(
        &self,
        addr: &R::Addr,
        peer: &PeerKey,
    ) -> Result<SecuredLink<R>, LinkError> {
        let client = self
            .client_of
            .get(peer)
            .ok_or_else(|| LinkError::new(LinkErrorKind::Untrusted))?;
        self.dial(addr, client).await
    }
}

pub struct SecuredSender<S> {
    shared: Arc<Shared<S>>,
}

impl<S> fmt::Debug for SecuredSender<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecuredSender").finish_non_exhaustive()
    }
}

pub struct SecuredLane<S> {
    shared: Arc<Shared<S>>,
    lane: Lane,
    turn: Arc<tokio::sync::Mutex<()>>,
}

impl<S> fmt::Debug for SecuredLane<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecuredLane")
            .field("lane", &self.lane)
            .finish_non_exhaustive()
    }
}

pub struct SecuredReceiver<R: RawTransport> {
    shared: Arc<Shared<R::Sender>>,
    raw: R::Receiver,
    plaintext: Vec<u8>,
    lanes: BTreeMap<Lane, Vec<u8>>,
}

impl<R: RawTransport> fmt::Debug for SecuredReceiver<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecuredReceiver").finish_non_exhaustive()
    }
}

struct Shared<S> {
    tls: Mutex<Connection>,
    raw: tokio::sync::Mutex<S>,
    turns: Mutex<BTreeMap<Lane, Arc<tokio::sync::Mutex<()>>>>,
}

impl<S> Shared<S> {
    fn tls(&self) -> MutexGuard<'_, Connection> {
        self.tls.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn turn(&self, lane: Lane) -> Arc<tokio::sync::Mutex<()>> {
        let mut turns = self.turns.lock().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(turns.entry(lane).or_default())
    }
}

impl<S: LaneSender> Shared<S> {
    async fn flush_with(
        &self,
        write: impl FnOnce(&mut Connection) -> Result<(), LinkError>,
    ) -> Result<(), LinkError> {
        let mut raw = self.raw.lock().await;
        let records = {
            let mut tls = self.tls();
            write(&mut tls)?;
            take_records(&mut tls)?
        };
        send_records(&mut *raw, records).await
    }
}

impl<S: LaneSender> LinkSender for SecuredSender<S> {
    type Lane = SecuredLane<S>;

    fn lane(&self, lane: Lane) -> SecuredLane<S> {
        SecuredLane {
            shared: Arc::clone(&self.shared),
            lane,
            turn: self.shared.turn(lane),
        }
    }
}

impl<S: LaneSender> LaneSender for SecuredLane<S> {
    async fn send(&mut self, message: Vec<u8>) -> Result<(), LinkError> {
        let len = u32::try_from(message.len())
            .ok()
            .filter(|_| message.len() <= MAX_MESSAGE_LEN)
            .ok_or_else(|| LinkError::new(LinkErrorKind::MessageTooLarge))?;
        let framed = [len.to_be_bytes().as_slice(), &message].concat();
        let _turn = self.turn.lock().await;
        for bytes in framed.chunks(PIECE_LEN) {
            let piece_len = u16::try_from(bytes.len()).map_err(transport)?;
            let piece = [&[self.lane.index()][..], &piece_len.to_be_bytes(), bytes].concat();
            self.shared
                .flush_with(|tls| tls.writer().write_all(&piece).map_err(transport))
                .await?;
        }
        Ok(())
    }
}

impl<R: RawTransport> LinkReceiver for SecuredReceiver<R> {
    async fn recv(&mut self) -> Result<Vec<u8>, LinkError> {
        loop {
            while let Some((lane, piece)) = take_piece(&mut self.plaintext)? {
                let reassembly = self.lanes.entry(lane).or_default();
                reassembly.extend_from_slice(&piece);
                if let Some(message) = take_message(reassembly)? {
                    if !reassembly.is_empty() {
                        return Err(LinkError::new(LinkErrorKind::Transport));
                    }
                    return Ok(message);
                }
            }
            let bytes = self.raw.recv().await?;
            let wants_write = {
                let mut tls = self.shared.tls();
                read_records(&mut tls, &bytes, &mut self.plaintext)?;
                tls.wants_write()
            };
            if wants_write {
                self.shared.flush_with(|_| Ok(())).await?;
            }
        }
    }
}

async fn handshake<R: RawTransport>(
    mut tls: Connection,
    mut tx: R::Sender,
    mut rx: R::Receiver,
) -> Result<SecuredLink<R>, LinkError> {
    let mut early = Vec::new();
    loop {
        let records = take_records(&mut tls).map_err(as_untrusted)?;
        send_records(&mut tx, records).await?;
        if !tls.is_handshaking() {
            break;
        }
        let bytes = rx.recv().await?;
        read_records(&mut tls, &bytes, &mut early).map_err(as_untrusted)?;
    }
    if matches!(tls, Connection::Server(_)) {
        tls.writer().write_all(&[ACCEPTED]).map_err(transport)?;
        send_records(&mut tx, take_records(&mut tls)?).await?;
    } else {
        while early.is_empty() {
            let bytes = rx.recv().await?;
            read_records(&mut tls, &bytes, &mut early).map_err(as_untrusted)?;
        }
        if early.first() != Some(&ACCEPTED) {
            return Err(LinkError::new(LinkErrorKind::Untrusted));
        }
        early.remove(0);
    }
    let peer = tls
        .peer_certificates()
        .and_then(|certificates| certificates.first())
        .and_then(peer_key)
        .ok_or_else(|| LinkError::new(LinkErrorKind::Untrusted))?;
    tls.set_buffer_limit(None);
    let shared = Arc::new(Shared {
        tls: Mutex::new(tls),
        raw: tokio::sync::Mutex::new(tx),
        turns: Mutex::new(BTreeMap::new()),
    });
    Ok(Link {
        peer,
        attachment: AttachmentId::ONLY,
        sender: SecuredSender {
            shared: Arc::clone(&shared),
        },
        receiver: SecuredReceiver {
            shared,
            raw: rx,
            plaintext: early,
            lanes: BTreeMap::new(),
        },
    })
}

fn take_records(tls: &mut Connection) -> Result<Vec<u8>, LinkError> {
    let mut out = Vec::new();
    while tls.wants_write() {
        tls.write_tls(&mut out).map_err(transport)?;
    }
    Ok(out)
}

async fn send_records<S: LaneSender>(raw: &mut S, records: Vec<u8>) -> Result<(), LinkError> {
    for chunk in records.chunks(MAX_MESSAGE_LEN) {
        raw.send(chunk.to_vec()).await?;
    }
    Ok(())
}

fn read_records(
    tls: &mut Connection,
    mut bytes: &[u8],
    plaintext: &mut Vec<u8>,
) -> Result<(), LinkError> {
    while !bytes.is_empty() {
        if tls.read_tls(&mut bytes).map_err(transport)? == 0 {
            return Err(LinkError::new(LinkErrorKind::Closed));
        }
        tls.process_new_packets().map_err(transport)?;
        drain_plaintext(tls, plaintext)?;
    }
    Ok(())
}

fn drain_plaintext(tls: &mut Connection, plaintext: &mut Vec<u8>) -> Result<(), LinkError> {
    let mut chunk = [0u8; READ_CHUNK];
    loop {
        match tls.reader().read(&mut chunk) {
            Ok(0) => return Err(LinkError::new(LinkErrorKind::Closed)),
            Ok(n) => plaintext.extend_from_slice(chunk.get(..n).unwrap_or_default()),
            Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(()),
            Err(e) => return Err(transport(e)),
        }
    }
}

fn take_piece(plaintext: &mut Vec<u8>) -> Result<Option<(Lane, Vec<u8>)>, LinkError> {
    let Some((&[lane, high, low], rest)) = plaintext.split_first_chunk::<PIECE_HEADER>() else {
        return Ok(None);
    };
    let lane = Lane::new(lane).ok_or_else(|| LinkError::new(LinkErrorKind::Transport))?;
    let len = usize::from(u16::from_be_bytes([high, low]));
    let Some(piece) = rest.get(..len) else {
        return Ok(None);
    };
    let piece = piece.to_vec();
    plaintext.drain(..PIECE_HEADER + len);
    Ok(Some((lane, piece)))
}

fn take_message(plaintext: &mut Vec<u8>) -> Result<Option<Vec<u8>>, LinkError> {
    let Some((prefix, rest)) = plaintext.split_first_chunk::<LENGTH_PREFIX>() else {
        return Ok(None);
    };
    let len = usize::try_from(u32::from_be_bytes(*prefix))
        .ok()
        .filter(|len| *len <= MAX_MESSAGE_LEN)
        .ok_or_else(|| LinkError::new(LinkErrorKind::MessageTooLarge))?;
    let Some(message) = rest.get(..len) else {
        return Ok(None);
    };
    let message = message.to_vec();
    plaintext.drain(..LENGTH_PREFIX + len);
    Ok(Some(message))
}

fn transport(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> LinkError {
    LinkError::with_source(LinkErrorKind::Transport, error)
}

fn untrusted(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> LinkError {
    LinkError::with_source(LinkErrorKind::Untrusted, error)
}

fn as_untrusted(error: LinkError) -> LinkError {
    if error.kind() == LinkErrorKind::Closed {
        error
    } else {
        untrusted(error)
    }
}

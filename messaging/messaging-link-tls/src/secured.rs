use std::fmt;
use std::future::Future;
use std::io::{ErrorKind, Read, Write};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};

use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use messaging_identity::Membership;
use messaging_link::{
    Link, LinkError, LinkErrorKind, LinkReceiver, LinkSender, MAX_MESSAGE_LEN, RawTransport,
    Transport,
};
use rustls::pki_types::ServerName;
use rustls::{ClientConnection, Connection, ServerConnection};

use crate::config::{TlsConfigs, peer_key, tls_configs};

const ALPN: &[u8] = b"mesh-raw/1";
const SERVER_NAME: &str = "mesh";
const MAX_PENDING_HANDSHAKES: usize = 64;
const LENGTH_PREFIX: usize = 4;
const READ_CHUNK: usize = 16 * 1024;
const ACCEPTED: u8 = 0x6d;

type SecuredLink<R> = Link<SecuredSender<<R as RawTransport>::Sender>, SecuredReceiver<R>>;
type Handshake<R> = Pin<Box<dyn Future<Output = Result<SecuredLink<R>, LinkError>> + Send>>;

/// Why a [`Secured`] transport could not be set up.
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

/// Turns a [`RawTransport`] into a [`Transport`] by running a TLS 1.3 session over each
/// raw channel (docs/adr/0009). Both ends present their node key and accept only a
/// trusted peer, exactly as over QUIC; every message after the handshake is encrypted
/// and authenticated, so a channel that drops, reorders, alters or injects bytes ends
/// the link instead of delivering them.
///
/// A dialer reports its link only after the acceptor confirms it, because in TLS 1.3
/// the client finishes before the server has checked the client's key.
///
/// Inbound handshakes run concurrently (up to 64 at a time) inside
/// [`Transport::accept`], so one stalled peer cannot hold up others; the raw channel's
/// own failure bounds how long a stalled one is kept.
pub struct Secured<R: RawTransport> {
    raw: R,
    client: Arc<rustls::ClientConfig>,
    server: Arc<rustls::ServerConfig>,
    pending: tokio::sync::Mutex<FuturesUnordered<Handshake<R>>>,
}

impl<R: RawTransport> fmt::Debug for Secured<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Secured").finish_non_exhaustive()
    }
}

impl<R: RawTransport> Secured<R> {
    /// Secures `raw` for the node whose key derives from `seed`, accepting only peers
    /// whose keys `members` holds.
    ///
    /// # Errors
    ///
    /// Returns [`SetupError`] if TLS cannot be configured with the key.
    pub fn new(raw: R, seed: [u8; 32], members: &Membership) -> Result<Self, SetupError> {
        let TlsConfigs { client, mut server } =
            tls_configs(seed, members, ALPN).map_err(SetupError)?;
        server.send_tls13_tickets = 0;
        Ok(Self {
            raw,
            client: Arc::new(client),
            server: Arc::new(server),
            pending: tokio::sync::Mutex::new(FuturesUnordered::new()),
        })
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
                    let tls = ServerConnection::new(Arc::clone(&self.server)).map_err(untrusted)?;
                    pending.push(Box::pin(handshake::<R>(Connection::Server(tls), tx, rx)));
                }
            }
        }
    }

    async fn connect(&self, addr: &R::Addr) -> Result<SecuredLink<R>, LinkError> {
        let (tx, rx) = self.raw.connect(addr).await?;
        let name = ServerName::try_from(SERVER_NAME).map_err(untrusted)?;
        let tls = ClientConnection::new(Arc::clone(&self.client), name).map_err(untrusted)?;
        handshake::<R>(Connection::Client(tls), tx, rx).await
    }
}

/// The sending half of a [`Secured`] link.
pub struct SecuredSender<S> {
    shared: Arc<Shared<S>>,
}

impl<S> fmt::Debug for SecuredSender<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecuredSender").finish_non_exhaustive()
    }
}

/// The receiving half of a [`Secured`] link.
pub struct SecuredReceiver<R: RawTransport> {
    shared: Arc<Shared<R::Sender>>,
    raw: R::Receiver,
    plaintext: Vec<u8>,
}

impl<R: RawTransport> fmt::Debug for SecuredReceiver<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecuredReceiver").finish_non_exhaustive()
    }
}

struct Shared<S> {
    tls: Mutex<Connection>,
    raw: tokio::sync::Mutex<S>,
}

impl<S: LinkSender> Shared<S> {
    fn tls(&self) -> MutexGuard<'_, Connection> {
        self.tls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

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

impl<S: LinkSender> LinkSender for SecuredSender<S> {
    async fn send(&mut self, message: Vec<u8>) -> Result<(), LinkError> {
        let len = u32::try_from(message.len())
            .ok()
            .filter(|_| message.len() <= MAX_MESSAGE_LEN)
            .ok_or_else(|| LinkError::new(LinkErrorKind::MessageTooLarge))?;
        self.shared
            .flush_with(|tls| {
                let mut writer = tls.writer();
                writer
                    .write_all(&len.to_be_bytes())
                    .and_then(|()| writer.write_all(&message))
                    .map_err(transport)
            })
            .await
    }
}

impl<R: RawTransport> LinkReceiver for SecuredReceiver<R> {
    async fn recv(&mut self) -> Result<Vec<u8>, LinkError> {
        loop {
            if let Some(message) = take_message(&mut self.plaintext)? {
                return Ok(message);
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
    });
    Ok(Link {
        peer,
        sender: SecuredSender {
            shared: Arc::clone(&shared),
        },
        receiver: SecuredReceiver {
            shared,
            raw: rx,
            plaintext: early,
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

async fn send_records<S: LinkSender>(raw: &mut S, records: Vec<u8>) -> Result<(), LinkError> {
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

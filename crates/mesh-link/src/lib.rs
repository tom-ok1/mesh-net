//! Link abstraction: the contract every concrete point-to-point transport implements.
//!
//! A [`Link`] is one reliable, ordered, message-oriented channel to one authenticated
//! peer, split into a [`LinkSender`] and a [`LinkReceiver`] (docs/adr/0002-swappable-links.md).
//! A [`Transport`] produces links by accepting and dialing; a [`Beacon`] finds peers on
//! the local segment (docs/adr/0004-predefined-node-autoconnect.md). This crate knows no
//! concrete transport and no protocol.
//!
//! ```
//! use mesh_link::{LinkError, LinkErrorKind, MAX_MESSAGE_LEN, PeerKey};
//!
//! let peer = PeerKey::from_bytes([1; 32]);
//! assert_eq!(peer.as_bytes(), &[1; 32]);
//! let err = LinkError::new(LinkErrorKind::MessageTooLarge);
//! assert_eq!(err.kind(), LinkErrorKind::MessageTooLarge);
//! assert_eq!(MAX_MESSAGE_LEN, 65_535);
//! ```

use std::error::Error;
use std::fmt;
use std::future::Future;

/// The largest message a link must carry.
pub const MAX_MESSAGE_LEN: usize = 65_535;

/// The peer's Ed25519 public key, as proven by the transport's handshake.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PeerKey([u8; 32]);

impl PeerKey {
    /// Wraps raw public key bytes.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// The raw public key bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Debug for PeerKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PeerKey(")?;
        self.0.iter().try_for_each(|b| write!(f, "{b:02x}"))?;
        f.write_str(")")
    }
}

/// Why a link operation failed. Any error ends the link.
#[derive(Debug)]
pub struct LinkError {
    kind: LinkErrorKind,
    source: Option<Box<dyn Error + Send + Sync>>,
}

/// The category of a [`LinkError`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum LinkErrorKind {
    /// The link or transport was closed.
    Closed,
    /// A message exceeded [`MAX_MESSAGE_LEN`].
    MessageTooLarge,
    /// The peer could not be authenticated or is not trusted.
    Untrusted,
    /// The underlying transport failed.
    Transport,
}

impl LinkError {
    /// An error of `kind` with no further cause.
    #[must_use]
    pub fn new(kind: LinkErrorKind) -> Self {
        Self { kind, source: None }
    }

    /// An error of `kind` caused by `source`.
    #[must_use]
    pub fn with_source(
        kind: LinkErrorKind,
        source: impl Into<Box<dyn Error + Send + Sync>>,
    ) -> Self {
        Self {
            kind,
            source: Some(source.into()),
        }
    }

    /// The category of this error.
    #[must_use]
    pub fn kind(&self) -> LinkErrorKind {
        self.kind
    }
}

impl fmt::Display for LinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let what = match self.kind {
            LinkErrorKind::Closed => "link closed",
            LinkErrorKind::MessageTooLarge => "message too large",
            LinkErrorKind::Untrusted => "peer not authenticated or not trusted",
            LinkErrorKind::Transport => "transport failure",
        };
        match &self.source {
            Some(source) => write!(f, "{what}: {source}"),
            None => f.write_str(what),
        }
    }
}

impl Error for LinkError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        let source: &(dyn Error + 'static) = self.source.as_deref()?;
        Some(source)
    }
}

/// The sending half of a link. Messages arrive at the peer in order, or the link fails.
pub trait LinkSender: Send + 'static {
    /// Sends one message of at most [`MAX_MESSAGE_LEN`] bytes.
    fn send(&mut self, message: Vec<u8>) -> impl Future<Output = Result<(), LinkError>> + Send;
}

/// The receiving half of a link.
pub trait LinkReceiver: Send + 'static {
    /// Waits for the next message.
    fn recv(&mut self) -> impl Future<Output = Result<Vec<u8>, LinkError>> + Send;
}

/// An established, authenticated link.
pub struct Link<S, R> {
    /// The authenticated peer.
    pub peer: PeerKey,
    /// The sending half.
    pub sender: S,
    /// The receiving half.
    pub receiver: R,
}

impl<S, R> fmt::Debug for Link<S, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Link")
            .field("peer", &self.peer)
            .finish_non_exhaustive()
    }
}

/// A way to establish links: accept inbound ones and dial outbound ones.
pub trait Transport: Send + Sync + 'static {
    /// Where a peer can be dialed.
    type Addr: Clone + fmt::Debug + Send + Sync + 'static;
    /// The sending half of this transport's links.
    type Sender: LinkSender;
    /// The receiving half of this transport's links.
    type Receiver: LinkReceiver;

    /// Waits for the next inbound link whose peer authenticated and is trusted.
    fn accept(
        &self,
    ) -> impl Future<Output = Result<Link<Self::Sender, Self::Receiver>, LinkError>> + Send;

    /// Dials `addr` and authenticates the peer.
    fn connect(
        &self,
        addr: &Self::Addr,
    ) -> impl Future<Output = Result<Link<Self::Sender, Self::Receiver>, LinkError>> + Send;
}

/// A way to reach every node on the local L2 segment with small datagrams, used to
/// find predefined nodes (docs/adr/0004-predefined-node-autoconnect.md).
///
/// A beacon belongs to a transport: it announces that transport's listening addresses
/// and decodes announced addresses into that transport's [`Transport::Addr`]. It never
/// reports where a datagram came from, so only addresses a node signed are dialed.
pub trait Beacon: Send + Sync + 'static {
    /// The address type of the transport this beacon announces for.
    type Addr: Clone + fmt::Debug + Send + Sync + 'static;

    /// This node's listening addresses, encoded for an announcement, in order of
    /// preference.
    fn local_addrs(&self) -> Vec<Vec<u8>>;

    /// Decodes an announced address, or `None` if this beacon cannot dial it.
    fn decode_addr(&self, bytes: &[u8]) -> Option<Self::Addr>;

    /// Sends one datagram to every node on the segment. Delivery is best effort.
    fn send(&self, datagram: Vec<u8>) -> impl Future<Output = Result<(), LinkError>> + Send;

    /// Waits for the next datagram from the segment.
    fn recv(&self) -> impl Future<Output = Result<Vec<u8>, LinkError>> + Send;
}

/// A [`Beacon`] that announces nothing and never receives, for nodes without discovery.
///
/// ```
/// use mesh_link::{Beacon, NoBeacon};
///
/// let beacon = NoBeacon::<u16>::default();
/// assert!(beacon.local_addrs().is_empty());
/// assert_eq!(beacon.decode_addr(b"anything"), None);
/// ```
pub struct NoBeacon<A> {
    addr: std::marker::PhantomData<fn() -> A>,
}

impl<A> Default for NoBeacon<A> {
    fn default() -> Self {
        Self {
            addr: std::marker::PhantomData,
        }
    }
}

impl<A> fmt::Debug for NoBeacon<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("NoBeacon")
    }
}

impl<A: Clone + fmt::Debug + Send + Sync + 'static> Beacon for NoBeacon<A> {
    type Addr = A;

    fn local_addrs(&self) -> Vec<Vec<u8>> {
        Vec::new()
    }

    fn decode_addr(&self, _bytes: &[u8]) -> Option<A> {
        None
    }

    async fn send(&self, _datagram: Vec<u8>) -> Result<(), LinkError> {
        Ok(())
    }

    async fn recv(&self) -> Result<Vec<u8>, LinkError> {
        std::future::pending().await
    }
}

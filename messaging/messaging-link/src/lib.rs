//! Link abstraction: the contract every concrete point-to-point transport implements.
//!
//! A [`Link`] is one reliable, ordered, message-oriented channel to one authenticated
//! peer, split into a [`LinkSender`] and a [`LinkReceiver`] (docs/adr/0002-swappable-links.md).
//! A [`Transport`] produces links by accepting and dialing. A [`RawTransport`] produces
//! unauthenticated channels that the mesh secures itself before they become links
//! (docs/adr/0009-mesh-secures-raw-links.md). A [`Beacon`] finds peers on
//! the links of every interface (docs/adr/0004-predefined-node-autoconnect.md,
//! docs/adr/0007-neighbour-mesh-on-every-interface.md). This crate knows no
//! concrete transport and no protocol.
//!
//! [`LinkSender::send`] returns when the link has taken the message, and a link holds
//! no more unsent than a number of bytes that is part of its configuration
//! (docs/adr/0026, L17).
//!
//! ```
//! use messaging_link::{LinkError, LinkErrorKind, MAX_MESSAGE_LEN, PeerKey};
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
    ///
    /// Returns when the link has taken the message. A link holds no more unsent than
    /// a number of bytes stated in its configuration: while it holds that many, `send`
    /// waits (docs/adr/0026, L17).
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

/// A way to open unauthenticated message channels, for links the mesh secures itself
/// (docs/adr/0009-mesh-secures-raw-links.md).
///
/// A raw channel knows no keys. It carries messages of at most [`MAX_MESSAGE_LEN`]
/// bytes in order, or fails; any error ends the channel. It need not detect tampering,
/// reordering or loss, because the mesh's TLS session over it does and closes the link.
/// It must fail rather than wait forever when its peer goes silent, at least until
/// the session is up: no mesh timer watches a channel before then.
///
/// ```
/// use messaging_link::{LinkError, LinkReceiver, LinkSender, RawTransport};
///
/// struct Nowhere;
/// struct Tx;
/// struct Rx;
/// impl LinkSender for Tx {
///     async fn send(&mut self, _message: Vec<u8>) -> Result<(), LinkError> {
///         Ok(())
///     }
/// }
/// impl LinkReceiver for Rx {
///     async fn recv(&mut self) -> Result<Vec<u8>, LinkError> {
///         Err(LinkError::new(messaging_link::LinkErrorKind::Closed))
///     }
/// }
/// impl RawTransport for Nowhere {
///     type Addr = u16;
///     type Sender = Tx;
///     type Receiver = Rx;
///     async fn accept(&self) -> Result<(Tx, Rx), LinkError> {
///         Err(LinkError::new(messaging_link::LinkErrorKind::Closed))
///     }
///     async fn connect(&self, _addr: &u16) -> Result<(Tx, Rx), LinkError> {
///         Ok((Tx, Rx))
///     }
/// }
/// ```
pub trait RawTransport: Send + Sync + 'static {
    /// Where a peer can be dialed.
    type Addr: Clone + fmt::Debug + Send + Sync + 'static;
    /// The sending half of this transport's channels.
    type Sender: LinkSender;
    /// The receiving half of this transport's channels.
    type Receiver: LinkReceiver;

    /// Waits for the next inbound channel. Whoever is at the other end is unknown.
    fn accept(
        &self,
    ) -> impl Future<Output = Result<(Self::Sender, Self::Receiver), LinkError>> + Send;

    /// Opens a channel to `addr`.
    fn connect(
        &self,
        addr: &Self::Addr,
    ) -> impl Future<Output = Result<(Self::Sender, Self::Receiver), LinkError>> + Send;
}

/// One network interface of this node, as the OS numbers it (the interface index).
///
/// ```
/// use messaging_link::Interface;
///
/// assert_eq!(Interface::from_index(3).index(), 3);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Interface(u32);

impl Interface {
    /// Wraps an OS interface index.
    #[must_use]
    pub const fn from_index(index: u32) -> Self {
        Self(index)
    }

    /// The OS interface index.
    #[must_use]
    pub const fn index(self) -> u32 {
        self.0
    }
}

/// Something a [`Beacon`] observed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum BeaconEvent {
    /// A datagram arrived on `interface`. Its source is not reported.
    Datagram {
        /// The interface it arrived on.
        interface: Interface,
        /// The datagram.
        bytes: Vec<u8>,
    },
    /// `interface` is usable, or its addresses changed. `addrs` are this node's
    /// listening addresses on it, encoded for an announcement, in order of preference.
    InterfaceUp {
        /// The interface.
        interface: Interface,
        /// This node's dialable addresses on it.
        addrs: Vec<Vec<u8>>,
    },
    /// `interface` is no longer usable.
    InterfaceDown {
        /// The interface.
        interface: Interface,
    },
}

/// A way to reach every node on the links of this node's interfaces with small
/// datagrams, used to find trusted neighbours (docs/adr/0004, docs/adr/0007).
///
/// A beacon belongs to a transport: it announces that transport's listening addresses
/// per interface and decodes announced addresses into that transport's
/// [`Transport::Addr`]. It never reports where a datagram came from, so only addresses
/// a node signed are dialed. It reports every usable interface with
/// [`BeaconEvent::InterfaceUp`] before any datagram on it. It never waits on a timer
/// itself (R-002): the runtime calls [`Beacon::rescan`] periodically.
pub trait Beacon: Send + Sync + 'static {
    /// The address type of the transport this beacon announces for.
    type Addr: Clone + fmt::Debug + Send + Sync + 'static;

    /// Decodes an address heard on `interface`, or `None` if this beacon cannot dial
    /// it. The interface gives a link-local address its scope.
    fn decode_addr(&self, interface: Interface, bytes: &[u8]) -> Option<Self::Addr>;

    /// Sends one datagram to every node on `interface`'s link. Delivery is best effort.
    fn send(
        &self,
        interface: Interface,
        datagram: Vec<u8>,
    ) -> impl Future<Output = Result<(), LinkError>> + Send;

    /// Re-reads the interfaces now. Changes since the last rescan are reported through
    /// [`Beacon::recv`]; the first rescan reports every usable interface.
    fn rescan(&self) -> impl Future<Output = Result<(), LinkError>> + Send;

    /// Waits for the next event.
    fn recv(&self) -> impl Future<Output = Result<BeaconEvent, LinkError>> + Send;
}

/// A [`Beacon`] that has no interfaces and never receives, for nodes without discovery.
///
/// ```
/// use messaging_link::{Beacon, Interface, NoBeacon};
///
/// let beacon = NoBeacon::<u16>::default();
/// assert_eq!(beacon.decode_addr(Interface::from_index(1), b"anything"), None);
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

    fn decode_addr(&self, _interface: Interface, _bytes: &[u8]) -> Option<A> {
        None
    }

    async fn send(&self, _interface: Interface, _datagram: Vec<u8>) -> Result<(), LinkError> {
        Ok(())
    }

    async fn rescan(&self) -> Result<(), LinkError> {
        Ok(())
    }

    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        std::future::pending().await
    }
}

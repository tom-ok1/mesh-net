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
//! A [`Bearer`] is one means a node has of reaching its peers: a transport, its beacon,
//! the addresses it keeps a link to and a [`LinkProfile`], behind one trait object, so
//! that a node can hold several of different kinds (docs/adr/0048). [`TransportBearer`]
//! makes one of a [`Transport`] and a [`Beacon`]; their typed address stays inside it.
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
use std::num::NonZeroU16;
use std::pin::Pin;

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

/// A boxed future that can be sent between threads, as the methods of [`Bearer`]
/// return.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

trait ErasedSender: Send + 'static {
    fn send_boxed(&mut self, message: Vec<u8>) -> BoxFuture<'_, Result<(), LinkError>>;
}

impl<S: LinkSender> ErasedSender for S {
    fn send_boxed(&mut self, message: Vec<u8>) -> BoxFuture<'_, Result<(), LinkError>> {
        Box::pin(self.send(message))
    }
}

trait ErasedReceiver: Send + 'static {
    fn recv_boxed(&mut self) -> BoxFuture<'_, Result<Vec<u8>, LinkError>>;
}

impl<R: LinkReceiver> ErasedReceiver for R {
    fn recv_boxed(&mut self) -> BoxFuture<'_, Result<Vec<u8>, LinkError>> {
        Box::pin(self.recv())
    }
}

/// A [`LinkSender`] of any type, as the links of a [`Bearer`] carry it.
pub struct DynSender(Box<dyn ErasedSender>);

impl DynSender {
    /// Erases the type of `sender`.
    #[must_use]
    pub fn new(sender: impl LinkSender) -> Self {
        Self(Box::new(sender))
    }
}

impl fmt::Debug for DynSender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DynSender")
    }
}

impl LinkSender for DynSender {
    fn send(&mut self, message: Vec<u8>) -> impl Future<Output = Result<(), LinkError>> + Send {
        self.0.send_boxed(message)
    }
}

/// A [`LinkReceiver`] of any type, as the links of a [`Bearer`] carry it.
pub struct DynReceiver(Box<dyn ErasedReceiver>);

impl DynReceiver {
    /// Erases the type of `receiver`.
    #[must_use]
    pub fn new(receiver: impl LinkReceiver) -> Self {
        Self(Box::new(receiver))
    }
}

impl fmt::Debug for DynReceiver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DynReceiver")
    }
}

impl LinkReceiver for DynReceiver {
    fn recv(&mut self) -> impl Future<Output = Result<Vec<u8>, LinkError>> + Send {
        self.0.recv_boxed()
    }
}

/// A link whose halves are of any type: what a [`Bearer`] hands out.
pub type DynLink = Link<DynSender, DynReceiver>;

impl<S: LinkSender, R: LinkReceiver> Link<S, R> {
    /// The same link with the types of its halves erased.
    #[must_use]
    pub fn erased(self) -> DynLink {
        Link {
            peer: self.peer,
            sender: DynSender::new(self.sender),
            receiver: DynReceiver::new(self.receiver),
        }
    }
}

/// What a [`Bearer`] declares of the links it makes (docs/adr/0048): what a link of it
/// costs, and how often a Hello is sent on it and how long it may stay silent.
///
/// ```
/// use std::num::NonZeroU16;
/// use messaging_link::LinkProfile;
///
/// let cost = NonZeroU16::new(16_384).ok_or("zero")?;
/// let radio = LinkProfile { cost, hello_interval_ms: 5_000, dead_interval_ms: 20_000 };
/// assert!(radio.cost > LinkProfile { cost: NonZeroU16::MIN, ..radio }.cost);
/// # Ok::<(), &'static str>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LinkProfile {
    /// What a link of this bearer costs, never zero; the lower, the better. Each
    /// node lists it in its LSA as the cost of the adjacency the link carries, as a
    /// coarse step by the order of magnitude of the bearer's nominal rate: model's
    /// `Cost::of_rate` gives it (docs/adr/0048).
    pub cost: NonZeroU16,
    /// How often each link of this bearer sends a Hello.
    pub hello_interval_ms: u64,
    /// How long a link of this bearer may go without a frame from its peer before it
    /// is closed.
    pub dead_interval_ms: u64,
}

/// One means a node has of reaching its peers (docs/adr/0048): it accepts links, dials
/// the addresses it was given and the ones a peer announced on one of its interfaces,
/// and, if it has a beacon, announces this node and hears others on its interfaces.
/// It can be a trait object, so a node holds any number of bearers of different kinds.
///
/// The beacon half follows the contract of [`Beacon`]: it never reports where a
/// datagram came from, reports an interface with [`BeaconEvent::InterfaceUp`] before
/// any datagram on it, and never waits on a timer itself. A bearer without a beacon has
/// no interfaces: [`Bearer::listen`] never returns and [`Bearer::announce`] sends
/// nothing. An interface is this bearer's own; two bearers may number theirs alike.
///
/// [`TransportBearer`] makes a bearer of a [`Transport`] and a [`Beacon`].
pub trait Bearer: Send + Sync + 'static {
    /// What this bearer declares of its links.
    fn profile(&self) -> LinkProfile;

    /// Waits for the next inbound link whose peer authenticated and is trusted.
    fn accept(&self) -> BoxFuture<'_, Result<DynLink, LinkError>>;

    /// How many addresses this bearer keeps a link to regardless of discovery.
    fn static_dials(&self) -> usize;

    /// Dials the static address `index`, below [`Bearer::static_dials`], or `None` if
    /// there is no such address.
    fn dial_static(&self, index: usize) -> Option<BoxFuture<'_, Result<DynLink, LinkError>>>;

    /// Dials an address a peer announced on `interface`, encoded as the peer's beacon
    /// encoded it, or `None` if this bearer cannot dial it.
    fn dial_announced(
        &self,
        interface: Interface,
        addr: &[u8],
    ) -> Option<BoxFuture<'_, Result<DynLink, LinkError>>>;

    /// Sends one datagram to every node on `interface`'s link. Delivery is best effort.
    fn announce(
        &self,
        interface: Interface,
        datagram: Vec<u8>,
    ) -> BoxFuture<'_, Result<(), LinkError>>;

    /// Re-reads the interfaces now, as [`Beacon::rescan`].
    fn rescan(&self) -> BoxFuture<'_, Result<(), LinkError>>;

    /// Waits for the next beacon event, as [`Beacon::recv`].
    fn listen(&self) -> BoxFuture<'_, Result<BeaconEvent, LinkError>>;
}

/// A [`Bearer`] made of a [`Transport`], the [`Beacon`] that announces it, and the
/// addresses it keeps a link to. The transport's address type stays inside it.
///
/// ```
/// use messaging_link::{Bearer, LinkProfile, NoBeacon, Transport, TransportBearer};
///
/// fn bearer<T: Transport>(transport: T, dial: Vec<T::Addr>) -> Box<dyn Bearer> {
///     let cost = std::num::NonZeroU16::MIN;
///     let profile = LinkProfile { cost, hello_interval_ms: 1_000, dead_interval_ms: 4_000 };
///     Box::new(TransportBearer::new(transport, NoBeacon::default(), dial, profile))
/// }
/// ```
pub struct TransportBearer<T: Transport, B> {
    transport: T,
    beacon: B,
    dial: Vec<T::Addr>,
    profile: LinkProfile,
}

impl<T: Transport, B: Beacon<Addr = T::Addr>> TransportBearer<T, B> {
    /// A bearer that accepts on `transport`, keeps a link to each of `dial`, and finds
    /// neighbours through `beacon`; [`NoBeacon`] for none.
    #[must_use]
    pub fn new(transport: T, beacon: B, dial: Vec<T::Addr>, profile: LinkProfile) -> Self {
        Self {
            transport,
            beacon,
            dial,
            profile,
        }
    }
}

impl<T: Transport, B> fmt::Debug for TransportBearer<T, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportBearer")
            .field("dial", &self.dial)
            .field("profile", &self.profile)
            .finish_non_exhaustive()
    }
}

impl<T: Transport, B: Beacon<Addr = T::Addr>> Bearer for TransportBearer<T, B> {
    fn profile(&self) -> LinkProfile {
        self.profile
    }

    fn accept(&self) -> BoxFuture<'_, Result<DynLink, LinkError>> {
        Box::pin(async move { self.transport.accept().await.map(Link::erased) })
    }

    fn static_dials(&self) -> usize {
        self.dial.len()
    }

    fn dial_static(&self, index: usize) -> Option<BoxFuture<'_, Result<DynLink, LinkError>>> {
        let addr = self.dial.get(index)?;
        Some(Box::pin(async move {
            self.transport.connect(addr).await.map(Link::erased)
        }))
    }

    fn dial_announced(
        &self,
        interface: Interface,
        addr: &[u8],
    ) -> Option<BoxFuture<'_, Result<DynLink, LinkError>>> {
        let addr = self.beacon.decode_addr(interface, addr)?;
        Some(Box::pin(async move {
            self.transport.connect(&addr).await.map(Link::erased)
        }))
    }

    fn announce(
        &self,
        interface: Interface,
        datagram: Vec<u8>,
    ) -> BoxFuture<'_, Result<(), LinkError>> {
        Box::pin(self.beacon.send(interface, datagram))
    }

    fn rescan(&self) -> BoxFuture<'_, Result<(), LinkError>> {
        Box::pin(self.beacon.rescan())
    }

    fn listen(&self) -> BoxFuture<'_, Result<BeaconEvent, LinkError>> {
        Box::pin(self.beacon.recv())
    }
}

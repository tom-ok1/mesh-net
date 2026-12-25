use std::error::Error;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};

pub use model::{AttachmentId, ExtraCost, LinkSample, NodeId};

pub const MAX_MESSAGE_LEN: usize = 65_535;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PeerKey([u8; 32]);

impl PeerKey {
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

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

#[derive(Debug)]
pub struct LinkError {
    kind: LinkErrorKind,
    source: Option<Box<dyn Error + Send + Sync>>,
    reached: Option<PeerKey>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum LinkErrorKind {
    Closed,
    MessageTooLarge,
    Untrusted,
    Transport,
}

impl LinkError {
    #[must_use]
    pub fn new(kind: LinkErrorKind) -> Self {
        Self {
            kind,
            source: None,
            reached: None,
        }
    }

    #[must_use]
    pub fn with_source(
        kind: LinkErrorKind,
        source: impl Into<Box<dyn Error + Send + Sync>>,
    ) -> Self {
        Self {
            kind,
            source: Some(source.into()),
            reached: None,
        }
    }

    #[must_use]
    pub fn reaching(self, peer: PeerKey) -> Self {
        Self {
            reached: Some(peer),
            ..self
        }
    }

    #[must_use]
    pub fn kind(&self) -> LinkErrorKind {
        self.kind
    }

    #[must_use]
    pub fn reached(&self) -> Option<PeerKey> {
        self.reached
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Lane(u8);

impl Lane {
    pub const COUNT: u8 = 8;

    #[must_use]
    pub const fn new(index: u8) -> Option<Self> {
        if index < Self::COUNT {
            Some(Self(index))
        } else {
            None
        }
    }

    #[must_use]
    pub const fn index(self) -> u8 {
        self.0
    }
}

pub trait LinkSender: Send + 'static {
    type Lane: LaneSender;

    fn lane(&self, lane: Lane) -> Self::Lane;

    fn sample(&self) -> Option<LinkSample> {
        None
    }
}

pub trait LaneSender: Send + 'static {
    fn send(&mut self, message: Vec<u8>) -> impl Future<Output = Result<(), LinkError>> + Send;
}

pub trait LinkReceiver: Send + 'static {
    fn recv(&mut self) -> impl Future<Output = Result<Vec<u8>, LinkError>> + Send;
}

pub struct Link<S, R> {
    pub peer: PeerKey,
    pub attachment: AttachmentId,
    pub sender: S,
    pub receiver: R,
}

impl<S, R> fmt::Debug for Link<S, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Link")
            .field("peer", &self.peer)
            .finish_non_exhaustive()
    }
}

pub trait Transport: Send + Sync + 'static {
    type Addr: Clone + fmt::Debug + Send + Sync + 'static;
    type Sender: LinkSender;
    type Receiver: LinkReceiver;

    fn over(&self, _attachment: AttachmentId, addr: &Self::Addr) -> Self::Addr {
        addr.clone()
    }

    fn accept(
        &self,
    ) -> impl Future<Output = Result<Link<Self::Sender, Self::Receiver>, LinkError>> + Send;

    fn knocked(&self) -> impl Future<Output = AttachmentId> + Send {
        std::future::pending()
    }

    fn connect(
        &self,
        addr: &Self::Addr,
    ) -> impl Future<Output = Result<Link<Self::Sender, Self::Receiver>, LinkError>> + Send;

    fn connect_to(
        &self,
        addr: &Self::Addr,
        peer: &PeerKey,
    ) -> impl Future<Output = Result<Link<Self::Sender, Self::Receiver>, LinkError>> + Send;
}

pub trait RawTransport: Send + Sync + 'static {
    type Addr: Clone + fmt::Debug + Send + Sync + 'static;
    type Sender: LaneSender;
    type Receiver: LinkReceiver;

    fn accept(
        &self,
    ) -> impl Future<Output = Result<(Self::Sender, Self::Receiver), LinkError>> + Send;

    fn connect(
        &self,
        addr: &Self::Addr,
    ) -> impl Future<Output = Result<(Self::Sender, Self::Receiver), LinkError>> + Send;
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum BeaconEvent {
    Datagram {
        attachment: AttachmentId,
        bytes: Vec<u8>,
    },
    PeerFound {
        attachment: AttachmentId,
        peer: NodeId,
        addrs: Vec<Vec<u8>>,
    },
    AttachmentUp {
        attachment: AttachmentId,
        addrs: Vec<Vec<u8>>,
        routable: Vec<Vec<u8>>,
        extra_cost: ExtraCost,
    },
    AttachmentDown {
        attachment: AttachmentId,
    },
}

pub trait Beacon: Send + Sync + 'static {
    type Addr: Clone + fmt::Debug + Send + Sync + 'static;

    fn decode_addr(&self, attachment: AttachmentId, bytes: &[u8]) -> Option<Self::Addr>;

    fn send(
        &self,
        attachment: AttachmentId,
        datagram: Vec<u8>,
    ) -> impl Future<Output = Result<(), LinkError>> + Send;

    fn rescan(&self) -> impl Future<Output = Result<(), LinkError>> + Send;

    fn recv(&self) -> impl Future<Output = Result<BeaconEvent, LinkError>> + Send;
}

pub struct NoBeacon<A> {
    addr: std::marker::PhantomData<fn() -> A>,
    reported: AtomicBool,
}

impl<A> Default for NoBeacon<A> {
    fn default() -> Self {
        Self {
            addr: std::marker::PhantomData,
            reported: AtomicBool::new(false),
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

    fn decode_addr(&self, _attachment: AttachmentId, _bytes: &[u8]) -> Option<A> {
        None
    }

    async fn send(&self, _attachment: AttachmentId, _datagram: Vec<u8>) -> Result<(), LinkError> {
        Ok(())
    }

    async fn rescan(&self) -> Result<(), LinkError> {
        Ok(())
    }

    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        if self.reported.swap(true, Ordering::Relaxed) {
            return std::future::pending().await;
        }
        Ok(BeaconEvent::AttachmentUp {
            attachment: AttachmentId::ONLY,
            addrs: Vec::new(),
            routable: Vec::new(),
            extra_cost: ExtraCost::default(),
        })
    }
}

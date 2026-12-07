use std::error::Error;
use std::fmt;
use std::future::Future;
use std::time::Duration;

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
        Self { kind, source: None }
    }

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LinkSample {
    pub rtt: Duration,
    pub sent_packets: u64,
    pub lost_packets: u64,
    pub congestion_window: u64,
    pub mtu: u64,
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
    pub attachment: Option<Attachment>,
    pub preference: Preference,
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

    fn accept(
        &self,
    ) -> impl Future<Output = Result<Link<Self::Sender, Self::Receiver>, LinkError>> + Send;

    fn connect(
        &self,
        addr: &Self::Addr,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Attachment(u32);

impl Attachment {
    #[must_use]
    pub const fn from_index(index: u32) -> Self {
        Self(index)
    }

    #[must_use]
    pub const fn index(self) -> u32 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Preference(i32);

impl Preference {
    #[must_use]
    pub const fn new(value: i32) -> Self {
        Self(value)
    }

    #[must_use]
    pub const fn value(self) -> i32 {
        self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum BeaconEvent {
    Datagram {
        attachment: Attachment,
        bytes: Vec<u8>,
    },
    AttachmentUp {
        attachment: Attachment,
        addrs: Vec<Vec<u8>>,
        preference: Preference,
    },
    AttachmentDown {
        attachment: Attachment,
    },
}

pub trait Beacon: Send + Sync + 'static {
    type Addr: Clone + fmt::Debug + Send + Sync + 'static;

    fn decode_addr(&self, attachment: Attachment, bytes: &[u8]) -> Option<Self::Addr>;

    fn send(
        &self,
        attachment: Attachment,
        datagram: Vec<u8>,
    ) -> impl Future<Output = Result<(), LinkError>> + Send;

    fn rescan(&self) -> impl Future<Output = Result<(), LinkError>> + Send;

    fn recv(&self) -> impl Future<Output = Result<BeaconEvent, LinkError>> + Send;
}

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

    fn decode_addr(&self, _attachment: Attachment, _bytes: &[u8]) -> Option<A> {
        None
    }

    async fn send(&self, _attachment: Attachment, _datagram: Vec<u8>) -> Result<(), LinkError> {
        Ok(())
    }

    async fn rescan(&self) -> Result<(), LinkError> {
        Ok(())
    }

    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        std::future::pending().await
    }
}

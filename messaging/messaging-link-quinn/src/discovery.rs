use std::error::Error;
use std::fmt;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;

use messaging_link::{AttachmentId, Beacon, BeaconEvent, LinkError};

use crate::beacon::DEFAULT_PORT;

pub(crate) type BoxError = Box<dyn Error + Send + Sync>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Discovery {
    None,
    LinkLocal { port: u16 },
    Custom(MakeBeacon),
}

impl Default for Discovery {
    fn default() -> Self {
        Self::LINK_LOCAL
    }
}

impl Discovery {
    pub const LINK_LOCAL: Self = Self::LinkLocal { port: DEFAULT_PORT };

    #[must_use]
    pub fn custom<F, B, E>(make: F) -> Self
    where
        F: Fn(&Attached) -> Result<B, E> + Send + Sync + 'static,
        B: Beacon<Addr = SocketAddr>,
        E: Into<BoxError>,
    {
        Self::Custom(MakeBeacon(Arc::new(move |on| match make(on) {
            Ok(beacon) => Ok(Arc::new(beacon)),
            Err(error) => Err(error.into()),
        })))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Attached {
    pub attachment: AttachmentId,
    pub interface: String,
    pub addrs: Vec<SocketAddr>,
}

type Make = dyn Fn(&Attached) -> Result<Arc<dyn AnyBeacon>, BoxError> + Send + Sync;

#[derive(Clone)]
pub struct MakeBeacon(Arc<Make>);

impl MakeBeacon {
    pub(crate) fn make(&self, on: &Attached) -> Result<Arc<dyn AnyBeacon>, BoxError> {
        (self.0)(on)
    }
}

impl fmt::Debug for MakeBeacon {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("MakeBeacon")
    }
}

impl PartialEq for MakeBeacon {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for MakeBeacon {}

type Asked<'a, T> = Pin<Box<dyn Future<Output = Result<T, LinkError>> + Send + 'a>>;

pub(crate) trait AnyBeacon: Send + Sync {
    fn addr(&self, attachment: AttachmentId, bytes: &[u8]) -> Option<SocketAddr>;
    fn announce(&self, attachment: AttachmentId, datagram: Vec<u8>) -> Asked<'_, ()>;
    fn look(&self) -> Asked<'_, ()>;
    fn hear(&self) -> Asked<'_, BeaconEvent>;
}

impl<B: Beacon<Addr = SocketAddr>> AnyBeacon for B {
    fn addr(&self, attachment: AttachmentId, bytes: &[u8]) -> Option<SocketAddr> {
        self.decode_addr(attachment, bytes)
    }

    fn announce(&self, attachment: AttachmentId, datagram: Vec<u8>) -> Asked<'_, ()> {
        Box::pin(self.send(attachment, datagram))
    }

    fn look(&self) -> Asked<'_, ()> {
        Box::pin(self.rescan())
    }

    fn hear(&self) -> Asked<'_, BeaconEvent> {
        Box::pin(self.recv())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unheard {
    listen: SocketAddr,
}

impl Unheard {
    #[must_use]
    pub fn on(listen: SocketAddr, discovery: &Discovery) -> Option<Self> {
        let has_link_local = match listen.ip().to_canonical() {
            IpAddr::V4(_) => false,
            IpAddr::V6(ip) => ip.is_unspecified() || ip.is_unicast_link_local(),
        };
        let by_multicast = matches!(discovery, Discovery::LinkLocal { .. });
        (by_multicast && !has_link_local).then_some(Self { listen })
    }
}

impl fmt::Display for Unheard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (needed, alone) = if self.listen.ip().to_canonical().is_ipv4() {
            ("IPv6", ", IPv4 alone")
        } else {
            ("an IPv6 link-local address", " alone")
        };
        write!(
            f,
            "no node is found by link-local discovery: it needs {needed}, and the node listens on \
             {}{alone}. Either listen on [::]:{}, which takes IPv4 as well, or turn discovery off \
             and give the address of a node",
            self.listen,
            self.listen.port()
        )
    }
}

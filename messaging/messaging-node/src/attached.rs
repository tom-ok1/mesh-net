use std::fmt;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, Ordering};

use messaging_link::{AttachmentId, Beacon, BeaconEvent, LinkError, NetworkName};

const ONLY: AttachmentId = AttachmentId::from_raw(0);

pub(crate) struct Attached<A> {
    told: AtomicBool,
    addr: PhantomData<fn() -> A>,
}

impl<A> Attached<A> {
    pub(crate) fn new() -> Self {
        Self {
            told: AtomicBool::new(false),
            addr: PhantomData,
        }
    }
}

impl<A: Clone + fmt::Debug + Send + Sync + 'static> Beacon for Attached<A> {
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
        if self.told.swap(true, Ordering::Relaxed) {
            std::future::pending::<()>().await;
        }
        Ok(BeaconEvent::AttachmentUp {
            attachment: ONLY,
            network: NetworkName::DEFAULT,
            addrs: Vec::new(),
            routable: Vec::new(),
        })
    }
}

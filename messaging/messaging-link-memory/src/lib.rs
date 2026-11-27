//! An in-memory radio implementing the link contract of messaging-link (docs/adr/0015): raw
//! channels ([`RadioTransport`]) and a beacon ([`RadioBeacon`]) between nodes of one
//! process, with no socket. Hand them to messaging-node's `start_with` or
//! `start_with_static`, which secures every channel with the same TLS 1.3 as over QUIC
//! (docs/adr/0009); the radio itself knows no keys.
//!
//! The nodes share one [`Air`], a table of which stations are in range of each other,
//! which can change while they run. Taking two stations out of range silences their
//! channels for good, as a channel may go silent but never resume after a gap, and
//! keeps their beacon datagrams from arriving; once back in range they link anew.
//!
//! It is not a simulator: it has no seed and no modelled clock. Protocol properties
//! are tested in messaging-sim and coordination-sim.
//!
//! ```
//! use messaging_link::{LinkReceiver, LinkSender, RawTransport};
//! use messaging_link_memory::Air;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), messaging_link::LinkError> {
//! let air = Air::new();
//! let (a, _) = air.radio(0);
//! let (b, _) = air.radio(1);
//! let (mut to_b, _) = a.connect(&1).await?;
//! let (_, mut from_a) = b.accept().await?;
//! to_b.send(b"hello".to_vec()).await?;
//! assert_eq!(from_a.recv().await?, b"hello".to_vec());
//!
//! air.set_range(0, 1, false);
//! assert!(a.connect(&1).await.is_err());
//! # Ok(())
//! # }
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use messaging_link::{
    Beacon, BeaconEvent, Interface, LinkError, LinkErrorKind, LinkReceiver, LinkSender,
    MAX_MESSAGE_LEN, RawTransport,
};
use tokio::sync::mpsc;

/// The one interface every radio is on.
pub const RADIO: Interface = Interface::from_index(1);

/// The medium the radios of one process share: which stations are registered, and
/// which pairs of them are out of range. Every pair is in range until
/// [`Air::set_range`] says otherwise. Cheap to clone; clones share the table.
#[derive(Debug, Clone, Default)]
pub struct Air {
    state: Arc<Mutex<State>>,
}

#[derive(Debug, Default)]
struct State {
    out_of_range: BTreeSet<(usize, usize)>,
    inboxes: BTreeMap<usize, mpsc::UnboundedSender<Offer>>,
    beacons: BTreeMap<usize, mpsc::UnboundedSender<BeaconEvent>>,
}

impl State {
    fn in_range(&self, a: usize, b: usize) -> bool {
        !self.out_of_range.contains(&pair(a, b))
    }
}

fn pair(a: usize, b: usize) -> (usize, usize) {
    (a.min(b), a.max(b))
}

impl Air {
    /// Air with no station on it.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Puts station `me` on the air and returns its raw channels and its beacon. The
    /// station's address, which others dial and its beacon announces, is `me`. A
    /// second radio for the same station takes over its inbound channels and beacon
    /// datagrams.
    #[must_use]
    pub fn radio(&self, me: usize) -> (RadioTransport, RadioBeacon) {
        let (offer_tx, offers) = mpsc::unbounded_channel();
        let (event_tx, events) = mpsc::unbounded_channel();
        let mut state = self.state();
        state.inboxes.insert(me, offer_tx);
        state.beacons.insert(me, event_tx);
        (
            RadioTransport {
                me,
                air: self.clone(),
                offers: tokio::sync::Mutex::new(offers),
            },
            RadioBeacon {
                me,
                air: self.clone(),
                events: tokio::sync::Mutex::new(events),
                up: Mutex::new(false),
            },
        )
    }

    /// Puts stations `a` and `b` in or out of range of each other.
    pub fn set_range(&self, a: usize, b: usize, in_range: bool) {
        let mut state = self.state();
        if in_range {
            state.out_of_range.remove(&pair(a, b));
        } else {
            state.out_of_range.insert(pair(a, b));
        }
    }

    /// Whether stations `a` and `b` are in range of each other.
    #[must_use]
    pub fn in_range(&self, a: usize, b: usize) -> bool {
        self.state().in_range(a, b)
    }
}

#[derive(Debug)]
struct Offer {
    dialer: usize,
    to_dialer: mpsc::UnboundedSender<Vec<u8>>,
    from_dialer: mpsc::UnboundedReceiver<Vec<u8>>,
}

/// The sending half of a radio channel. Once it finds its peer out of range it drops
/// every later message, so the channel stays silent.
#[derive(Debug)]
pub struct RadioSender {
    me: usize,
    peer: usize,
    air: Air,
    tx: mpsc::UnboundedSender<Vec<u8>>,
    silenced: bool,
}

/// The receiving half of a radio channel.
#[derive(Debug)]
pub struct RadioReceiver {
    rx: mpsc::UnboundedReceiver<Vec<u8>>,
}

impl LinkSender for RadioSender {
    async fn send(&mut self, message: Vec<u8>) -> Result<(), LinkError> {
        if message.len() > MAX_MESSAGE_LEN {
            return Err(LinkError::new(LinkErrorKind::MessageTooLarge));
        }
        if self.silenced || !self.air.in_range(self.me, self.peer) {
            self.silenced = true;
            return Ok(());
        }
        self.tx
            .send(message)
            .map_err(|_| LinkError::new(LinkErrorKind::Closed))
    }
}

impl LinkReceiver for RadioReceiver {
    async fn recv(&mut self) -> Result<Vec<u8>, LinkError> {
        self.rx
            .recv()
            .await
            .ok_or(LinkError::new(LinkErrorKind::Closed))
    }
}

/// The raw channels of one station: it dials stations in range and accepts the
/// channels they dial.
#[derive(Debug)]
pub struct RadioTransport {
    me: usize,
    air: Air,
    offers: tokio::sync::Mutex<mpsc::UnboundedReceiver<Offer>>,
}

impl RadioTransport {
    fn sender(&self, peer: usize, tx: mpsc::UnboundedSender<Vec<u8>>) -> RadioSender {
        RadioSender {
            me: self.me,
            peer,
            air: self.air.clone(),
            tx,
            silenced: false,
        }
    }
}

impl RawTransport for RadioTransport {
    type Addr = usize;
    type Sender = RadioSender;
    type Receiver = RadioReceiver;

    async fn accept(&self) -> Result<(RadioSender, RadioReceiver), LinkError> {
        let offer = self
            .offers
            .lock()
            .await
            .recv()
            .await
            .ok_or(LinkError::new(LinkErrorKind::Closed))?;
        Ok((
            self.sender(offer.dialer, offer.to_dialer),
            RadioReceiver {
                rx: offer.from_dialer,
            },
        ))
    }

    async fn connect(&self, addr: &usize) -> Result<(RadioSender, RadioReceiver), LinkError> {
        let (to_acceptor, from_dialer) = mpsc::unbounded_channel();
        let (to_dialer, from_acceptor) = mpsc::unbounded_channel();
        {
            let state = self.air.state();
            if !state.in_range(self.me, *addr) {
                return Err(LinkError::new(LinkErrorKind::Transport));
            }
            state
                .inboxes
                .get(addr)
                .ok_or(LinkError::new(LinkErrorKind::Transport))?
                .send(Offer {
                    dialer: self.me,
                    to_dialer,
                    from_dialer,
                })
                .map_err(|_| LinkError::new(LinkErrorKind::Closed))?;
        }
        Ok((
            self.sender(*addr, to_acceptor),
            RadioReceiver { rx: from_acceptor },
        ))
    }
}

/// The beacon of one station, on [`RADIO`]: its datagrams reach every other station
/// in range, and it announces the station's address.
#[derive(Debug)]
pub struct RadioBeacon {
    me: usize,
    air: Air,
    events: tokio::sync::Mutex<mpsc::UnboundedReceiver<BeaconEvent>>,
    up: Mutex<bool>,
}

impl Beacon for RadioBeacon {
    type Addr = usize;

    fn decode_addr(&self, interface: Interface, bytes: &[u8]) -> Option<usize> {
        if interface != RADIO {
            return None;
        }
        Some(usize::from_be_bytes(bytes.try_into().ok()?))
    }

    async fn send(&self, interface: Interface, datagram: Vec<u8>) -> Result<(), LinkError> {
        if interface != RADIO {
            return Ok(());
        }
        let state = self.air.state();
        for (other, events) in &state.beacons {
            if *other != self.me && state.in_range(self.me, *other) {
                drop(events.send(BeaconEvent::Datagram {
                    interface,
                    bytes: datagram.clone(),
                }));
            }
        }
        Ok(())
    }

    async fn rescan(&self) -> Result<(), LinkError> {
        let mut up = self.up.lock().unwrap_or_else(PoisonError::into_inner);
        if !*up {
            *up = true;
            if let Some(events) = self.air.state().beacons.get(&self.me) {
                drop(events.send(BeaconEvent::InterfaceUp {
                    interface: RADIO,
                    addrs: vec![self.me.to_be_bytes().to_vec()],
                }));
            }
        }
        Ok(())
    }

    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        self.events
            .lock()
            .await
            .recv()
            .await
            .ok_or(LinkError::new(LinkErrorKind::Closed))
    }
}

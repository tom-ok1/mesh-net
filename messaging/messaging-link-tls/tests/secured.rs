use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use messaging_identity::{Issuer, Membership, public_key};
use messaging_link::{
    Attachment, LinkError, LinkErrorKind, LinkReceiver, LinkSender, MAX_MESSAGE_LEN, PeerKey,
    RawTransport, Transport,
};
use messaging_link_tls::Secured;
use messaging_wire::{MeshId, NodeId};
use tokio::sync::mpsc;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tamper {
    Pass,
    FlipNext,
    DropNext,
}

#[derive(Default)]
struct Net {
    listeners: Mutex<BTreeMap<u16, mpsc::UnboundedSender<(RawTx, RawRx)>>>,
    to_acceptor: Mutex<Option<mpsc::UnboundedSender<Vec<u8>>>>,
    dialer_tamper: Mutex<Option<Arc<Mutex<Tamper>>>>,
}

impl Net {
    fn inject_to_acceptor(&self, bytes: Vec<u8>) -> Option<()> {
        let tx = self.to_acceptor.lock().ok()?.clone()?;
        tx.send(bytes).ok()
    }

    fn tamper_dialer(&self, how: Tamper) -> Option<()> {
        let tamper = self.dialer_tamper.lock().ok()?.clone()?;
        *tamper.lock().ok()? = how;
        Some(())
    }
}

struct RawTx {
    to: mpsc::UnboundedSender<Vec<u8>>,
    tamper: Arc<Mutex<Tamper>>,
}

impl LinkSender for RawTx {
    async fn send(&mut self, mut message: Vec<u8>) -> Result<(), LinkError> {
        let how = self.tamper.lock().map_or(Tamper::Pass, |mut t| {
            std::mem::replace(&mut *t, Tamper::Pass)
        });
        match how {
            Tamper::DropNext => return Ok(()),
            Tamper::FlipNext => {
                if let Some(last) = message.last_mut() {
                    *last ^= 0x01;
                }
            }
            Tamper::Pass => {}
        }
        self.to
            .send(message)
            .map_err(|_| LinkError::new(LinkErrorKind::Closed))
    }
}

struct RawRx(mpsc::UnboundedReceiver<Vec<u8>>);

impl LinkReceiver for RawRx {
    async fn recv(&mut self) -> Result<Vec<u8>, LinkError> {
        self.0
            .recv()
            .await
            .ok_or_else(|| LinkError::new(LinkErrorKind::Closed))
    }
}

struct Raw {
    net: Arc<Net>,
    incoming: tokio::sync::Mutex<mpsc::UnboundedReceiver<(RawTx, RawRx)>>,
}

impl Raw {
    fn listen(net: &Arc<Net>, addr: u16) -> Option<Self> {
        let (tx, rx) = mpsc::unbounded_channel();
        net.listeners.lock().ok()?.insert(addr, tx);
        Some(Self {
            net: Arc::clone(net),
            incoming: tokio::sync::Mutex::new(rx),
        })
    }
}

impl RawTransport for Raw {
    type Addr = u16;
    type Sender = RawTx;
    type Receiver = RawRx;

    async fn accept(&self) -> Result<(RawTx, RawRx), LinkError> {
        self.incoming
            .lock()
            .await
            .recv()
            .await
            .ok_or_else(|| LinkError::new(LinkErrorKind::Closed))
    }

    async fn connect(&self, addr: &u16) -> Result<(RawTx, RawRx), LinkError> {
        let closed = || LinkError::new(LinkErrorKind::Transport);
        let listener = self
            .net
            .listeners
            .lock()
            .map_err(|_| closed())?
            .get(addr)
            .cloned()
            .ok_or_else(closed)?;
        let (to_acceptor, from_dialer) = mpsc::unbounded_channel();
        let (to_dialer, from_acceptor) = mpsc::unbounded_channel();
        let tamper = Arc::new(Mutex::new(Tamper::Pass));
        *self.net.to_acceptor.lock().map_err(|_| closed())? = Some(to_acceptor.clone());
        *self.net.dialer_tamper.lock().map_err(|_| closed())? = Some(Arc::clone(&tamper));
        let acceptor_end = (
            RawTx {
                to: to_dialer,
                tamper: Arc::new(Mutex::new(Tamper::Pass)),
            },
            RawRx(from_dialer),
        );
        listener
            .send(acceptor_end)
            .map_err(|_| LinkError::new(LinkErrorKind::Closed))?;
        Ok((
            RawTx {
                to: to_acceptor,
                tamper,
            },
            RawRx(from_acceptor),
        ))
    }
}

/// The records of the nodes `[t; 32]` for each `t` of `holds`, node `t` each.
fn members(holds: &[u8]) -> Option<Membership> {
    let issuer = Issuer::from_seed([0xee; 32]);
    let mesh = MeshId::from_bytes([0x4d; 16]);
    let records = holds
        .iter()
        .map(|&t| issuer.issue(mesh, NodeId::from_raw(u16::from(t)), public_key([t; 32]), 1))
        .collect::<Result<Vec<_>, _>>()
        .ok()?;
    Membership::new(issuer.public_key(), mesh, records).ok()
}

fn node(net: &Arc<Net>, n: u8, holds: &[u8]) -> Option<Secured<Raw>> {
    Secured::new(Raw::listen(net, u16::from(n))?, [n; 32], &members(holds)?).ok()
}

fn peer(n: u8) -> PeerKey {
    PeerKey::from_bytes(public_key([n; 32]))
}

type SecuredLink = messaging_link::Link<
    messaging_link_tls::SecuredSender<RawTx>,
    messaging_link_tls::SecuredReceiver<Raw>,
>;

async fn linked(net: &Arc<Net>) -> Option<(SecuredLink, SecuredLink)> {
    let a = node(net, 1, &[1, 2])?;
    let b = node(net, 2, &[1, 2])?;
    let (dialed, accepted) = tokio::join!(a.connect(None, &2), b.accept());
    Some((dialed.ok()?, accepted.ok()?))
}

#[tokio::test]
async fn a_dialed_link_names_the_attachment_it_was_dialed_on_and_an_accepted_one_none() {
    let net = Arc::new(Net::default());
    let a = node(&net, 1, &[1, 2]).unwrap();
    let b = node(&net, 2, &[1, 2]).unwrap();
    let on = Attachment::from_index(7);
    let (dialed, accepted) = tokio::join!(a.connect(Some(on), &2), b.accept());
    assert_eq!(dialed.unwrap().attachment, Some(on));
    assert_eq!(accepted.unwrap().attachment, None);
}

#[tokio::test]
async fn both_ends_authenticate_and_messages_of_every_size_cross() {
    let net = Arc::new(Net::default());
    let (mut a, mut b) = linked(&net).await.unwrap();
    assert_eq!(a.peer, peer(2));
    assert_eq!(b.peer, peer(1));
    for len in [0, 1, 4096, MAX_MESSAGE_LEN] {
        let message: Vec<u8> = (0..len).map(|i| u8::try_from(i % 251).unwrap()).collect();
        a.sender.send(message.clone()).await.unwrap();
        assert_eq!(b.receiver.recv().await.unwrap(), message);
        b.sender.send(message.clone()).await.unwrap();
        assert_eq!(a.receiver.recv().await.unwrap(), message);
    }
}

#[tokio::test]
async fn a_dialer_whose_key_the_acceptor_holds_no_record_of_gets_no_link_on_either_side() {
    let net = Arc::new(Net::default());
    let a = node(&net, 1, &[1, 2]).unwrap();
    let c = node(&net, 3, &[1, 3]).unwrap();
    tokio::select! {
        dialed = c.connect(None, &1) => {
            assert!(dialed.is_err(), "c reported a link a never accepted");
        }
        accepted = a.accept() => panic!("accepted an untrusted peer: {:?}", accepted.map(|l| l.peer)),
    }
}

#[tokio::test]
async fn an_acceptor_whose_key_the_dialer_holds_no_record_of_is_untrusted() {
    let net = Arc::new(Net::default());
    let a = node(&net, 1, &[1, 2]).unwrap();
    let c = node(&net, 3, &[1, 3]).unwrap();
    tokio::select! {
        dialed = a.connect(None, &3) => {
            assert_eq!(dialed.unwrap_err().kind(), LinkErrorKind::Untrusted);
        }
        accepted = c.accept() => panic!("accepted a peer that refused us: {:?}", accepted.map(|l| l.peer)),
    }
}

#[tokio::test]
async fn bytes_injected_by_the_channel_end_the_link() {
    let net = Arc::new(Net::default());
    let (mut a, mut b) = linked(&net).await.unwrap();
    a.sender.send(b"before".to_vec()).await.unwrap();
    assert_eq!(b.receiver.recv().await.unwrap(), b"before");
    net.inject_to_acceptor(vec![23, 3, 3, 0, 5, 1, 2, 3, 4, 5])
        .unwrap();
    a.sender.send(b"after".to_vec()).await.unwrap();
    assert!(b.receiver.recv().await.is_err());
}

#[tokio::test]
async fn bytes_altered_by_the_channel_end_the_link() {
    let net = Arc::new(Net::default());
    let (mut a, mut b) = linked(&net).await.unwrap();
    net.tamper_dialer(Tamper::FlipNext).unwrap();
    a.sender.send(b"altered".to_vec()).await.unwrap();
    assert!(b.receiver.recv().await.is_err());
}

#[tokio::test]
async fn a_message_dropped_by_the_channel_ends_the_link() {
    let net = Arc::new(Net::default());
    let (mut a, mut b) = linked(&net).await.unwrap();
    net.tamper_dialer(Tamper::DropNext).unwrap();
    a.sender.send(b"lost".to_vec()).await.unwrap();
    a.sender.send(b"next".to_vec()).await.unwrap();
    assert!(b.receiver.recv().await.is_err());
}

#[tokio::test]
async fn an_oversized_message_is_refused_before_it_is_sent() {
    let net = Arc::new(Net::default());
    let (mut a, _b) = linked(&net).await.unwrap();
    let err = a
        .sender
        .send(vec![0; MAX_MESSAGE_LEN + 1])
        .await
        .unwrap_err();
    assert_eq!(err.kind(), LinkErrorKind::MessageTooLarge);
}

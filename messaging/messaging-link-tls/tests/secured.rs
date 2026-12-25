use std::collections::BTreeMap;
use std::error::Error;
use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use messaging_identity::public_key;
use messaging_link::{
    AttachmentId, Lane, LaneSender, LinkError, LinkErrorKind, LinkReceiver, LinkSender,
    MAX_MESSAGE_LEN, PeerKey, RawTransport, Transport,
};
use messaging_link_tls::{Secured, TlsConfigs, tls_configs};
use messaging_testkit::members;
use rustls::ClientConnection;
use rustls::pki_types::ServerName;
use tokio::sync::mpsc;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const ALPN: &[u8] = b"mesh-raw/2";
const ACCEPTED: u8 = 0x6d;
const PATIENCE: std::time::Duration = std::time::Duration::from_secs(10);

async fn within<T>(future: impl std::future::Future<Output = T>) -> TestResult<T> {
    Ok(tokio::time::timeout(PATIENCE, future).await?)
}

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

impl LaneSender for RawTx {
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

fn node(net: &Arc<Net>, n: u8, holds: &[u8]) -> Option<Secured<Raw>> {
    Secured::new(
        Raw::listen(net, u16::from(n))?,
        [n; 32],
        &members(holds).ok()?,
    )
    .ok()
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
    let (dialed, accepted) = tokio::join!(a.connect(&2), b.accept());
    Some((dialed.ok()?, accepted.ok()?))
}

#[tokio::test]
async fn both_ends_authenticate_and_messages_of_every_size_cross() {
    let net = Arc::new(Net::default());
    let (mut a, mut b) = linked(&net).await.unwrap();
    assert_eq!(a.peer, peer(2));
    assert_eq!(b.peer, peer(1));
    for len in [0, 1, 4096, MAX_MESSAGE_LEN] {
        let message: Vec<u8> = (0..len).map(|i| u8::try_from(i % 251).unwrap()).collect();
        a.sender
            .lane(Lane::new(0).unwrap())
            .send(message.clone())
            .await
            .unwrap();
        assert_eq!(b.receiver.recv().await.unwrap(), message);
        b.sender
            .lane(Lane::new(7).unwrap())
            .send(message.clone())
            .await
            .unwrap();
        assert_eq!(a.receiver.recv().await.unwrap(), message);
    }
}

#[tokio::test]
async fn a_dialer_whose_key_the_acceptor_holds_no_record_of_gets_no_link_on_either_side() {
    let net = Arc::new(Net::default());
    let a = node(&net, 1, &[1, 2]).unwrap();
    let c = node(&net, 3, &[1, 3]).unwrap();
    tokio::select! {
        dialed = c.connect(&1) => {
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
        dialed = a.connect(&3) => {
            assert_eq!(dialed.unwrap_err().kind(), LinkErrorKind::Untrusted);
        }
        accepted = c.accept() => panic!("accepted a peer that refused us: {:?}", accepted.map(|l| l.peer)),
    }
}

#[tokio::test]
async fn a_dial_meant_for_another_member_gives_neither_end_a_link() {
    let net = Arc::new(Net::default());
    let a = node(&net, 1, &[1, 2, 3]).unwrap();
    let b = node(&net, 2, &[1, 2, 3]).unwrap();
    let (meant, there) = (peer(3), peer(2));
    tokio::select! {
        dialed = a.connect_to(&2, &meant) => {
            assert_eq!(dialed.unwrap_err().kind(), LinkErrorKind::Untrusted);
        }
        accepted = b.accept() => panic!("accepted a dial meant for 3: {:?}", accepted.map(|l| l.peer)),
    }
    let (dialed, accepted) = tokio::join!(a.connect_to(&2, &there), b.accept());
    assert_eq!(dialed.unwrap().peer, there);
    assert_eq!(accepted.unwrap().peer, peer(1));
}

#[tokio::test]
async fn bytes_injected_by_the_channel_end_the_link() {
    let net = Arc::new(Net::default());
    let (a, mut b) = linked(&net).await.unwrap();
    a.sender
        .lane(Lane::new(0).unwrap())
        .send(b"before".to_vec())
        .await
        .unwrap();
    assert_eq!(b.receiver.recv().await.unwrap(), b"before");
    net.inject_to_acceptor(vec![23, 3, 3, 0, 5, 1, 2, 3, 4, 5])
        .unwrap();
    a.sender
        .lane(Lane::new(0).unwrap())
        .send(b"after".to_vec())
        .await
        .unwrap();
    assert!(b.receiver.recv().await.is_err());
}

#[tokio::test]
async fn bytes_altered_by_the_channel_end_the_link() {
    let net = Arc::new(Net::default());
    let (a, mut b) = linked(&net).await.unwrap();
    net.tamper_dialer(Tamper::FlipNext).unwrap();
    a.sender
        .lane(Lane::new(0).unwrap())
        .send(b"altered".to_vec())
        .await
        .unwrap();
    assert!(b.receiver.recv().await.is_err());
}

#[tokio::test]
async fn a_message_dropped_by_the_channel_ends_the_link() {
    let net = Arc::new(Net::default());
    let (a, mut b) = linked(&net).await.unwrap();
    net.tamper_dialer(Tamper::DropNext).unwrap();
    a.sender
        .lane(Lane::new(0).unwrap())
        .send(b"lost".to_vec())
        .await
        .unwrap();
    a.sender
        .lane(Lane::new(0).unwrap())
        .send(b"next".to_vec())
        .await
        .unwrap();
    assert!(b.receiver.recv().await.is_err());
}

#[tokio::test]
async fn an_oversized_message_is_refused_before_it_is_sent() {
    let net = Arc::new(Net::default());
    let (a, _b) = linked(&net).await.unwrap();
    let err = a
        .sender
        .lane(Lane::new(0).unwrap())
        .send(vec![0; MAX_MESSAGE_LEN + 1])
        .await
        .unwrap_err();
    assert_eq!(err.kind(), LinkErrorKind::MessageTooLarge);
}

struct Forger {
    tls: ClientConnection,
    tx: RawTx,
    _rx: RawRx,
}

impl Forger {
    async fn dial(net: &Arc<Net>, n: u8, holds: &[u8], to: u16) -> TestResult<Self> {
        let raw = Raw::listen(net, u16::from(n)).ok_or("no listener")?;
        let (mut tx, mut rx) = raw.connect(&to).await?;
        let TlsConfigs { client, .. } = tls_configs([n; 32], &members(holds)?, ALPN)?;
        let mut tls = ClientConnection::new(Arc::new(client), ServerName::try_from("mesh")?)?;
        let mut plaintext = Vec::new();
        while plaintext.is_empty() {
            flush(&mut tls, &mut tx).await?;
            let bytes = rx.recv().await?;
            tls.read_tls(&mut bytes.as_slice())?;
            tls.process_new_packets()?;
            let mut chunk = [0u8; 64];
            while let Ok(n @ 1..) = tls.reader().read(&mut chunk) {
                plaintext.extend_from_slice(chunk.get(..n).unwrap_or_default());
            }
        }
        flush(&mut tls, &mut tx).await?;
        assert_eq!(plaintext, [ACCEPTED]);
        Ok(Self { tls, tx, _rx: rx })
    }

    async fn write(&mut self, plaintext: &[u8]) -> TestResult {
        self.tls.writer().write_all(plaintext)?;
        flush(&mut self.tls, &mut self.tx).await
    }
}

async fn flush(tls: &mut ClientConnection, tx: &mut RawTx) -> TestResult {
    let mut records = Vec::new();
    while tls.wants_write() {
        tls.write_tls(&mut records)?;
    }
    if !records.is_empty() {
        tx.send(records).await?;
    }
    Ok(())
}

async fn forged_link(net: &Arc<Net>) -> TestResult<(Forger, SecuredLink)> {
    let b = node(net, 2, &[1, 2]).ok_or("no node")?;
    within(async {
        tokio::try_join!(Forger::dial(net, 1, &[1, 2], 2), async {
            Ok(b.accept().await?)
        })
    })
    .await?
}

fn piece(lane: u8, bytes: &[u8]) -> TestResult<Vec<u8>> {
    let len = u16::try_from(bytes.len())?.to_be_bytes();
    Ok([&[lane][..], &len, bytes].concat())
}

fn framed(message: &[u8]) -> TestResult<Vec<u8>> {
    let len = u32::try_from(message.len())?.to_be_bytes();
    Ok([&len[..], message].concat())
}

#[tokio::test(start_paused = true)]
async fn a_piece_that_names_a_lane_past_the_last_ends_the_link() -> TestResult {
    let net = Arc::new(Net::default());
    let (mut forger, mut b) = forged_link(&net).await?;
    forger
        .write(&piece(Lane::COUNT - 1, &framed(b"on the last lane")?)?)
        .await?;
    assert_eq!(within(b.receiver.recv()).await??, b"on the last lane");
    forger
        .write(&piece(Lane::COUNT, &framed(b"past it")?)?)
        .await?;
    let error = within(b.receiver.recv()).await?.unwrap_err();
    assert_eq!(error.kind(), LinkErrorKind::Transport);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_lane_that_announces_a_message_longer_than_the_largest_ends_the_link() -> TestResult {
    let net = Arc::new(Net::default());
    let (mut forger, mut b) = forged_link(&net).await?;
    forger.write(&piece(0, &framed(b"fits")?)?).await?;
    assert_eq!(within(b.receiver.recv()).await??, b"fits");
    let too_long = u32::try_from(MAX_MESSAGE_LEN + 1)?.to_be_bytes();
    forger.write(&piece(0, &too_long)?).await?;
    let error = within(b.receiver.recv()).await?.unwrap_err();
    assert_eq!(error.kind(), LinkErrorKind::MessageTooLarge);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_piece_that_runs_past_the_end_of_its_message_ends_the_link() -> TestResult {
    let net = Arc::new(Net::default());
    let (mut forger, mut b) = forged_link(&net).await?;
    let halves = framed(b"one message in two pieces")?;
    let (head, tail) = halves.split_at(10);
    forger.write(&piece(4, head)?).await?;
    forger.write(&piece(4, tail)?).await?;
    assert_eq!(
        within(b.receiver.recv()).await??,
        b"one message in two pieces"
    );
    let two = [framed(b"one")?, framed(b"two")?].concat();
    forger.write(&piece(4, &two)?).await?;
    let error = within(b.receiver.recv()).await?.unwrap_err();
    assert_eq!(error.kind(), LinkErrorKind::Transport);
    Ok(())
}

#[tokio::test]
async fn a_dial_that_begins_is_heard_before_the_link() -> TestResult {
    let net = Arc::new(Net::default());
    let a = node(&net, 1, &[1, 2]).ok_or("no node 1")?;
    let b = node(&net, 2, &[1, 2]).ok_or("no node 2")?;
    let heard = AtomicBool::new(false);
    let (dialed, (accepted, was_heard), on) = within(async {
        tokio::join!(
            a.connect(&2),
            async {
                let link = b.accept().await;
                (link, heard.load(Ordering::Relaxed))
            },
            async {
                let on = b.knocked().await;
                heard.store(true, Ordering::Relaxed);
                on
            }
        )
    })
    .await?;
    dialed?;
    accepted?;
    assert_eq!((on, was_heard), (AttachmentId::ONLY, true));
    Ok(())
}

//! A QUIC link set up over a 9 600 bit/s path, the rate of the `limited-9k6` profile of
//! docs/adr/0023 (docs/adr/0038). Two endpoints bound as messaging-link-quinn binds
//! them talk through a relay on 127.0.0.1 that carries every datagram across the
//! in-memory radio, shaped to 9 600 bit/s each way, and counts each datagram 62 bytes
//! longer, as netem counts it on a veth (Ethernet 14, IPv6 40, UDP 8). The clock is
//! real: the endpoints' UDP sockets do not follow paused time.
//!
//! At this rate one padded 1 200-byte datagram takes about 1.05 s to cross, so a first
//! round trip lasts over 2 s. A handshake that resends nothing sends three padded
//! datagrams: the dialer's Initial, the acceptor's Initial, and the dialer's datagram
//! that acknowledges it. Any more padded datagrams are resends of packets that were
//! not lost.

use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use messaging_identity::{Issuer, Membership, public_key};
use messaging_link::{LinkReceiver, LinkSender, RawTransport, Transport};
use messaging_link_memory::{Air, Shape};
use messaging_link_quinn::QuinnTransport;
use messaging_wire::{MeshId, NodeId};
use tokio::net::UdpSocket;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const RATE_BPS: u64 = 9_600;
const OVERHEAD: usize = 62;
const PADDED: usize = 1_200;
const PADDED_WITHOUT_RESEND: usize = 3;
const PATIENCE: Duration = Duration::from_secs(20);

const DIALER: usize = 0;
const ACCEPTOR: usize = 1;

#[derive(Debug, Default)]
struct Tally {
    lines: Vec<String>,
    padded: usize,
    datagrams: [usize; 2],
    bytes: [usize; 2],
}

impl Tally {
    fn note(&mut self, air: &Air, from: usize, len: usize) {
        let who = if from == DIALER { "dialer" } else { "acceptor" };
        self.lines.push(format!(
            "{:>6} ms  {who} sent {len} B",
            air.elapsed().as_millis()
        ));
        if len >= PADDED {
            self.padded += 1;
        }
        if let (Some(datagrams), Some(bytes)) =
            (self.datagrams.get_mut(from), self.bytes.get_mut(from))
        {
            *datagrams += 1;
            *bytes += len;
        }
    }
}

fn shared<T>(value: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

fn transport(seed: u8) -> TestResult<QuinnTransport> {
    let issuer = Issuer::from_seed([0xee; 32]);
    let mesh = MeshId::from_bytes([0x4d; 16]);
    let records = [1u8, 2]
        .iter()
        .map(|&s| issuer.issue(mesh, NodeId::from_raw(s.into()), public_key([s; 32]), 1))
        .collect::<Result<Vec<_>, _>>()?;
    let trusted = Membership::new(issuer.public_key(), mesh, records)?;
    Ok(QuinnTransport::bind(
        "127.0.0.1:0".parse()?,
        [seed; 32],
        &trusted,
    )?)
}

/// Takes each datagram `socket` receives onto the air, noting who sent it.
async fn onto_air(
    socket: &UdpSocket,
    to: &mut impl LinkSender,
    from: usize,
    sender_addr: &Mutex<Option<SocketAddr>>,
    air: &Air,
    tally: &Mutex<Tally>,
) -> TestResult {
    let mut buffer = vec![0u8; 65_536];
    loop {
        let (len, addr) = socket.recv_from(&mut buffer).await?;
        *shared(sender_addr) = Some(addr);
        shared(tally).note(air, from, len);
        let mut message = buffer.get(..len).ok_or("datagram too long")?.to_vec();
        message.resize(len + OVERHEAD, 0);
        to.send(message).await?;
    }
}

/// Hands each message off the air to the address `to` holds, from `socket`.
async fn off_air(
    socket: &UdpSocket,
    from: &mut impl LinkReceiver,
    to: &Mutex<Option<SocketAddr>>,
) -> TestResult {
    loop {
        let mut message = from.recv().await?;
        message.truncate(message.len().saturating_sub(OVERHEAD));
        let addr = shared(to).ok_or("no address to hand a datagram to")?;
        socket.send_to(&message, addr).await?;
    }
}

/// Sets up a link from a dialer to an acceptor through the relay and returns what the
/// relay carried until both ends reported it.
async fn handshake_at_9k6() -> TestResult<Tally> {
    let dialer = transport(1)?;
    let acceptor = transport(2)?;
    let front = UdpSocket::bind("127.0.0.1:0").await?;
    let back = UdpSocket::bind("127.0.0.1:0").await?;
    let front_addr = front.local_addr()?;
    let dialer_addr = Mutex::new(None);
    let acceptor_addr = Mutex::new(Some(acceptor.local_addr()?));
    let acceptor_seen = Mutex::new(None);

    let air = Air::new();
    let limited = Shape {
        rate_bps: NonZeroU64::new(RATE_BPS),
        ..Shape::default()
    };
    air.set_shape(DIALER, ACCEPTOR, limited);
    air.set_shape(ACCEPTOR, DIALER, limited);
    let (at_dialer, _) = air.radio(DIALER);
    let (at_acceptor, _) = air.radio(ACCEPTOR);
    let ((mut up, _), (_, mut up_out)) =
        tokio::try_join!(at_dialer.connect(&ACCEPTOR), at_acceptor.accept())?;
    let ((mut down, _), (_, mut down_out)) =
        tokio::try_join!(at_acceptor.connect(&DIALER), at_dialer.accept())?;

    let tally = Mutex::new(Tally::default());
    let link = async {
        tokio::time::timeout(PATIENCE, async {
            tokio::try_join!(dialer.connect(&front_addr), acceptor.accept())
        })
        .await
    };
    let relay = async {
        tokio::try_join!(
            onto_air(&front, &mut up, DIALER, &dialer_addr, &air, &tally),
            off_air(&back, &mut up_out, &acceptor_addr),
            onto_air(&back, &mut down, ACCEPTOR, &acceptor_seen, &air, &tally),
            off_air(&front, &mut down_out, &dialer_addr),
        )
    };
    tokio::select! {
        linked = link => {
            linked??;
        }
        carried = relay => {
            carried?;
            return Err("the relay stopped".into());
        }
    }
    let mut tally = std::mem::take(&mut *shared(&tally));
    tally.lines.push(format!(
        "{:>6} ms  both ends report the link",
        air.elapsed().as_millis()
    ));
    Ok(tally)
}

#[tokio::test]
async fn a_handshake_at_9600_bit_per_s_resends_no_padded_datagram() -> TestResult {
    let tally = handshake_at_9k6().await?;
    let report = format!(
        "dialer sent {} datagrams, {} B; acceptor sent {} datagrams, {} B\n{}",
        tally.datagrams[DIALER],
        tally.bytes[DIALER],
        tally.datagrams[ACCEPTOR],
        tally.bytes[ACCEPTOR],
        tally.lines.join("\n")
    );
    assert!(
        tally.padded <= PADDED_WITHOUT_RESEND,
        "{} padded datagrams before both ends report the link, at most {PADDED_WITHOUT_RESEND} without a resend:\n{report}",
        tally.padded
    );
    Ok(())
}

//! A QUIC link set up over a 9 600 bit/s path, the rate of the `limited-9k6` profile. Two endpoints bound as messaging-link-quinn binds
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

pub mod netem;

use std::cell::RefCell;
use std::num::NonZeroU64;
use std::time::Duration;

use messaging_identity::{Issuer, Membership, public_key};
use messaging_link::Transport;
use messaging_link_memory::{Air, Shape};
use messaging_link_quinn::QuinnTransport;
use messaging_wire::{MeshId, NodeId};
use netem::Relay;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const RATE_BPS: u64 = 9_600;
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

/// Sets up a link from a dialer to an acceptor through the relay and returns what the
/// relay carried until both ends reported it.
async fn handshake_at_9k6() -> TestResult<Tally> {
    let dialer = transport(1)?;
    let acceptor = transport(2)?;
    let relay = Relay::bind().await?;
    let relay_addr = relay.addr()?;
    let acceptor_addr = acceptor.local_addr()?;

    let air = Air::new();
    let limited = Shape {
        rate_bps: NonZeroU64::new(RATE_BPS),
        ..Shape::default()
    };

    let tally = RefCell::new(Tally::default());
    let link = async {
        tokio::time::timeout(PATIENCE, async {
            tokio::try_join!(dialer.connect(&relay_addr), acceptor.accept())
        })
        .await
    };
    let carrying = relay.carry(
        &air,
        (DIALER, ACCEPTOR),
        limited,
        acceptor_addr,
        |from, len| tally.borrow_mut().note(&air, from, len),
    );
    tokio::select! {
        linked = link => {
            linked??;
        }
        carried = carrying => {
            carried?;
            return Err("the relay stopped".into());
        }
    }
    let mut tally = tally.take();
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

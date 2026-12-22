//! A dial whose handshake goes badly still yields a link on both ends. Two endpoints
//! talk through a relay on 127.0.0.1 that plays, every time, what 10% loss and a
//! jitter once did to a dial on lossy-100ms:
//!
//! - the acceptor's first datagram is lost, and the two the dialer retransmits its
//!   Initial in are late by 300 ms, so the first acknowledgement the dialer gets is
//!   of its first Initial only and its first round trip measures the acceptor's
//!   retransmission, three seconds;
//! - each datagram of the dialer that starts with a long header is late by 50 ms, so
//!   its first 1-RTT packets reach the acceptor before its Finished, which drops them.
//!
//! Whatever the dialer sent first in 1-RTT is then lost, and the dialer, whose round
//! trip is seconds, would send it again only after the acceptor's idle timeout of
//! 10 s has ended the connection.

use std::net::SocketAddr;
use std::time::Duration;

use messaging_link::{Lane, LaneSender, LinkReceiver, LinkSender, Transport};
use messaging_link_quinn::QuinnTransport;
use tokio::net::UdpSocket;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Well inside the acceptor's idle timeout, so a link that only forms after it fails.
const PATIENCE: Duration = Duration::from_secs(8);
const DELAY: Duration = Duration::from_millis(100);
const LONG_HEADER_LATE: Duration = Duration::from_millis(50);
const MAX_DATAGRAM: usize = 2_048;
const RESOLUTION: Duration = Duration::from_millis(1);
/// The datagrams of the dialer that are late by [`RETRANSMISSION_LATE`], counted from
/// 0: the two it retransmits its Initial in.
const DIALER_LATE: [usize; 2] = [1, 2];
const RETRANSMISSION_LATE: Duration = Duration::from_millis(300);

fn transport(seed: u8) -> TestResult<QuinnTransport> {
    let addr: SocketAddr = "127.0.0.1:0".parse()?;
    Ok(QuinnTransport::bind(
        addr,
        [seed; 32],
        &messaging_testkit::members(&[1, 2])?,
    )?)
}

/// A datagram the relay holds until `release`, for the acceptor if `to_acceptor`.
struct Held {
    release: tokio::time::Instant,
    to_acceptor: bool,
    datagram: Vec<u8>,
}

/// Forwards between the dialer, which sends to `toward_a`, and the acceptor at `b`,
/// which `toward_b` sends to, as the module says, until the future is dropped. It
/// releases what it holds on an interval of a millisecond, its clock.
async fn relay(toward_a: &UdpSocket, toward_b: &UdpSocket, b: SocketAddr) -> std::io::Result<()> {
    let (mut from_dialer, mut from_acceptor) = (0usize, 0usize);
    let mut a = None;
    let mut held: Vec<Held> = Vec::new();
    let mut tick = tokio::time::interval(RESOLUTION);
    let mut clock = tick.tick().await;
    let mut from_a = vec![0u8; MAX_DATAGRAM];
    let mut from_b = vec![0u8; MAX_DATAGRAM];
    loop {
        tokio::select! {
            now = tick.tick() => {
                clock = now;
                let (due, kept) = held.into_iter().partition(|h: &Held| h.release <= now);
                held = kept;
                for h in due {
                    match (h.to_acceptor, a) {
                        (true, _) => drop(toward_b.send_to(&h.datagram, b).await?),
                        (false, Some(a)) => drop(toward_a.send_to(&h.datagram, a).await?),
                        (false, None) => {}
                    }
                }
            }
            received = toward_a.recv_from(&mut from_a) => {
                let (len, sender) = received?;
                a = Some(sender);
                let retransmission = DIALER_LATE.contains(&from_dialer);
                from_dialer += 1;
                let datagram = from_a.get(..len).unwrap_or_default().to_vec();
                let long_header = datagram.first().is_some_and(|first| first & 0x80 != 0);
                let late = if retransmission {
                    RETRANSMISSION_LATE
                } else if long_header {
                    LONG_HEADER_LATE
                } else {
                    Duration::ZERO
                };
                let release = clock + DELAY + late;
                held.push(Held { release, to_acceptor: true, datagram });
            }
            received = toward_b.recv_from(&mut from_b) => {
                let (len, _) = received?;
                from_acceptor += 1;
                if from_acceptor > 1 {
                    let datagram = from_b.get(..len).unwrap_or_default().to_vec();
                    let release = clock + DELAY;
                    held.push(Held { release, to_acceptor: false, datagram });
                }
            }
        }
    }
}

#[tokio::test]
async fn a_dial_whose_first_1rtt_packets_the_acceptor_drops_still_links_both_ends() -> TestResult {
    let dialer = transport(1)?;
    let acceptor = transport(2)?;
    let toward_a = UdpSocket::bind("127.0.0.1:0").await?;
    let toward_b = UdpSocket::bind("127.0.0.1:0").await?;
    let relay_addr = toward_a.local_addr()?;
    let acceptor_addr = acceptor.local_addr()?;
    let exchange = async {
        let (outbound, inbound) = tokio::join!(
            async { dialer.connect(&relay_addr.into()).await },
            acceptor.accept()
        );
        let (mut at_dialer, mut at_acceptor) = (outbound?, inbound?);
        at_dialer
            .sender
            .lane(Lane::new(0).unwrap())
            .send(b"to the acceptor".to_vec())
            .await?;
        at_acceptor
            .sender
            .lane(Lane::new(0).unwrap())
            .send(b"to the dialer".to_vec())
            .await?;
        let heard = (
            at_acceptor.receiver.recv().await?,
            at_dialer.receiver.recv().await?,
        );
        Ok::<_, messaging_link::LinkError>(heard)
    };
    let exchanged = tokio::time::timeout(PATIENCE, async {
        tokio::select! {
            relayed = relay(&toward_a, &toward_b, acceptor_addr) => Err(format!("the relay stopped: {relayed:?}")),
            heard = exchange => heard.map_err(|e| e.to_string()),
        }
    })
    .await;
    let (at_acceptor, at_dialer) = exchanged.map_err(|_| "no link both ways within 8 s")??;
    assert_eq!(at_acceptor, b"to the acceptor");
    assert_eq!(at_dialer, b"to the dialer");
    Ok(())
}

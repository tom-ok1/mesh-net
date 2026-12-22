//! A dial whose first connection never delivers its Finished still links soon. Two
//! endpoints talk through a relay on 127.0.0.1, late by 100 ms each way, that does to
//! the dialer's first connection, known by the source connection ID of its long
//! headers, what loss once did to a dial over a relay with lossy-100ms's delay:
//!
//! - it loses the acceptor's first datagram, so the dialer's first round trip
//!   measures the acceptor's retransmission, three seconds, and its probe timeout
//!   grows to many seconds;
//! - it loses every datagram of the dialer with a long header after the first two,
//!   those that carry its Finished, so the acceptor never completes the handshake,
//!   its idle timeout of 10 s ends the connection, and it tells the dialer nothing.
//!
//! The dialer completes the handshake on its side and waits for the acceptor's first
//! stream until quinn ends the connection, 16 to 30 s; a dial that takes that long
//! keeps two nodes apart for as long. Every other connection passes untouched.

use std::net::SocketAddr;
use std::time::Duration;

use messaging_link::{Lane, LaneSender, LinkReceiver, LinkSender, Transport};
use messaging_link_quinn::QuinnTransport;
use tokio::net::UdpSocket;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PATIENCE: Duration = Duration::from_secs(15);
const DELAY: Duration = Duration::from_millis(100);
const MAX_DATAGRAM: usize = 2_048;
const RESOLUTION: Duration = Duration::from_millis(1);
/// The datagrams with a long header of the dialer's first connection that pass.
const FIRST_CONNECTION_PASSES: usize = 2;
const LONG_HEADER: u8 = 0x80;
const VERSION_LEN: usize = 4;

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

/// The source connection ID of a datagram that starts with a long header.
fn source_id(datagram: &[u8]) -> Option<&[u8]> {
    if datagram.first()? & LONG_HEADER == 0 {
        return None;
    }
    let destination_len = usize::from(*datagram.get(1 + VERSION_LEN)?);
    let source_at = 1 + VERSION_LEN + 1 + destination_len;
    let source_len = usize::from(*datagram.get(source_at)?);
    datagram.get(source_at + 1..source_at + 1 + source_len)
}

/// Forwards between the dialer, which sends to `toward_a`, and the acceptor at `b`,
/// which `toward_b` sends to, as the module says, until the future is dropped.
async fn relay(toward_a: &UdpSocket, toward_b: &UdpSocket, b: SocketAddr) -> std::io::Result<()> {
    let mut first_connection: Option<Vec<u8>> = None;
    let mut first_connection_long = 0usize;
    let mut acceptor_first = true;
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
                let datagram = from_a.get(..len).unwrap_or_default().to_vec();
                let mut lost = false;
                if let Some(source) = source_id(&datagram) {
                    let first = first_connection.get_or_insert_with(|| source.to_vec());
                    if first.as_slice() == source {
                        first_connection_long += 1;
                        lost = first_connection_long > FIRST_CONNECTION_PASSES;
                    }
                }
                if !lost {
                    held.push(Held { release: clock + DELAY, to_acceptor: true, datagram });
                }
            }
            received = toward_b.recv_from(&mut from_b) => {
                let (len, _) = received?;
                let lost = acceptor_first;
                acceptor_first = false;
                if !lost {
                    let datagram = from_b.get(..len).unwrap_or_default().to_vec();
                    held.push(Held { release: clock + DELAY, to_acceptor: false, datagram });
                }
            }
        }
    }
}

#[tokio::test]
async fn a_dial_whose_first_connection_loses_its_finished_links_within_15_s() -> TestResult {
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
    let (at_acceptor, at_dialer) = exchanged.map_err(|_| "no link both ways within 15 s")??;
    assert_eq!(at_acceptor, b"to the acceptor");
    assert_eq!(at_dialer, b"to the dialer");
    Ok(())
}

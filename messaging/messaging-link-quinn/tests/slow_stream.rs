//! A dial over a path with a round trip of seconds still links when the acceptor's
//! preamble is lost twice: the dialer waits for it as long as quinn keeps the
//! connection, which is three probe timeouts once those are longer than the idle
//! timeout of 10 s. Two endpoints talk through a relay on 127.0.0.1 that delays every
//! datagram by [`ONE_WAY`] and drops the acceptor's first [`LOST`] short-header
//! datagrams sent after the handshake, the one with the preamble and its first
//! retransmission. The dialer gets the preamble about 10 s after TLS.

use std::net::SocketAddr;
use std::time::Duration;

use messaging_link::Transport;
use messaging_link_quinn::QuinnTransport;
use tokio::net::UdpSocket;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const ONE_WAY: Duration = Duration::from_millis(1_200);
const LOST: usize = 2;
const PATIENCE: Duration = Duration::from_secs(30);
const MAX_DATAGRAM: usize = 2_048;
const RESOLUTION: Duration = Duration::from_millis(1);

fn transport(seed: u8) -> TestResult<QuinnTransport> {
    let addr: SocketAddr = "127.0.0.1:0".parse()?;
    Ok(QuinnTransport::bind(
        addr,
        [seed; 32],
        &messaging_testkit::members(&[1, 2])?,
    )?)
}

struct Held {
    release: tokio::time::Instant,
    to_acceptor: bool,
    datagram: Vec<u8>,
}

async fn relay(toward_a: &UdpSocket, toward_b: &UdpSocket, b: SocketAddr) -> std::io::Result<()> {
    let mut a = None;
    let mut lost = 0usize;
    let mut held: Vec<Held> = Vec::new();
    let mut tick = tokio::time::interval(RESOLUTION);
    let started = tick.tick().await;
    let handshake_done = started + ONE_WAY * 5 / 2;
    let mut clock = started;
    let mut from_dialer = vec![0u8; MAX_DATAGRAM];
    let mut from_acceptor = vec![0u8; MAX_DATAGRAM];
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
            received = toward_a.recv_from(&mut from_dialer) => {
                let (len, sender) = received?;
                a = Some(sender);
                let datagram = from_dialer.get(..len).unwrap_or_default().to_vec();
                held.push(Held { release: clock + ONE_WAY, to_acceptor: true, datagram });
            }
            received = toward_b.recv_from(&mut from_acceptor) => {
                let (len, _) = received?;
                let datagram = from_acceptor.get(..len).unwrap_or_default().to_vec();
                let short_header = datagram.first().is_some_and(|first| first & 0x80 == 0);
                if short_header && clock >= handshake_done && lost < LOST {
                    lost += 1;
                    continue;
                }
                held.push(Held { release: clock + ONE_WAY, to_acceptor: false, datagram });
            }
        }
    }
}

#[tokio::test]
async fn a_dial_whose_preamble_is_lost_twice_on_a_slow_path_still_links() {
    let client = transport(1).unwrap();
    let acceptor = transport(2).unwrap();
    let toward_a = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let toward_b = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = toward_a.local_addr().unwrap();
    let b = acceptor.local_addr().unwrap();
    let linked = tokio::time::timeout(PATIENCE, async {
        tokio::select! {
            relayed = relay(&toward_a, &toward_b, b) => unreachable!("relay stopped: {relayed:?}"),
            linked = async { tokio::join!(async { client.connect(&relay_addr.into()).await }, acceptor.accept()) } => linked,
        }
    })
    .await;
    let (dialed, accepted) = linked.expect("no link within 30 s");
    assert!(
        dialed.is_ok(),
        "the dialer gave up: {:?}",
        dialed.map(|l| l.peer)
    );
    assert!(accepted.is_ok(), "the acceptor gave up");
}

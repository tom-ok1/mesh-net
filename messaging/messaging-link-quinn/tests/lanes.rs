//! The lanes of a QUIC link. The slow runs talk through a relay on 127.0.0.1 that
//! carries each direction at 9 600 bit/s, first in first out, and charges every
//! datagram its length and 62 bytes of Ethernet, IPv6 and UDP, as netem counts it on
//! a veth (the rate stage of `paced_path.rs`). The relay's clock is an interval of one
//! millisecond. Every run is in real time: the endpoints' sockets do not follow
//! paused time.

pub mod netem;

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::error::Error;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use messaging_link::{
    Lane, LaneSender, LinkError, LinkReceiver, LinkSender, MAX_MESSAGE_LEN, Transport,
};
use messaging_link_quinn::{QuinnSender, QuinnTransport};
use messaging_link_tls::{TlsConfigs, tls_configs};
use netem::WIRE_OVERHEAD;
use tokio::net::UdpSocket;
use tokio::time::timeout;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const RATE_BPS: u64 = 9_600;
const BYTES_PER_SECOND: u64 = RATE_BPS / 8;
const RESOLUTION: Duration = Duration::from_millis(1);
const MAX_DATAGRAM: usize = 2_048;
const PATIENCE: Duration = Duration::from_secs(30);
const STALL: Duration = Duration::from_millis(300);

const LARGE: usize = 60 * 1_024;
const SMALL: usize = 16;
const LARGE_CROSSING_BEFORE_SMALL_IS_SENT: Duration = Duration::from_secs(5);

/// The datagrams of a link: 1 200 bytes, as it probes no larger path MTU.
const DATAGRAM: usize = 1_200;
/// At most what a datagram that carries a piece of a message spends besides the
/// message's bytes: a short header and its packet number, a STREAM frame's header, the
/// AEAD tag, and an acknowledgement it may carry. The link allows as much per datagram
/// when it fills its congestion window; the small message's datagram spent 29 bytes.
const DATAGRAM_OVERHEAD: usize = 64;
const FRAMING: usize = 4;

const ALPN: &[u8] = b"mesh/4";
const PREAMBLE: u8 = 0x6d;

const SIZES: [usize; 8] = [2, 3, 511, 512, 513, 1_200, 5_000, MAX_MESSAGE_LEN];
const MESSAGES_PER_SENDER: u8 = 16;

fn lane(index: u8) -> TestResult<Lane> {
    Ok(Lane::new(index).ok_or("no such lane")?)
}

fn on_air(bytes: usize) -> Duration {
    let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
    Duration::from_micros(bytes.saturating_mul(1_000_000) / BYTES_PER_SECOND)
}

/// The bytes on the wire of the datagrams that carry `bytes` of messages.
fn on_wire(bytes: usize) -> usize {
    let payload = DATAGRAM - DATAGRAM_OVERHEAD;
    bytes.div_ceil(payload) * (DATAGRAM + WIRE_OVERHEAD)
}

fn transport(seed: u8) -> TestResult<QuinnTransport> {
    let addr: SocketAddr = "127.0.0.1:0".parse()?;
    Ok(QuinnTransport::bind(
        addr,
        [seed; 32],
        &messaging_testkit::members(&[1, 2])?,
    )?)
}

/// The relay's time since it started, advanced by its interval.
#[derive(Debug, Clone, Default)]
struct Clock(Rc<Cell<Duration>>);

impl Clock {
    fn now(&self) -> Duration {
        self.0.get()
    }
}

/// One direction of the relay: each datagram leaves once the ones before it have.
#[derive(Debug, Default)]
struct Direction {
    busy_until: Duration,
    leaving: VecDeque<(Duration, Vec<u8>)>,
}

impl Direction {
    fn take(&mut self, datagram: Vec<u8>, now: Duration) {
        let leaves = self.busy_until.max(now) + on_air(datagram.len() + WIRE_OVERHEAD);
        self.busy_until = leaves;
        self.leaving.push_back((leaves, datagram));
    }

    fn due(&mut self, now: Duration) -> Vec<Vec<u8>> {
        let mut due = Vec::new();
        while self
            .leaving
            .front()
            .is_some_and(|(leaves, _)| *leaves <= now)
        {
            due.extend(self.leaving.pop_front().map(|(_, datagram)| datagram));
        }
        due
    }

    /// How long what this direction holds at `now` takes to leave it.
    fn queued(&self, now: Duration) -> Duration {
        self.busy_until.saturating_sub(now)
    }
}

/// Forwards between `toward_a`, which the dialer sends to, and `toward_b`, which
/// sends to the acceptor at `b`, until the future is dropped, through `forward` from
/// the dialer and a direction of its own back.
async fn relay(
    toward_a: &UdpSocket,
    toward_b: &UdpSocket,
    b: SocketAddr,
    clock: &Clock,
    forward: &RefCell<Direction>,
) -> TestResult {
    let mut tick = tokio::time::interval(RESOLUTION);
    let start = tick.tick().await;
    let mut back = Direction::default();
    let mut a = None;
    let mut from_a = vec![0u8; MAX_DATAGRAM];
    let mut from_b = vec![0u8; MAX_DATAGRAM];
    loop {
        tokio::select! {
            at = tick.tick() => clock.0.set(at - start),
            received = toward_a.recv_from(&mut from_a) => {
                let (len, sender) = received?;
                a = Some(sender);
                forward.borrow_mut().take(from_a.get(..len).unwrap_or_default().to_vec(), clock.now());
            }
            received = toward_b.recv_from(&mut from_b) => {
                let (len, _) = received?;
                back.take(from_b.get(..len).unwrap_or_default().to_vec(), clock.now());
            }
        }
        let now = clock.now();
        let onward = forward.borrow_mut().due(now);
        for datagram in onward {
            toward_b.send_to(&datagram, b).await?;
        }
        let returning = back.due(now);
        if let Some(a) = a {
            for datagram in returning {
                toward_a.send_to(&datagram, a).await?;
            }
        }
    }
}

fn large_message() -> Vec<u8> {
    (0..=250u8).cycle().take(LARGE).collect()
}

fn small_message() -> Vec<u8> {
    vec![0x5a; SMALL]
}

#[derive(Debug)]
struct Arrival {
    since_small_sent: Duration,
    since_large_sent: Duration,
    message: Vec<u8>,
}

/// What [`small_while_large_crosses`] saw: how long the path took to carry what it
/// held when the small message was handed over, and the two arrivals in order.
#[derive(Debug)]
struct Played {
    on_the_path_at_handover: Duration,
    arrivals: Vec<Arrival>,
}

/// Sends the large message on `large_lane` and, once it has crossed for
/// [`LARGE_CROSSING_BEFORE_SMALL_IS_SENT`], the small one on `small_lane`, and says
/// when each arrived. The receiver's `recv` is dropped at the end of that wait, while
/// the large message is crossing. `on_the_path` says how long the path takes to
/// carry what it holds.
async fn small_while_large_crosses<S: LinkSender, R: LinkReceiver>(
    sender: &S,
    receiver: &mut R,
    (large_lane, small_lane): (Lane, Lane),
    now: impl Fn() -> Duration,
    on_the_path: impl Fn() -> Duration,
) -> TestResult<Played> {
    let mut large = sender.lane(large_lane);
    let mut small = sender.lane(small_lane);
    let large_sent = now();
    let small_then_both_arrive = async {
        let early = timeout(LARGE_CROSSING_BEFORE_SMALL_IS_SENT, receiver.recv());
        if let Ok(message) = early.await {
            let len = message?.len();
            return Err(format!("{len} bytes arrived before the small message was sent").into());
        }
        let small_sent = now();
        let on_the_path_at_handover = on_the_path();
        let receiving = async {
            let mut arrivals = Vec::new();
            while arrivals.len() < 2 {
                let message = receiver.recv().await?;
                arrivals.push(Arrival {
                    since_small_sent: now().saturating_sub(small_sent),
                    since_large_sent: now().saturating_sub(large_sent),
                    message,
                });
            }
            Ok(arrivals)
        };
        let ((), arrivals) = tokio::try_join!(small.send(small_message()), receiving)?;
        Ok::<_, Box<dyn Error>>(Played {
            on_the_path_at_handover,
            arrivals,
        })
    };
    let ((), played) = tokio::try_join!(
        async { Ok(large.send(large_message()).await?) },
        small_then_both_arrive
    )?;
    Ok(played)
}

/// Links a dialer to an acceptor through the relay at 9 600 bit/s each way and plays
/// [`small_while_large_crosses`] from the dialer, with the large message on the
/// first lane of `lanes` and the small one on the second.
async fn small_while_large_crosses_at_9k6(lanes: (Lane, Lane)) -> TestResult<Played> {
    let a = transport(1)?;
    let b = transport(2)?;
    let toward_a = UdpSocket::bind("127.0.0.1:0").await?;
    let toward_b = UdpSocket::bind("127.0.0.1:0").await?;
    let relay_addr = toward_a.local_addr()?;
    let b_addr = b.local_addr()?;
    let clock = Clock::default();
    let forward = RefCell::new(Direction::default());
    let played = async {
        let (dialed, accepted) = timeout(PATIENCE, async {
            tokio::join!(async { a.connect(&relay_addr.into()).await }, b.accept())
        })
        .await?;
        let (at_a, mut at_b) = (dialed?, accepted?);
        small_while_large_crosses(
            &at_a.sender,
            &mut at_b.receiver,
            lanes,
            || clock.now(),
            || forward.borrow().queued(clock.now()),
        )
        .await
    };
    let large_crosses_within = PATIENCE + 2 * on_air(on_wire(LARGE + FRAMING));
    timeout(large_crosses_within, async {
        tokio::select! {
            relayed = relay(&toward_a, &toward_b, b_addr, &clock, &forward) => Err(format!("the relay stopped: {relayed:?}").into()),
            played = played => played,
        }
    })
    .await
    .map_err(|_| format!("the messages did not cross within {large_crosses_within:?}"))?
}

/// What may cross the path between the small message's handover and its arrival
/// besides what the path held at the handover, which no lane overtakes: one datagram
/// the other lane took before the handover and had not yet sent, then the small
/// message's own datagram.
const AFTER_WHAT_THE_PATH_HELD_AT_MOST: usize =
    DATAGRAM + WIRE_OVERHEAD + SMALL + FRAMING + DATAGRAM_OVERHEAD + WIRE_OVERHEAD;

#[tokio::test]
async fn a_small_message_on_an_idle_lane_waits_only_for_what_the_path_holds_while_another_lane_sends_60_kib_at_9k6()
-> TestResult {
    let played = small_while_large_crosses_at_9k6((lane(1)?, lane(0)?)).await?;
    let [first, second] = played.arrivals.as_slice() else {
        panic!("{} messages arrived", played.arrivals.len());
    };
    let bound = played.on_the_path_at_handover + on_air(AFTER_WHAT_THE_PATH_HELD_AT_MOST);
    let large_at_the_rate = on_air(LARGE);
    assert_eq!(
        first.message,
        small_message(),
        "the small message came second; the large one took {:?}",
        first.since_large_sent
    );
    assert!(
        first.since_small_sent <= bound,
        "the small message took {:?}, more than {bound:?}: the path held {:?} at its handover",
        first.since_small_sent,
        played.on_the_path_at_handover
    );
    assert!(
        second.message == large_message(),
        "the large message changed"
    );
    assert!(
        second.since_large_sent >= large_at_the_rate,
        "the large message took {:?}, less than {large_at_the_rate:?} at the rate",
        second.since_large_sent
    );
    Ok(())
}

#[tokio::test]
async fn on_one_lane_a_small_message_sent_while_60_kib_cross_at_9k6_arrives_after_them()
-> TestResult {
    let played = small_while_large_crosses_at_9k6((lane(1)?, lane(1)?)).await?;
    let [first, second] = played.arrivals.as_slice() else {
        panic!("{} messages arrived", played.arrivals.len());
    };
    assert!(
        first.message == large_message(),
        "the large message came second or changed"
    );
    assert_eq!(second.message, small_message());
    Ok(())
}

fn tagged(who: u8, seq: u8) -> Vec<u8> {
    let mut sizes = SIZES;
    sizes.rotate_left(usize::from(who + seq) % SIZES.len());
    let [size, ..] = sizes;
    let pattern = (0..=252u8).cycle().skip(usize::from(seq)).take(size - 2);
    [who, seq].into_iter().chain(pattern).collect()
}

async fn send_tagged(mut tx: impl LaneSender, who: u8) -> Result<(), LinkError> {
    for seq in 0..MESSAGES_PER_SENDER {
        tx.send(tagged(who, seq)).await?;
    }
    Ok(())
}

/// Receives what four senders sent with [`send_tagged`], tagged 0 to 3, and checks
/// that each sender's messages arrive whole and in order.
async fn receive_tagged(receiver: &mut impl LinkReceiver) -> TestResult {
    let mut next = [0u8; 4];
    for _ in 0..4 * MESSAGES_PER_SENDER {
        let message = receiver.recv().await?;
        let &[who, seq, ..] = message.as_slice() else {
            return Err(format!("a message of {} bytes", message.len()).into());
        };
        let expected = next
            .get_mut(usize::from(who))
            .ok_or(format!("a message from {who}"))?;
        assert_eq!(seq, *expected, "out of order from {who}");
        assert!(
            message == tagged(who, seq),
            "message {seq} of {who} changed"
        );
        *expected += 1;
    }
    Ok(())
}

/// Two handles of lane 3 and one each of lanes 0 and 7, from `sender`.
async fn send_on_four_lanes(sender: &QuinnSender) -> TestResult {
    tokio::try_join!(
        send_tagged(sender.lane(lane(0)?), 0),
        send_tagged(sender.lane(lane(3)?), 1),
        send_tagged(sender.lane(lane(3)?), 2),
        send_tagged(sender.lane(lane(7)?), 3),
    )?;
    Ok(())
}

#[tokio::test]
async fn messages_of_mixed_size_on_several_lanes_both_ways_arrive_whole_in_each_senders_order()
-> TestResult {
    let a = transport(1)?;
    let b = transport(2)?;
    let b_addr = b.local_addr()?;
    let (dialed, accepted) = tokio::join!(async { a.connect(&b_addr.into()).await }, b.accept());
    let (mut at_a, mut at_b) = (dialed?, accepted?);
    timeout(PATIENCE, async {
        tokio::try_join!(
            send_on_four_lanes(&at_a.sender),
            send_on_four_lanes(&at_b.sender),
            receive_tagged(&mut at_a.receiver),
            receive_tagged(&mut at_b.receiver),
        )
    })
    .await??;
    Ok(())
}

fn raw_acceptor(seed: u8) -> TestResult<quinn::Endpoint> {
    let TlsConfigs { server, .. } =
        tls_configs([seed; 32], &messaging_testkit::members(&[1, 2])?, ALPN)?;
    let server = quinn::ServerConfig::with_crypto(Arc::new(
        quinn::crypto::rustls::QuicServerConfig::try_from(server)?,
    ));
    Ok(quinn::Endpoint::server(server, "127.0.0.1:0".parse()?)?)
}

fn framed(message: &[u8]) -> TestResult<Vec<u8>> {
    let len = u32::try_from(message.len())?;
    Ok([len.to_be_bytes().as_slice(), message].concat())
}

/// Where each message is cut: before its length, inside it, after it, inside its bytes.
const CUTS: [usize; 4] = [0, 2, 4, 300];

#[tokio::test]
async fn a_receive_dropped_in_the_middle_of_a_message_loses_none_of_it() -> TestResult {
    let dialer = transport(1)?;
    let acceptor = raw_acceptor(2)?;
    let to = acceptor.local_addr()?;
    let accepting = async {
        let connection = acceptor.accept().await.ok_or("no dial")?.await?;
        let (mut handshake, from_dialer) = connection.open_bi().await?;
        handshake.write_all(&[PREAMBLE]).await?;
        Ok::<_, Box<dyn Error>>((connection, handshake, from_dialer))
    };
    let (linked, accepted) = tokio::join!(
        timeout(PATIENCE, async { dialer.connect(&to.into()).await }),
        accepting
    );
    let mut link = linked??;
    let (connection, mut handshake, _from_dialer) = accepted?;
    let mut lane_2 = connection.open_uni().await?;
    lane_2.write_all(&[2]).await?;
    for (stream, name) in [(&mut handshake, "lane 0"), (&mut lane_2, "lane 2")] {
        for cut in CUTS {
            let message: Vec<u8> = (0..=250u8).cycle().skip(cut).take(1_000).collect();
            let framed = framed(&message)?;
            let (head, tail) = framed.split_at(cut);
            stream.write_all(head).await?;
            let early = timeout(STALL, link.receiver.recv()).await;
            assert!(
                early.is_err(),
                "{name}, cut at {cut}: received {early:?} before the rest was written"
            );
            stream.write_all(tail).await?;
            let received = timeout(PATIENCE, link.receiver.recv()).await??;
            assert!(
                received == message,
                "{name}, cut at {cut}: received {} bytes that are not the message",
                received.len()
            );
        }
    }
    Ok(())
}

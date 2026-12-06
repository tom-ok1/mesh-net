use std::error::Error;
use std::num::NonZeroU64;
use std::time::Duration;

use messaging_identity::{Issuer, Membership, public_key};
use messaging_link::{
    Lane, LaneSender, Link, LinkError, LinkReceiver, LinkSender, MAX_MESSAGE_LEN, Transport,
};
use messaging_link_memory::{Air, RadioTransport, Shape};
use messaging_link_tls::{Secured, SecuredReceiver, SecuredSender};
use messaging_wire::{MeshId, NodeId};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type RadioLink =
    Link<SecuredSender<messaging_link_memory::RadioSender>, SecuredReceiver<RadioTransport>>;

const RATE_BPS: u32 = 9_600;
const BYTES_PER_SECOND: u32 = RATE_BPS / 8;
const WAITING_BYTES: usize = 1_200;
const DEAD_INTERVAL: Duration = Duration::from_secs(4);

const LARGE: usize = 60 * 1_024;
const SMALL: usize = 16;
const LARGE_CROSSING_BEFORE_SMALL_IS_SENT: Duration = Duration::from_secs(5);

const PIECE: usize = 512;
const PIECE_HEADER: usize = 3;
const LENGTH_PREFIX: usize = 4;
const TLS_RECORD_OVERHEAD: usize = 5 + 1 + 16;
const PIECE_ON_AIR: usize = PIECE + PIECE_HEADER + TLS_RECORD_OVERHEAD;
const SMALL_ON_AIR: usize = LENGTH_PREFIX + SMALL + PIECE_HEADER + TLS_RECORD_OVERHEAD;
const AHEAD_OF_SMALL_AT_MOST: usize = PIECE_ON_AIR + PIECE_ON_AIR + WAITING_BYTES + SMALL_ON_AIR;

const SIZES: [usize; 8] = [2, 3, 511, 512, 513, 1_200, 5_000, MAX_MESSAGE_LEN];
const MESSAGES_PER_SENDER: u8 = 16;

fn on_air(bytes: usize) -> Duration {
    Duration::from_secs(1) * u32::try_from(bytes).unwrap_or(u32::MAX) / BYTES_PER_SECOND
}

fn lane(index: u8) -> TestResult<Lane> {
    Ok(Lane::new(index).ok_or("no such lane")?)
}

fn limited_9k6() -> Shape {
    Shape {
        rate_bps: NonZeroU64::new(u64::from(RATE_BPS)),
        waiting_bytes: Some(WAITING_BYTES),
        ..Shape::default()
    }
}

fn members() -> TestResult<Membership> {
    let issuer = Issuer::from_seed([0xee; 32]);
    let mesh = MeshId::from_bytes([0x4d; 16]);
    let records = [1u8, 2]
        .iter()
        .map(|&t| issuer.issue(mesh, NodeId::from_raw(u16::from(t)), public_key([t; 32]), 1))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Membership::new(issuer.public_key(), mesh, records)?)
}

async fn radio_link(air: &Air) -> TestResult<(RadioLink, RadioLink)> {
    let a = Secured::new(air.radio(0).0, [1; 32], &members()?)?;
    let b = Secured::new(air.radio(1).0, [2; 32], &members()?)?;
    let (dialed, accepted) = tokio::join!(a.connect(&1), b.accept());
    Ok((dialed?, accepted?))
}

fn large_message() -> Vec<u8> {
    (0..=250u8).cycle().take(LARGE).collect()
}

fn small_message() -> Vec<u8> {
    vec![0x5a; SMALL]
}

struct Arrival {
    since_small_sent: Duration,
    message: Vec<u8>,
}

async fn small_while_large_crosses<S: LinkSender, R: LinkReceiver>(
    sender: &S,
    receiver: &mut R,
    (large_lane, small_lane): (Lane, Lane),
    now: impl Fn() -> Duration,
) -> TestResult<Vec<Arrival>> {
    let mut large = sender.lane(large_lane);
    let mut small = sender.lane(small_lane);
    let small_then_both_arrive = async {
        let early = tokio::time::timeout(LARGE_CROSSING_BEFORE_SMALL_IS_SENT, receiver.recv());
        if let Ok(message) = early.await {
            let len = message?.len();
            return Err(format!("{len} bytes arrived before the small message was sent").into());
        }
        let small_sent = now();
        let receiving = async {
            let mut arrivals = Vec::new();
            while arrivals.len() < 2 {
                let message = receiver.recv().await?;
                arrivals.push(Arrival {
                    since_small_sent: now().saturating_sub(small_sent),
                    message,
                });
            }
            Ok(arrivals)
        };
        let ((), arrivals) = tokio::try_join!(small.send(small_message()), receiving)?;
        Ok::<_, Box<dyn Error>>(arrivals)
    };
    let ((), arrivals) = tokio::try_join!(
        async { Ok(large.send(large_message()).await?) },
        small_then_both_arrive
    )?;
    Ok(arrivals)
}

#[tokio::test(start_paused = true)]
async fn a_small_message_on_an_idle_lane_waits_at_most_two_pieces_and_the_waiting_bytes_while_another_lane_sends_60_kib_at_9k6()
-> TestResult {
    let air = Air::new();
    let (a, mut b) = radio_link(&air).await?;
    air.set_shape(0, 1, limited_9k6());
    let arrivals =
        small_while_large_crosses(&a.sender, &mut b.receiver, (lane(1)?, lane(0)?), || {
            air.elapsed()
        })
        .await?;
    let [first, second] = arrivals.as_slice() else {
        panic!("{} messages arrived", arrivals.len());
    };
    let bound = on_air(AHEAD_OF_SMALL_AT_MOST);
    assert!(bound <= DEAD_INTERVAL / 2, "{bound:?}");
    assert_eq!(
        first.message,
        small_message(),
        "the small message came second"
    );
    assert!(
        first.since_small_sent <= bound,
        "the small message took {:?}, more than {bound:?}",
        first.since_small_sent
    );
    assert!(
        second.message == large_message(),
        "the large message changed"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn on_one_lane_a_small_message_sent_while_60_kib_cross_at_9k6_arrives_after_them()
-> TestResult {
    let air = Air::new();
    let (a, mut b) = radio_link(&air).await?;
    air.set_shape(0, 1, limited_9k6());
    let arrivals =
        small_while_large_crosses(&a.sender, &mut b.receiver, (lane(1)?, lane(1)?), || {
            air.elapsed()
        })
        .await?;
    let [first, second] = arrivals.as_slice() else {
        panic!("{} messages arrived", arrivals.len());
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

#[tokio::test(start_paused = true)]
async fn messages_of_mixed_size_from_two_handles_of_one_lane_and_one_of_another_arrive_whole_in_each_handles_order()
-> TestResult {
    let air = Air::new();
    let (a, mut b) = radio_link(&air).await?;
    air.set_shape(0, 1, limited_9k6());
    let receiving = async {
        let mut next = [0u8; 3];
        for _ in 0..3 * MESSAGES_PER_SENDER {
            let message = b.receiver.recv().await?;
            let [who, seq, ..] = message[..] else {
                panic!("a message of {} bytes", message.len());
            };
            assert_eq!(seq, next[usize::from(who)], "out of order from {who}");
            assert!(
                message == tagged(who, seq),
                "message {seq} of {who} changed"
            );
            next[usize::from(who)] += 1;
        }
        Ok::<_, LinkError>(())
    };
    tokio::try_join!(
        send_tagged(a.sender.lane(lane(3)?), 0),
        send_tagged(a.sender.lane(lane(3)?), 1),
        send_tagged(a.sender.lane(lane(6)?), 2),
        receiving,
    )?;
    Ok(())
}

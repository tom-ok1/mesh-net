//! The shapes of the in-memory radio alone (docs/adr/0023): delay, jitter, rate, how
//! many bytes may wait, stalls and beacon loss, under paused time. A channel stays
//! reliable and ordered whatever its shape (ADR 0019, L11).

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::pin::pin;
use std::time::Duration;

use messaging_link::{
    Beacon, BeaconEvent, LinkError, LinkErrorKind, LinkReceiver, LinkSender, RawTransport,
};
use messaging_link_memory::{Air, RADIO, RadioReceiver, RadioSender, Shape};

type TestResult = Result<(), LinkError>;

struct Pair {
    a_to_b: RadioSender,
    b_from_a: RadioReceiver,
    b_to_a: RadioSender,
    a_from_b: RadioReceiver,
}

async fn open(air: &Air) -> Result<Pair, LinkError> {
    let (a, _) = air.radio(0);
    let (b, _) = air.radio(1);
    let (a_to_b, a_from_b) = a.connect(&1).await?;
    let (b_to_a, b_from_a) = b.accept().await?;
    Ok(Pair {
        a_to_b,
        b_from_a,
        b_to_a,
        a_from_b,
    })
}

fn delayed(ms: u64) -> Shape {
    Shape {
        delay: Duration::from_millis(ms),
        ..Shape::default()
    }
}

fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

#[tokio::test(start_paused = true)]
async fn a_message_arrives_after_exactly_the_delay() -> TestResult {
    let air = Air::new();
    air.set_shape(0, 1, delayed(250));
    let mut pair = open(&air).await?;
    pair.a_to_b.send(b"late".to_vec()).await?;
    assert_eq!(pair.b_from_a.recv().await?, b"late".to_vec());
    assert_eq!(air.elapsed(), ms(250));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn jitter_never_reorders_a_channel() -> TestResult {
    let air = Air::with_seed(3);
    air.set_shape(
        0,
        1,
        Shape {
            delay: ms(100),
            jitter: ms(80),
            ..Shape::default()
        },
    );
    let mut pair = open(&air).await?;
    for i in 0..200u32 {
        pair.a_to_b.send(i.to_be_bytes().to_vec()).await?;
        tokio::time::advance(ms(1)).await;
    }
    let mut arrivals = Vec::new();
    for i in 0..200u32 {
        assert_eq!(pair.b_from_a.recv().await?, i.to_be_bytes().to_vec());
        arrivals.push(air.elapsed());
    }
    assert!(arrivals.is_sorted());
    let distinct: BTreeSet<Duration> = arrivals.iter().copied().collect();
    assert!(distinct.len() > 10, "jitter should spread the arrivals");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_rate_spaces_messages_by_their_size() -> TestResult {
    let air = Air::new();
    air.set_shape(
        0,
        1,
        Shape {
            rate_bps: NonZeroU64::new(9_600),
            ..Shape::default()
        },
    );
    let mut pair = open(&air).await?;
    pair.a_to_b.send(vec![1; 1_200]).await?;
    pair.a_to_b.send(vec![2; 1_200]).await?;
    assert_eq!(pair.b_from_a.recv().await?, vec![1; 1_200]);
    assert_eq!(air.elapsed(), ms(1_000));
    assert_eq!(pair.b_from_a.recv().await?, vec![2; 1_200]);
    assert_eq!(air.elapsed(), ms(2_000));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_full_channel_makes_the_sender_wait_and_room_lets_it_go_on() -> TestResult {
    let air = Air::new();
    air.set_shape(
        0,
        1,
        Shape {
            rate_bps: NonZeroU64::new(9_600),
            waiting_bytes: Some(1_200),
            ..Shape::default()
        },
    );
    let mut pair = open(&air).await?;
    pair.a_to_b.send(vec![1; 1_200]).await?;
    assert_eq!(air.elapsed(), Duration::ZERO);
    {
        let mut second = pin!(pair.a_to_b.send(vec![2; 1_200]));
        assert!(
            tokio::time::timeout(ms(500), &mut second).await.is_err(),
            "the sender should wait while the channel holds its waiting bytes"
        );
        assert_eq!(pair.b_from_a.recv().await?, vec![1; 1_200]);
        assert_eq!(air.elapsed(), ms(1_000));
        second.await?;
    }
    assert_eq!(air.elapsed(), ms(1_000));
    assert_eq!(pair.b_from_a.recv().await?, vec![2; 1_200]);
    assert_eq!(air.elapsed(), ms(2_000));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_stall_holds_messages_and_releases_them_in_order_without_loss() -> TestResult {
    let air = Air::new();
    air.set_shape(0, 1, delayed(100));
    let mut pair = open(&air).await?;
    air.stall(0, 1, ms(2_000));
    for i in 0..10u8 {
        pair.a_to_b.send(vec![i]).await?;
    }
    assert!(
        tokio::time::timeout(ms(1_999), pair.b_from_a.recv())
            .await
            .is_err(),
        "nothing should arrive during the stall"
    );
    for i in 0..10u8 {
        assert_eq!(pair.b_from_a.recv().await?, vec![i]);
        assert_eq!(air.elapsed(), ms(2_000));
    }
    pair.a_to_b.send(vec![10]).await?;
    assert_eq!(pair.b_from_a.recv().await?, vec![10]);
    assert_eq!(air.elapsed(), ms(2_100));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_shape_changed_while_a_channel_is_open_applies_to_later_messages() -> TestResult {
    let air = Air::new();
    let mut pair = open(&air).await?;
    pair.a_to_b.send(b"before".to_vec()).await?;
    assert_eq!(pair.b_from_a.recv().await?, b"before".to_vec());
    assert_eq!(air.elapsed(), Duration::ZERO);
    air.set_shape(0, 1, delayed(1_000));
    pair.a_to_b.send(b"after".to_vec()).await?;
    assert_eq!(pair.b_from_a.recv().await?, b"after".to_vec());
    assert_eq!(air.elapsed(), ms(1_000));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn shapes_are_per_direction() -> TestResult {
    let air = Air::new();
    air.set_shape(0, 1, delayed(1_000));
    let mut pair = open(&air).await?;
    pair.a_to_b.send(b"to b".to_vec()).await?;
    pair.b_to_a.send(b"to a".to_vec()).await?;
    assert_eq!(pair.a_from_b.recv().await?, b"to a".to_vec());
    assert_eq!(air.elapsed(), Duration::ZERO);
    assert_eq!(pair.b_from_a.recv().await?, b"to b".to_vec());
    assert_eq!(air.elapsed(), ms(1_000));
    assert_eq!(air.shape(1, 0), Shape::default());
    Ok(())
}

async fn heard_beacons(seed: u64) -> Result<BTreeSet<u16>, LinkError> {
    let air = Air::with_seed(seed);
    air.set_shape(
        0,
        1,
        Shape {
            beacon_loss_per_mille: 300,
            ..Shape::default()
        },
    );
    let (_, a) = air.radio(0);
    let (_, b) = air.radio(1);
    for i in 0..1_000u16 {
        a.send(RADIO, i.to_be_bytes().to_vec()).await?;
    }
    let mut heard = BTreeSet::new();
    while let Ok(event) = tokio::time::timeout(Duration::ZERO, b.recv()).await {
        if let BeaconEvent::Datagram { bytes, .. } = event? {
            let index = <[u8; 2]>::try_from(bytes.as_slice()).map(u16::from_be_bytes);
            heard.insert(index.map_err(|_| LinkError::new(LinkErrorKind::Transport))?);
        }
    }
    Ok(heard)
}

#[tokio::test(start_paused = true)]
async fn beacon_loss_drops_about_its_share_and_the_same_ones_for_the_same_seed() -> TestResult {
    let first = heard_beacons(11).await?;
    assert!(
        (600..=800).contains(&first.len()),
        "300 per mille lost of 1000 should leave about 700, got {}",
        first.len()
    );
    assert_eq!(heard_beacons(11).await?, first);
    assert_ne!(heard_beacons(12).await?, first);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_channel_loses_nothing_at_full_beacon_loss() -> TestResult {
    let air = Air::new();
    air.set_shape(
        0,
        1,
        Shape {
            beacon_loss_per_mille: 1_000,
            ..Shape::default()
        },
    );
    let mut pair = open(&air).await?;
    for i in 0..100u8 {
        pair.a_to_b.send(vec![i]).await?;
    }
    drop(pair.a_to_b);
    for i in 0..100u8 {
        assert_eq!(pair.b_from_a.recv().await?, vec![i]);
    }
    assert!(pair.b_from_a.recv().await.is_err());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_default_shape_changes_nothing() -> TestResult {
    let air = Air::new();
    let mut pair = open(&air).await?;
    pair.a_to_b.send(b"now".to_vec()).await?;
    assert_eq!(pair.b_from_a.recv().await?, b"now".to_vec());
    assert_eq!(air.elapsed(), Duration::ZERO);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn out_of_range_still_silences_a_shaped_channel_for_good() -> TestResult {
    let air = Air::new();
    air.set_shape(0, 1, delayed(100));
    let mut pair = open(&air).await?;
    pair.a_to_b.send(b"first".to_vec()).await?;
    air.set_range(0, 1, false);
    pair.a_to_b.send(b"lost".to_vec()).await?;
    air.set_range(0, 1, true);
    pair.a_to_b.send(b"silent".to_vec()).await?;
    assert_eq!(pair.b_from_a.recv().await?, b"first".to_vec());
    assert!(
        tokio::time::timeout(ms(60_000), pair.b_from_a.recv())
            .await
            .is_err(),
        "a channel that went out of range stays silent"
    );
    Ok(())
}

async fn arrival_times(seed: u64) -> Result<Vec<Duration>, LinkError> {
    let air = Air::with_seed(seed);
    air.set_shape(
        0,
        1,
        Shape {
            delay: ms(100),
            jitter: ms(50),
            ..Shape::default()
        },
    );
    let mut pair = open(&air).await?;
    let mut times = Vec::new();
    for i in 0..20u8 {
        let sent = air.elapsed();
        pair.a_to_b.send(vec![i]).await?;
        assert_eq!(pair.b_from_a.recv().await?, vec![i]);
        times.push(air.elapsed().saturating_sub(sent));
    }
    Ok(times)
}

#[tokio::test(start_paused = true)]
async fn the_same_seed_gives_the_same_arrival_times() -> TestResult {
    let first = arrival_times(5).await?;
    assert!(first.iter().all(|t| (ms(50)..=ms(150)).contains(t)));
    assert_eq!(arrival_times(5).await?, first);
    assert_ne!(arrival_times(6).await?, first);
    Ok(())
}

//! What a QUIC link holds unacknowledged while its peer acknowledges nothing
//! (L17): its send window, or less while its congestion window is small. The accepting endpoint reads its datagrams on a runtime of its
//! own that is shut down once the link is up; from then on it reads no datagram and
//! acknowledges nothing, and its connection stays open. The sending end runs on its
//! own runtime throughout, since `send` returns once quinn has sent the message.

use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::time::Duration;

use messaging_link::{Lane, LaneSender, LinkReceiver, LinkSender, Transport};
use messaging_link_quinn::{
    DEFAULT_SEND_WINDOW, INITIAL_UNACKNOWLEDGED, QuinnConfig, QuinnTransport,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PATIENCE: Duration = Duration::from_secs(3);
const STALL: Duration = Duration::from_millis(500);
const MESSAGE: usize = 1_024;
const FRAMING: usize = 4;
const CEILING: usize = 4 * 1024 * 1024;
const WARM_UP: Duration = Duration::from_secs(2);

fn transport(seed: u8, send_window: Option<u64>) -> TestResult<QuinnTransport> {
    let addr: SocketAddr = "127.0.0.1:0".parse()?;
    let trusted = messaging_testkit::members(&[1, 2])?;
    Ok(match send_window {
        None => QuinnTransport::bind(addr, [seed; 32], &trusted)?,
        Some(bytes) => {
            let mut config = QuinnConfig::default();
            config.send_window = NonZeroU64::try_from(bytes)?;
            QuinnTransport::bind_with(addr, [seed; 32], &trusted, &config)?
        }
    })
}

/// The bytes, framing included, that `send` took before it waited for longer than
/// [`STALL`], up to [`CEILING`], on a link whose sending end has `send_window` (the
/// default if `None`).
fn taken_while_unacknowledged(send_window: Option<u64>) -> TestResult<usize> {
    let sending = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    let silent = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    let a = {
        let _entered = sending.enter();
        transport(1, send_window)?
    };
    let b = {
        let _entered = silent.enter();
        transport(2, None)?
    };
    let b_addr = b.local_addr()?;
    let (dialed, accepted) = sending.block_on(async {
        tokio::join!(
            tokio::time::timeout(PATIENCE, async { a.connect(&b_addr.into()).await }),
            tokio::time::timeout(PATIENCE, b.accept())
        )
    });
    let at_a = dialed??;
    let at_b = accepted??;
    silent.shutdown_background();
    let taken = sending.block_on(async {
        let mut taken = 0;
        while taken < CEILING {
            match tokio::time::timeout(
                STALL,
                at_a.sender
                    .lane(Lane::new(0).ok_or("no lane 0")?)
                    .send(vec![0; MESSAGE]),
            )
            .await
            {
                Ok(sent) => sent?,
                Err(_) => break,
            }
            taken += MESSAGE + FRAMING;
        }
        Ok::<_, Box<dyn std::error::Error>>(taken)
    })?;
    drop((at_a, at_b, a, b));
    Ok(taken)
}

fn holds_about(send_window: Option<u64>, bound: u64) -> TestResult {
    let bound = usize::try_from(bound)?;
    let taken = taken_while_unacknowledged(send_window)?;
    assert!(
        taken <= bound + MESSAGE + FRAMING && taken + 2 * (MESSAGE + FRAMING) > bound,
        "send took {taken} bytes, not about {bound}"
    );
    Ok(())
}

#[test]
fn a_new_link_whose_peer_acknowledges_nothing_holds_its_initial_congestion_window_less_a_datagram()
-> TestResult {
    const { assert!(INITIAL_UNACKNOWLEDGED < DEFAULT_SEND_WINDOW.get()) };
    for send_window in [None, Some(64 * 1024)] {
        holds_about(send_window, INITIAL_UNACKNOWLEDGED)?;
    }
    Ok(())
}

#[test]
fn a_link_whose_peer_acknowledges_nothing_holds_no_more_than_a_send_window_below_that() -> TestResult
{
    for bytes in [2 * 1024, 4 * 1024] {
        holds_about(Some(bytes), bytes)?;
    }
    Ok(())
}

async fn carry(sender: &mut impl LaneSender) -> Result<(), messaging_link::LinkError> {
    loop {
        sender.send(vec![0; MESSAGE]).await?;
    }
}

async fn read(receiver: &mut impl LinkReceiver) -> Result<(), messaging_link::LinkError> {
    loop {
        receiver.recv().await?;
    }
}

/// The bytes `send` took before it waited for longer than [`STALL`], once the link
/// of `send_window` carried as much as it could for [`WARM_UP`] with its peer
/// reading everything, and its peer then stopped acknowledging.
fn taken_after_warm_up(send_window: Option<u64>) -> TestResult<usize> {
    let sending = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    let silent = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    let a = {
        let _entered = sending.enter();
        transport(1, send_window)?
    };
    let b = {
        let _entered = silent.enter();
        transport(2, None)?
    };
    let b_addr = b.local_addr()?;
    let (dialed, accepted) = sending.block_on(async {
        tokio::join!(
            tokio::time::timeout(PATIENCE, async { a.connect(&b_addr.into()).await }),
            tokio::time::timeout(PATIENCE, b.accept())
        )
    });
    let at_a = dialed??;
    let mut at_b = accepted??;
    let mut lane = at_a.sender.lane(Lane::new(0).ok_or("no lane 0")?);
    sending.block_on(async {
        let carried = tokio::time::timeout(WARM_UP, async {
            tokio::try_join!(carry(&mut lane), read(&mut at_b.receiver))
        })
        .await;
        match carried {
            Ok(Err(e)) => Err(e),
            Ok(Ok(_)) | Err(_) => Ok(()),
        }
    })?;
    silent.shutdown_background();
    let taken = sending.block_on(async {
        let mut taken = 0;
        while taken < CEILING {
            match tokio::time::timeout(
                STALL,
                at_a.sender
                    .lane(Lane::new(0).ok_or("no lane 0")?)
                    .send(vec![0; MESSAGE]),
            )
            .await
            {
                Ok(sent) => sent?,
                Err(_) => break,
            }
            taken += MESSAGE + FRAMING;
        }
        Ok::<_, Box<dyn std::error::Error>>(taken)
    })?;
    drop((at_a, at_b, a, b));
    Ok(taken)
}

/// A link that carried as much as it could and whose peer then acknowledges nothing
/// holds what its congestion window had grown to, up to its send window: the send
/// window, not the congestion window, bounds it.
#[test]
fn a_warmed_up_link_whose_peer_stops_acknowledging_holds_no_more_than_its_send_window() -> TestResult
{
    for (send_window, bound) in [
        (Some(16 * 1024), 16 * 1024),
        (None, DEFAULT_SEND_WINDOW.get()),
    ] {
        let taken = taken_after_warm_up(send_window)?;
        assert!(
            taken <= usize::try_from(bound)? + MESSAGE + FRAMING,
            "send took {taken} bytes, its send window is {bound}"
        );
    }
    Ok(())
}

//! What a QUIC link holds unacknowledged while its peer acknowledges nothing
//! (docs/adr/0026, L17): its send window, or less while its congestion window is small
//! (docs/adr/0039). The accepting endpoint reads its datagrams on a runtime of its
//! own that is shut down once the link is up; from then on it reads no datagram and
//! acknowledges nothing, and its connection stays open. The sending end runs on its
//! own runtime throughout, since `send` returns once quinn has sent the message.

use std::net::SocketAddr;
use std::time::Duration;

use messaging_identity::{NodeKey, TrustedKeys};
use messaging_link::{LinkSender, Transport};
use messaging_link_quinn::{
    DEFAULT_SEND_WINDOW, INITIAL_UNACKNOWLEDGED, QuinnConfig, QuinnTransport,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PATIENCE: Duration = Duration::from_secs(3);
const STALL: Duration = Duration::from_millis(500);
const MESSAGE: usize = 1_024;
const FRAMING: usize = 4;
const CEILING: usize = 4 * 1024 * 1024;

fn transport(seed: u8, send_window: Option<u64>) -> TestResult<QuinnTransport> {
    let addr: SocketAddr = "127.0.0.1:0".parse()?;
    let trusted = TrustedKeys::new([1u8, 2].map(|s| NodeKey::from_seed([s; 32]).node_id()))?;
    Ok(match send_window {
        None => QuinnTransport::bind(addr, [seed; 32], &trusted)?,
        Some(bytes) => {
            let mut config = QuinnConfig::default();
            config.send_window = bytes;
            QuinnTransport::bind_with(addr, [seed; 32], &trusted, config)?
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
            tokio::time::timeout(PATIENCE, a.connect(&b_addr)),
            tokio::time::timeout(PATIENCE, b.accept())
        )
    });
    let mut at_a = dialed??;
    let at_b = accepted??;
    silent.shutdown_background();
    let taken = sending.block_on(async {
        let mut taken = 0;
        while taken < CEILING {
            match tokio::time::timeout(STALL, at_a.sender.send(vec![0; MESSAGE])).await {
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
    const { assert!(INITIAL_UNACKNOWLEDGED < DEFAULT_SEND_WINDOW) };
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

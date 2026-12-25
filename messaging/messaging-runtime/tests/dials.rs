//! How often the node says that a dial failed. A target is dialed again for as long as it
//! does not answer, so each reason warns once and is said at DEBUG after that, until a link
//! to the target comes up or the interface goes. And that a dial that comes in puts off the
//! node's own.

pub mod members;
pub mod net;

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use messaging_identity::NodeKey;
use messaging_link::{
    AttachmentId, Beacon, BeaconEvent, ExtraCost, LinkError, LinkErrorKind, PeerKey, Transport,
};
use messaging_proto::PeeringConfig;
use messaging_runtime::{LinkRuntime, RuntimeConfig};
use messaging_wire::AddrList;
use model_testkit::capture::Capture;
use model_testkit::running::Running;
use net::{FAST_PEERING, MESH_PROTO, MemLink, MemReceiver, MemSender, Nodes, TestResult};
use tokio::sync::{Semaphore, mpsc};
use tracing::Level;

const WLAN: AttachmentId = AttachmentId::from_raw(3);

struct Told(tokio::sync::Mutex<mpsc::UnboundedReceiver<BeaconEvent>>);

impl Beacon for Told {
    type Addr = u8;
    fn decode_addr(&self, _: AttachmentId, bytes: &[u8]) -> Option<u8> {
        bytes.first().copied()
    }
    async fn send(&self, _: AttachmentId, _: Vec<u8>) -> Result<(), LinkError> {
        Ok(())
    }
    async fn rescan(&self) -> Result<(), LinkError> {
        Ok(())
    }
    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        let mut told = self.0.lock().await;
        told.recv()
            .await
            .ok_or(LinkError::new(LinkErrorKind::Closed))
    }
}

/// Fails a dial once the test lets it, for the next of `reasons` each time, over and over.
struct Failing {
    let_go: Arc<Semaphore>,
    reasons: Mutex<VecDeque<String>>,
}

impl Transport for Failing {
    type Addr = u8;
    type Sender = MemSender;
    type Receiver = MemReceiver;
    async fn accept(&self) -> Result<MemLink, LinkError> {
        std::future::pending().await
    }
    async fn connect(&self, _: &u8) -> Result<MemLink, LinkError> {
        if let Ok(let_go) = self.let_go.acquire().await {
            let_go.forget();
        }
        let mut reasons = self.reasons.lock().unwrap_or_else(PoisonError::into_inner);
        reasons.rotate_left(1);
        let reason = reasons.back().cloned().unwrap_or_default();
        Err(LinkError::with_source(LinkErrorKind::Transport, reason))
    }
    async fn connect_to(&self, addr: &u8, _: &PeerKey) -> Result<MemLink, LinkError> {
        self.connect(addr).await
    }
}

fn up() -> BeaconEvent {
    BeaconEvent::AttachmentUp {
        attachment: WLAN,
        addrs: Vec::new(),
        routable: Vec::new(),
        extra_cost: ExtraCost::default(),
    }
}

fn started(
    reasons: &[&str],
) -> TestResult<(Running, mpsc::UnboundedSender<BeaconEvent>, Arc<Semaphore>)> {
    let nodes = Nodes::new(1)?;
    let (tell, told) = mpsc::unbounded_channel();
    let let_go = Arc::new(Semaphore::new(0));
    let transport = Failing {
        let_go: Arc::clone(&let_go),
        reasons: Mutex::new(reasons.iter().map(|&reason| reason.to_owned()).collect()),
    };
    let (node, _) = LinkRuntime::new(
        nodes.core(0, 1, 1, MESH_PROTO, FAST_PEERING)?,
        transport,
        Told(tokio::sync::Mutex::new(told)),
        vec![0],
        RuntimeConfig::default(),
    );
    let mut running = Running::default();
    running.start(Box::new(node));
    Ok((running, tell, let_go))
}

/// How many of the failures so far were said at WARN, and how many in all.
fn warned(capture: &Capture) -> (usize, usize) {
    let seen = capture.seen();
    let failed = || seen.events_saying("dial failed");
    let warned = failed().filter(|event| event.level == Level::WARN).count();
    (warned, failed().count())
}

/// As the addresses of one peer do that are tried in turn.
#[tokio::test(start_paused = true)]
async fn reasons_that_take_turns_warn_once_each() -> TestResult {
    let (capture, _guard) = Capture::install();
    let (mut running, tell, let_go) = started(&["no route", "timed out"])?;
    tell.send(up())?;
    let_go.add_permits(Semaphore::MAX_PERMITS);
    running.advance(60_000).await?;
    let (warned, failed) = warned(&capture);
    assert!(failed > 50, "{failed}");
    assert_eq!(warned, 2);
    Ok(())
}

/// Text that is new each time does not fill the log, nor what the node keeps of it.
#[tokio::test(start_paused = true)]
async fn reasons_without_end_stop_warning() -> TestResult {
    let (capture, _guard) = Capture::install();
    let reasons: Vec<_> = (0..1_000).map(|which| format!("try {which}")).collect();
    let reasons: Vec<_> = reasons.iter().map(String::as_str).collect();
    let (mut running, tell, let_go) = started(&reasons)?;
    tell.send(up())?;
    let_go.add_permits(Semaphore::MAX_PERMITS);
    running.advance(60_000).await?;
    let (warned, failed) = warned(&capture);
    assert!(failed > 50, "{failed}");
    assert_eq!(warned, 16);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_failure_after_the_interface_came_back_warns_again() -> TestResult {
    let (capture, _guard) = Capture::install();
    let (mut running, tell, let_go) = started(&["no route"])?;
    for turn in 1..=2 {
        tell.send(up())?;
        running.advance(1).await?;
        let_go.add_permits(1);
        running.advance(1).await?;
        assert_eq!(warned(&capture), (turn, turn));
        tell.send(BeaconEvent::AttachmentDown { attachment: WLAN })?;
        running.advance(1).await?;
    }
    Ok(())
}

/// The dial that was under way ends after its interface is gone, and what it says is not
/// kept for the interface that comes later.
#[tokio::test(start_paused = true)]
async fn a_dial_under_way_as_its_interface_went_hides_no_later_failure() -> TestResult {
    let (capture, _guard) = Capture::install();
    let (mut running, tell, let_go) = started(&["no route"])?;
    tell.send(up())?;
    running.advance(50).await?;
    tell.send(BeaconEvent::AttachmentDown { attachment: WLAN })?;
    running.advance(50).await?;
    let_go.add_permits(1);
    running.advance(50).await?;
    assert_eq!(warned(&capture), (1, 1), "the dial that was under way");
    tell.send(up())?;
    running.advance(50).await?;
    let_go.add_permits(1);
    running.advance(1).await?;
    assert_eq!(warned(&capture), (2, 2), "the interface went and came back");
    Ok(())
}

/// Hears a dial begin to come in when the test says so, and counts the dials it makes.
struct Knocked {
    knocks: Arc<Semaphore>,
    dials: Arc<AtomicUsize>,
}

impl Transport for Knocked {
    type Addr = u8;
    type Sender = MemSender;
    type Receiver = MemReceiver;
    async fn accept(&self) -> Result<MemLink, LinkError> {
        std::future::pending().await
    }
    async fn knocked(&self) -> AttachmentId {
        if let Ok(knock) = self.knocks.acquire().await {
            knock.forget();
        }
        WLAN
    }
    async fn connect(&self, _: &u8) -> Result<MemLink, LinkError> {
        self.dials.fetch_add(1, Ordering::Relaxed);
        std::future::pending().await
    }
    async fn connect_to(&self, addr: &u8, _: &PeerKey) -> Result<MemLink, LinkError> {
        self.connect(addr).await
    }
}

/// The core leaves its dial to the other end while one comes in from there.
#[tokio::test(start_paused = true)]
async fn a_dial_that_comes_in_puts_off_the_one_that_would_cross_it() -> TestResult {
    for (knocks, dialed) in [(0, 1), (1, 0)] {
        let nodes = Nodes::new(2)?;
        let (me, other) = if nodes.ids[0] > nodes.ids[1] {
            (0, 1)
        } else {
            (1, 0)
        };
        let (tell, told) = mpsc::unbounded_channel();
        let (heard, dials) = (Arc::new(Semaphore::new(0)), Arc::new(AtomicUsize::new(0)));
        let transport = Knocked {
            knocks: Arc::clone(&heard),
            dials: Arc::clone(&dials),
        };
        let (node, _) = LinkRuntime::new(
            nodes.core(me, 1, 1, MESH_PROTO, PeeringConfig::default())?,
            transport,
            Told(tokio::sync::Mutex::new(told)),
            Vec::new(),
            RuntimeConfig::default(),
        );
        let mut running = Running::default();
        running.start(Box::new(node));
        tell.send(up())?;
        running.advance(100).await?;
        let key = NodeKey::new(nodes.seeds[other], &nodes.trusted)?;
        let announced = key.sign_announce(1, AddrList::new([vec![7]])?);
        tell.send(BeaconEvent::Datagram {
            attachment: WLAN,
            bytes: announced.as_announce().encode(),
        })?;
        running.advance(1_500).await?;
        heard.add_permits(knocks);
        running.advance(3_000).await?;
        assert_eq!(dials.load(Ordering::Relaxed), dialed, "{knocks} knocks");
    }
    Ok(())
}

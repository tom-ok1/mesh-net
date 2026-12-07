//! What the runtime emits through `tracing`: its spans with their
//! fields and parents, and its events with their level, fields and span, captured
//! by a subscriber each test installs as its thread's default. The runtimes run over
//! an in-memory transport with tokio's clock paused.

mod capture;
mod members;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use messaging_identity::{Membership, NodeKey, public_key};
use messaging_link::{
    Lane, LaneSender, Link, LinkError, LinkErrorKind, LinkReceiver, LinkSender, NoBeacon, PeerKey,
    Preference, Transport,
};
use messaging_proto::{
    Config, Core, CoreConfig, LINK_MESSAGE_BYTES, LINK_PUBLISH_BYTES, MAX_PENDING_REQUESTS,
    PeeringConfig, Run, Time,
};
use messaging_runtime::{LinkRuntime, RuntimeConfig};
use messaging_wire::{Class, Data, Payload, Publish, PublishBody, Signature};
use model::{ChannelId, Event, Messaging, NextEvent, NodeId, Pattern, RuntimeError, Status, Topic};
use tokio::sync::{mpsc, watch};
use tracing::Level;

use crate::capture::{Capture, Seen, SpanSeen};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

impl Seen {
    /// The `node` field of the `node` span that `at` is inside.
    fn node_of(&self, at: Option<usize>) -> Option<&str> {
        let node = self.ancestor_named(at, "node")?;
        self.spans.get(node)?.field("node")
    }

    fn request_span(&self, id: u64) -> Option<(usize, &SpanSeen)> {
        let id = id.to_string();
        self.spans_named("request")
            .find(|(_, span)| span.field("request") == Some(id.as_str()))
    }
}

#[derive(Clone)]
struct MemSender {
    tx: mpsc::UnboundedSender<Vec<u8>>,
    cut: watch::Receiver<bool>,
    stalled: Arc<AtomicBool>,
    fail_over: Arc<AtomicUsize>,
}

struct MemReceiver {
    rx: mpsc::UnboundedReceiver<Vec<u8>>,
    cut: watch::Receiver<bool>,
}

impl LinkSender for MemSender {
    type Lane = Self;

    fn lane(&self, _lane: Lane) -> Self {
        self.clone()
    }
}

impl LaneSender for MemSender {
    async fn send(&mut self, message: Vec<u8>) -> Result<(), LinkError> {
        if *self.cut.borrow() {
            return Err(LinkError::new(LinkErrorKind::Closed));
        }
        if self.stalled.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        if message.len() > self.fail_over.load(Ordering::SeqCst) {
            return Err(LinkError::new(LinkErrorKind::Transport));
        }
        self.tx
            .send(message)
            .map_err(|_| LinkError::new(LinkErrorKind::Closed))
    }
}

impl LinkReceiver for MemReceiver {
    async fn recv(&mut self) -> Result<Vec<u8>, LinkError> {
        if *self.cut.borrow() {
            return Err(LinkError::new(LinkErrorKind::Closed));
        }
        tokio::select! {
            message = self.rx.recv() => message.ok_or(LinkError::new(LinkErrorKind::Closed)),
            _ = self.cut.wait_for(|cut| *cut) => Err(LinkError::new(LinkErrorKind::Closed)),
        }
    }
}

type MemLink = Link<MemSender, MemReceiver>;

#[derive(Default)]
struct Net {
    inboxes: BTreeMap<usize, mpsc::UnboundedSender<MemLink>>,
    cuts: BTreeMap<(usize, usize), Vec<watch::Sender<bool>>>,
    stalls: BTreeMap<usize, Vec<Arc<AtomicBool>>>,
    fail_overs: BTreeMap<usize, Vec<Arc<AtomicUsize>>>,
}

struct MemTransport {
    me: usize,
    keys: Vec<PeerKey>,
    inbox: tokio::sync::Mutex<mpsc::UnboundedReceiver<MemLink>>,
    net: Arc<Mutex<Net>>,
}

impl Transport for MemTransport {
    type Addr = usize;
    type Sender = MemSender;
    type Receiver = MemReceiver;

    async fn accept(&self) -> Result<MemLink, LinkError> {
        self.inbox
            .lock()
            .await
            .recv()
            .await
            .ok_or(LinkError::new(LinkErrorKind::Closed))
    }

    async fn connect(&self, addr: &usize) -> Result<MemLink, LinkError> {
        let transport = || LinkError::new(LinkErrorKind::Transport);
        let peer = *self.keys.get(*addr).ok_or_else(transport)?;
        let me = *self.keys.get(self.me).ok_or_else(transport)?;
        let (to_peer, from_me) = mpsc::unbounded_channel();
        let (to_me, from_peer) = mpsc::unbounded_channel();
        let (cut_tx, cut) = watch::channel(false);
        let stalled = Arc::new(AtomicBool::new(false));
        let fail_over = Arc::new(AtomicUsize::new(usize::MAX));
        let mut net = self.net.lock().map_err(|_| transport())?;
        let remote = Link {
            peer: me,
            attachment: None,
            preference: Preference::default(),
            sender: MemSender {
                tx: to_me,
                cut: cut.clone(),
                stalled: Arc::new(AtomicBool::new(false)),
                fail_over: Arc::new(AtomicUsize::new(usize::MAX)),
            },
            receiver: MemReceiver {
                rx: from_me,
                cut: cut.clone(),
            },
        };
        net.inboxes
            .get(addr)
            .ok_or_else(transport)?
            .send(remote)
            .map_err(|_| transport())?;
        let pair = (self.me.min(*addr), self.me.max(*addr));
        net.cuts.entry(pair).or_default().push(cut_tx);
        net.stalls
            .entry(self.me)
            .or_default()
            .push(Arc::clone(&stalled));
        net.fail_overs
            .entry(self.me)
            .or_default()
            .push(Arc::clone(&fail_over));
        Ok(Link {
            peer,
            attachment: None,
            preference: Preference::default(),
            sender: MemSender {
                tx: to_peer,
                cut: cut.clone(),
                stalled,
                fail_over,
            },
            receiver: MemReceiver { rx: from_peer, cut },
        })
    }
}

fn cut(net: &Arc<Mutex<Net>>, a: usize, b: usize) -> TestResult {
    let mut net = net.lock().map_err(|_| "poisoned")?;
    for tx in net.cuts.remove(&(a.min(b), a.max(b))).unwrap_or_default() {
        tx.send_replace(true);
    }
    Ok(())
}

fn stall_dialed_links_of(net: &Arc<Mutex<Net>>, dialer: usize) -> TestResult {
    let mut net = net.lock().map_err(|_| "poisoned")?;
    for flag in net.stalls.remove(&dialer).unwrap_or_default() {
        flag.store(true, Ordering::SeqCst);
    }
    Ok(())
}

/// From now on, every lane of the links `dialer` dialed fails to send a message longer
/// than `over` bytes, with a transport error.
fn fail_dialed_sends_over(net: &Arc<Mutex<Net>>, dialer: usize, over: usize) -> TestResult {
    let net = net.lock().map_err(|_| "poisoned")?;
    for limit in net.fail_overs.get(&dialer).into_iter().flatten() {
        limit.store(over, Ordering::SeqCst);
    }
    Ok(())
}

const MESH_PROTO: Config = Config {
    hello_interval_ms: 100,
    dead_interval_ms: 400,
    lsa_refresh_ms: 2_000,
    lsa_lifetime_ms: 6_000,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 200,
    default_ttl: 16,
    link_message_bytes: LINK_MESSAGE_BYTES,
    link_publish_bytes: LINK_PUBLISH_BYTES,
};

const QUIET_PROTO: Config = Config {
    hello_interval_ms: 20_000,
    dead_interval_ms: 40_000,
    lsa_refresh_ms: 30_000,
    lsa_lifetime_ms: 60_000,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 200,
    default_ttl: 16,
    link_message_bytes: LINK_MESSAGE_BYTES,
    link_publish_bytes: LINK_PUBLISH_BYTES,
};

const FAST_PEERING: PeeringConfig = PeeringConfig {
    announce_interval_ms: 500,
    startup_announces: 3,
    startup_interval_ms: 100,
    expiry_ms: 2_000,
    backoff_min_ms: 100,
    backoff_max_ms: 1_000,
    probe_max_ms: 400,
    select_hold_ms: 200,
    max_neighbors: 10,
    stable_link_ms: 1_000,
};

/// What the nodes of one test are built from. Node `i` runs with run `i + 1`.
struct Plan {
    seeds: Vec<[u8; 32]>,
    ids: Vec<NodeId>,
    keys: Vec<PeerKey>,
    trusted: Membership,
    net: Arc<Mutex<Net>>,
    config: Config,
}

impl Plan {
    fn new(n: usize, config: Config) -> TestResult<Self> {
        let seeds: Vec<[u8; 32]> = (0..n)
            .map(|i| [u8::try_from(i + 1).unwrap_or(u8::MAX); 32])
            .collect();
        let ids: Vec<NodeId> = (0..n).map(members::id).collect();
        let keys = seeds
            .iter()
            .map(|s| PeerKey::from_bytes(public_key(*s)))
            .collect();
        let trusted = members::members(&seeds)?;
        Ok(Self {
            seeds,
            ids,
            keys,
            trusted,
            net: Arc::new(Mutex::new(Net::default())),
            config,
        })
    }

    fn transport(&self, i: usize) -> TestResult<MemTransport> {
        let (inbox_tx, inbox) = mpsc::unbounded_channel();
        self.net
            .lock()
            .map_err(|_| "poisoned")?
            .inboxes
            .insert(i, inbox_tx);
        Ok(MemTransport {
            me: i,
            keys: self.keys.clone(),
            inbox: tokio::sync::Mutex::new(inbox),
            net: Arc::clone(&self.net),
        })
    }

    fn core(&self, i: usize, config: Config, peering: PeeringConfig) -> TestResult<Core> {
        let seed = *self.seeds.get(i).ok_or("no such node")?;
        Ok(Core::new(
            CoreConfig {
                key: NodeKey::new(seed, &self.trusted)?,
                members: self.trusted.clone(),
                protocol: config,
                peering,
                started_ms: 1,
                run: Run::from_raw(u64::try_from(i)? + 1),
                rng_seed: u64::try_from(i)?,
            },
            Time::ZERO,
        )?)
    }

    fn plain(
        &self,
        i: usize,
        dial: Vec<usize>,
    ) -> TestResult<LinkRuntime<MemTransport, NoBeacon<usize>>> {
        self.plain_with(i, dial, self.config)
    }

    fn plain_with(
        &self,
        i: usize,
        dial: Vec<usize>,
        config: Config,
    ) -> TestResult<LinkRuntime<MemTransport, NoBeacon<usize>>> {
        let (runtime, _) = LinkRuntime::new(
            self.core(i, config, FAST_PEERING)?,
            self.transport(i)?,
            NoBeacon::default(),
            dial,
            RuntimeConfig::default(),
        );
        Ok(runtime)
    }

    /// Node `i`, which refuses links beyond `max_neighbors`.
    fn limited(
        &self,
        i: usize,
        max_neighbors: usize,
    ) -> TestResult<LinkRuntime<MemTransport, NoBeacon<usize>>> {
        let config = PeeringConfig {
            max_neighbors,
            ..FAST_PEERING
        };
        let (runtime, _) = LinkRuntime::new(
            self.core(i, self.config, config)?,
            self.transport(i)?,
            NoBeacon::default(),
            Vec::new(),
            RuntimeConfig::default(),
        );
        Ok(runtime)
    }
}

/// Awaits `next` of every node, or of `only`, until one returns. The other nodes'
/// `next` are dropped unfinished.
async fn turn(
    nodes: &mut [Box<dyn Messaging>],
    only: Option<usize>,
) -> Result<(usize, Event), RuntimeError> {
    let mut waiting: Vec<(usize, NextEvent<'_>)> = nodes
        .iter_mut()
        .enumerate()
        .filter(|(i, _)| only.is_none_or(|only| only == *i))
        .map(|(i, node)| (i, node.next()))
        .collect();
    std::future::poll_fn(|cx| {
        for (i, next) in &mut waiting {
            if let Poll::Ready(event) = next.as_mut().poll(cx) {
                return Poll::Ready(event.map(|event| (*i, event)));
            }
        }
        Poll::Pending
    })
    .await
}

/// The nodes of one test, by index, and every event each returned.
#[derive(Default)]
struct Running {
    nodes: Vec<Box<dyn Messaging>>,
    events: Vec<Vec<Event>>,
}

impl Running {
    fn start(&mut self, node: impl Messaging + 'static) {
        self.nodes.push(Box::new(node));
        self.events.push(Vec::new());
    }

    async fn run_only(&mut self, only: Option<usize>, ms: u64) -> Result<(), RuntimeError> {
        let Self { nodes, events } = self;
        let turning = async {
            loop {
                let (i, event) = turn(nodes, only).await?;
                if let Some(queue) = events.get_mut(i) {
                    queue.push(event);
                }
            }
        };
        match tokio::time::timeout(Duration::from_millis(ms), turning).await {
            Ok(failed) => failed,
            Err(_) => Ok(()),
        }
    }

    async fn run(&mut self, ms: u64) -> Result<(), RuntimeError> {
        self.run_only(None, ms).await
    }

    /// Runs every node until `done` holds, for at most `ms`.
    async fn until(
        &mut self,
        ms: u64,
        done: impl Fn(&Running) -> bool,
    ) -> Result<bool, RuntimeError> {
        for _ in 0..ms / 10 {
            if done(self) {
                return Ok(true);
            }
            self.run(10).await?;
        }
        Ok(done(self))
    }

    fn status(&self, i: usize) -> Option<Status> {
        self.nodes.get(i).map(|node| node.status())
    }

    fn returned(&self, i: usize, wanted: impl Fn(&Event) -> bool) -> bool {
        self.events
            .get(i)
            .is_some_and(|events| events.iter().any(wanted))
    }
}

fn answered(id: model::RequestId) -> impl Fn(&Event) -> bool {
    move |event| matches!(event, Event::Answered { request, .. } if *request == id)
}

fn request_token(running: &Running, i: usize) -> Option<model::ResponseToken> {
    running.events.get(i)?.iter().find_map(|event| match event {
        Event::Request { token, .. } => Some(*token),
        _ => None,
    })
}

async fn linked(plan: &Plan, dials: &[(usize, usize)]) -> TestResult<Running> {
    linked_with(plan, dials, |_| plan.config).await
}

/// Starts every node of `plan`, node `i` with `config_of(i)`, dialing as `dials`
/// say, and runs them until each reaches every other.
async fn linked_with(
    plan: &Plan,
    dials: &[(usize, usize)],
    config_of: impl Fn(usize) -> Config,
) -> TestResult<Running> {
    let mut running = Running::default();
    for i in 0..plan.seeds.len() {
        let dial = dials
            .iter()
            .filter(|(from, _)| *from == i)
            .map(|(_, to)| *to)
            .collect();
        running.start(plan.plain_with(i, dial, config_of(i))?);
    }
    let everyone = plan.ids.clone();
    let reached = running
        .until(5_000, |r| {
            (0..everyone.len()).all(|i| {
                r.status(i).is_some_and(|s| {
                    everyone
                        .iter()
                        .all(|id| *id == s.node_id || s.reachable.contains(id))
                })
            })
        })
        .await?;
    if !reached {
        return Err("the nodes never reached each other".into());
    }
    Ok(running)
}

#[tokio::test(start_paused = true)]
async fn an_answered_request_is_a_span_from_the_call_until_next_returns_answered() -> TestResult {
    let (capture, _guard) = Capture::install();
    let plan = Plan::new(2, MESH_PROTO)?;
    let ids = plan.ids.clone();
    let mut running = linked(&plan, &[(0, 1)]).await?;
    let id = running.nodes[0]
        .request(ids[1], None, b"ask".to_vec(), Duration::from_secs(5))
        .unwrap();

    let seen = capture.seen();
    let (at, span) = seen.request_span(id.as_raw()).expect("no request span");
    assert_eq!(span.field("src"), Some(ids[0].to_string().as_str()));
    assert_eq!(span.field("dst"), Some(ids[1].to_string().as_str()));
    assert_eq!(span.field("channel"), None);
    assert!(!span.closed, "the request span closed at the call");
    assert_eq!(seen.node_of(Some(at)), Some(ids[0].to_string().as_str()));
    let made: Vec<_> = seen.events_saying("request made").collect();
    assert_eq!(made.len(), 1);
    assert_eq!((made[0].span, made[0].level), (Some(at), Level::DEBUG));
    assert_eq!(made[0].field("len"), Some("3"));

    assert!(
        running
            .until(5_000, |r| request_token(r, 1).is_some())
            .await?
    );
    let token = request_token(&running, 1).unwrap();
    running.nodes[1].respond(token, b"answer".to_vec()).unwrap();
    running.run_only(Some(1), 500).await?;
    assert!(!running.returned(0, answered(id)));
    assert!(
        !capture.seen().spans[at].closed,
        "the request span closed before next returned its Answered"
    );

    assert!(
        running
            .until(5_000, |r| r.returned(0, answered(id)))
            .await?
    );
    let seen = capture.seen();
    assert!(
        seen.spans[at].closed,
        "the request span outlived its Answered"
    );
    let ended: Vec<_> = seen.events_saying("request answered").collect();
    assert_eq!(ended.len(), 1);
    assert_eq!((ended[0].span, ended[0].level), (Some(at), Level::DEBUG));
    assert_eq!(ended[0].field("len"), Some("6"));
    let received: Vec<_> = seen.events_saying("request received").collect();
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].field("src"), Some(ids[0].to_string().as_str()));
    assert_eq!(
        received[0].field("request"),
        Some(id.as_raw().to_string().as_str())
    );
    assert_eq!(
        seen.node_of(received[0].span),
        Some(ids[1].to_string().as_str())
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_request_that_times_out_warns_inside_its_span_and_closes_it() -> TestResult {
    let (capture, _guard) = Capture::install();
    let plan = Plan::new(2, QUIET_PROTO)?;
    let mut running = Running::default();
    running.start(plan.plain(0, Vec::new())?);
    running.start(plan.plain(1, Vec::new())?);
    let id = running.nodes[0]
        .request(
            plan.ids[1],
            None,
            b"anyone".to_vec(),
            Duration::from_millis(500),
        )
        .unwrap();
    running.run_only(Some(0), 1_000).await?;
    assert!(running.returned(0, |e| *e == Event::TimedOut { request: id }));

    let seen = capture.seen();
    let (at, span) = seen.request_span(id.as_raw()).expect("no request span");
    assert!(span.closed, "a timed out request kept its span open");
    let warned: Vec<_> = seen.events_saying("request timed out").collect();
    assert_eq!(warned.len(), 1);
    assert_eq!((warned[0].span, warned[0].level), (Some(at), Level::WARN));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_request_is_a_child_of_the_callers_span_or_else_of_its_node_span() -> TestResult {
    let (capture, _guard) = Capture::install();
    let plan = Plan::new(2, QUIET_PROTO)?;
    let mut running = Running::default();
    running.start(plan.plain(0, Vec::new())?);
    let caller = tracing::info_span!("caller");
    let under_caller = caller
        .in_scope(|| running.nodes[0].request(plan.ids[1], None, vec![1], Duration::from_secs(9)))
        .unwrap();
    let alone = running.nodes[0]
        .request(plan.ids[1], None, vec![2], Duration::from_secs(9))
        .unwrap();

    let seen = capture.seen();
    let (_, span) = seen.request_span(under_caller.as_raw()).unwrap();
    let parent = &seen.spans[span.parent.expect("a request span without a parent")];
    assert_eq!(parent.name, "caller");
    let (_, span) = seen.request_span(alone.as_raw()).unwrap();
    let parent = &seen.spans[span.parent.expect("a request span without a parent")];
    assert_eq!(parent.name, "node");
    assert_eq!(parent.field("node"), Some(plan.ids[0].to_string().as_str()));
    assert_eq!(parent.field("run"), Some("1"));
    Ok(())
}

/// Four nodes in a line, 0 - 1 - 2 - 3. Node 0 sends with a ttl of 16 and the
/// others with a ttl of 2, so that node 1 drops what node 3 sends, after node 2
/// relayed it.
async fn four_in_a_line() -> TestResult<(Plan, Running)> {
    let plan = Plan::new(4, MESH_PROTO)?;
    let running = linked_with(&plan, &[(0, 1), (1, 2), (2, 3)], |i| Config {
        default_ttl: if i == 0 { 16 } else { 2 },
        ..MESH_PROTO
    })
    .await?;
    Ok((plan, running))
}

/// Node 3 of [`four_in_a_line`] asks node 0, which its request never reaches, until
/// the request times out after one copy sent again. Returns its id and the capture.
async fn asked_beyond_its_ttl(
    capture: &Capture,
) -> TestResult<(Vec<String>, model::RequestId, Seen)> {
    let (plan, mut running) = four_in_a_line().await?;
    let far = *plan.ids.first().ok_or("no node 0")?;
    let id = running.nodes.get_mut(3).ok_or("no node 3")?.request(
        far,
        None,
        b"far".to_vec(),
        Duration::from_millis(1_500),
    )?;
    let ended = |r: &Running| r.returned(3, |e| *e == Event::TimedOut { request: id });
    assert!(running.until(3_000, ended).await?);
    let ids = plan.ids.iter().map(ToString::to_string).collect();
    Ok((ids, id, capture.seen()))
}

#[tokio::test(start_paused = true)]
async fn a_request_is_followed_through_its_relays_by_its_src_and_request() -> TestResult {
    let (capture, _guard) = Capture::install();
    let (ids, id, seen) = asked_beyond_its_ttl(&capture).await?;
    let (_, span) = seen.request_span(id.as_raw()).expect("no request span");
    let (src, request) = (span.field("src"), span.field("request"));
    assert_eq!(src, Some(ids[3].as_str()));
    let about = |message| -> Vec<_> {
        seen.events_saying(message)
            .filter(|e| e.field("src") == src && e.field("request") == request)
            .collect()
    };
    let relayed = about("message relayed");
    let dropped = about("message dropped");
    assert_eq!(relayed.len(), 2, "the first copy and the one sent again");
    assert_eq!(dropped.len(), relayed.len());
    for event in relayed {
        assert_eq!(event.level, Level::DEBUG);
        assert_eq!(seen.node_of(event.span), Some(ids[2].as_str()));
        assert_eq!(
            [event.field("dst"), event.field("class")],
            [Some(ids[0].as_str()), Some("request")]
        );
        assert!(event.field("link").is_some(), "{event:?}");
    }
    for event in dropped {
        assert_eq!(event.level, Level::WARN);
        assert_eq!(seen.node_of(event.span), Some(ids[1].as_str()));
        assert_eq!(
            [
                event.field("dst"),
                event.field("class"),
                event.field("reason")
            ],
            [Some(ids[0].as_str()), Some("request"), Some("no-ttl")]
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_request_sent_again_debugs_inside_its_span_and_its_timeout_warns_once_with_why()
-> TestResult {
    let (capture, _guard) = Capture::install();
    let (_, id, seen) = asked_beyond_its_ttl(&capture).await?;
    let (at, span) = seen.request_span(id.as_raw()).expect("no request span");
    assert!(span.closed);
    let again: Vec<_> = seen.events_saying("request sent again").collect();
    assert_eq!(again.len(), 1);
    assert_eq!((again[0].span, again[0].level), (Some(at), Level::DEBUG));
    assert!(again[0].field("link").is_some());
    let warned: Vec<_> = seen
        .events
        .iter()
        .filter(|e| e.level == Level::WARN && e.span == Some(at))
        .collect();
    assert_eq!(warned.len(), 1, "{warned:?}");
    assert_eq!(
        (warned[0].message(), warned[0].field("reason")),
        ("request timed out", Some("deadline"))
    );
    assert_eq!(seen.events_saying("request timed out").count(), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_response_relayed_or_dropped_names_the_src_of_its_request_not_the_responder() -> TestResult
{
    let (capture, _guard) = Capture::install();
    let (plan, mut running) = four_in_a_line().await?;
    let ids: Vec<String> = plan.ids.iter().map(ToString::to_string).collect();
    let id = running.nodes[0]
        .request(
            plan.ids[3],
            None,
            b"near".to_vec(),
            Duration::from_millis(900),
        )
        .unwrap();
    assert!(
        running
            .until(500, |r| request_token(r, 3).is_some())
            .await?
    );
    let token = request_token(&running, 3).unwrap();
    running.nodes[3].respond(token, b"back".to_vec()).unwrap();
    running.run(200).await?;

    let seen = capture.seen();
    let request = id.as_raw().to_string();
    let responses = |message| -> Vec<_> {
        seen.events_saying(message)
            .filter(|e| e.field("class") == Some("response"))
            .collect()
    };
    let relayed = responses("message relayed");
    let dropped = responses("message dropped");
    assert_eq!((relayed.len(), dropped.len()), (1, 1));
    assert_eq!(seen.node_of(relayed[0].span), Some(ids[2].as_str()));
    assert_eq!(seen.node_of(dropped[0].span), Some(ids[1].as_str()));
    assert_eq!(dropped[0].level, Level::WARN);
    assert_eq!(dropped[0].field("reason"), Some("no-ttl"));
    for event in relayed.iter().chain(&dropped) {
        assert_eq!(
            [
                event.field("src"),
                event.field("dst"),
                event.field("request")
            ],
            [
                Some(ids[0].as_str()),
                Some(ids[3].as_str()),
                Some(request.as_str())
            ],
            "{event:?}"
        );
    }
    let forward: Vec<_> = seen
        .events_saying("message relayed")
        .filter(|e| e.field("class") == Some("request"))
        .map(|e| (seen.node_of(e.span), e.field("src"), e.field("request")))
        .collect();
    assert_eq!(
        forward,
        vec![
            (
                Some(ids[1].as_str()),
                Some(ids[0].as_str()),
                Some(request.as_str())
            ),
            (
                Some(ids[2].as_str()),
                Some(ids[0].as_str()),
                Some(request.as_str())
            ),
        ]
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_request_ended_to_make_room_warns_once_with_the_reason_make_room() -> TestResult {
    let (capture, _guard) = Capture::install();
    let plan = Plan::new(2, QUIET_PROTO)?;
    let mut running = Running::default();
    running.start(plan.plain(0, Vec::new())?);
    let mut first = None;
    for i in 0..=MAX_PENDING_REQUESTS {
        let deadline = Duration::from_mins(1) + Duration::from_millis(u64::try_from(i)?);
        let id = running.nodes[0]
            .request(plan.ids[1], None, vec![1], deadline)
            .unwrap();
        first.get_or_insert(id);
    }
    let first = first.ok_or("no request")?;
    running.run_only(Some(0), 100).await?;
    assert!(running.returned(0, |e| *e == Event::TimedOut { request: first }));

    let seen = capture.seen();
    let (at, span) = seen.request_span(first.as_raw()).expect("no request span");
    assert!(span.closed);
    let warned: Vec<_> = seen.events_saying("request timed out").collect();
    assert_eq!(warned.len(), 1);
    assert_eq!(
        (warned[0].span, warned[0].level, warned[0].field("reason")),
        (Some(at), Level::WARN, Some("make-room"))
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_frame_that_does_not_decode_warns_inside_the_span_of_its_link() -> TestResult {
    let (capture, _guard) = Capture::install();
    let plan = Plan::new(2, QUIET_PROTO)?;
    let mut running = Running::default();
    running.start(plan.plain(0, Vec::new())?);
    let impostor = plan.transport(1)?;
    let mut link = impostor.connect(&0).await?;
    running.run(100).await?;
    link.sender.send(vec![0xff, 0x00]).await?;
    running.run(100).await?;

    let seen = capture.seen();
    let (at, _) = link_span(&seen, plan.ids[0], plan.ids[1], 0).expect("no link span");
    let dropped: Vec<_> = seen.events_saying("frame dropped").collect();
    assert_eq!(dropped.len(), 1);
    assert_eq!(
        (
            dropped[0].span,
            dropped[0].level,
            dropped[0].field("reason")
        ),
        (Some(at), Level::WARN, Some("malformed"))
    );
    assert_eq!(
        running
            .status(0)
            .ok_or("no node")?
            .counters
            .frames_malformed,
        1
    );
    Ok(())
}

/// The link span of node `of` toward `peer` that opened `nth`, counting from 0.
fn link_span(seen: &Seen, of: NodeId, peer: NodeId, nth: usize) -> Option<(usize, &SpanSeen)> {
    let (of, peer) = (of.to_string(), peer.to_string());
    seen.spans_named("link")
        .filter(|(at, span)| {
            span.field("peer") == Some(peer.as_str())
                && seen.node_of(Some(*at)) == Some(of.as_str())
        })
        .nth(nth)
}

#[tokio::test(start_paused = true)]
async fn a_link_that_is_cut_closes_its_span_with_the_reason_closed() -> TestResult {
    let (capture, _guard) = Capture::install();
    let plan = Plan::new(2, MESH_PROTO)?;
    let ids = plan.ids.clone();
    let mut running = linked(&plan, &[(0, 1)]).await?;

    let seen = capture.seen();
    let (dialed, span) = link_span(&seen, ids[0], ids[1], 0).expect("no link span on 0");
    assert_eq!(
        (span.field("source"), span.field("link"), span.closed),
        (Some("static"), Some("0"), false)
    );
    let (accepted, span) = link_span(&seen, ids[1], ids[0], 0).expect("no link span on 1");
    assert_eq!(span.field("source"), Some("accepted"));
    for at in [dialed, accepted] {
        let up: Vec<_> = seen
            .events_saying("link up")
            .filter(|e| e.span == Some(at))
            .collect();
        assert_eq!(up.len(), 1);
        assert_eq!(up[0].level, Level::INFO);
    }

    cut(&plan.net, 0, 1)?;
    assert!(
        running
            .until(2_000, |r| r
                .status(0)
                .is_some_and(|s| !s.adjacent.contains(&ids[1])))
            .await?
    );
    let seen = capture.seen();
    for at in [dialed, accepted] {
        let span = &seen.spans[at];
        assert!(span.closed, "{span:?}");
        assert_eq!(span.field("reason"), Some("closed"));
        let down: Vec<_> = seen
            .events_saying("link down")
            .filter(|e| e.span == Some(at))
            .collect();
        assert_eq!(down.len(), 1);
        assert_eq!(
            (down[0].level, down[0].field("reason")),
            (Level::INFO, Some("closed"))
        );
    }
    Ok(())
}

/// A lane whose send fails ends its link once: one "link down" at the sender, with
/// the failure as its reason, and the link's other lane and its reader stop with it,
/// so the peer sees the link closed at once, not at its dead interval.
#[tokio::test(start_paused = true)]
async fn a_lane_whose_send_fails_ends_its_link_once_and_the_peer_sees_it_closed() -> TestResult {
    let (capture, _guard) = Capture::install();
    let plan = Plan::new(2, MESH_PROTO)?;
    let ids = plan.ids.clone();
    let mut running = linked(&plan, &[(0, 1)]).await?;
    fail_dialed_sends_over(&plan.net, 0, 1_024)?;
    running.nodes[0]
        .notify(ids[1], None, vec![7; 4_096])
        .unwrap();
    running.run(20).await?;
    for (i, peer) in [(0, ids[1]), (1, ids[0])] {
        let status = running.status(i).ok_or("no node")?;
        assert!(
            !status.adjacent.contains(&peer),
            "node {i} kept the link 20 ms on, with a dead interval of 400 ms"
        );
    }
    let seen = capture.seen();
    for (of, peer, reason) in [(ids[0], ids[1], "transport"), (ids[1], ids[0], "closed")] {
        let (at, span) = link_span(&seen, of, peer, 0).ok_or("no link span")?;
        assert!(span.closed, "{span:?}");
        assert_eq!(span.field("reason"), Some(reason), "{span:?}");
        let down: Vec<_> = seen
            .events_saying("link down")
            .filter(|e| e.span == Some(at))
            .collect();
        assert_eq!(down.len(), 1, "{down:?}");
    }
    Ok(())
}

/// A link that ends stops the loops of all its lanes, one stalled in the middle of a
/// send among them: when node 0 ends its link behind a stall because the messages for
/// node 1 passed their limit, node 1 sees the link closed at once, not at its dead
/// interval.
#[tokio::test(start_paused = true)]
async fn a_link_ended_behind_a_stalled_lane_is_closed_at_once_for_the_peer() -> TestResult {
    let (capture, _guard) = Capture::install();
    let plan = Plan::new(
        2,
        Config {
            link_message_bytes: 4 * data_len(Class::Notification, 1),
            ..MESH_PROTO
        },
    )?;
    let ids = plan.ids.clone();
    let mut running = linked(&plan, &[(0, 1)]).await?;
    stall_dialed_links_of(&plan.net, 0)?;
    for _ in 0..8 {
        drop(running.nodes[0].notify(ids[1], None, b"x".to_vec()));
    }
    assert_eq!(
        running.status(0).ok_or("no node")?.links_ended_full_queue,
        1
    );
    running.run(20).await?;
    let status = running.status(1).ok_or("no node")?;
    assert!(
        !status.adjacent.contains(&ids[0]),
        "node 1 kept the link 20 ms on, with a dead interval of 400 ms"
    );
    let seen = capture.seen();
    let (_, span) = link_span(&seen, ids[1], ids[0], 0).ok_or("no link span on 1")?;
    assert_eq!(span.field("reason"), Some("closed"), "{span:?}");
    Ok(())
}

/// The length of a Data frame of `class` with `payload` bytes and no channel.
fn data_len(class: Class, payload: usize) -> usize {
    Data {
        src: NodeId::from_raw(0),
        dst: NodeId::from_raw(0),
        ttl: 0,
        class,
        channel: None,
        payload: Payload::new(vec![0; payload]).unwrap_or_default(),
    }
    .encoded_len()
}

/// The length of a publish of one byte on `topic`.
fn publish_len(topic: &[u8]) -> TestResult<usize> {
    Ok(Publish {
        ttl: 0,
        body: PublishBody {
            origin: NodeId::from_raw(0),
            seq: 0,
            topic: Topic::new(topic.to_vec())?,
            payload: Payload::new(vec![0]).unwrap_or_default(),
        },
        signature: Signature::from_bytes([0; 64]),
    }
    .encoded_len())
}

/// S7: the messages waiting for a peer behind a stalled link pass their limit in
/// bytes, which is what `full-queue` names now.
#[tokio::test(start_paused = true)]
async fn a_link_ended_at_a_full_writer_queue_warns_and_closes_with_full_queue() -> TestResult {
    let (capture, _guard) = Capture::install();
    let plan = Plan::new(
        2,
        Config {
            link_message_bytes: 4 * data_len(Class::Notification, 1),
            ..MESH_PROTO
        },
    )?;
    let ids = plan.ids.clone();
    let mut running = linked(&plan, &[(0, 1)]).await?;
    stall_dialed_links_of(&plan.net, 0)?;
    for _ in 0..8 {
        drop(running.nodes[0].notify(ids[1], None, b"x".to_vec()));
    }
    assert_eq!(running.status(0).unwrap().links_ended_full_queue, 1);

    let seen = capture.seen();
    let (at, span) = link_span(&seen, ids[0], ids[1], 0).unwrap();
    assert!(span.closed);
    assert_eq!(span.field("reason"), Some("full-queue"));
    let down: Vec<_> = seen
        .events_saying("link down")
        .filter(|e| e.span == Some(at))
        .collect();
    assert_eq!(down.len(), 1);
    assert_eq!(
        (down[0].level, down[0].field("reason")),
        (Level::WARN, Some("full-queue"))
    );
    Ok(())
}

/// Two linked nodes of `plan`, node 1 subscribed to every topic and known to do so
/// at node 0, and node 0's link stalled: its writer takes one frame and never sends
/// it.
async fn stalled_toward_a_subscriber(plan: &Plan) -> TestResult<Running> {
    let mut running = linked(plan, &[(0, 1)]).await?;
    running
        .nodes
        .get_mut(1)
        .ok_or("no node 1")?
        .subscribe("**".parse::<Pattern>()?)?;
    running.run(1_000).await?;
    stall_dialed_links_of(&plan.net, 0)?;
    Ok(running)
}

/// S6: a publish replaced, while it waited for a peer, by a newer one of its
/// topic is the protocol working on a thin link, one DEBUG in the span of the node
/// that names it and the peer, and no WARN.
#[tokio::test(start_paused = true)]
async fn a_publish_replaced_while_it_waited_for_a_peer_debugs_naming_the_peer_and_does_not_warn()
-> TestResult {
    let (capture, _guard) = Capture::install();
    let plan = Plan::new(2, MESH_PROTO)?;
    let ids = plan.ids.clone();
    let mut running = stalled_toward_a_subscriber(&plan).await?;
    for _ in 0..8 {
        running.nodes[0]
            .publish(Topic::new(b"one".to_vec())?, b"x".to_vec())
            .unwrap();
    }
    let dropped = running.status(0).ok_or("no node")?.publishes_dropped;
    assert!(dropped > 0, "no publish was replaced");

    let seen = capture.seen();
    let events: Vec<_> = seen.events_saying("publish dropped").collect();
    assert_eq!(u64::try_from(events.len())?, dropped);
    let (me, origin, peer) = (ids[0].to_string(), ids[0].to_string(), ids[1].to_string());
    for event in &events {
        assert_eq!(
            (
                event.level,
                seen.node_of(event.span),
                seen.ancestor_named(event.span, "link"),
                event.field("peer"),
                event.field("origin"),
                event.field("reason")
            ),
            (
                Level::DEBUG,
                Some(me.as_str()),
                None,
                Some(peer.as_str()),
                Some(origin.as_str()),
                Some("replaced")
            ),
            "{event:?}"
        );
        assert!(event.field("seq").is_some(), "{event:?}");
    }
    let warned: Vec<_> = seen
        .events
        .iter()
        .filter(|e| e.level == Level::WARN)
        .collect();
    assert_eq!(warned.len(), 0, "{warned:?}");
    Ok(())
}

/// S8: the publish dropped because the publishes waiting
/// for a peer passed their limit in bytes is lost with nothing newer standing for it,
/// one WARN with the reason `full-queue` in the span of the node that names it and the
/// peer.
#[tokio::test(start_paused = true)]
async fn a_publish_dropped_at_the_byte_limit_for_a_peer_warns_with_full_queue() -> TestResult {
    let (capture, _guard) = Capture::install();
    let len = publish_len(b"tp0")?;
    let plan = Plan::new(
        2,
        Config {
            link_publish_bytes: 3 * len + len / 2,
            ..MESH_PROTO
        },
    )?;
    let ids = plan.ids.clone();
    let mut running = stalled_toward_a_subscriber(&plan).await?;
    for i in 0..8 {
        running.nodes[0]
            .publish(Topic::new(format!("tp{i}").into_bytes())?, b"x".to_vec())
            .unwrap();
    }
    let status = running.status(0).ok_or("no node")?;
    assert!(status.adjacent.contains(&ids[1]), "the link ended");
    assert!(status.publishes_dropped > 0, "{status:?}");

    let seen = capture.seen();
    let warned: Vec<_> = seen
        .events_saying("publish dropped")
        .filter(|e| e.level == Level::WARN)
        .collect();
    assert_eq!(u64::try_from(warned.len())?, status.publishes_dropped);
    let (me, origin, peer) = (ids[0].to_string(), ids[0].to_string(), ids[1].to_string());
    for event in &warned {
        assert_eq!(
            (
                seen.node_of(event.span),
                seen.ancestor_named(event.span, "link"),
                event.field("peer"),
                event.field("origin"),
                event.field("reason")
            ),
            (
                Some(me.as_str()),
                None,
                Some(peer.as_str()),
                Some(origin.as_str()),
                Some("full-queue")
            ),
            "{event:?}"
        );
        assert!(event.field("seq").is_some(), "{event:?}");
    }
    Ok(())
}

/// S14: when the only link to a peer ends, what the queue of the peer still held is one
/// WARN that counts the frames and the messages among them, and the frame its writer
/// had taken and not sent is one WARN of the runtime, both in the span of the link.
#[tokio::test(start_paused = true)]
async fn frames_unsent_when_a_link_ends_warn_inside_its_span_with_how_many() -> TestResult {
    let (capture, _guard) = Capture::install();
    let plan = Plan::new(2, MESH_PROTO)?;
    let ids = plan.ids.clone();
    let mut running = linked(&plan, &[(0, 1)]).await?;
    stall_dialed_links_of(&plan.net, 0)?;
    for _ in 0..3 {
        running.nodes[0]
            .notify(ids[1], None, b"n".to_vec())
            .unwrap();
    }
    running.run_only(Some(0), 50).await?;
    cut(&plan.net, 0, 1)?;
    running.run_only(Some(0), 100).await?;
    let status = running.status(0).ok_or("no node")?;
    assert!(!status.adjacent.contains(&ids[1]), "the link did not end");

    let seen = capture.seen();
    let (link, span) = link_span(&seen, ids[0], ids[1], 0).ok_or("no link span")?;
    assert!(span.closed);
    let unsent: Vec<_> = seen
        .events_saying("frames unsent at link end")
        .filter(|e| e.span == Some(link))
        .collect();
    assert_eq!(unsent.len(), 1, "{unsent:?}");
    let field = |name: &str| -> TestResult<u64> {
        Ok(unsent[0].field(name).ok_or("no such field")?.parse()?)
    };
    assert_eq!(unsent[0].level, Level::WARN);
    let notifications = field("notifications")?;
    assert!((2..=3).contains(&notifications), "{unsent:?}");
    assert_eq!((field("requests")?, field("responses")?), (0, 0));
    assert!(field("frames")? >= notifications);
    let handed: Vec<_> = seen
        .events_saying("frames handed to the link unsent at link end")
        .collect();
    assert_eq!(handed.len(), 1, "{handed:?}");
    assert_eq!(
        (handed[0].level, handed[0].span, handed[0].field("frames")),
        (Level::WARN, Some(link), Some("1"))
    );
    assert_eq!(
        status.frames_unsent_at_link_end,
        field("frames")? + 1,
        "{status:?}"
    );
    Ok(())
}

/// Giving up a request: an abandoned request closes its span
/// at the call, with one DEBUG inside it and the copy it left unsent named there, and
/// never warns that it timed out.
#[tokio::test(start_paused = true)]
async fn an_abandoned_request_closes_its_span_without_a_timeout() -> TestResult {
    let (capture, _guard) = Capture::install();
    let plan = Plan::new(2, MESH_PROTO)?;
    let ids = plan.ids.clone();
    let mut running = linked(&plan, &[(0, 1)]).await?;
    stall_dialed_links_of(&plan.net, 0)?;
    running.nodes[0]
        .notify(ids[1], None, b"n".to_vec())
        .unwrap();
    let id = running.nodes[0]
        .request(ids[1], None, b"q".to_vec(), Duration::from_millis(300))
        .unwrap();
    running.nodes[0].abandon(id);

    let seen = capture.seen();
    let (at, span) = seen.request_span(id.as_raw()).ok_or("no request span")?;
    assert!(span.closed, "an abandoned request kept its span open");
    let abandoned: Vec<_> = seen.events_saying("request abandoned").collect();
    assert_eq!(abandoned.len(), 1);
    assert_eq!(
        (abandoned[0].span, abandoned[0].level),
        (Some(at), Level::DEBUG)
    );
    let copies: Vec<_> = seen.events_saying("request copy dropped").collect();
    assert_eq!(copies.len(), 1, "{copies:?}");
    assert_eq!(
        (copies[0].span, copies[0].level, copies[0].field("reason")),
        (Some(at), Level::DEBUG, Some("ended"))
    );

    running.nodes[0].abandon(id);
    running.run(1_000).await?;
    assert!(
        !running.returned(0, |e| matches!(
            e,
            Event::TimedOut { request } | Event::Answered { request, .. } if *request == id
        )),
        "an abandoned request ended"
    );
    let seen = capture.seen();
    assert_eq!(seen.events_saying("request timed out").count(), 0);
    assert_eq!(seen.events_saying("request abandoned").count(), 1);
    let warned: Vec<_> = seen
        .events
        .iter()
        .filter(|e| e.span == Some(at) && matches!(e.level, Level::WARN | Level::ERROR))
        .collect();
    assert_eq!(warned.len(), 0, "{warned:?}");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_link_refused_at_the_neighbour_limit_warns_and_the_refused_end_closes() -> TestResult {
    let (capture, _guard) = Capture::install();
    let plan = Plan::new(3, MESH_PROTO)?;
    let ids = plan.ids.clone();
    let mut running = Running::default();
    running.start(plan.limited(0, 1)?);
    running.start(plan.plain(1, vec![0])?);
    assert!(
        running
            .until(2_000, |r| r
                .status(0)
                .is_some_and(|s| s.adjacent == vec![ids[1]]))
            .await?
    );
    running.start(plan.plain(2, vec![0])?);
    assert!(
        running
            .until(2_000, |r| r.status(0).is_some_and(|s| s.links_refused > 0))
            .await?
    );

    let seen = capture.seen();
    let refused: Vec<_> = seen.events_saying("link refused").collect();
    assert!(!refused.is_empty());
    let first = refused[0];
    assert_eq!(first.level, Level::WARN);
    assert_eq!(first.field("reason"), Some("neighbour-limit"));
    assert_eq!(first.field("peer"), Some(ids[2].to_string().as_str()));
    assert_eq!(first.field("source"), Some("accepted"));
    assert_eq!(seen.node_of(first.span), Some(ids[0].to_string().as_str()));
    assert!(
        link_span(&seen, ids[0], ids[2], 0).is_none(),
        "a refused link was given a link span"
    );
    let (_, refused_end) = link_span(&seen, ids[2], ids[0], 0).unwrap();
    assert!(refused_end.closed);
    assert_eq!(refused_end.field("reason"), Some("closed"));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_dial_that_fails_warns_with_the_reason_inside_its_dial_span() -> TestResult {
    let (capture, _guard) = Capture::install();
    let plan = Plan::new(1, MESH_PROTO)?;
    let mut running = Running::default();
    running.start(plan.plain(0, vec![5])?);
    running.run(500).await?;

    let seen = capture.seen();
    let failed: Vec<_> = seen.events_saying("dial failed").collect();
    assert!(failed.len() >= 2, "the dial was not retried: {failed:?}");
    for event in failed {
        assert_eq!(event.level, Level::WARN);
        assert_eq!(event.field("reason"), Some("transport"));
        let dial = &seen.spans[event.span.expect("a failed dial outside any span")];
        assert_eq!((dial.name, dial.field("source")), ("dial", Some("static")));
        assert!(dial.closed, "a failed dial kept its span open");
        assert_eq!(
            seen.node_of(event.span),
            Some(plan.ids[0].to_string().as_str())
        );
    }
    Ok(())
}

const CHANNEL: ChannelId = ChannelId::from_bytes([7; 16]);
const UNOPENED: ChannelId = ChannelId::from_bytes([8; 16]);

#[tokio::test(start_paused = true)]
async fn every_span_and_event_is_inside_the_node_span_of_the_node_that_emitted_it() -> TestResult {
    let (capture, _guard) = Capture::install();
    let plan = Plan::new(2, MESH_PROTO)?;
    let ids = plan.ids.clone();
    let mut running = Running::default();
    running.start(plan.plain(0, vec![1, 9])?);
    running.start(plan.plain(1, Vec::new())?);
    assert!(
        running
            .until(3_000, |r| r
                .status(0)
                .is_some_and(|s| s.reachable.contains(&ids[1])))
            .await?
    );
    running.nodes[1]
        .subscribe("**".parse::<Pattern>()?)
        .unwrap();
    running.run(1_000).await?;
    running.nodes[0]
        .publish(Topic::new(b"news".to_vec())?, b"p".to_vec())
        .unwrap();
    let id = running.nodes[0]
        .request(ids[1], None, b"q".to_vec(), Duration::from_secs(5))
        .unwrap();
    running.nodes[1]
        .notify(ids[0], None, b"n".to_vec())
        .unwrap();
    assert!(
        running
            .until(5_000, |r| request_token(r, 1).is_some())
            .await?
    );
    let token = request_token(&running, 1).unwrap();
    running.nodes[1].respond(token, b"a".to_vec()).unwrap();
    assert!(
        running
            .until(5_000, |r| r.returned(0, answered(id)))
            .await?
    );
    cut(&plan.net, 0, 1)?;
    running.run(2_000).await?;

    assert_each_inside_the_node_that_emitted_it(
        &capture.seen(),
        &ids[0].to_string(),
        &ids[1].to_string(),
    );
    Ok(())
}

/// Asserts that of the two nodes `zero` and `one`, each span and event names the
/// target `messaging_runtime` and is inside the `node` span of the node that emitted
/// it, and that each kind of event was seen.
fn assert_each_inside_the_node_that_emitted_it(seen: &Seen, zero: &str, one: &str) {
    assert_eq!(seen.targets(), BTreeSet::from(["messaging_runtime"]));
    let nodes: Vec<_> = seen
        .spans_named("node")
        .map(|(_, span)| (span.field("node"), span.field("run")))
        .collect();
    assert_eq!(nodes, vec![(Some(zero), Some("1")), (Some(one), Some("2"))]);
    for (at, span) in seen.spans.iter().enumerate() {
        if span.name == "node" {
            continue;
        }
        let node = seen.node_of(Some(at));
        assert!(node.is_some(), "a span outside every node span: {span:?}");
        match span.name {
            "request" => assert_eq!(node, span.field("src"), "{span:?}"),
            "link" => {
                assert!(
                    node.is_some_and(|n| Some(n) != span.field("peer")),
                    "{span:?}"
                );
            }
            _ => {}
        }
    }
    for event in &seen.events {
        let node = seen.node_of(event.span);
        assert!(
            node.is_some(),
            "an event outside every node span: {event:?}"
        );
        match event.message() {
            "request received" | "notification received" => {
                assert!(
                    node.is_some_and(|n| Some(n) != event.field("src")),
                    "{event:?}"
                );
            }
            "publish sent" => assert_eq!(node, event.field("origin"), "{event:?}"),
            "publish handed over" | "response sent" => {
                assert_eq!(node, Some(one), "{event:?}");
            }
            "dial failed" => assert_eq!(node, Some(zero), "{event:?}"),
            _ => {}
        }
    }
    for message in [
        "request made",
        "request received",
        "response sent",
        "request answered",
        "notification sent",
        "notification received",
        "publish sent",
        "publish handed over",
        "pattern subscribed",
        "link up",
        "link down",
        "dial failed",
        "node reachable",
        "frame queued",
        "frame received",
    ] {
        assert!(
            seen.events_saying(message).next().is_some(),
            "nothing said {message:?}"
        );
    }
    assert!(seen.spans_named("turn").next().is_some());
}

#[tokio::test(start_paused = true)]
async fn no_payload_reaches_a_field_or_a_message() -> TestResult {
    let (capture, _guard) = Capture::install();
    let mark: &[u8] = b"mark-8d1f6c";
    let plan = Plan::new(3, MESH_PROTO)?;
    let ids = plan.ids.clone();
    let mut running = linked(&plan, &[(0, 1), (1, 2)]).await?;
    running.nodes[2]
        .subscribe("**".parse::<Pattern>()?)
        .unwrap();
    running.nodes[0].open_channel(ids[2], CHANNEL).unwrap();
    running.nodes[2].open_channel(ids[0], CHANNEL).unwrap();
    running.nodes[0].open_channel(ids[2], UNOPENED).unwrap();
    running.run(1_000).await?;

    running.nodes[0]
        .publish(Topic::new(b"news".to_vec())?, mark.to_vec())
        .unwrap();
    running.nodes[0]
        .notify(ids[2], None, mark.to_vec())
        .unwrap();
    running.nodes[0]
        .notify(ids[2], Some(CHANNEL), mark.to_vec())
        .unwrap();
    running.nodes[0]
        .notify(ids[2], Some(UNOPENED), mark.to_vec())
        .unwrap();
    let without_channel = running.nodes[0]
        .request(ids[2], None, mark.to_vec(), Duration::from_secs(5))
        .unwrap();
    let on_channel = running.nodes[0]
        .request(ids[2], Some(CHANNEL), mark.to_vec(), Duration::from_secs(5))
        .unwrap();
    let both_asked = |r: &Running| {
        r.events.get(2).is_some_and(|e| {
            e.iter()
                .filter(|e| matches!(e, Event::Request { .. }))
                .count()
                == 2
        })
    };
    assert!(running.until(5_000, both_asked).await?);
    let tokens: Vec<_> = running.events[2]
        .iter()
        .filter_map(|event| match event {
            Event::Request { token, .. } => Some(*token),
            _ => None,
        })
        .collect();
    for token in tokens {
        running.nodes[2].respond(token, mark.to_vec()).unwrap();
    }
    assert!(
        running
            .until(5_000, |r| r.returned(0, answered(without_channel))
                && r.returned(0, answered(on_channel)))
            .await?
    );
    let delivered = |r: &Running| {
        r.events.get(2).is_some_and(|events| {
            events
                .iter()
                .filter(|e| matches!(e, Event::Notification { .. } | Event::Published { .. }))
                .count()
                == 3
        })
    };
    assert!(running.until(5_000, delivered).await?);
    running.run(100).await?;

    let seen = capture.seen();
    assert!(
        seen.events.len() > 50,
        "too little was captured to mean anything"
    );
    assert_eq!(seen.targets(), BTreeSet::from(["messaging_runtime"]));
    let relayed = seen.events_saying("message relayed").count();
    assert!(relayed >= 6, "only {relayed} frames were said relayed");
    let dropped: Vec<_> = seen.events_saying("message dropped").collect();
    assert_eq!(dropped.len(), 1);
    assert_eq!(dropped[0].field("reason"), Some("unopened"));
    assert_holds_no_rendering_of(mark, &seen)
}

/// Asserts that no field name or value of a span or an event in `seen` holds `mark`
/// as text, as hex, or as a debug rendering of bytes.
fn assert_holds_no_rendering_of(mark: &[u8], seen: &Seen) -> TestResult {
    let hex: String = mark
        .iter()
        .flat_map(|b| [b >> 4, b & 0xf])
        .filter_map(|nibble| char::from_digit(u32::from(nibble), 16))
        .collect();
    let renderings = [
        String::from_utf8(mark.to_vec())?,
        hex.clone(),
        hex.to_uppercase(),
        format!("{mark:?}"),
        format!("{:?}", mark.to_vec()),
        format!("{:?}", mark.get(..4).unwrap_or_default())
            .trim_end_matches(']')
            .to_owned(),
    ];
    let texts = seen
        .spans
        .iter()
        .flat_map(|span| span.fields.iter())
        .chain(seen.events.iter().flat_map(|event| event.fields.iter()))
        .flat_map(|(name, value)| [name, value]);
    for text in texts {
        for rendering in &renderings {
            assert!(
                !text.contains(rendering.as_str()),
                "{text:?} holds the payload as {rendering:?}"
            );
        }
    }
    Ok(())
}

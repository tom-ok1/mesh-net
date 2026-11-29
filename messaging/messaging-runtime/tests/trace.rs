//! What the runtime emits through `tracing` (docs/adr/0024): its spans with their
//! fields and parents, and its events with their level, fields and span, captured
//! by a subscriber each test installs as its thread's default. The runtimes run over
//! an in-memory transport with tokio's clock paused.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use messaging_identity::{NodeKey, TrustedKeys};
use messaging_link::{
    Link, LinkError, LinkErrorKind, LinkReceiver, LinkSender, NoBeacon, PeerKey, Transport,
};
use messaging_proto::{Config, Discovery, DiscoveryConfig, Node, Run, Time};
use messaging_runtime::{LinkRuntime, RuntimeConfig};
use model::{ChannelId, Event, Messaging, NextEvent, NodeId, Pattern, RuntimeError, Status, Topic};
use tokio::sync::{mpsc, watch};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::DefaultGuard;
use tracing::{Event as TraceEvent, Level, Subscriber};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
use tracing_subscriber::registry::{LookupSpan, Registry};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// The place of a span in [`Seen::spans`], kept in the span's extensions: the
/// registry reuses the ids of closed spans.
#[derive(Debug, Clone, Copy)]
struct Seq(usize);

/// One span as the subscriber saw it.
#[derive(Debug, Clone)]
struct SpanSeen {
    name: &'static str,
    fields: BTreeMap<String, String>,
    parent: Option<usize>,
    closed: bool,
}

impl SpanSeen {
    fn field(&self, name: &str) -> Option<&str> {
        self.fields.get(name).map(String::as_str)
    }
}

/// One event as the subscriber saw it, in the span it was in.
#[derive(Debug, Clone)]
struct EventSeen {
    level: Level,
    fields: BTreeMap<String, String>,
    span: Option<usize>,
}

impl EventSeen {
    fn field(&self, name: &str) -> Option<&str> {
        self.fields.get(name).map(String::as_str)
    }

    fn message(&self) -> &str {
        self.field("message").unwrap_or("")
    }
}

/// Everything captured so far, spans in the order they opened.
#[derive(Debug, Clone, Default)]
struct Seen {
    spans: Vec<SpanSeen>,
    events: Vec<EventSeen>,
}

impl Seen {
    fn spans_named<'a>(&'a self, name: &'a str) -> impl Iterator<Item = (usize, &'a SpanSeen)> {
        self.spans
            .iter()
            .enumerate()
            .filter(move |(_, span)| span.name == name)
    }

    fn events_saying<'a>(&'a self, message: &'a str) -> impl Iterator<Item = &'a EventSeen> {
        self.events.iter().filter(move |e| e.message() == message)
    }

    /// The nearest span named `name` among `at` and its ancestors.
    fn ancestor_named(&self, mut at: Option<usize>, name: &str) -> Option<usize> {
        while let Some(i) = at {
            let span = self.spans.get(i)?;
            if span.name == name {
                return Some(i);
            }
            at = span.parent;
        }
        None
    }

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

#[derive(Debug, Clone, Default)]
struct Capture(Arc<Mutex<Seen>>);

impl Capture {
    /// A new capture, the subscriber of this thread until the guard drops.
    fn install() -> (Self, DefaultGuard) {
        let capture = Self::default();
        let guard = tracing::subscriber::set_default(Registry::default().with(capture.clone()));
        (capture, guard)
    }

    fn seen(&self) -> Seen {
        self.0.lock().map(|seen| seen.clone()).unwrap_or_default()
    }
}

struct Fields<'a>(&'a mut BTreeMap<String, String>);

impl Visit for Fields<'_> {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }
}

impl<S> Layer<S> for Capture
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        let parent = span
            .parent()
            .and_then(|p| p.extensions().get::<Seq>().map(|seq| seq.0));
        let mut fields = BTreeMap::new();
        attrs.record(&mut Fields(&mut fields));
        let Ok(mut seen) = self.0.lock() else {
            return;
        };
        let seq = Seq(seen.spans.len());
        seen.spans.push(SpanSeen {
            name: attrs.metadata().name(),
            fields,
            parent,
            closed: false,
        });
        drop(seen);
        span.extensions_mut().insert(seq);
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        let Some(Seq(at)) = ctx
            .span(id)
            .and_then(|span| span.extensions().get::<Seq>().copied())
        else {
            return;
        };
        if let Ok(mut seen) = self.0.lock()
            && let Some(span) = seen.spans.get_mut(at)
        {
            values.record(&mut Fields(&mut span.fields));
        }
    }

    fn on_event(&self, event: &TraceEvent<'_>, ctx: Context<'_, S>) {
        let span = ctx
            .event_span(event)
            .and_then(|span| span.extensions().get::<Seq>().map(|seq| seq.0));
        let mut fields = BTreeMap::new();
        event.record(&mut Fields(&mut fields));
        if let Ok(mut seen) = self.0.lock() {
            seen.events.push(EventSeen {
                level: *event.metadata().level(),
                fields,
                span,
            });
        }
    }

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        let Some(Seq(at)) = ctx
            .span(&id)
            .and_then(|span| span.extensions().get::<Seq>().copied())
        else {
            return;
        };
        if let Ok(mut seen) = self.0.lock()
            && let Some(span) = seen.spans.get_mut(at)
        {
            span.closed = true;
        }
    }
}

struct MemSender {
    tx: mpsc::UnboundedSender<Vec<u8>>,
    cut: watch::Receiver<bool>,
    stalled: Arc<AtomicBool>,
}

struct MemReceiver {
    rx: mpsc::UnboundedReceiver<Vec<u8>>,
    cut: watch::Receiver<bool>,
}

impl LinkSender for MemSender {
    async fn send(&mut self, message: Vec<u8>) -> Result<(), LinkError> {
        if *self.cut.borrow() {
            return Err(LinkError::new(LinkErrorKind::Closed));
        }
        if self.stalled.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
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
        let mut net = self.net.lock().map_err(|_| transport())?;
        let remote = Link {
            peer: me,
            sender: MemSender {
                tx: to_me,
                cut: cut.clone(),
                stalled: Arc::new(AtomicBool::new(false)),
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
        Ok(Link {
            peer,
            sender: MemSender {
                tx: to_peer,
                cut: cut.clone(),
                stalled,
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

const MESH_PROTO: Config = Config {
    hello_interval_ms: 100,
    dead_interval_ms: 400,
    lsa_refresh_ms: 2_000,
    lsa_lifetime_ms: 6_000,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 200,
    default_ttl: 16,
};

const QUIET_PROTO: Config = Config {
    hello_interval_ms: 20_000,
    dead_interval_ms: 40_000,
    lsa_refresh_ms: 30_000,
    lsa_lifetime_ms: 60_000,
    hop_decrement_ms: 100,
    lsa_holddown_ms: 200,
    default_ttl: 16,
};

const FAST_DISCOVERY: DiscoveryConfig = DiscoveryConfig {
    announce_interval_ms: 500,
    startup_announces: 3,
    startup_interval_ms: 100,
    expiry_ms: 2_000,
    backoff_min_ms: 100,
    backoff_max_ms: 1_000,
    select_hold_ms: 200,
    max_neighbors: 10,
    stable_link_ms: 1_000,
};

/// What the nodes of one test are built from. Node `i` runs with run `i + 1`.
struct Plan {
    seeds: Vec<[u8; 32]>,
    ids: Vec<NodeId>,
    keys: Vec<PeerKey>,
    trusted: TrustedKeys,
    net: Arc<Mutex<Net>>,
    config: Config,
    writer_queue: usize,
}

impl Plan {
    fn new(n: usize, config: Config, writer_queue: usize) -> TestResult<Self> {
        let seeds: Vec<[u8; 32]> = (0..n)
            .map(|i| [u8::try_from(i + 1).unwrap_or(u8::MAX); 32])
            .collect();
        let ids: Vec<NodeId> = seeds
            .iter()
            .map(|s| NodeKey::from_seed(*s).node_id())
            .collect();
        let keys = ids
            .iter()
            .map(|id| PeerKey::from_bytes(*id.as_bytes()))
            .collect();
        let trusted = TrustedKeys::new(ids.iter().copied())?;
        Ok(Self {
            seeds,
            ids,
            keys,
            trusted,
            net: Arc::new(Mutex::new(Net::default())),
            config,
            writer_queue,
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

    fn node(&self, i: usize) -> TestResult<Node> {
        let seed = *self.seeds.get(i).ok_or("no such node")?;
        Ok(Node::new(
            NodeKey::from_seed(seed),
            self.trusted.clone(),
            self.config,
            1,
            Run::from_raw(u64::try_from(i)? + 1),
            Time::ZERO,
        )?)
    }

    fn runtime_config(&self) -> RuntimeConfig {
        RuntimeConfig {
            redial_after_ms: 200,
            writer_queue: self.writer_queue,
            ..RuntimeConfig::default()
        }
    }

    fn plain(&self, i: usize, dial: Vec<usize>) -> TestResult<LinkRuntime<MemTransport>> {
        Ok(LinkRuntime::new(
            self.node(i)?,
            self.transport(i)?,
            dial,
            self.runtime_config(),
        ))
    }

    /// Node `i` with discovery and no beacon, so that it refuses links beyond
    /// `max_neighbors`.
    fn limited(
        &self,
        i: usize,
        max_neighbors: usize,
    ) -> TestResult<LinkRuntime<MemTransport, NoBeacon<usize>>> {
        let seed = *self.seeds.get(i).ok_or("no such node")?;
        let discovery = Discovery::new(
            NodeKey::from_seed(seed),
            self.trusted.clone(),
            DiscoveryConfig {
                max_neighbors,
                ..FAST_DISCOVERY
            },
            1,
            u64::try_from(i)?,
            Time::ZERO,
        )?;
        Ok(LinkRuntime::with_discovery(
            self.node(i)?,
            self.transport(i)?,
            Vec::new(),
            discovery,
            NoBeacon::default(),
            self.runtime_config(),
        ))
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
    let mut running = Running::default();
    for i in 0..plan.seeds.len() {
        let dial = dials
            .iter()
            .filter(|(from, _)| *from == i)
            .map(|(_, to)| *to)
            .collect();
        running.start(plan.plain(i, dial)?);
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
    let plan = Plan::new(2, MESH_PROTO, 1_024)?;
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
    let plan = Plan::new(2, QUIET_PROTO, 1_024)?;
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
    let plan = Plan::new(2, QUIET_PROTO, 1_024)?;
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
    let plan = Plan::new(2, MESH_PROTO, 1_024)?;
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

#[tokio::test(start_paused = true)]
async fn a_link_ended_at_a_full_writer_queue_warns_and_closes_with_full_queue() -> TestResult {
    let (capture, _guard) = Capture::install();
    let plan = Plan::new(2, MESH_PROTO, 4)?;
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

#[tokio::test(start_paused = true)]
async fn a_link_refused_at_the_neighbour_limit_warns_and_the_refused_end_closes() -> TestResult {
    let (capture, _guard) = Capture::install();
    let plan = Plan::new(3, MESH_PROTO, 1_024)?;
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
    let plan = Plan::new(1, MESH_PROTO, 1_024)?;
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

#[tokio::test(start_paused = true)]
async fn every_span_and_event_is_inside_the_node_span_of_the_node_that_emitted_it() -> TestResult {
    let (capture, _guard) = Capture::install();
    let plan = Plan::new(2, MESH_PROTO, 1_024)?;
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

/// Asserts that of the two nodes `zero` and `one`, each span and event is inside
/// the `node` span of the node that emitted it, and that each kind of event was seen.
fn assert_each_inside_the_node_that_emitted_it(seen: &Seen, zero: &str, one: &str) {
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
    let plan = Plan::new(3, MESH_PROTO, 1_024)?;
    let ids = plan.ids.clone();
    let mut running = linked(&plan, &[(0, 1), (1, 2)]).await?;
    running.nodes[2]
        .subscribe("**".parse::<Pattern>()?)
        .unwrap();
    running.nodes[0].open_channel(ids[2], CHANNEL).unwrap();
    running.nodes[2].open_channel(ids[0], CHANNEL).unwrap();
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
    let seen = capture.seen();
    assert!(
        seen.events.len() > 50,
        "too little was captured to mean anything"
    );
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

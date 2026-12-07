//! What plays a scenario and records its transcript (One scenario, two
//! runs). [`InProcess`] is the in-process run: every node is a
//! `coordination_node::start_on` over a [`Radio`], messaging-link-memory's `Air` in
//! every caller, in this test's own task, under tokio's paused clock, driven only
//! through its `CoordinationHandle`. The profile's shapes become the radio's, per
//! direction of every link, drawn from the scenario's seed; its stalls are
//! `Radio::stall` calls at their times, and its contact the scenario's range steps. Steps due after the
//! last sample are not played: nothing would see them, and a mark after it would
//! count as a fault no sample follows.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::num::NonZeroU64;
use std::rc::Rc;
use std::time::Duration;

use coordination_node::{
    Issuer, MemberRecord, MeshId, Messaging, MessagingStartError, NodeId, StartedOn, public_key,
};
use futures_util::StreamExt;
use futures_util::future::LocalBoxFuture;
use futures_util::stream::FuturesUnordered;
use messaging_node::LinkConfig;
use tokio::sync::mpsc;
use tokio::time::Instant;

use super::app::{App, Ended, Recorder};
use super::profiles::{StallStep, stalls};
use super::scenario::{Action, Draw, Profile, SAMPLE_AT, Scenario, Shape, Step};
use super::transcript::{Command, Mark, Millis, Record, Transcript, What, hex};

/// Plays a scenario on a profile.
pub(crate) trait Player {
    /// Plays `scenario` on `profile` and returns what every node's application saw.
    async fn play(&self, scenario: &Scenario, profile: &Profile) -> Result<Transcript, PlayError>;
}

/// Why a scenario could not be played to its end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PlayError {
    /// The player cannot give this profile's links.
    Unsupported(String),
    /// A node did not start.
    Start { node: usize, why: String },
    /// Nodes still ran this long after the scenario's end.
    Hung { at: Millis },
}

impl fmt::Display for PlayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PlayError::Unsupported(why) => write!(f, "cannot play the profile: {why}"),
            PlayError::Start { node, why } => write!(f, "n{node} did not start: {why}"),
            PlayError::Hung { at } => write!(f, "nodes still ran at {at} ms"),
        }
    }
}

impl std::error::Error for PlayError {}

/// How long after its end a run may take to finish before it counts as hung.
const FINISH: Millis = 60_000;

/// What carries the in-process run's links: one radio per play, built from the
/// scenario's seed, that shapes each direction of a link, puts two nodes in or out
/// of range, stalls a direction, and starts node `n` on it. Only a test target of
/// coordination-node may name messaging-link-memory (R-017), so each one passes its
/// own `Air` behind this.
pub(crate) trait Radio {
    fn set_shape(&self, from: usize, to: usize, shape: RadioShape);
    fn set_range(&self, a: usize, b: usize, in_range: bool);
    fn stall(&self, from: usize, to: usize, length: Duration);
    fn start(
        &self,
        node: usize,
        config: LinkConfig<usize>,
    ) -> Result<Box<dyn Messaging>, MessagingStartError>;
}

/// The shape of one direction of a link, as the radio gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RadioShape {
    pub(crate) delay: Duration,
    pub(crate) jitter: Duration,
    pub(crate) rate_bps: Option<NonZeroU64>,
    pub(crate) waiting_bytes: Option<usize>,
}

/// The in-process run. Its clock is a timer that ticks every `resolution`: a record's
/// time is that of the last tick before it, as this test reads no clock itself (R-001).
/// `radio` builds the radio of a play from the scenario's seed.
#[derive(Debug, Clone, Copy)]
pub(crate) struct InProcess {
    pub(crate) resolution: Millis,
    pub(crate) radio: fn(u64) -> Box<dyn Radio>,
}

impl InProcess {
    pub(crate) fn new(radio: fn(u64) -> Box<dyn Radio>) -> Self {
        Self {
            resolution: 1,
            radio,
        }
    }
}

struct Shared {
    now: Cell<Millis>,
    start: Instant,
    records: RefCell<Vec<Record>>,
}

#[derive(Clone)]
struct Recording(Rc<Shared>);

impl Recorder for Recording {
    fn now(&self) -> Millis {
        self.0.now.get()
    }

    fn instant(&self, at: Millis) -> Instant {
        self.0.start + Duration::from_millis(at)
    }

    fn record(&self, node: usize, what: What) {
        let at = self.now();
        self.0.records.borrow_mut().push(Record { at, node, what });
    }

    fn peak_memory_kib(&self) -> Option<u64> {
        None
    }
}

/// The mesh the nodes of every scenario are members of.
pub(crate) const MESH: MeshId = MeshId::from_bytes([0xdd; 16]);

fn scenario_issuer() -> Issuer {
    Issuer::from_seed([0x1d; 32])
}

/// The public key of the issuer of [`MESH`].
pub(crate) fn issuer() -> [u8; 32] {
    scenario_issuer().public_key()
}

/// The member records of a scenario's nodes: node `n` holds the key of `seeds[n]`
/// and is numbered `n + 1`.
pub(crate) fn members(seeds: &[[u8; 32]]) -> Result<Vec<MemberRecord>, String> {
    let issuer = scenario_issuer();
    seeds
        .iter()
        .enumerate()
        .map(|(n, seed)| {
            let id = u16::try_from(n + 1).map_err(|_| format!("node {n} has no number"))?;
            issuer
                .issue(MESH, NodeId::from_raw(id), public_key(*seed), 1)
                .map_err(|e| e.to_string())
        })
        .collect()
}

/// The key seed of node `node` of a scenario of seed `seed`: the same in every run.
pub(crate) fn key_seed(seed: u64, node: usize) -> [u8; 32] {
    let mut draw = Draw::new(
        seed ^ u64::try_from(node)
            .unwrap_or(0)
            .wrapping_mul(0xa076_1d64_78bd_642f),
    );
    let mut key = [0; 32];
    for chunk in key.chunks_mut(8) {
        chunk.copy_from_slice(&draw.next().to_be_bytes());
    }
    key
}

enum NodeEnd {
    App(Ended),
    Runner(String),
}

type Running = LocalBoxFuture<'static, (usize, u32, NodeEnd)>;

struct Stage<'a> {
    scenario: &'a Scenario,
    radio: Box<dyn Radio>,
    seeds: Vec<[u8; 32]>,
    ids: Vec<NodeId>,
    members: Vec<MemberRecord>,
    recording: Recording,
    senders: Vec<Option<mpsc::UnboundedSender<Command>>>,
    runs: Vec<u32>,
    nodes: FuturesUnordered<Running>,
}

impl Stage<'_> {
    fn mark(&self, node: usize, mark: Mark) {
        self.recording.record(node, What::Mark(mark));
    }

    fn apply(&mut self, step: Step) -> Result<(), PlayError> {
        match step.action {
            Action::Range { a, b, in_range } => {
                self.radio.set_range(a, b, in_range);
                let peer = b;
                self.mark(
                    a,
                    if in_range {
                        Mark::InRange { peer }
                    } else {
                        Mark::OutOfRange { peer }
                    },
                );
            }
            Action::Stop(node) => {
                if let Some(sender) = self.senders.get_mut(node).and_then(Option::take) {
                    drop(sender.send(Command::Stop));
                    self.mark(node, Mark::Stop);
                }
            }
            Action::Start(node) => self.start(node)?,
            Action::Command { node, command } => {
                if let Some(Some(sender)) = self.senders.get(node) {
                    drop(sender.send(command));
                }
            }
        }
        Ok(())
    }

    fn stall(&self, stall: StallStep) {
        self.radio
            .stall(stall.from, stall.to, Duration::from_millis(stall.length));
        self.mark(
            stall.from,
            Mark::Stall {
                peer: stall.to,
                length: stall.length,
            },
        );
    }

    fn start(&mut self, node: usize) -> Result<(), PlayError> {
        let failed = |why: String| PlayError::Start { node, why };
        let seed = *self
            .seeds
            .get(node)
            .ok_or_else(|| failed("no such node".into()))?;
        let mut config = LinkConfig::new(seed, MESH, issuer(), self.members.clone());
        config.dial = self
            .scenario
            .links
            .iter()
            .filter(|&&(a, _)| a == node)
            .map(|&(_, b)| b)
            .collect();
        let messaging = self
            .radio
            .start(node, config)
            .map_err(|e| failed(e.to_string()))?;
        let StartedOn { handle, runner, .. } =
            coordination_node::start_on(messaging).map_err(|e| failed(e.to_string()))?;
        let run = self.runs.get(node).copied().unwrap_or(0);
        if let Some(runs) = self.runs.get_mut(node) {
            *runs += 1;
        }
        self.mark(
            node,
            Mark::Start {
                run,
                id: hex(&handle.node_id().to_be_bytes()),
            },
        );
        let (sender, commands) = mpsc::unbounded_channel();
        if let Some(slot) = self.senders.get_mut(node) {
            *slot = Some(sender);
        }
        let app = App::new(node, handle, self.ids.clone(), self.recording.clone());
        self.nodes.push(Box::pin(async move {
            let end = tokio::select! {
                biased;
                stopped = runner.run() => NodeEnd::Runner(format!("{stopped:?}")),
                ended = app.run(commands) => NodeEnd::App(ended),
            };
            (node, run, end)
        }));
        Ok(())
    }

    fn ended(&mut self, node: usize, run: u32, end: NodeEnd) {
        let current = self.runs.get(node).copied().unwrap_or(0) == run + 1;
        let why = match end {
            NodeEnd::App(Ended::Final | Ended::Stopped) => None,
            NodeEnd::App(Ended::Closed) => Some("the node closed under its application".to_owned()),
            NodeEnd::Runner(why) => Some(format!("the runner stopped: {why}")),
        };
        if let Some(why) = why {
            self.recording
                .record(node, What::Note(format!("run {run}: {why}")));
        }
        if current && let Some(slot) = self.senders.get_mut(node) {
            *slot = None;
        }
    }
}

impl Player for InProcess {
    async fn play(&self, scenario: &Scenario, profile: &Profile) -> Result<Transcript, PlayError> {
        let forward = radio_shape(&profile.forward)
            .map_err(|why| PlayError::Unsupported(format!("`{}` forward: {why}", profile.name)))?;
        let back = radio_shape(&profile.back)
            .map_err(|why| PlayError::Unsupported(format!("`{}` back: {why}", profile.name)))?;
        let mut tick = tokio::time::interval(Duration::from_millis(self.resolution.max(1)));
        let start = tick.tick().await;
        let recording = Recording(Rc::new(Shared {
            now: Cell::new(0),
            start,
            records: RefCell::new(Vec::new()),
        }));
        let seeds: Vec<[u8; 32]> = (0..scenario.nodes)
            .map(|n| key_seed(scenario.seed, n))
            .collect();
        let members = members(&seeds).map_err(|why| PlayError::Start { node: 0, why })?;
        let mut stage = Stage {
            scenario,
            radio: (self.radio)(scenario.seed),
            ids: members.iter().map(|r| r.node).collect(),
            members,
            seeds,
            recording: recording.clone(),
            senders: vec![None; scenario.nodes],
            runs: vec![0; scenario.nodes],
            nodes: FuturesUnordered::new(),
        };
        for &(a, b) in &scenario.links {
            stage.radio.set_shape(a, b, forward);
            stage.radio.set_shape(b, a, back);
        }
        let end = scenario.duration + SAMPLE_AT;
        let mut steps = scenario
            .timeline(profile)
            .into_iter()
            .filter(|s| s.at <= end)
            .peekable();
        let mut stall_steps = stalls(scenario, profile).into_iter().peekable();
        while let Some(step) = steps.next_if(|s| s.at == 0) {
            stage.apply(step)?;
        }
        loop {
            tokio::select! {
                biased;
                now = tick.tick() => {
                    let now = Millis::try_from((now - start).as_millis()).unwrap_or(Millis::MAX);
                    recording.0.now.set(now);
                    while let Some(stall) = stall_steps.next_if(|s| s.at <= now) {
                        stage.stall(stall);
                    }
                    while let Some(step) = steps.next_if(|s| s.at <= now) {
                        stage.apply(step)?;
                    }
                    if now > scenario.duration + FINISH {
                        return Err(PlayError::Hung { at: now });
                    }
                }
                Some((node, run, end)) = stage.nodes.next(), if !stage.nodes.is_empty() => {
                    stage.ended(node, run, end);
                }
            }
            if steps.peek().is_none() && stall_steps.peek().is_none() && stage.nodes.is_empty() {
                break;
            }
        }
        drop(stage);
        let mut records = recording.0.records.take();
        records.sort_by_key(|r| r.at);
        Ok(Transcript { records })
    }
}

/// The radio's shape for one direction of a profile's link, or why the radio cannot
/// give it.
fn radio_shape(shape: &Shape) -> Result<RadioShape, String> {
    if shape.loss_permille > 0 {
        return Err("the radio never loses what a link carries".into());
    }
    if shape.beacon_loss_permille > 0 {
        return Err("the in-process run links its nodes statically and sends no beacon".into());
    }
    let rate_bps = match shape.rate_bps {
        None => None,
        Some(rate) => Some(NonZeroU64::new(rate).ok_or("a rate of 0 bit/s carries nothing")?),
    };
    Ok(RadioShape {
        delay: Duration::from_millis(shape.delay),
        jitter: Duration::from_millis(shape.jitter),
        rate_bps,
        waiting_bytes: shape.queue_bytes,
    })
}

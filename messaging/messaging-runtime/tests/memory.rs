//! The runtime over an in-memory transport, with tokio's clock paused so runs are
//! deterministic and fast. Each test owns its runtimes and turns them itself.

mod members;
pub mod net;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use messaging_identity::public_key;
use messaging_link::{
    Attachment, Beacon, BeaconEvent, LinkError, LinkErrorKind, MAX_MESSAGE_LEN, PeerKey, Preference,
};
use messaging_proto::{Config, Core, LIVENESS, MAX_OPEN_CHANNELS, ORDERED, PeeringConfig};
use messaging_runtime::{LinkRuntime, Notice, RuntimeConfig};
use messaging_wire::{Class, Frame, MAX_FRAME_LEN, MAX_SUBSCRIPTIONS, NodeId};
use model::{ChannelId, Event, Pattern, RequestError, RequestId, Topic};
use model_testkit::running::{Delivery, Running, Source};
use tokio::sync::mpsc;

use crate::net::{
    FAST_PEERING, MESH_PROTO, MemTransport, Net, Nodes, QUIET_PROTO, TestResult, attempts,
    begun_on, cut, data_begun_on_each, data_len, hold_messages_over, lane_logs_of, link_lane,
    live_links, release_held, stall_dialed_links_of,
};

struct Mesh {
    running: Running,
    ids: Vec<NodeId>,
    net: Arc<Mutex<Net>>,
}

/// What a node of a [`Mesh`] is built from, so that a test can start it again.
struct Plan {
    nodes: Nodes,
    config: Config,
    neighbours: PeeringConfig,
    runtime: RuntimeConfig,
    dials: Vec<(usize, usize)>,
}

impl Plan {
    /// Node `i` in its run `run`, on a fresh transport that takes over its inbound
    /// links.
    fn runtime(&self, i: usize, run: u64) -> TestResult<LinkRuntime<MemTransport>> {
        let transport = self.nodes.transport(i)?;
        let core = self.nodes.core(i, run, 1, self.config, self.neighbours)?;
        let dial = self
            .dials
            .iter()
            .filter(|(from, _)| *from == i)
            .map(|(_, to)| *to)
            .collect();
        Ok(LinkRuntime::new(core, transport, dial, self.runtime))
    }
}

/// The first backoff of a node of a [`Mesh`] before it dials a lost static address
/// again.
const REDIAL_AFTER_MS: u64 = 200;

fn mesh_peering() -> PeeringConfig {
    PeeringConfig {
        backoff_min_ms: REDIAL_AFTER_MS,
        ..PeeringConfig::default()
    }
}

fn mesh(n: usize, dials: &[(usize, usize)]) -> TestResult<Mesh> {
    mesh_of(n, dials, MESH_PROTO)
}

/// A mesh whose links to a peer end once the messages waiting for the peer pass
/// `link_message_bytes` (S7).
fn mesh_with(n: usize, dials: &[(usize, usize)], link_message_bytes: usize) -> TestResult<Mesh> {
    mesh_of(
        n,
        dials,
        Config {
            link_message_bytes,
            ..MESH_PROTO
        },
    )
}

/// The length of a notification of one byte.
fn note_len() -> usize {
    data_len(Class::Notification, 1)
}

fn mesh_of(n: usize, dials: &[(usize, usize)], config: Config) -> TestResult<Mesh> {
    mesh_on(n, dials, config, mesh_peering())
}

fn mesh_on(
    n: usize,
    dials: &[(usize, usize)],
    config: Config,
    neighbours: PeeringConfig,
) -> TestResult<Mesh> {
    let nodes = Nodes::new(n)?;
    let ids = nodes.ids.clone();
    let net = Arc::clone(&nodes.net);
    let plan = Plan {
        nodes,
        config,
        neighbours,
        runtime: RuntimeConfig::default(),
        dials: dials.to_vec(),
    };
    let mut running = Running::default();
    for i in 0..n {
        running.start(Box::new(plan.runtime(i, u64::try_from(i)?)?));
    }
    Ok(Mesh { running, ids, net })
}

#[test]
fn link_message_limit_equals_frame_limit() {
    assert_eq!(MAX_MESSAGE_LEN, MAX_FRAME_LEN);
}

#[tokio::test(start_paused = true)]
async fn three_runtimes_in_a_line_relay_a_payload() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh(3, &[(0, 1), (1, 2)]).unwrap();
    let far = ids[2];
    assert!(
        running
            .advance_until(0, 3_000, |s| s.reachable.contains(&far))
            .await?
    );
    running.nodes[0]
        .notify(far, None, b"over the relay".to_vec())
        .unwrap();
    let got = running
        .delivery(2, WAIT_MS)
        .await?
        .ok_or("nothing was delivered")?;
    assert_eq!(got.from, Source::Notified { claimed: ids[0] });
    assert_eq!(got.payload, b"over the relay".to_vec());
    assert_eq!(
        running.nodes[0].notify(ids[0], None, vec![0; MAX_FRAME_LEN]),
        Err(RequestError::PayloadTooLarge)
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn lost_link_is_detected_and_redialed() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.adjacent.contains(&peer))
            .await?
    );
    cut(&net, 0, 1).unwrap();
    assert!(
        running
            .advance_until(0, 2_000, |s| !s.adjacent.contains(&peer))
            .await?
    );
    assert!(
        running
            .advance_until(0, 3_000, |s| s.adjacent.contains(&peer)
                && s.reachable.contains(&peer))
            .await?,
        "never re-dialed"
    );
    running.nodes[0]
        .notify(peer, None, b"after redial".to_vec())
        .unwrap();
    Ok(())
}

/// A link whose peer presents a key no member record holds is closed
/// at once, as the link layer would have refused it; the dialer keeps dialing.
#[tokio::test(start_paused = true)]
async fn a_link_from_a_key_without_a_record_is_refused() -> TestResult {
    let mut nodes = Nodes::new(2)?;
    nodes.keys[0] = PeerKey::from_bytes(public_key([77; 32]));
    let plan = Plan {
        nodes,
        config: MESH_PROTO,
        neighbours: mesh_peering(),
        runtime: RuntimeConfig::default(),
        dials: vec![(0, 1)],
    };
    let mut running = Running::default();
    for i in 0..2 {
        running.start(Box::new(plan.runtime(i, u64::try_from(i)?)?));
    }
    let (dialer, acceptor) = (members::id(0), members::id(1));
    assert!(
        !running
            .advance_until(1, 3_000, |s| s.adjacent.contains(&dialer))
            .await?,
        "the acceptor took a link from a key without a record"
    );
    assert!(!running.nodes[0].status().adjacent.contains(&acceptor));
    assert!(
        plan.nodes
            .net
            .lock()
            .map_err(|_| "poisoned")?
            .cuts
            .get(&(0, 1))
            .map_or(0, Vec::len)
            > 1,
        "the dialer stopped dialing"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_dropped_runtime_stops_its_tasks_and_is_seen_as_gone() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.adjacent.contains(&peer))
            .await?
    );
    running.stop_last();
    running.advance(50).await?;
    assert!(
        net.lock().unwrap().inboxes[&1].is_closed(),
        "a task of the dropped runtime still holds its transport"
    );
    assert!(
        running
            .advance_until(0, 2_000, |s| !s.adjacent.contains(&peer))
            .await?,
        "the dropped runtime stayed adjacent"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn deliveries_survive_a_next_that_is_dropped() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh(2, &[(0, 1)]).unwrap();
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&ids[1]))
            .await?
    );
    let sent: Vec<Vec<u8>> = (0..20u8).map(|n| vec![n]).collect();
    for payload in &sent {
        running.nodes[0]
            .notify(ids[1], None, payload.clone())
            .unwrap();
        running.advance(1).await?;
    }
    running.advance(100).await?;
    let mut got: Vec<Vec<u8>> = running
        .events(1)
        .filter_map(Delivery::of)
        .map(|delivery| delivery.payload)
        .collect();
    got.sort();
    assert_eq!(got, sent);
    Ok(())
}

/// The runtime tells its core why a dial failed by the error of the link layer: a
/// dial it refused as untrusted waits the longest backoff, which nothing but a change
/// of configuration mends, and one that reached no one is tried again up to
/// `probe_max_ms`.
#[tokio::test(start_paused = true)]
async fn a_static_dial_refused_as_untrusted_waits_the_longest_backoff_and_one_that_reached_no_one_does_not()
-> TestResult {
    let window_ms = 60_000;
    let mut made = BTreeMap::new();
    for untrusted in [false, true] {
        let Mesh {
            mut running, net, ..
        } = mesh(2, &[(0, 1)])?;
        {
            let mut net = net.lock().map_err(|_| "poisoned")?;
            if untrusted {
                net.untrusted.insert((0, 1));
            } else {
                net.apart.insert((0, 1));
            }
        }
        running.advance(window_ms).await?;
        made.insert(untrusted, attempts(&net, 0, 1)?);
    }
    let config = mesh_peering();
    let untrusted_most = window_ms / (config.backoff_max_ms / 2) + 1;
    let unreachable_fewest = window_ms / config.probe_max_ms;
    assert!(
        made.get(&true).is_some_and(|made| *made <= untrusted_most),
        "a static address refused as untrusted was dialed {made:?} times in {window_ms} ms, not at most {untrusted_most}"
    );
    assert!(
        made.get(&false)
            .is_some_and(|made| *made >= unreachable_fewest),
        "a static address that reached no one was dialed {made:?} times in {window_ms} ms, not at least {unreachable_fewest}"
    );
    Ok(())
}

/// F: two static addresses that reach one peer on one attachment leave one link to
/// it, the newer, and losing it brings one back; without an attachment both stay.
#[tokio::test(start_paused = true)]
async fn two_links_to_a_peer_on_one_attachment_leave_one() -> TestResult {
    for (attachment, kept) in [(Some(1), 1), (None, 2)] {
        let Mesh {
            mut running,
            ids,
            net,
            ..
        } = mesh(2, &[(0, 1), (0, 1)])?;
        net.lock().map_err(|_| "poisoned")?.attachment = attachment;
        assert!(
            running
                .advance_until(0, 2_000, |s| s.adjacent.contains(&ids[1]))
                .await?
        );
        running.advance(2_000).await?;
        assert_eq!(
            live_links(&net, 0, 1)?,
            kept,
            "attachment {attachment:?}: links to one peer"
        );
        assert!(running.nodes[0].status().adjacent.contains(&ids[1]));
    }
    Ok(())
}

fn published(origin: NodeId, topic: &Topic) -> Source {
    Source::Published {
        origin,
        topic: topic.clone(),
    }
}

fn pattern(text: &str) -> Result<Pattern, messaging_wire::CapacityError> {
    text.parse()
}

#[tokio::test(start_paused = true)]
async fn a_publish_that_arrived_before_an_unsubscribe_is_not_returned_after_it() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let three = Topic::new(b"three".to_vec()).unwrap();
    let four = Topic::new(b"four".to_vec()).unwrap();
    assert!(
        running
            .advance_until(0, 3_000, |s| s.reachable.contains(&ids[1]))
            .await?
    );
    running.nodes[1]
        .subscribe(pattern("thr**").unwrap())
        .unwrap();
    running.nodes[1]
        .subscribe(pattern("fo**").unwrap())
        .unwrap();
    running.advance(1_000).await?;
    running.nodes[0]
        .publish(three.clone(), b"unsubscribed".to_vec())
        .unwrap();
    running.nodes[0]
        .publish(four.clone(), b"still held".to_vec())
        .unwrap();
    running.nodes[0]
        .notify(ids[1], None, b"sent".to_vec())
        .unwrap();
    running.advance_only(0, 200).await?;
    running.nodes[1].unsubscribe(&pattern("thr**").unwrap());
    let got = [
        running.delivery(1, WAIT_MS).await?,
        running.delivery(1, WAIT_MS).await?,
    ];
    let still_held = Some(Delivery {
        from: published(ids[0], &four),
        payload: b"still held".to_vec(),
    });
    let notified = Some(Delivery {
        from: Source::Notified { claimed: ids[0] },
        payload: b"sent".to_vec(),
    });
    assert!(
        got.contains(&still_held) && got.contains(&notified),
        "a publish that arrived before the unsubscribe was returned after it: {got:?}"
    );
    running.nodes[1]
        .subscribe(pattern("thr**").unwrap())
        .unwrap();
    running.advance(1_000).await?;
    running.nodes[0]
        .publish(three.clone(), b"again".to_vec())
        .unwrap();
    let third = running
        .delivery(1, WAIT_MS)
        .await?
        .ok_or("nothing was delivered")?;
    assert_eq!(
        (third.from, third.payload),
        (published(ids[0], &three), b"again".to_vec())
    );
    assert_eq!(
        running.nodes[0].publish(three, vec![0; MAX_FRAME_LEN]),
        Err(RequestError::PayloadTooLarge)
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_65th_pattern_is_refused() -> TestResult {
    let Mesh { mut running, .. } = mesh(1, &[]).unwrap();
    for i in 0..MAX_SUBSCRIPTIONS {
        running.nodes[0]
            .subscribe(pattern(&format!("p{i}")).unwrap())
            .unwrap();
    }
    assert_eq!(
        running.nodes[0].subscribe(pattern("one-more").unwrap()),
        Err(RequestError::TooManySubscriptions)
    );
    running.nodes[0].subscribe(pattern("p0").unwrap()).unwrap();
    running.nodes[0].unsubscribe(&pattern("p0").unwrap());
    running.nodes[0]
        .subscribe(pattern("one-more").unwrap())
        .unwrap();
    assert_eq!(running.nodes[0].status().subscriptions, MAX_SUBSCRIPTIONS);
    Ok(())
}

/// L19: while a large frame is being written on the ORDERED lane of a link,
/// Hellos still go out on its LIVENESS lane, so both ends stay adjacent through five
/// dead intervals. The ORDERED lane is asked for nothing more until that frame is
/// written: of two publishes of one topic made behind it, the older waits for the
/// peer and is replaced by the newer, which alone crosses once the lane is free.
#[tokio::test(start_paused = true)]
async fn hellos_go_out_on_the_liveness_lane_while_a_large_frame_holds_the_ordered_lane()
-> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let (liveness, ordered) = (link_lane(LIVENESS)?, link_lane(ORDERED)?);
    let topic = Topic::new(b"lanes".to_vec())?;
    running.nodes[1].subscribe(pattern("lanes")?)?;
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&ids[1]))
            .await?
    );
    running.advance(1_000).await?;
    hold_messages_over(&net, 0, 1_024)?;
    let large = vec![7; 4_096];
    running.nodes[0].notify(ids[1], None, large.clone())?;
    running.nodes[0].publish(topic.clone(), b"older".to_vec())?;
    running.nodes[0].publish(topic.clone(), b"newer".to_vec())?;
    for step in 1..=20 {
        running.advance(100).await?;
        for (i, peer) in [(0, ids[1]), (1, ids[0])] {
            assert!(
                running.nodes[i].status().adjacent.contains(&peer),
                "node {i} lost its adjacency {} ms into the hold",
                step * 100
            );
        }
    }
    let held = begun_on(&net, 0, ordered)?;
    assert!(
        matches!(held.as_slice(), [Frame::Data(data)] if data.payload.as_bytes() == large),
        "the ORDERED lane began {held:?}"
    );
    let hellos = begun_on(&net, 0, liveness)?
        .into_iter()
        .filter(|frame| matches!(frame, Frame::Hello(_)))
        .count();
    assert!(hellos >= 10, "{hellos} Hellos in 2 s at one every 100 ms");
    let status = running.nodes[0].status();
    assert_eq!(
        (
            status.publishes_without_subscriber,
            status.publishes_dropped
        ),
        (0, 1),
        "{status:?}"
    );
    assert_eq!(running.events(1).find_map(Delivery::of), None);

    release_held(&net, 0)?;
    assert_eq!(
        running.delivery(1, WAIT_MS).await?,
        Some(Delivery {
            from: Source::Notified { claimed: ids[0] },
            payload: large,
        })
    );
    assert_eq!(
        running.delivery(1, WAIT_MS).await?,
        Some(Delivery {
            from: published(ids[0], &topic),
            payload: b"newer".to_vec(),
        })
    );
    running.advance(1_000).await?;
    assert_eq!(
        running.events(1).find_map(Delivery::of),
        None,
        "the older publish crossed too"
    );
    Ok(())
}

struct Member {
    events: mpsc::UnboundedSender<BeaconEvent>,
    wanted: BTreeSet<u32>,
    reported: BTreeSet<u32>,
    preferences: BTreeMap<u32, Preference>,
    dialable: bool,
    sent: BTreeMap<u32, u64>,
    stalled: bool,
}

#[derive(Default)]
struct Bus {
    members: BTreeMap<usize, Member>,
}

struct MemBeacon {
    me: usize,
    bus: Arc<Mutex<Bus>>,
    rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<BeaconEvent>>,
}

fn addr_on(attachment: u32, node: usize) -> Vec<u8> {
    let mut bytes = attachment.to_be_bytes().to_vec();
    bytes.extend_from_slice(&node.to_be_bytes());
    bytes
}

impl Beacon for MemBeacon {
    type Addr = usize;

    fn decode_addr(&self, attachment: Attachment, bytes: &[u8]) -> Option<usize> {
        let (scope, node) = bytes.split_at_checked(4)?;
        if scope != attachment.index().to_be_bytes() {
            return None;
        }
        Some(usize::from_be_bytes(node.try_into().ok()?))
    }

    async fn send(&self, attachment: Attachment, datagram: Vec<u8>) -> Result<(), LinkError> {
        let stalled = self
            .bus
            .lock()
            .map_err(|_| LinkError::new(LinkErrorKind::Transport))?
            .members
            .get(&self.me)
            .is_some_and(|m| m.stalled);
        if stalled {
            std::future::pending::<()>().await;
        }
        let mut bus = self
            .bus
            .lock()
            .map_err(|_| LinkError::new(LinkErrorKind::Transport))?;
        let index = attachment.index();
        let me = bus
            .members
            .get_mut(&self.me)
            .ok_or(LinkError::new(LinkErrorKind::Closed))?;
        *me.sent.entry(index).or_default() += 1;
        if !me.reported.contains(&index) {
            return Ok(());
        }
        let hearers = bus
            .members
            .iter()
            .filter(|(i, m)| **i != self.me && m.reported.contains(&index));
        for (_, member) in hearers {
            drop(member.events.send(BeaconEvent::Datagram {
                attachment,
                bytes: datagram.clone(),
            }));
        }
        Ok(())
    }

    async fn rescan(&self) -> Result<(), LinkError> {
        let mut bus = self
            .bus
            .lock()
            .map_err(|_| LinkError::new(LinkErrorKind::Transport))?;
        let me = bus
            .members
            .get_mut(&self.me)
            .ok_or(LinkError::new(LinkErrorKind::Closed))?;
        for index in me.wanted.difference(&me.reported) {
            let addrs = if me.dialable {
                vec![addr_on(*index, self.me)]
            } else {
                Vec::new()
            };
            drop(me.events.send(BeaconEvent::AttachmentUp {
                attachment: Attachment::from_index(*index),
                addrs,
                preference: me.preferences.get(index).copied().unwrap_or_default(),
            }));
        }
        for index in me.reported.difference(&me.wanted) {
            drop(me.events.send(BeaconEvent::AttachmentDown {
                attachment: Attachment::from_index(*index),
            }));
        }
        me.reported = me.wanted.clone();
        Ok(())
    }

    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        self.rx
            .lock()
            .await
            .recv()
            .await
            .ok_or(LinkError::new(LinkErrorKind::Closed))
    }
}

struct Spec {
    start_seq: u64,
    attachments: Vec<u32>,
    /// The preference the beacon reports each attachment with, the default if absent.
    preferences: BTreeMap<u32, Preference>,
    dialable: bool,
    max_neighbors: usize,
    dial: Vec<usize>,
    interface_poll_ms: u64,
}

impl Spec {
    fn on_attachment_1(start_seq: u64) -> Self {
        Self {
            start_seq,
            attachments: vec![1],
            preferences: BTreeMap::new(),
            dialable: true,
            max_neighbors: FAST_PEERING.max_neighbors,
            dial: Vec::new(),
            interface_poll_ms: RuntimeConfig::default().interface_poll_ms,
        }
    }
}

struct Segment {
    nodes: Nodes,
    bus: Arc<Mutex<Bus>>,
}

impl Segment {
    fn new(n: usize) -> TestResult<Self> {
        Ok(Self {
            nodes: Nodes::new(n)?,
            bus: Arc::new(Mutex::new(Bus::default())),
        })
    }

    fn core(&self, i: usize, peering: PeeringConfig, started_ms: u64) -> TestResult<Core> {
        self.nodes
            .core(i, u64::try_from(i)?, started_ms, MESH_PROTO, peering)
    }

    fn start(&self, i: usize, start_seq: u64) -> TestResult<LinkRuntime<MemTransport, MemBeacon>> {
        self.start_with(i, Spec::on_attachment_1(start_seq))
    }

    fn start_with(&self, i: usize, spec: Spec) -> TestResult<LinkRuntime<MemTransport, MemBeacon>> {
        let (events, rx) = mpsc::unbounded_channel();
        self.bus.lock().map_err(|_| "poisoned")?.members.insert(
            i,
            Member {
                events,
                wanted: spec.attachments.into_iter().collect(),
                reported: BTreeSet::new(),
                preferences: spec.preferences,
                dialable: spec.dialable,
                sent: BTreeMap::new(),
                stalled: false,
            },
        );
        let beacon = MemBeacon {
            me: i,
            bus: Arc::clone(&self.bus),
            rx: tokio::sync::Mutex::new(rx),
        };
        let peering = PeeringConfig {
            max_neighbors: spec.max_neighbors,
            ..FAST_PEERING
        };
        Ok(LinkRuntime::with_beacon(
            self.core(i, peering, spec.start_seq)?,
            self.nodes.transport(i)?,
            spec.dial,
            beacon,
            RuntimeConfig {
                interface_poll_ms: spec.interface_poll_ms,
            },
        ))
    }

    fn start_plain(&self, i: usize, dial: Vec<usize>) -> TestResult<LinkRuntime<MemTransport>> {
        Ok(LinkRuntime::new(
            self.core(i, PeeringConfig::default(), 1)?,
            self.nodes.transport(i)?,
            dial,
            RuntimeConfig::default(),
        ))
    }

    fn set_attachment(&self, i: usize, attachment: u32, up: bool) -> TestResult {
        let mut bus = self.bus.lock().map_err(|_| "poisoned")?;
        let member = bus.members.get_mut(&i).ok_or("no such member")?;
        if up {
            member.wanted.insert(attachment);
        } else {
            member.wanted.remove(&attachment);
        }
        Ok(())
    }

    /// Makes every later send of node `i`'s beacon wait forever.
    fn stall_beacon(&self, i: usize) -> TestResult {
        let mut bus = self.bus.lock().map_err(|_| "poisoned")?;
        bus.members.get_mut(&i).ok_or("no such member")?.stalled = true;
        Ok(())
    }

    fn sent(&self, i: usize, attachment: u32) -> TestResult<u64> {
        let bus = self.bus.lock().map_err(|_| "poisoned")?;
        let member = bus.members.get(&i).ok_or("no such member")?;
        Ok(member.sent.get(&attachment).copied().unwrap_or(0))
    }
}

#[tokio::test(start_paused = true)]
async fn runtimes_on_a_segment_find_each_other_without_static_dials() -> TestResult {
    let segment = Segment::new(4).unwrap();
    let mut running = Running::default();
    for i in 0..4 {
        running.start(Box::new(segment.start(i, 1).unwrap()));
    }
    let everyone = segment.nodes.ids.clone();
    for i in 0..4 {
        assert!(
            running
                .advance_until(i, 5_000, |s| {
                    s.discovered.len() == 3
                        && everyone
                            .iter()
                            .all(|id| *id == s.node_id || s.reachable.contains(id))
                })
                .await?,
            "{:?} did not find and reach everyone",
            running.nodes[i].status()
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn attachment_events_reach_discovery() -> TestResult {
    let segment = Segment::new(2).unwrap();
    let quiet = |attachments: Vec<u32>| Spec {
        attachments,
        dialable: false,
        interface_poll_ms: 100,
        ..Spec::on_attachment_1(1)
    };
    let mut running = Running::default();
    running.start(Box::new(segment.start_with(0, quiet(vec![1])).unwrap()));
    running.start(Box::new(segment.start_with(1, quiet(Vec::new())).unwrap()));
    let (id0, id1) = (segment.nodes.ids[0], segment.nodes.ids[1]);
    assert!(
        !running
            .advance_until(1, 2_000, |s| !s.discovered.is_empty())
            .await?,
        "a node without attachments discovered someone"
    );
    assert!(running.nodes[0].status().discovered.is_empty());

    segment.set_attachment(1, 1, true).unwrap();
    assert!(
        running
            .advance_until(1, 2_000, |s| s.discovered == vec![id0])
            .await?
    );
    assert!(
        running
            .advance_until(0, 2_000, |s| s.discovered == vec![id1])
            .await?
    );

    segment.set_attachment(1, 1, false).unwrap();
    assert!(
        running
            .advance_until(1, 1_000, |s| s.discovered.is_empty())
            .await?,
        "a peer heard only on a downed attachment was not forgotten"
    );
    running.advance(500).await?;
    let sent_before = segment.sent(1, 1).unwrap();
    let peer_sent_before = segment.sent(0, 1).unwrap();
    assert!(
        running
            .advance_until(0, 4_000, |s| s.discovered.is_empty())
            .await?,
        "a peer that stopped announcing was never forgotten"
    );
    running.advance(2_000).await?;
    assert_eq!(
        segment.sent(1, 1).unwrap(),
        sent_before,
        "announced on an attachment that is down"
    );
    assert!(segment.sent(0, 1).unwrap() > peer_sent_before);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_peer_heard_on_a_second_attachment_is_dialed_with_that_scope() -> TestResult {
    let segment = Segment::new(2).unwrap();
    let on = |attachments: Vec<u32>| Spec {
        attachments,
        interface_poll_ms: 100,
        ..Spec::on_attachment_1(1)
    };
    let mut running = Running::default();
    running.start(Box::new(segment.start_with(0, on(vec![1, 2])).unwrap()));
    running.start(Box::new(segment.start_with(1, on(vec![2])).unwrap()));
    let peer = segment.nodes.ids[1];
    assert!(
        running
            .advance_until(0, 5_000, |s| s.reachable.contains(&peer))
            .await?,
        "{:?}: never linked over attachment 2",
        running.nodes[0].status()
    );
    Ok(())
}

/// Node 0, whose beacon reports attachment 2 at a higher preference than attachment
/// 1, is linked to node 1 over attachment 1 and then hears it on attachment 2: it
/// dials node 1 there too, the transport hands the new link with that preference,
/// and what waits for node 1 leaves on it, the link over attachment 1 staying up.
#[tokio::test(start_paused = true)]
async fn a_peer_heard_on_a_more_preferred_attachment_gets_a_second_link_that_carries_its_queue()
-> TestResult {
    let preferred = Preference::new(5);
    let segment = Segment::new(2)?;
    let on = |attachments: Vec<u32>, preferences: BTreeMap<u32, Preference>| Spec {
        attachments,
        preferences,
        interface_poll_ms: 100,
        ..Spec::on_attachment_1(1)
    };
    let mut running = Running::default();
    running.start(Box::new(
        segment.start_with(0, on(vec![1, 2], BTreeMap::from([(2, preferred)])))?,
    ));
    running.start(Box::new(
        segment.start_with(1, on(vec![1], BTreeMap::new()))?,
    ));
    let peer = segment.nodes.ids[1];
    assert!(
        running
            .advance_until(0, 5_000, |s| s.adjacent.contains(&peer))
            .await?
    );
    running.advance(1_000).await?;
    assert_eq!(live_links(&segment.nodes.net, 0, 1)?, 1);

    segment.nodes.net.lock().map_err(|_| "poisoned")?.preference = preferred;
    segment.set_attachment(1, 2, true)?;
    let mut waited = 0;
    while live_links(&segment.nodes.net, 0, 1)? < 2 {
        if waited >= 5_000 {
            return Err("node 0 never dialed node 1 on attachment 2".into());
        }
        running.advance(100).await?;
        waited += 100;
    }
    running.advance(1_000).await?;
    assert_eq!(attempts(&segment.nodes.net, 0, 1)?, 2);

    for log in lane_logs_of(&segment.nodes.net, 0)? {
        log.begun.lock().map_err(|_| "poisoned")?.clear();
    }
    running.nodes[0].notify(peer, None, b"after".to_vec())?;
    assert_eq!(
        running.delivery(1, WAIT_MS).await?.map(|d| d.payload),
        Some(b"after".to_vec())
    );
    assert_eq!(
        data_begun_on_each(&segment.nodes.net, 0, link_lane(ORDERED)?)?,
        [0, 1],
        "the notification did not leave on the link over attachment 2"
    );
    assert_eq!(live_links(&segment.nodes.net, 0, 1)?, 2);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_runtime_at_its_limit_refuses_inbound_links_but_admits_static_ones() -> TestResult {
    let segment = Segment::new(4).unwrap();
    let ids = segment.nodes.ids.clone();
    let mut r0 = segment
        .start_with(
            0,
            Spec {
                attachments: Vec::new(),
                max_neighbors: 1,
                dial: vec![3],
                ..Spec::on_attachment_1(1)
            },
        )
        .unwrap();
    let mut notices = r0.take_notices().unwrap();
    assert!(r0.take_notices().is_none(), "notices taken twice");
    let mut running = Running::default();
    running.start(Box::new(r0));
    running.start(Box::new(segment.start_plain(1, vec![0]).unwrap()));
    assert!(
        running
            .advance_until(0, 2_000, |s| s.adjacent == vec![ids[1]])
            .await?
    );
    running.start(Box::new(segment.start_plain(2, vec![0]).unwrap()));
    assert!(
        running
            .advance_until(0, 2_000, |s| s.links_refused > 0)
            .await?,
        "the second inbound link was not refused"
    );
    assert_eq!(
        notices.next().await,
        Some(Notice::LinkRefused { peer: ids[2] })
    );
    assert!(
        running
            .advance_until(0, 2_000, |s| s.links_refused >= 2)
            .await?,
        "a re-dial was not refused"
    );
    assert_eq!(running.nodes[0].status().adjacent, vec![ids[1]]);

    running.start(Box::new(segment.start_plain(3, Vec::new()).unwrap()));
    assert!(
        running
            .advance_until(0, 2_000, |s| s.adjacent.contains(&ids[3]))
            .await?,
        "the static link was refused at the limit"
    );
    let status = running.nodes[0].status();
    assert!(status.adjacent.contains(&ids[1]));
    assert!(!status.adjacent.contains(&ids[2]));
    Ok(())
}

/// N5: a node at its neighbour limit whose owner does not read its
/// notices counts every notice it could not queue, and drops no other.
#[tokio::test(start_paused = true)]
async fn notices_the_owner_does_not_read_are_dropped_and_counted() -> TestResult {
    let n = 12;
    let segment = Segment::new(n).unwrap();
    let ids = segment.nodes.ids.clone();
    let mut r0 = segment
        .start_with(
            0,
            Spec {
                attachments: Vec::new(),
                max_neighbors: 1,
                ..Spec::on_attachment_1(1)
            },
        )
        .unwrap();
    let mut notices = r0.take_notices().unwrap();
    let mut running = Running::default();
    running.start(Box::new(r0));
    running.start(Box::new(segment.start_plain(1, vec![0]).unwrap()));
    assert!(
        running
            .advance_until(0, 2_000, |s| s.adjacent == vec![ids[1]])
            .await?
    );
    for i in 2..n {
        running.start(Box::new(segment.start_plain(i, vec![0]).unwrap()));
    }
    assert!(
        running
            .advance_until(0, 60_000, |s| s.notices_dropped > 0)
            .await?,
        "{:?}",
        running.nodes[0].status()
    );
    let status = running.nodes[0].status();
    let mut read = 0u64;
    while let Ok(Some(_)) = tokio::time::timeout(Duration::from_millis(1), notices.next()).await {
        read += 1;
    }
    assert!(read > 0);
    assert_eq!(read + status.notices_dropped, status.links_refused);
    Ok(())
}

/// N5: announcements the beacon cannot send fast enough are dropped and
/// counted.
#[tokio::test(start_paused = true)]
async fn announcements_the_beacon_cannot_send_are_dropped_and_counted() -> TestResult {
    let segment = Segment::new(1).unwrap();
    let mut running = Running::default();
    running.start(Box::new(segment.start(0, 1).unwrap()));
    running.advance(1_000).await?;
    let sent = segment.sent(0, 1).unwrap();
    assert!(sent > 0, "nothing was announced");
    assert_eq!(running.nodes[0].status().announcements_dropped, 0);
    segment.stall_beacon(0).unwrap();
    assert!(
        running
            .advance_until(0, 60_000, |s| s.announcements_dropped > 0)
            .await?,
        "{:?}",
        running.nodes[0].status()
    );
    assert_eq!(
        segment.sent(0, 1).unwrap(),
        sent,
        "the stalled beacon sent an announcement"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_node_on_twenty_attachments_is_announced_on_every_one() -> TestResult {
    let segment = Segment::new(2).unwrap();
    let on = |attachments: Vec<u32>| Spec {
        attachments,
        interface_poll_ms: 100,
        ..Spec::on_attachment_1(1)
    };
    let mut running = Running::default();
    running.start(Box::new(
        segment.start_with(0, on((1..=20).collect())).unwrap(),
    ));
    running.start(Box::new(segment.start_with(1, on(vec![20])).unwrap()));
    let id0 = segment.nodes.ids[0];
    assert!(
        running
            .advance_until(1, 10_000, |s| s.discovered.contains(&id0))
            .await?,
        "node 1 never heard node 0 on its twentieth attachment"
    );
    for attachment in 1..=20 {
        assert!(
            segment.sent(0, attachment).unwrap() > 0,
            "nothing announced on attachment {attachment}"
        );
    }
    Ok(())
}

const CHANNEL: ChannelId = ChannelId::from_bytes([7; 16]);
const WAIT_MS: u64 = 10_000;

fn is_request(event: &Event) -> bool {
    matches!(event, Event::Request { .. })
}

fn answered(id: RequestId) -> impl Fn(&Event) -> bool {
    move |event| matches!(event, Event::Answered { request, .. } if *request == id)
}

fn timed_out(id: RequestId) -> impl Fn(&Event) -> bool {
    move |event| matches!(event, Event::TimedOut { request } if *request == id)
}

#[tokio::test(start_paused = true)]
async fn a_full_writer_queue_ends_the_link_for_a_notification() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh_with(2, &[(0, 1)], 4 * note_len()).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&peer))
            .await?
    );
    assert_eq!(running.nodes[0].status().links_ended_full_queue, 0);
    stall_dialed_links_of(&net, 0).unwrap();
    for _ in 0..8 {
        drop(running.nodes[0].notify(peer, None, b"x".to_vec()));
    }
    let status = running.nodes[0].status();
    assert!(
        !status.adjacent.contains(&peer),
        "a link whose queue was full for a notification was kept"
    );
    assert_eq!(status.links_ended_full_queue, 1);
    assert_eq!(status.publishes_dropped, 0);
    assert!(
        running
            .advance_until(0, 3_000, |s| s.adjacent.contains(&peer)
                && s.reachable.contains(&peer))
            .await?,
        "the link was not made again"
    );
    running.nodes[0]
        .notify(peer, None, b"again".to_vec())
        .unwrap();
    assert_eq!(
        running.delivery(1, WAIT_MS).await?.map(|d| d.payload),
        Some(b"again".to_vec())
    );
    assert_eq!(running.nodes[0].status().links_ended_full_queue, 1);
    Ok(())
}

/// N5: a link cut with nothing waiting to be sent leaves nothing unsent.
#[tokio::test(start_paused = true)]
async fn a_link_cut_with_nothing_waiting_counts_no_unsent_frame() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&peer))
            .await?
    );
    running.advance(200).await?;
    cut(&net, 0, 1).unwrap();
    assert!(
        running
            .advance_until(0, 2_000, |s| !s.adjacent.contains(&peer))
            .await?,
        "the cut link was kept"
    );
    assert_eq!(running.nodes[0].status().frames_unsent_at_link_end, 0);
    assert_eq!(running.nodes[1].status().frames_unsent_at_link_end, 0);
    Ok(())
}

/// N5: notifications taken for a stalled link, one of them being handed to
/// it and the others waiting in its queue, are all counted when the link is cut.
#[tokio::test(start_paused = true)]
async fn a_link_cut_behind_a_stall_counts_every_frame_it_had_not_sent() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh_with(2, &[(0, 1)], 16 * note_len()).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&peer))
            .await?
    );
    running.advance(200).await?;
    stall_dialed_links_of(&net, 0).unwrap();
    for _ in 0..3 {
        running.nodes[0].notify(peer, None, b"x".to_vec()).unwrap();
    }
    running.advance(10).await?;
    cut(&net, 0, 1).unwrap();
    assert!(
        running
            .advance_until(0, 2_000, |s| !s.adjacent.contains(&peer))
            .await?,
        "the cut link was kept"
    );
    let status = running.nodes[0].status();
    assert_eq!(status.frames_unsent_at_link_end, 3, "{status:?}");
    assert_eq!(status.links_ended_full_queue, 0);
    Ok(())
}

/// N5, S14: a link ended because the messages for its peer passed their
/// limit counts the frames waiting for the peer, the one that passed the limit among
/// them, and the one being handed to the link.
#[tokio::test(start_paused = true)]
async fn a_full_writer_queue_counts_the_frames_it_had_not_sent() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh_with(2, &[(0, 1)], 3 * note_len()).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&peer))
            .await?
    );
    running.advance(200).await?;
    stall_dialed_links_of(&net, 0).unwrap();
    for _ in 0..8 {
        drop(running.nodes[0].notify(peer, None, b"x".to_vec()));
    }
    let status = running.nodes[0].status();
    assert_eq!(status.links_ended_full_queue, 1, "{status:?}");
    assert_eq!(status.publishes_dropped, 0);
    assert_eq!(status.frames_unsent_at_link_end, 5, "{status:?}");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_request_is_answered_across_three_runtimes() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh(3, &[(0, 1), (1, 2)]).unwrap();
    assert!(
        running
            .advance_until(0, 3_000, |s| s.reachable.contains(&ids[2]))
            .await?
    );
    assert!(!running.nodes[0].status().adjacent.contains(&ids[2]));
    let deadline = Duration::from_secs(5);
    let id = running.nodes[0]
        .request(ids[2], None, b"ask".to_vec(), deadline)
        .unwrap();
    let Some(Event::Request {
        claimed,
        channel,
        token,
        remaining,
        payload,
    }) = running.event(2, WAIT_MS, is_request).await?
    else {
        panic!("the request never reached the far node");
    };
    assert_eq!((claimed, channel, payload), (ids[0], None, b"ask".to_vec()));
    assert!(remaining <= deadline && remaining > Duration::from_secs(4));
    running.nodes[2].respond(token, b"answer".to_vec()).unwrap();
    assert_eq!(
        running.event(0, WAIT_MS, answered(id)).await?,
        Some(Event::Answered {
            request: id,
            payload: Some(b"answer".to_vec())
        })
    );
    assert_eq!(running.nodes[0].status().pending_requests, 0);
    running.advance(6_000).await?;
    assert!(
        !running.events(0).any(timed_out(id)),
        "an answered request also timed out"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_request_times_out_at_its_deadline_when_nobody_answers() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh_of(2, &[], QUIET_PROTO).unwrap();
    running.advance_only(0, 1_000).await?;
    let id = running.nodes[0]
        .request(
            ids[1],
            None,
            b"anyone".to_vec(),
            Duration::from_millis(2_500),
        )
        .unwrap();
    assert_eq!(
        running.event_only(0, 2_450, timed_out(id)).await?,
        None,
        "timed out before its deadline"
    );
    assert_eq!(
        running.event_only(0, 100, timed_out(id)).await?,
        Some(Event::TimedOut { request: id }),
        "the deadline did not wake the node"
    );
    let status = running.nodes[0].status();
    assert_eq!(status.pending_requests, 0);
    assert_eq!(status.counters.requests_timed_out, 1);

    for deadline in [Duration::ZERO, Duration::from_micros(999)] {
        let at_once = running.nodes[0]
            .request(ids[1], None, b"no time".to_vec(), deadline)
            .unwrap();
        assert_eq!(
            running.event_only(0, 1, timed_out(at_once)).await?,
            Some(Event::TimedOut { request: at_once }),
            "a request with no whole millisecond left did not end at once"
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn notifications_on_a_channel_arrive_in_order_and_an_unopened_channel_drops_them()
-> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let (a, b) = (ids[0], ids[1]);
    let unopened = ChannelId::from_bytes([8; 16]);
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&b))
            .await?
    );
    assert_eq!(
        running.nodes[0].notify(b, Some(CHANNEL), b"x".to_vec()),
        Err(RequestError::ChannelNotOpen {
            peer: b,
            channel: CHANNEL
        })
    );
    running.nodes[0].open_channel(b, CHANNEL).unwrap();
    running.nodes[0].open_channel(b, unopened).unwrap();
    running.nodes[1].open_channel(a, CHANNEL).unwrap();
    let sent: Vec<Vec<u8>> = (0..20u8).map(|n| vec![n]).collect();
    for payload in &sent {
        running.nodes[0]
            .notify(b, Some(CHANNEL), payload.clone())
            .unwrap();
    }
    running.nodes[0]
        .notify(b, Some(unopened), b"dropped".to_vec())
        .unwrap();
    running.nodes[0]
        .notify(b, None, b"marker".to_vec())
        .unwrap();
    let mut on_channel = Vec::new();
    let mut marked = false;
    while !marked || on_channel.len() < sent.len() {
        let Some(Event::Notification {
            claimed,
            channel,
            payload,
        }) = running
            .event(1, WAIT_MS, |e| matches!(e, Event::Notification { .. }))
            .await?
        else {
            panic!(
                "{} of {} arrived on the channel, marker {marked}",
                on_channel.len(),
                sent.len()
            );
        };
        assert_eq!(claimed, a);
        match channel {
            None => marked = true,
            Some(channel) => {
                assert_eq!(channel, CHANNEL, "a notification on an unopened channel");
                on_channel.push(payload);
            }
        }
    }
    assert_eq!(on_channel, sent);
    running.advance(100).await?;
    let counters = running.nodes[1].status().counters;
    assert_eq!(counters.notifications_unopened, 1);
    assert_eq!(counters.notifications_stale, 0);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn status_reports_pending_requests_open_channels_and_counters() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh(2, &[]).unwrap();
    let b = ids[1];
    let other = ChannelId::from_bytes([8; 16]);
    let stranger = NodeId::from_raw(99);
    let node = &mut running.nodes[0];
    let status = node.status();
    assert_eq!((status.pending_requests, status.open_channels), (0, 0));
    assert_eq!(status.counters, model::Counters::default());

    node.open_channel(b, CHANNEL).unwrap();
    node.open_channel(b, CHANNEL).unwrap();
    node.open_channel(b, other).unwrap();
    assert_eq!(node.status().open_channels, 2);
    node.close_channel(b, &other);
    assert_eq!(node.status().open_channels, 1);

    assert_eq!(
        node.request(stranger, None, b"?".to_vec(), Duration::from_secs(1)),
        Err(RequestError::NotFound(stranger))
    );
    assert_eq!(
        node.open_channel(stranger, CHANNEL),
        Err(RequestError::NotFound(stranger))
    );
    assert_eq!(
        node.notify(b, None, b"?".to_vec()),
        Err(RequestError::NoRoute(b))
    );
    assert_eq!(
        node.request(b, Some(other), b"?".to_vec(), Duration::from_secs(1)),
        Err(RequestError::ChannelNotOpen {
            peer: b,
            channel: other
        })
    );
    assert_eq!(
        node.request(b, None, vec![0; MAX_FRAME_LEN], Duration::from_secs(1)),
        Err(RequestError::PayloadTooLarge)
    );
    assert_eq!(node.status().pending_requests, 0);

    node.request(b, Some(CHANNEL), b"long".to_vec(), Duration::MAX)
        .unwrap();
    let short = node
        .request(b, None, b"short".to_vec(), Duration::from_millis(500))
        .unwrap();
    assert_eq!(node.status().pending_requests, 2);
    assert_eq!(
        running.event_only(0, 1_000, timed_out(short)).await?,
        Some(Event::TimedOut { request: short })
    );
    let status = running.nodes[0].status();
    assert_eq!(status.pending_requests, 1);
    assert_eq!(status.counters.requests_timed_out, 1);
    assert_eq!(status.counters.requests_timed_out_early, 0);

    let node = &mut running.nodes[0];
    for k in 1..MAX_OPEN_CHANNELS {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&u64::try_from(k)?.to_be_bytes());
        node.open_channel(b, ChannelId::from_bytes(bytes)).unwrap();
    }
    assert_eq!(node.status().open_channels, MAX_OPEN_CHANNELS);
    assert_eq!(
        node.open_channel(b, other),
        Err(RequestError::TooManyChannels)
    );
    node.open_channel(b, CHANNEL).unwrap();
    Ok(())
}

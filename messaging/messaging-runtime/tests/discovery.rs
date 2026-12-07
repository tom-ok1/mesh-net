//! Runtimes on a segment, an in-memory beacon that carries the announcements of
//! each node to the others on the same attachment, with tokio's clock paused:
//! discovery without static dials, attachments that come and go, a second link to a
//! peer heard on a preferred attachment, the neighbour limit, and the notices and
//! announcements a node drops when its owner or its beacon cannot keep up.

mod members;
pub mod net;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use messaging_link::{Attachment, Beacon, BeaconEvent, LinkError, LinkErrorKind, Preference};
use messaging_proto::{Core, ORDERED, PeeringConfig};
use messaging_runtime::{LinkRuntime, Notice, RuntimeConfig};
use model_testkit::running::Running;
use tokio::sync::mpsc;

use crate::net::{
    FAST_PEERING, MESH_PROTO, MemTransport, Nodes, TestResult, WAIT_MS, attempts,
    data_begun_on_each, lane_logs_of, link_lane, live_links,
};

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

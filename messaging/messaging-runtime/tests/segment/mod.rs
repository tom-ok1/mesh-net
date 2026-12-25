//! A segment: an in-memory beacon that carries the announcements of each node to
//! the others on the same attachment, and the runtimes that discover each other on
//! it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use messaging_link::{
    AttachmentId, Beacon, BeaconEvent, ExtraCost, LinkError, LinkErrorKind, NoBeacon,
};
use messaging_proto::{Core, PeeringConfig};
use messaging_runtime::{LinkRuntime, Notices, RuntimeConfig};
use tokio::sync::mpsc;

use crate::net::{FAST_PEERING, MESH_PROTO, MemTransport, Nodes, Place, TestResult, seeds};

#[derive(Debug)]
pub struct Member {
    pub events: mpsc::UnboundedSender<BeaconEvent>,
    pub wanted: BTreeSet<u32>,
    pub reported: BTreeSet<u32>,
    pub extra_costs: BTreeMap<u32, ExtraCost>,
    pub dialable: bool,
    pub spare_addrs: usize,
    pub spare_routable: usize,
    pub sent: BTreeMap<u32, u64>,
    pub stalled: bool,
    pub recv_errors: usize,
}

#[derive(Debug, Default)]
pub struct Bus {
    pub members: BTreeMap<usize, Member>,
}

#[derive(Debug)]
pub struct MemBeacon {
    pub me: usize,
    pub bus: Arc<Mutex<Bus>>,
    pub rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<BeaconEvent>>,
}

/// `count` addresses no node is dialed at.
fn spare(count: usize) -> impl Iterator<Item = Vec<u8>> {
    (0..count).map(|spare| format!("spare {spare}").into_bytes())
}

fn addr_on(attachment: u32, node: usize) -> Vec<u8> {
    let mut bytes = attachment.to_be_bytes().to_vec();
    bytes.extend_from_slice(&node.to_be_bytes());
    bytes
}

impl Beacon for MemBeacon {
    type Addr = Place;

    fn decode_addr(&self, attachment: AttachmentId, bytes: &[u8]) -> Option<Place> {
        let (scope, node) = bytes.split_at_checked(4)?;
        if scope != attachment.as_raw().to_be_bytes() {
            return None;
        }
        Some(Place {
            over: attachment,
            node: usize::from_be_bytes(node.try_into().ok()?),
        })
    }

    async fn send(&self, attachment: AttachmentId, datagram: Vec<u8>) -> Result<(), LinkError> {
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
        let index = attachment.as_raw();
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
            let mut addrs = if me.dialable {
                vec![addr_on(*index, self.me)]
            } else {
                Vec::new()
            };
            addrs.extend(spare(me.spare_addrs));
            drop(me.events.send(BeaconEvent::AttachmentUp {
                attachment: AttachmentId::from_raw(*index),
                addrs,
                routable: spare(me.spare_routable).collect(),
                extra_cost: me.extra_costs.get(index).copied().unwrap_or_default(),
            }));
        }
        for index in me.reported.difference(&me.wanted) {
            drop(me.events.send(BeaconEvent::AttachmentDown {
                attachment: AttachmentId::from_raw(*index),
            }));
        }
        me.reported = me.wanted.clone();
        Ok(())
    }

    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        if let Ok(mut bus) = self.bus.lock()
            && let Some(me) = bus.members.get_mut(&self.me)
            && me.recv_errors > 0
        {
            me.recv_errors -= 1;
            return Err(LinkError::new(LinkErrorKind::Transport));
        }
        self.rx
            .lock()
            .await
            .recv()
            .await
            .ok_or(LinkError::new(LinkErrorKind::Closed))
    }
}

#[derive(Debug)]
pub struct Spec {
    pub start_seq: u64,
    pub attachments: Vec<u32>,
    /// What the beacon adds to the cost of the links on each attachment, 0 if absent.
    pub extra_costs: BTreeMap<u32, ExtraCost>,
    pub dialable: bool,
    /// How many addresses the beacon reports beside the one the node is dialed at.
    pub spare_addrs: usize,
    /// How many addresses the beacon reports that any node can dial from any attachment.
    pub spare_routable: usize,
    pub max_neighbors: usize,
    pub dial: Vec<usize>,
    pub interface_poll_ms: u64,
    /// How many times the beacon fails to receive, at once, before it receives.
    pub recv_errors: usize,
}

impl Spec {
    #[must_use]
    pub fn on_attachment_1(start_seq: u64) -> Self {
        Self {
            start_seq,
            attachments: vec![1],
            extra_costs: BTreeMap::new(),
            dialable: true,
            spare_addrs: 0,
            spare_routable: 0,
            max_neighbors: FAST_PEERING.max_neighbors,
            dial: Vec::new(),
            interface_poll_ms: RuntimeConfig::default().interface_poll_ms,
            recv_errors: 0,
        }
    }
}

#[derive(Debug)]
pub struct Segment {
    pub nodes: Nodes,
    pub bus: Arc<Mutex<Bus>>,
}

impl Segment {
    pub fn new(n: usize) -> TestResult<Self> {
        Ok(Self {
            nodes: Nodes::new(n)?,
            bus: Arc::new(Mutex::new(Bus::default())),
        })
    }

    pub fn core(&self, i: usize, peering: PeeringConfig, started_ms: u64) -> TestResult<Core> {
        self.nodes
            .core(i, u64::try_from(i)?, started_ms, MESH_PROTO, peering)
    }

    pub fn start(
        &self,
        i: usize,
        start_seq: u64,
    ) -> TestResult<LinkRuntime<MemTransport, MemBeacon>> {
        let (runtime, _) = self.start_with(i, Spec::on_attachment_1(start_seq))?;
        Ok(runtime)
    }

    pub fn start_with(
        &self,
        i: usize,
        spec: Spec,
    ) -> TestResult<(LinkRuntime<MemTransport, MemBeacon>, Notices)> {
        let (events, rx) = mpsc::unbounded_channel();
        self.bus.lock().map_err(|_| "poisoned")?.members.insert(
            i,
            Member {
                events,
                wanted: spec.attachments.into_iter().collect(),
                reported: BTreeSet::new(),
                extra_costs: spec.extra_costs,
                dialable: spec.dialable,
                spare_addrs: spec.spare_addrs,
                spare_routable: spec.spare_routable,
                sent: BTreeMap::new(),
                stalled: false,
                recv_errors: spec.recv_errors,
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
        Ok(LinkRuntime::new(
            self.core(i, peering, spec.start_seq)?,
            self.nodes.transport(i)?,
            beacon,
            seeds(spec.dial),
            RuntimeConfig {
                interface_poll_ms: spec.interface_poll_ms,
            },
        ))
    }

    pub fn start_plain(
        &self,
        i: usize,
        dial: Vec<usize>,
    ) -> TestResult<LinkRuntime<MemTransport, NoBeacon<Place>>> {
        let (runtime, _) = LinkRuntime::new(
            self.core(i, PeeringConfig::default(), 1)?,
            self.nodes.transport(i)?,
            NoBeacon::default(),
            seeds(dial),
            RuntimeConfig::default(),
        );
        Ok(runtime)
    }

    pub fn set_attachment(&self, i: usize, attachment: u32, up: bool) -> TestResult {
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
    pub fn stall_beacon(&self, i: usize) -> TestResult {
        let mut bus = self.bus.lock().map_err(|_| "poisoned")?;
        bus.members.get_mut(&i).ok_or("no such member")?.stalled = true;
        Ok(())
    }

    /// How many of its errors to receive node `i`'s beacon has yet to give.
    pub fn recv_errors(&self, i: usize) -> TestResult<usize> {
        let bus = self.bus.lock().map_err(|_| "poisoned")?;
        Ok(bus.members.get(&i).ok_or("no such member")?.recv_errors)
    }

    /// Has node `i`'s beacon give `event`.
    pub fn say(&self, i: usize, event: BeaconEvent) -> TestResult {
        let bus = self.bus.lock().map_err(|_| "poisoned")?;
        let member = bus.members.get(&i).ok_or("no such member")?;
        member
            .events
            .send(event)
            .map_err(|_| "the beacon is gone")?;
        Ok(())
    }

    pub fn sent(&self, i: usize, attachment: u32) -> TestResult<u64> {
        let bus = self.bus.lock().map_err(|_| "poisoned")?;
        let member = bus.members.get(&i).ok_or("no such member")?;
        Ok(member.sent.get(&attachment).copied().unwrap_or(0))
    }
}

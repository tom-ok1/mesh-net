//! Several owned nodes in one test. A node runs only while its `next` is awaited
//! (docs/adr/0017-owned-messaging-node.md), so a test turns its nodes together and
//! keeps every event each was handed.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use messaging_node::{
    Event, Issuer, MemberRecord, MeshId, Messaging, NodeId, RuntimeError, Topic, public_key,
};

pub(crate) type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// The mesh the nodes of a test are members of (docs/adr/0044).
pub(crate) const MESH: MeshId = MeshId::from_bytes([0x4d; 16]);

/// The public key of the test mesh's issuer.
pub(crate) fn issuer() -> [u8; 32] {
    Issuer::from_seed([0xee; 32]).public_key()
}

/// The records of `nodes`, each a number and the seed of its key, signed by the
/// test mesh's issuer.
pub(crate) fn records(nodes: &[(NodeId, [u8; 32])]) -> Vec<MemberRecord> {
    let issuer = Issuer::from_seed([0xee; 32]);
    nodes
        .iter()
        .filter_map(|(id, seed)| issuer.issue(MESH, *id, public_key(*seed), 1).ok())
        .collect()
}

type Next<'a> = Pin<Box<dyn Future<Output = Result<Event, RuntimeError>> + 'a>>;

/// How a notification or a publish an owner was handed arrived.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Source {
    /// A notification that names no channel, from the sender it claims.
    Notified { claimed: NodeId },
    /// A publish, from its verified origin, on its topic.
    Published { origin: NodeId, topic: Topic },
}

/// A notification or a publish an owner was handed, by how it arrived.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Delivery {
    pub(crate) from: Source,
    pub(crate) payload: Vec<u8>,
}

fn as_delivery(event: &Event) -> Option<Delivery> {
    match event {
        Event::Notification {
            claimed,
            channel: None,
            payload,
        } => Some(Delivery {
            from: Source::Notified { claimed: *claimed },
            payload: payload.clone(),
        }),
        Event::Published {
            origin,
            topic,
            payload,
        } => Some(Delivery {
            from: Source::Published {
                origin: *origin,
                topic: topic.clone(),
            },
            payload: payload.clone(),
        }),
        _ => None,
    }
}

/// The nodes of one test, by index.
#[derive(Default)]
pub(crate) struct Running {
    pub(crate) nodes: Vec<Box<dyn Messaging>>,
    events: Vec<VecDeque<Event>>,
}

/// Awaits `next` of every node until one is delivered a payload. The other nodes'
/// `next` are dropped unfinished.
async fn turn(nodes: &mut [Box<dyn Messaging>]) -> Result<(usize, Event), RuntimeError> {
    let mut waiting: Vec<(usize, Next<'_>)> = nodes
        .iter_mut()
        .enumerate()
        .map(|(i, node)| {
            let next: Next<'_> = Box::pin(node.next());
            (i, next)
        })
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

fn file(events: &mut Vec<VecDeque<Event>>, i: usize, event: Event) {
    if events.len() <= i {
        events.resize_with(i + 1, VecDeque::new);
    }
    if let Some(queue) = events.get_mut(i) {
        queue.push_back(event);
    }
}

fn take_first(
    queue: Option<&mut VecDeque<Event>>,
    wanted: &impl Fn(&Event) -> bool,
) -> Option<Event> {
    let queue = queue?;
    let at = queue.iter().position(wanted)?;
    queue.remove(at)
}

impl Running {
    /// Adds a node at the next index.
    pub(crate) fn start(&mut self, node: Box<dyn Messaging>) {
        self.nodes.push(node);
    }

    /// Lets `time` pass with every node running.
    pub(crate) async fn advance(&mut self, time: Duration) -> Result<(), RuntimeError> {
        let Self { nodes, events } = self;
        let turning = async {
            loop {
                let (i, event) = turn(nodes).await?;
                file(events, i, event);
            }
        };
        match tokio::time::timeout(time, turning).await {
            Ok(failed) => failed,
            Err(_) => Ok(()),
        }
    }

    /// The next payload delivered to node `i`, or `None` if none arrives `within`.
    pub(crate) async fn delivery(
        &mut self,
        i: usize,
        within: Duration,
    ) -> Result<Option<Delivery>, RuntimeError> {
        let event = self
            .event(i, within, |event| as_delivery(event).is_some())
            .await?;
        Ok(event.as_ref().and_then(as_delivery))
    }

    /// The first event of node `i` that `wanted` accepts, or `None` if none is
    /// returned `within`. The events it does not take stay for later calls.
    pub(crate) async fn event(
        &mut self,
        i: usize,
        within: Duration,
        wanted: impl Fn(&Event) -> bool,
    ) -> Result<Option<Event>, RuntimeError> {
        let Self { nodes, events } = self;
        let waiting = async {
            loop {
                if let Some(event) = take_first(events.get_mut(i), &wanted) {
                    return Ok(event);
                }
                let (to, event) = turn(nodes).await?;
                file(events, to, event);
            }
        };
        match tokio::time::timeout(within, waiting).await {
            Ok(event) => event.map(Some),
            Err(_) => Ok(None),
        }
    }
}

//! Several owned nodes in one test. A node runs only while its `next` is awaited
//! (docs/adr/0017-owned-messaging-node.md), so a test turns its nodes together and
//! keeps what each was delivered.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use messaging_node::{Event, MessagingNode, RuntimeError, Source};

pub(crate) type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

type Next<'a> = Pin<Box<dyn Future<Output = Result<Event, RuntimeError>> + 'a>>;

/// A notification or a publish an owner was handed, by how it arrived.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Delivery {
    pub(crate) from: Source,
    pub(crate) payload: Vec<u8>,
}

fn delivery(event: Event) -> Option<Delivery> {
    match event {
        Event::Notification {
            claimed,
            channel: None,
            payload,
        } => Some(Delivery {
            from: Source::Sent { claimed },
            payload,
        }),
        Event::Published {
            origin,
            topic,
            payload,
        } => Some(Delivery {
            from: Source::Published { origin, topic },
            payload,
        }),
        _ => None,
    }
}

/// The nodes of one test, by index.
#[derive(Default)]
pub(crate) struct Running {
    pub(crate) nodes: Vec<MessagingNode>,
    delivered: Vec<VecDeque<Delivery>>,
}

/// Awaits `next` of every node until one is delivered a payload. The other nodes'
/// `next` are dropped unfinished.
async fn turn(nodes: &mut [MessagingNode]) -> Result<(usize, Event), RuntimeError> {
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

fn file(delivered: &mut Vec<VecDeque<Delivery>>, i: usize, event: Event) {
    let Some(delivery) = delivery(event) else {
        return;
    };
    if delivered.len() <= i {
        delivered.resize_with(i + 1, VecDeque::new);
    }
    if let Some(queue) = delivered.get_mut(i) {
        queue.push_back(delivery);
    }
}

impl Running {
    /// Adds a node at the next index.
    pub(crate) fn start(&mut self, node: MessagingNode) {
        self.nodes.push(node);
    }

    /// Lets `time` pass with every node running.
    pub(crate) async fn advance(&mut self, time: Duration) -> Result<(), RuntimeError> {
        let Self { nodes, delivered } = self;
        let turning = async {
            loop {
                let (i, event) = turn(nodes).await?;
                file(delivered, i, event);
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
        let Self { nodes, delivered } = self;
        let waiting = async {
            loop {
                if let Some(delivery) = delivered.get_mut(i).and_then(VecDeque::pop_front) {
                    return Ok(delivery);
                }
                let (to, event) = turn(nodes).await?;
                file(delivered, to, event);
            }
        };
        match tokio::time::timeout(within, waiting).await {
            Ok(delivery) => delivery.map(Some),
            Err(_) => Ok(None),
        }
    }
}

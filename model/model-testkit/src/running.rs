use std::collections::VecDeque;
use std::task::Poll;
use std::time::Duration;

use model::{IncomingEvent as Event, Messaging, NextEvent, NodeId, RuntimeError, Status, Topic};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Source {
    Notified { claimed: NodeId },
    Published { origin: NodeId, topic: Topic },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delivery {
    pub from: Source,
    pub payload: Vec<u8>,
}

impl Delivery {
    #[must_use]
    pub fn of(event: &Event) -> Option<Self> {
        match event {
            Event::Notification {
                claimed,
                channel: None,
                payload,
            } => Some(Self {
                from: Source::Notified { claimed: *claimed },
                payload: payload.clone(),
            }),
            Event::Published {
                origin,
                topic,
                payload,
            } => Some(Self {
                from: Source::Published {
                    origin: *origin,
                    topic: topic.clone(),
                },
                payload: payload.clone(),
            }),
            _ => None,
        }
    }
}

#[derive(Debug, Default)]
pub struct Running {
    pub nodes: Vec<Box<dyn Messaging>>,
    events: Vec<VecDeque<Event>>,
}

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
    pub fn start(&mut self, node: Box<dyn Messaging>) {
        self.nodes.push(node);
    }

    pub fn stop_last(&mut self) {
        self.nodes.pop();
    }

    #[must_use]
    pub fn status(&self, i: usize) -> Option<Status> {
        self.nodes.get(i).map(|node| node.status())
    }

    pub fn events(&self, i: usize) -> impl Iterator<Item = &Event> {
        self.events.get(i).into_iter().flatten()
    }

    pub async fn advance(&mut self, ms: u64) -> Result<(), RuntimeError> {
        self.turn_for(None, ms).await
    }

    pub async fn advance_only(&mut self, i: usize, ms: u64) -> Result<(), RuntimeError> {
        self.turn_for(Some(i), ms).await
    }

    pub async fn advance_until(
        &mut self,
        i: usize,
        max_ms: u64,
        done: impl Fn(&Status) -> bool,
    ) -> Result<bool, RuntimeError> {
        for _ in 0..max_ms / 50 {
            self.advance(50).await?;
            if self.status(i).is_some_and(|status| done(&status)) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub async fn until(
        &mut self,
        ms: u64,
        done: impl Fn(&Self) -> bool,
    ) -> Result<bool, RuntimeError> {
        for _ in 0..ms / 10 {
            if done(self) {
                return Ok(true);
            }
            self.advance(10).await?;
        }
        Ok(done(self))
    }

    pub async fn event(
        &mut self,
        i: usize,
        ms: u64,
        wanted: impl Fn(&Event) -> bool,
    ) -> Result<Option<Event>, RuntimeError> {
        self.take(i, None, ms, wanted).await
    }

    pub async fn event_only(
        &mut self,
        i: usize,
        ms: u64,
        wanted: impl Fn(&Event) -> bool,
    ) -> Result<Option<Event>, RuntimeError> {
        self.take(i, Some(i), ms, wanted).await
    }

    pub async fn delivery(&mut self, i: usize, ms: u64) -> Result<Option<Delivery>, RuntimeError> {
        let event = self
            .event(i, ms, |event| Delivery::of(event).is_some())
            .await?;
        Ok(event.as_ref().and_then(Delivery::of))
    }

    async fn turn_for(&mut self, only: Option<usize>, ms: u64) -> Result<(), RuntimeError> {
        let Self { nodes, events } = self;
        let turning = async {
            loop {
                let (i, event) = turn(nodes, only).await?;
                file(events, i, event);
            }
        };
        match tokio::time::timeout(Duration::from_millis(ms), turning).await {
            Ok(failed) => failed,
            Err(_) => Ok(()),
        }
    }

    async fn take(
        &mut self,
        i: usize,
        only: Option<usize>,
        ms: u64,
        wanted: impl Fn(&Event) -> bool,
    ) -> Result<Option<Event>, RuntimeError> {
        let Self { nodes, events } = self;
        let waiting = async {
            loop {
                if let Some(event) = take_first(events.get_mut(i), &wanted) {
                    return Ok(event);
                }
                let (to, event) = turn(nodes, only).await?;
                file(events, to, event);
            }
        };
        match tokio::time::timeout(Duration::from_millis(ms), waiting).await {
            Ok(event) => event.map(Some),
            Err(_) => Ok(None),
        }
    }
}

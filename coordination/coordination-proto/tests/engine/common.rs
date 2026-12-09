use std::time::Duration;

use coordination_proto::wire::{Message, TaskStatus};
use coordination_proto::{
    Diagnostic, Engine, EntityId, EntityKind, Event, NewEntity, NewTask, Output, Purpose,
    RequestTag, TaskId, TaskKind, TaskState, TaskView, Time,
};
use model::{ChannelId, Event as MessagingEvent, NodeId, Pattern, RequestId, Topic};

pub(crate) trait Happened {
    fn handle_answered(&mut self, now: Time, request: RequestId, payload: Option<&[u8]>);
    fn handle_timed_out(&mut self, now: Time, request: RequestId);
    fn handle_unreachable(&mut self, now: Time, node: NodeId);
    fn handle_restarted(&mut self, now: Time, node: NodeId);
    fn handle_peer_restarted(&mut self, now: Time, peer: NodeId, channel: ChannelId);
}

impl Happened for Engine {
    fn handle_answered(&mut self, now: Time, request: RequestId, payload: Option<&[u8]>) {
        let payload = payload.map(<[u8]>::to_vec);
        let event = MessagingEvent::Answered { request, payload };
        assert!(self.handle_event(now, event).is_none());
    }

    fn handle_timed_out(&mut self, now: Time, request: RequestId) {
        let event = MessagingEvent::TimedOut { request };
        assert!(self.handle_event(now, event).is_none());
    }

    fn handle_unreachable(&mut self, now: Time, node: NodeId) {
        assert!(
            self.handle_event(now, MessagingEvent::Unreachable(node))
                .is_none()
        );
    }

    fn handle_restarted(&mut self, now: Time, node: NodeId) {
        assert!(
            self.handle_event(now, MessagingEvent::Restarted(node))
                .is_none()
        );
    }

    fn handle_peer_restarted(&mut self, now: Time, peer: NodeId, channel: ChannelId) {
        let event = MessagingEvent::ChannelPeerRestarted { peer, channel };
        assert!(self.handle_event(now, event).is_none());
    }
}

pub(crate) const KIND: TaskKind = TaskKind::from_raw(7);

pub(crate) fn node(n: u8) -> NodeId {
    NodeId::from_raw(u16::from(n))
}

pub(crate) fn engine(n: u8) -> Engine {
    let mut e = Engine::new(node(n), 1_000, [n; 32]);
    if let Ok(everything) = Pattern::prefix(Vec::new()) {
        assert_eq!(e.subscribe(everything), Ok(()));
    }
    outputs(&mut e);
    e
}

pub(crate) fn topic(s: &str) -> TestResult<Topic> {
    Ok(Topic::new(s.as_bytes())?)
}

pub(crate) fn at(ms: u64) -> Time {
    Time::from_millis(ms)
}

pub(crate) fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

pub(crate) type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

pub(crate) fn eid(s: &str) -> TestResult<EntityId> {
    Ok(EntityId::new(s)?)
}

pub(crate) fn new_entity(
    id: &str,
    lifetime_ms: u64,
    accepts: Vec<TaskKind>,
) -> TestResult<NewEntity> {
    Ok(NewEntity {
        id: eid(id)?,
        kind: EntityKind::from_raw(1),
        lifetime: Duration::from_millis(lifetime_ms),
        accepts,
        live: true,
        body: Vec::new(),
    })
}

pub(crate) fn new_task(lifetime_ms: u64) -> TestResult<NewTask> {
    Ok(NewTask {
        assignee: eid("e")?,
        kind: KIND,
        lifetime: Duration::from_millis(lifetime_ms),
        spec: b"go".to_vec(),
    })
}

pub(crate) fn outputs(e: &mut Engine) -> Vec<Output> {
    let mut out = Vec::new();
    while let Some(o) = e.poll_output() {
        if let Output::Request { tag, .. } = &o {
            e.request_sent(*tag, id_of(*tag));
        }
        out.push(o);
    }
    out
}

pub(crate) fn id_of(tag: RequestTag) -> RequestId {
    let mut first = [0u8; 8];
    first.copy_from_slice(&tag.task.as_bytes()[..8]);
    let purpose = match tag.purpose {
        Purpose::Create => 0,
        Purpose::Cancel => 1,
        Purpose::Done => 2,
    };
    RequestId::from_raw(
        u64::from_le_bytes(first)
            .wrapping_mul(3)
            .wrapping_add(purpose),
    )
}

pub(crate) fn published(e: &mut Engine) -> Vec<(Topic, Vec<u8>)> {
    outputs(e)
        .into_iter()
        .filter_map(|o| match o {
            Output::Publish { topic, payload } => Some((topic, payload)),
            _ => None,
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Req {
    pub(crate) dst: NodeId,
    pub(crate) channel: ChannelId,
    pub(crate) payload: Vec<u8>,
    pub(crate) deadline: Duration,
    pub(crate) tag: RequestTag,
}

impl Req {
    pub(crate) fn id(&self) -> RequestId {
        id_of(self.tag)
    }
}

pub(crate) fn requests(out: &[Output]) -> Vec<Req> {
    out.iter()
        .filter_map(|o| match o {
            Output::Request {
                dst,
                channel,
                payload,
                deadline,
                tag,
            } => Some(Req {
                dst: *dst,
                channel: *channel,
                payload: payload.clone(),
                deadline: *deadline,
                tag: *tag,
            }),
            _ => None,
        })
        .collect()
}

pub(crate) fn notifications(out: &[Output]) -> Vec<(NodeId, ChannelId, Vec<u8>)> {
    out.iter()
        .filter_map(|o| match o {
            Output::Notify {
                dst,
                channel,
                payload,
            } => Some((*dst, *channel, payload.clone())),
            _ => None,
        })
        .collect()
}

pub(crate) fn sends_anything(out: &[Output]) -> bool {
    out.iter()
        .any(|o| matches!(o, Output::Request { .. } | Output::Notify { .. }))
}

pub(crate) fn channels(out: &[Output]) -> Vec<Output> {
    out.iter()
        .filter(|o| matches!(o, Output::OpenChannel { .. } | Output::CloseChannel { .. }))
        .cloned()
        .collect()
}

pub(crate) fn offered(out: &[Output]) -> Vec<TaskView> {
    out.iter()
        .filter_map(|o| match o {
            Output::Event(Event::TaskOffered(v)) => Some(v.clone()),
            _ => None,
        })
        .collect()
}

pub(crate) fn lost(out: &[Output]) -> Vec<TaskView> {
    out.iter()
        .filter_map(|o| match o {
            Output::Event(Event::TaskLost(v)) => Some(v.clone()),
            _ => None,
        })
        .collect()
}

pub(crate) fn changed(out: &[Output]) -> Vec<TaskView> {
    out.iter()
        .filter_map(|o| match o {
            Output::Event(Event::TaskChanged(v)) => Some(v.clone()),
            _ => None,
        })
        .collect()
}

pub(crate) fn cancel_requests(out: &[Output]) -> Vec<TaskView> {
    out.iter()
        .filter_map(|o| match o {
            Output::Event(Event::TaskCancelRequested(v)) => Some(v.clone()),
            _ => None,
        })
        .collect()
}

pub(crate) fn diagnostics(out: &[Output]) -> Vec<Diagnostic> {
    out.iter()
        .filter_map(|o| match o {
            Output::Diagnostic(d) => Some(d.clone()),
            _ => None,
        })
        .collect()
}

pub(crate) fn decode(bytes: &[u8]) -> TestResult<Message> {
    Ok(Message::decode(bytes)?)
}

pub(crate) fn encode(m: &Message) -> TestResult<Vec<u8>> {
    Ok(m.encode()?)
}

pub(crate) fn state_of(response: &[u8]) -> TestResult<TaskState> {
    match decode(response)? {
        Message::Status(s) => Ok(s.state),
        other => Err(format!("not a Status: {other:?}").into()),
    }
}

pub(crate) fn status(id: TaskId, state: TaskState, detail: &[u8]) -> TestResult<Vec<u8>> {
    encode(&Message::Status(TaskStatus {
        task: id,
        author: node(1),
        owner: node(2),
        assignee: eid("e")?,
        kind: KIND,
        state,
        detail: detail.to_vec(),
    }))
}

pub(crate) fn one<T: std::fmt::Debug>(items: Vec<T>) -> TestResult<T> {
    let [item] = <[T; 1]>::try_from(items).map_err(|v| format!("expected one, got {v:?}"))?;
    Ok(item)
}

pub(crate) fn tag(task: TaskId, purpose: Purpose) -> RequestTag {
    RequestTag { task, purpose }
}

pub(crate) struct Pair {
    pub(crate) author: Engine,
    pub(crate) owner: Engine,
}

impl Pair {
    pub(crate) fn unlinked() -> TestResult<Self> {
        let mut owner = engine(2);
        owner.publish_entity(at(0), new_entity("e", 600_000, vec![KIND])?)?;
        let mut author = engine(1);
        for (t, p) in published(&mut owner) {
            author.handle_published(at(0), node(2), &t, &p);
        }
        outputs(&mut author);
        Ok(Self { author, owner })
    }

    pub(crate) fn new() -> TestResult<Self> {
        let mut p = Self::unlinked()?;
        p.author.handle_reachable(at(0), node(2));
        p.owner.handle_reachable(at(0), node(1));
        Ok(p)
    }

    pub(crate) fn create(&mut self, now: u64, lifetime_ms: u64) -> TestResult<(TaskId, Req)> {
        let view = self.author.create_task(at(now), new_task(lifetime_ms)?)?;
        let out = outputs(&mut self.author);
        Ok((view.id, one(requests(&out))?))
    }

    pub(crate) fn deliver(
        &mut self,
        now: u64,
        req: &Req,
        remaining_ms: u64,
    ) -> (Vec<u8>, Vec<Output>) {
        let response = self.owner.handle_request(
            at(now),
            node(1),
            Some(req.channel),
            ms(remaining_ms),
            &req.payload,
        );
        (response, outputs(&mut self.owner))
    }

    pub(crate) fn answer(&mut self, now: u64, req: &Req, response: &[u8]) -> Vec<Output> {
        self.author
            .handle_answered(at(now), req.id(), Some(response));
        outputs(&mut self.author)
    }

    pub(crate) fn created(&mut self, now: u64, lifetime_ms: u64) -> TestResult<TaskId> {
        let (id, create) = self.create(now, lifetime_ms)?;
        let (response, _) = self.deliver(now, &create, lifetime_ms);
        self.answer(now, &create, &response);
        Ok(id)
    }

    pub(crate) fn cancel(&mut self, now: u64, id: TaskId) -> TestResult<Req> {
        self.author.cancel_task(at(now), id)?;
        let out = outputs(&mut self.author);
        one(requests(&out))
    }

    pub(crate) fn relay_from_owner(&mut self, now: u64) {
        for o in outputs(&mut self.owner) {
            match o {
                Output::Notify {
                    channel, payload, ..
                } => {
                    self.author
                        .handle_notification(at(now), node(2), Some(channel), &payload);
                }
                Output::Request {
                    channel,
                    payload,
                    deadline,
                    tag,
                    ..
                } => {
                    let response = self.author.handle_request(
                        at(now),
                        node(2),
                        Some(channel),
                        deadline,
                        &payload,
                    );
                    self.owner
                        .handle_answered(at(now), id_of(tag), Some(&response));
                }
                _ => {}
            }
        }
    }
}

pub(crate) fn bare(n: u8) -> Engine {
    Engine::new(node(n), 1_000, [n; 32])
}

pub(crate) fn pattern(s: &str) -> TestResult<Pattern> {
    Ok(s.parse()?)
}

use std::time::Duration;

use coordination_proto::{
    AgentDecision, AgentEvent, AgentSessionId, CallId, Diagnostic, Engine, EntityId, EntityKind,
    Fault, NewEntity, NewTask, Outcome, Output, Report, TaskId, TaskKey, TaskKind, TaskState, Time,
    protocol::{DONE, FEEDBACK, RUN, Request, Response},
};
use model::{NodeId, Pattern, Topic};
use prost::Message as _;

pub(crate) const KIND: TaskKind = TaskKind::from_raw(7);

pub(crate) fn node(n: u8) -> NodeId {
    NodeId::from_raw(u16::from(n))
}

pub(crate) fn engine(n: u8) -> Engine {
    let mut e = bare(n);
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

pub(crate) fn outputs(e: &mut Engine) -> Vec<Output> {
    std::iter::from_fn(|| e.poll_output()).collect()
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

pub(crate) fn diagnostics(out: &[Output]) -> Vec<Diagnostic> {
    out.iter()
        .filter_map(|o| match o {
            Output::Diagnostic(d) => Some(d.clone()),
            _ => None,
        })
        .collect()
}

pub(crate) fn bare(n: u8) -> Engine {
    Engine::new(node(n), 1000)
}

pub(crate) fn pattern(s: &str) -> TestResult<Pattern> {
    Ok(s.parse()?)
}

pub(crate) const SUCCESS: TaskState = TaskState::Done(Outcome::Ok);
pub(crate) const CANCELLED: TaskState = TaskState::Done(Outcome::Cancelled);
pub(crate) const RUNNING: TaskState = TaskState::Running;

pub(crate) fn request() -> Request {
    Request {
        op: RUN,
        id: vec![9; 16],
        entity: "e".into(),
        kind: KIND.as_raw(),
        spec: b"go".to_vec(),
        ..Request::default()
    }
}
pub(crate) fn owner() -> TestResult<Engine> {
    let mut e = engine(2);
    e.publish_entity(at(0), new_entity("e", 60_000, vec![KIND])?)?;
    outputs(&mut e);
    Ok(e)
}
use model::{Event, RequestId, ResponseToken};

pub(crate) fn key() -> TaskKey {
    TaskKey {
        owner: node(2),
        id: TaskId::from_bytes([9; 16]),
    }
}
pub(crate) fn task() -> TestResult<NewTask> {
    Ok(NewTask {
        assignee: eid("e")?,
        kind: KIND,
        spec: b"go".to_vec(),
        lifetime: ms(10_000),
    })
}
pub(crate) fn id(n: u64) -> RequestId {
    RequestId::from_raw(n)
}
pub(crate) fn take(e: &mut Engine, n: u64) -> TestResult<(Request, Duration)> {
    let Some(Output::Request {
        tag,
        payload,
        timeout,
    }) = e.poll_output()
    else {
        return Err("no request".into());
    };
    e.request_sent(tag, &Ok(id(n)));
    Ok((
        Request::decode_packet(&payload).ok_or("bad packet")?,
        timeout,
    ))
}
pub(crate) fn deliver(e: &mut Engine, now: u64, from: u8, q: &Request, budget: u64) -> TestResult {
    let claimed = node(from);
    e.handle_event(
        at(now),
        Event::Request {
            claimed,
            channel: None,
            token: model::ReplyHandle::new(ResponseToken::new(claimed, id(now), None), u64::MAX),
            remaining: ms(budget),
            payload: q.encode_packet()?,
        },
    );
    Ok(())
}
pub(crate) fn replied(out: &[Output]) -> Result<(), Fault> {
    let mut replies = out.iter().filter_map(|o| {
        if let Output::Respond { payload, .. } = o {
            Some(
                Response::decode(payload.as_slice())
                    .map_err(|_| Fault::Invalid)
                    .and_then(|r| r.result()),
            )
        } else {
            None
        }
    });
    let result = replies.next();
    assert!(result.is_some());
    let result = result.ok_or(Fault::Invalid)?;
    assert_eq!(replies.next(), None);
    result
}
pub(crate) fn answer(e: &mut Engine, n: u64, result: Result<(), Fault>) {
    answer_at(e, 2, n, result);
}
pub(crate) fn answer_at(e: &mut Engine, now: u64, n: u64, result: Result<(), Fault>) {
    e.handle_event(
        at(now),
        Event::Answered {
            request: id(n),
            payload: Some(Response::from(result).encode_to_vec()),
        },
    );
}
pub(crate) fn notify(e: &mut Engine, src: u8, q: &Request) -> TestResult {
    e.handle_event(
        at(3),
        Event::Notification {
            claimed: node(src),
            channel: None,
            payload: q.encode_packet()?,
        },
    );
    Ok(())
}
pub(crate) fn update(seq: u64, code: u32) -> Request {
    Request {
        op: if code == 1 { FEEDBACK } else { DONE },
        state: code,
        sequence: seq,
        spec: seq.to_le_bytes().to_vec(),
        ..request()
    }
}
pub(crate) fn starting() -> TestResult<Engine> {
    let mut e = engine(1);
    e.start(at(0), CallId(1), node(2), key().id, task()?);
    assert_eq!(take(&mut e, 1)?, (request(), ms(10_000)));
    assert!(e.tasks().is_empty());
    assert_eq!(e.poll_output(), None);
    Ok(e)
}
pub(crate) fn active() -> TestResult<Engine> {
    let mut e = starting()?;
    answer(&mut e, 1, Ok(()));
    let view = e.task(key()).ok_or("missing call")?;
    assert_eq!(view.state, TaskState::Pending);
    assert_eq!(
        outputs(&mut e),
        [
            Output::Answer {
                call: CallId(1),
                result: Ok(view.clone())
            },
            Output::Event(coordination_proto::Event::TaskChanged(view))
        ]
    );
    Ok(e)
}
pub(crate) fn served() -> TestResult<(Engine, AgentSessionId)> {
    let mut e = owner()?;
    let session = e
        .agent_connected(at(0), eid("e")?, vec![KIND])
        .ok_or("busy")?;
    Ok((e, session))
}
/// What the agent's decision carries back to the caller, encoded as the driver does.
pub(crate) fn decided(decision: AgentDecision) -> Result<(), Fault> {
    Response::decode(decision.encode().as_slice())
        .map_err(|_| Fault::Invalid)?
        .result()
}
pub(crate) fn asked_to_cancel(e: &mut Engine) -> TestResult<(AgentSessionId, NodeId, TaskId)> {
    match e.poll_output() {
        Some(Output::Agent {
            session,
            event: AgentEvent::Cancel { author, id },
            ..
        }) => Ok((session, author, id)),
        other => Err(format!("no cancel: {other:?}").into()),
    }
}
/// Offers a Start to the agent and returns how long the agent has to decide.
pub(crate) fn offer(e: &mut Engine, budget: u64) -> TestResult<Duration> {
    deliver(e, 1, 1, &request(), budget)?;
    let Some(Output::Agent {
        event: AgentEvent::Start(task),
        remaining,
        ..
    }) = e.poll_output()
    else {
        return Err("no offer".into());
    };
    assert_eq!(task.key(), key());
    assert_eq!(task.author, node(1));
    assert_eq!(task.state, TaskState::Pending);
    assert_eq!(task.spec, b"go");
    assert_eq!(e.poll_output(), None);
    Ok(remaining)
}
pub(crate) fn report(state: TaskState) -> Report {
    Report {
        author: node(1),
        id: key().id,
        state,
        detail: vec![42],
    }
}
pub(crate) fn cancellation(e: &mut Engine) -> TestResult<Request> {
    e.cancel(at(3), CallId(2), key());
    let (q, timeout) = take(e, 2)?;
    assert_eq!(timeout, ms(10_000));
    assert_eq!(q.op, coordination_proto::protocol::CANCEL);
    assert_eq!(q.task_id(), Ok(key().id));
    assert_eq!(q.entity, "e");
    assert_eq!(q.kind, KIND.as_raw());
    assert!(!e.task(key()).ok_or("missing call")?.cancel_requested);
    Ok(q)
}

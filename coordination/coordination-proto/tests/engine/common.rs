use std::time::Duration;

use coordination_proto::{
    Diagnostic, Engine, EntityId, EntityKind, NewEntity, Outcome, Output, TaskKind, TaskState,
    Time,
    lifecycle::{CANCEL, GET, RUN, Record, Request, Response},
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
    Engine::new(node(n), 1000, [n; 32])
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
        lifetime: 10_000,
        limit: 0,
    }
}
pub(crate) fn get() -> Request {
    Request {
        op: GET,
        id: request().id,
        ..Request::default()
    }
}
pub(crate) fn cancel() -> Request {
    Request {
        op: CANCEL,
        ..get()
    }
}
pub(crate) fn owner() -> TestResult<Engine> {
    let mut e = engine(2);
    e.publish_entity(at(0), new_entity("e", 60_000, vec![KIND])?)?;
    outputs(&mut e);
    Ok(e)
}
pub(crate) fn pending() -> TestResult<Record> {
    let (r, created) = request().run(owner()?.directory(), at(1), 1, node(1), ms(9999), None)?;
    assert!(created);
    Ok(r)
}
pub(crate) fn running() -> TestResult<Record> {
    let mut r = pending()?;
    r.update(RUNNING, vec![1])?;
    Ok(r)
}
pub(crate) fn done() -> TestResult<Record> {
    let mut r = running()?;
    r.update(SUCCESS, vec![2])?;
    Ok(r)
}
pub(crate) fn read(record: &Record) -> TestResult<Record> {
    let (r, changed) = get().inspect(node(1), u64::MAX, Some(record.clone()))?;
    assert!(!changed);
    let reply = Response::from(Ok(vec![r])).encode_to_vec();
    let mut records = Response::decode(reply.as_slice())?.result()?;
    assert_eq!(records.len(), 1);
    Ok(records.pop().ok_or("empty query response")?)
}
pub(crate) fn restore(record: &Record) -> TestResult<Record> {
    Ok(Record::decode(record.encode_to_vec().as_slice())?)
}

pub(crate) fn rejected_request(
    e: &mut Engine,
    author: NodeId,
    q: &Request,
    held: Option<Record>,
    fault: coordination_proto::lifecycle::Fault,
) -> TestResult {
    let token = model::ResponseToken::new(author, model::RequestId::from_raw(9), None);
    let mut payload = coordination_proto::lifecycle::PREFIX.to_vec();
    payload.extend(q.encode_to_vec());
    e.handle_event(
        at(1),
        model::Event::Request {
            claimed: author,
            channel: None,
            remaining: ms(10),
            token,
            payload,
        },
    );
    if let Ok(id) = q.task_id() {
        assert_eq!(
            outputs(e),
            [Output::Store(coordination_proto::StoreOp::Get(id))]
        );
        e.store_completed(at(2), coordination_proto::StoreResult::Loaded(held))?;
    }
    assert_eq!(
        outputs(e),
        [Output::Respond {
            token,
            payload: Response::from(Err(fault)).encode_to_vec()
        }]
    );
    Ok(())
}

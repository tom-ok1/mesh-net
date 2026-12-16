use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::time::Duration;

use coordination_proto::{
    Cause, Engine, EntityId, EntityKind, NewEntity, Outcome, TaskId, TaskKind, TaskState, TaskView,
    Time,
    lifecycle::{CANCEL, Fault, GET, RUN, Record, Request, Response},
};
use model::{Event as MessagingEvent, NodeId};
use proptest::prelude::*;
use proptest::test_runner::TestCaseError;
use prost::Message as _;

const KIND: TaskKind = TaskKind::from_raw(7);

type Check<T = ()> = Result<T, TestCaseError>;

fn ok<T, E: Debug>(result: Result<T, E>) -> Check<T> {
    result.map_err(|e| TestCaseError::fail(format!("{e:?}")))
}

fn at(ms: u64) -> Time {
    Time::from_millis(ms)
}

fn entity(lifetime_ms: u64) -> Check<NewEntity> {
    Ok(NewEntity {
        id: ok(EntityId::new("e"))?,
        kind: EntityKind::from_raw(1),
        lifetime: Duration::from_millis(lifetime_ms),
        accepts: vec![KIND],
        live: true,
        body: Vec::new(),
    })
}

fn author() -> NodeId {
    NodeId::from_raw(1)
}
fn owner() -> NodeId {
    NodeId::from_raw(2)
}
fn view(record: &Record) -> Check<TaskView> {
    record
        .view()
        .ok_or_else(|| TestCaseError::fail("invalid task"))
}

struct Model {
    now: u64,
    engine: Engine,
    calls: Vec<(Request, u64)>,
    owned: BTreeMap<TaskId, Record>,
    observed: BTreeMap<TaskId, Record>,
    offers: BTreeSet<TaskId>,
    pending_cancelled: BTreeSet<TaskId>,
    answers: Vec<Vec<u8>>,
    notices: Vec<Record>,
}

impl Model {
    fn new() -> Check<Self> {
        let mut engine = ok(Engine::new(
            owner(),
            0,
            [7; 32],
            coordination_proto::MemoryTaskStore::default(),
        ))?;
        ok(engine.publish_entity(at(0), entity(600_000)?))?;
        Ok(Self {
            now: 0,
            engine,
            calls: Vec::new(),
            owned: BTreeMap::new(),
            observed: BTreeMap::new(),
            offers: BTreeSet::new(),
            pending_cancelled: BTreeSet::new(),
            answers: Vec::new(),
            notices: Vec::new(),
        })
    }
    fn create(&mut self, lifetime: u64) {
        let q = Request {
            op: RUN,
            id: u128::try_from(self.calls.len())
                .unwrap_or_default()
                .to_be_bytes()
                .to_vec(),
            entity: "e".into(),
            kind: KIND.as_raw(),
            spec: b"opaque".to_vec(),
            lifetime,
            limit: 0,
        };
        self.calls.push((q, self.now + lifetime));
    }
    fn persist(&mut self, record: Record) -> Check {
        let next = view(&record)?;
        prop_assert!(record.sent_to(owner(), author()));
        if let Some(old) = self.owned.get(&next.id) {
            let prev = view(old)?;
            prop_assert_eq!(&old.create, &record.create);
            prop_assert!(next.state >= prev.state);
            if prev.state.is_done() {
                prop_assert_eq!(old, &record);
            }
            if prev.state == TaskState::Pending && next.state == TaskState::Done(Outcome::Cancelled)
            {
                self.pending_cancelled.insert(next.id);
            }
            if prev.state == TaskState::Pending && next.state == TaskState::Running {
                prop_assert!(self.now < old.deadline);
                prop_assert!(self.offers.contains(&next.id));
            }
            if old == &record {
                return Ok(());
            }
            prop_assert!(old.precedes(&record));
        }
        if self.pending_cancelled.contains(&next.id) {
            prop_assert_eq!(next.state, TaskState::Done(Outcome::Cancelled));
        }
        self.notices.push(record.clone());
        self.owned.insert(next.id, record);
        Ok(())
    }
    fn deliver(&mut self, q: &Request, remaining: u64) -> Check {
        let wire = ok(Request::decode(q.encode_to_vec().as_slice()))?;
        let id = ok(wire.task_id())?;
        let held = self.owned.get(&id).cloned();
        let result = if wire.op == RUN {
            wire.run(
                &self.engine,
                at(self.now),
                self.now,
                author(),
                Duration::from_millis(remaining),
                held.clone(),
            )
        } else {
            wire.inspect(author(), self.now, held.clone())
        };
        let reply = match result {
            Ok((record, changed)) => {
                if wire.op == RUN {
                    prop_assert_eq!(changed, held.is_none());
                    if changed && view(&record)?.state == TaskState::Pending {
                        prop_assert!(remaining > 0);
                        prop_assert!(self.offers.insert(id));
                    }
                }
                if changed {
                    self.persist(record.clone())?;
                } else {
                    prop_assert_eq!(held.as_ref(), Some(&record));
                }
                Response::from(Ok(vec![record]))
            }
            Err(fault) => {
                prop_assert_eq!(fault, Fault::Missing);
                prop_assert!(held.is_none());
                Response::from(Err(fault))
            }
        };
        self.answers.push(reply.encode_to_vec());
        Ok(())
    }
    fn observe(&mut self, record: Record) -> Check {
        let next = view(&record)?;
        prop_assert!(record.sent_to(owner(), author()));
        if let Some(old) = self.observed.get(&next.id) {
            if !old.precedes(&record) {
                return Ok(());
            }
            let prev = view(old)?;
            prop_assert!(!prev.state.is_done());
            prop_assert!(next.state >= prev.state);
            prop_assert!(next.revision >= prev.revision);
        }
        self.observed.insert(next.id, record);
        Ok(())
    }
    fn answer(&mut self, k: usize) -> Check {
        if let Some(bytes) = self.answers.get(k)
            && let Ok(records) = ok(Response::decode(bytes.as_slice()))?.result()
        {
            for record in records {
                self.observe(record)?;
            }
        }
        Ok(())
    }
    fn agent(&mut self, k: usize, to: TaskState, detail: Vec<u8>) -> Check {
        if let Some(mut record) = self.owned.values().nth(k).cloned() {
            let before = record.clone();
            let from = view(&before)?.state;
            if record.update(to, detail).is_ok() {
                if to == TaskState::Done(Outcome::Ok) && !from.is_done() {
                    prop_assert_eq!(from, TaskState::Running);
                }
                if to == TaskState::Done(Outcome::Cancelled) && !from.is_done() {
                    prop_assert!(before.cancelled);
                }
                self.persist(record)?;
            } else {
                prop_assert_eq!(record, before);
            }
        }
        Ok(())
    }
    fn advance(&mut self, delta: u64) -> Check {
        self.now += delta;
        self.engine.handle_timeout(at(self.now));
        for mut r in self.owned.values().cloned().collect::<Vec<_>>() {
            let prev = view(&r)?.state;
            r.expire(self.now);
            if self.now >= r.deadline && prev == TaskState::Pending {
                prop_assert_eq!(
                    view(&r)?.state,
                    TaskState::Done(Outcome::Failed(Cause::Expired))
                );
                self.persist(r)?;
            } else {
                prop_assert_eq!(view(&r)?.state, prev);
            }
        }
        Ok(())
    }
    fn step(&mut self, op: u8, a: u16, b: u16) -> Check {
        let pick = |len: usize| usize::from(a) % len.max(1);
        match op {
            0 => self.create(u64::from(a) * 4),
            1 => {
                if let Some((q, deadline)) = self.calls.get(pick(self.calls.len())).cloned() {
                    self.deliver(&q, deadline.saturating_sub(self.now + u64::from(b) * 8))?;
                }
            }
            2 => self.answer(pick(self.answers.len()))?,
            3 => {
                if !self.answers.is_empty() {
                    self.answers.remove(pick(self.answers.len()));
                }
            }
            4 | 5 => {
                if !self.notices.is_empty() {
                    let k = pick(self.notices.len());
                    if op == 4 {
                        self.observe(ok(self.notices.get(k).cloned().ok_or("notice"))?)?;
                    } else {
                        self.notices.remove(k);
                    }
                }
            }
            6 => self.agent(
                pick(self.owned.len()),
                TaskState::Running,
                vec![ok(u8::try_from(b % 4))?],
            )?,
            7 => {
                let end = match b % 3 {
                    0 => Outcome::Ok,
                    1 => Outcome::Failed(Cause::Agent),
                    _ => Outcome::Cancelled,
                };
                self.agent(pick(self.owned.len()), TaskState::Done(end), Vec::new())?;
            }
            8 => {
                if let Some((q, _)) = self.calls.get(pick(self.calls.len())) {
                    let cancel = Request {
                        op: CANCEL,
                        id: q.id.clone(),
                        ..Request::default()
                    };
                    self.deliver(&cancel, 0)?;
                }
            }
            9 => {
                let event = match b % 3 {
                    0 => MessagingEvent::Restarted(author()),
                    1 => MessagingEvent::Unreachable(author()),
                    _ => MessagingEvent::Reachable(author()),
                };
                self.engine.handle_event(at(self.now), event);
                for r in self.owned.values_mut() {
                    let restored = ok(Record::decode(r.encode_to_vec().as_slice()))?;
                    prop_assert_eq!(&restored, &*r);
                    *r = restored;
                }
            }
            10 => {
                ok(self
                    .engine
                    .publish_entity(at(self.now), entity(u64::from(b % 64) * 1000 + 1)?))?;
            }
            _ => self.advance(u64::from(a % 30_000))?,
        }
        Ok(())
    }
    fn heal(&mut self) -> Check {
        ok(self.engine.publish_entity(at(self.now), entity(600_000)?))?;
        for (q, deadline) in self.calls.clone() {
            let id = ok(q.task_id())?;
            self.deliver(&q, deadline.saturating_sub(self.now))?;
            self.deliver(&q, deadline.saturating_sub(self.now))?;
            let cancel = Request {
                op: CANCEL,
                id: q.id.clone(),
                ..Request::default()
            };
            self.deliver(&cancel, 0)?;
            let mut r = ok(self
                .owned
                .get(&id)
                .cloned()
                .ok_or("no task after successful Run"))?;
            if !view(&r)?.state.is_done() {
                prop_assert!(r.cancelled);
                ok(r.update(TaskState::Done(Outcome::Cancelled), vec![]))?;
                self.persist(r)?;
            }
            self.deliver(
                &Request {
                    op: GET,
                    id: q.id,
                    ..Request::default()
                },
                0,
            )?;
        }
        for k in (0..self.answers.len()).rev() {
            self.answer(k)?;
        }
        for note in self.notices.clone() {
            self.observe(note)?;
        }
        prop_assert_eq!(&self.observed, &self.owned);
        prop_assert_eq!(self.owned.len(), self.calls.len());
        for r in self.owned.values() {
            prop_assert!(view(r)?.state.is_done());
        }
        Ok(())
    }
}
#[test]
fn an_owner_holds_a_task_that_ended_while_its_create_can_still_arrive() -> Check {
    let mut m = Model::new()?;
    for (op, a, b) in [
        (0, 18_515, 0),
        (1, 0, 1),
        (6, 0, 0),
        (7, 0, 0),
        (11, 29_999, 0),
        (11, 29_999, 0),
        (11, 2, 0),
    ] {
        m.step(op, a, b)?;
    }
    m.heal()
}

fn schedule() -> impl Strategy<Value = Vec<(u8, u16, u16)>> {
    proptest::collection::vec((0u8..12, any::<u16>(), any::<u16>()), 1..160)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn under_the_messaging_contract_a_task_never_goes_back_is_offered_once_and_never_runs_after_its_cancel(
        ops in schedule(),
    ) {
        let mut m = Model::new()?;
        for (op, a, b) in ops {
            m.step(op, a, b)?;
        }
    }

    #[test]
    fn once_faults_stop_the_create_a_cancel_and_the_end_of_a_task_get_through(
        ops in schedule(),
    ) {
        let mut m = Model::new()?;
        for (op, a, b) in ops {
            m.step(op, a, b)?;
        }
        m.heal()?;
    }
}

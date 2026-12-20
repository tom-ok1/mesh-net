use std::collections::BTreeMap;
use std::fmt::Debug;
use std::time::Duration;

use coordination_proto::{
    AgentEvent, AgentSessionId, CallId, Engine, EntityId, EntityKind, NewEntity, NewTask, Outcome,
    Output, Report, TaskId, TaskKind, TaskState, Time,
};
use model::{Event as MessagingEvent, NodeId};
use model::{RequestId, ResponseToken};
use proptest::prelude::*;
use proptest::test_runner::TestCaseError;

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

struct Model {
    a: Engine,
    o: Engine,
    session: AgentSessionId,
    requests: BTreeMap<u64, MessagingEvent<model::ReplyHandle>>,
    answers: BTreeMap<u64, MessagingEvent<model::ReplyHandle>>,
    notes: Vec<MessagingEvent>,
    offers: usize,
    revision: u64,
    accepted: bool,
    cancelled: bool,
    cancel_answers: usize,
    ended: bool,
    receipts: usize,
}
impl Model {
    fn new() -> Check<Self> {
        let mut o = Engine::new(owner(), 0, [2; 32]);
        let mut a = Engine::new(author(), 0, [1; 32]);
        let entity = entity(600_000)?;
        let session = o
            .agent_connected(at(0), entity.id.clone(), vec![KIND])
            .ok_or_else(|| TestCaseError::fail("no agent"))?;
        ok(o.publish_served(at(0), &session, entity.clone()))?;
        while o.poll_output().is_some() {}
        a.start(
            at(0),
            CallId(1),
            owner(),
            TaskId::from_bytes([1; 16]),
            NewTask {
                assignee: entity.id,
                kind: KIND,
                lifetime: Duration::from_mins(1),
                spec: vec![5],
            },
        );
        let mut m = Self {
            a,
            o,
            session,
            requests: BTreeMap::new(),
            answers: BTreeMap::new(),
            notes: vec![],
            offers: 0,
            revision: 0,
            accepted: false,
            cancelled: false,
            cancel_answers: 0,
            ended: false,
            receipts: 0,
        };
        m.drain()?;
        Ok(m)
    }
    fn agent(&mut self, event: AgentEvent, session: &AgentSessionId) -> Check {
        prop_assert_eq!(session, &self.session);
        let mut request = match event {
            AgentEvent::Start { task, request } => {
                self.offers += 1;
                prop_assert_eq!(self.offers, 1);
                prop_assert_eq!(task.author, author());
                prop_assert_eq!(task.spec, [5]);
                request
            }
            AgentEvent::Cancel {
                request,
                author: src,
                id,
            } => {
                prop_assert_eq!(src, author());
                prop_assert_eq!(id, TaskId::from_bytes([1; 16]));
                prop_assert!(!self.cancelled);
                self.cancelled = true;
                request
            }
            _ => return Err(TestCaseError::fail("unknown event")),
        };
        ok(self
            .o
            .agent_reply(at(1), session, &mut request, true, Some(CallId(10))))?;
        if self.cancelled {
            self.report(TaskState::Done(Outcome::Cancelled), vec![17]);
        }
        Ok(())
    }
    fn progress(&mut self, v: &coordination_proto::TaskView) -> Check {
        prop_assert!(self.accepted && !self.ended);
        prop_assert!(v.revision > self.revision);
        self.revision = v.revision;
        if v.state.is_done() {
            prop_assert!(v.cancel_requested);
            prop_assert_eq!(v.state, TaskState::Done(Outcome::Cancelled));
            prop_assert_eq!(&v.detail, &[17]);
            self.ended = true;
        } else {
            prop_assert_eq!(v.state, TaskState::Running);
        }
        Ok(())
    }
    fn drain(&mut self) -> Check {
        while let Some((is_author, out)) = self
            .a
            .poll_output()
            .map(|o| (true, o))
            .or_else(|| self.o.poll_output().map(|o| (false, o)))
        {
            match out {
                Output::Request {
                    tag,
                    payload,
                    timeout,
                } => {
                    let n = if !is_author {
                        3
                    } else if self.accepted {
                        2
                    } else {
                        1
                    };
                    let source = if is_author { &mut self.a } else { &mut self.o };
                    let id = RequestId::from_raw(n);
                    source.request_sent(tag, &Ok(id));
                    let claimed = source.node_id();
                    let prev = self.requests.insert(
                        n,
                        MessagingEvent::Request {
                            claimed,
                            channel: None,
                            token: model::ReplyGrant::issue(
                                ResponseToken::new(claimed, id, None),
                                u64::MAX,
                            )
                            .1,
                            remaining: timeout,
                            payload,
                        },
                    );
                    prop_assert!(prev.is_none());
                }
                Output::Respond {
                    token,
                    payload,
                    ack,
                } => {
                    if let Some(call) = ack {
                        self.o.reply_committed(call, Ok(()));
                    }
                    let request = token.token().request();
                    let prev = self.answers.insert(
                        request.as_raw(),
                        MessagingEvent::Answered {
                            request,
                            payload: Some(payload),
                        },
                    );
                    prop_assert!(prev.is_none());
                }
                Output::Agent { event, session } => self.agent(event, &session)?,
                Output::Notify {
                    call,
                    author: src,
                    payload,
                } => {
                    self.o.feedback_sent(call, Ok(()));
                    prop_assert_eq!(src, author());
                    self.notes.push(MessagingEvent::Notification {
                        claimed: owner(),
                        channel: None,
                        payload,
                    });
                }
                Output::Delivered { call, result } => {
                    ok(result)?;
                    if call == CallId(3) {
                        prop_assert!(self.ended);
                        self.receipts += 1;
                        prop_assert_eq!(self.receipts, 1);
                    }
                }
                Output::Answer { call, result } => {
                    let v = ok(result)?;
                    if call == CallId(1) {
                        prop_assert!(!self.accepted);
                        prop_assert_eq!(v.state, TaskState::Pending);
                        self.accepted = true;
                    } else {
                        prop_assert_eq!(call, CallId(2));
                        prop_assert!(self.cancelled);
                        prop_assert!(v.cancel_requested);
                        self.cancel_answers += 1;
                        prop_assert_eq!(self.cancel_answers, 1);
                    }
                }
                Output::Progress { result, .. } => self.progress(&ok(result)?)?,
                Output::StatusDropped { .. } | Output::Event(_) => {}
                other => return Err(TestCaseError::fail(format!("{other:?}"))),
            }
        }
        prop_assert!(self.o.tasks().is_empty());
        prop_assert_eq!(
            self.a.tasks().len(),
            usize::from(self.accepted && !self.ended)
        );
        Ok(())
    }
    fn report(&mut self, state: TaskState, detail: Vec<u8>) {
        self.o.agent_report(
            at(1),
            if state.is_done() {
                CallId(3)
            } else {
                CallId(4)
            },
            &self.session,
            Report {
                author: author(),
                id: TaskId::from_bytes([1; 16]),
                state,
                detail,
            },
        );
    }
    fn step(&mut self, op: u8, a: u16, b: u16) -> Check {
        match op {
            0..=2 => {
                let n = u64::from(op) + 1;
                if let Some(request) = self.requests.remove(&n) {
                    if n == 3 {
                        self.a.handle_event(at(1), request);
                    } else {
                        self.o.handle_event(at(1), request);
                    }
                }
            }
            3..=5 => {
                let n = u64::from(op) - 2;
                if let Some(reply) = self.answers.remove(&n) {
                    if n == 3 {
                        self.o.handle_event(at(1), reply);
                    } else {
                        self.a.handle_event(at(1), reply);
                    }
                }
            }
            6 if self.accepted
                && !self.ended
                && !self.cancelled
                && !self.requests.contains_key(&2) =>
            {
                self.a.cancel(
                    at(1),
                    CallId(2),
                    self.a
                        .tasks()
                        .first()
                        .ok_or_else(|| TestCaseError::fail("no call"))?
                        .key(),
                );
            }
            7 if self.offers > 0 && !self.cancelled => {
                self.report(TaskState::Running, a.to_le_bytes().to_vec());
            }
            8 | 9 if !self.notes.is_empty() => self.a.handle_event(
                at(1),
                self.notes
                    .get(usize::from(b) % self.notes.len())
                    .ok_or_else(|| TestCaseError::fail("no note"))?
                    .clone()
                    .bind(|_| Err(TestCaseError::fail("expected notification")))?,
            ),
            10 => self
                .a
                .handle_event(at(1), MessagingEvent::Unreachable(owner())),
            _ => self
                .a
                .handle_event(at(1), MessagingEvent::Reachable(owner())),
        }
        self.drain()
    }
    fn heal(&mut self) -> Check {
        for op in [0, 3, 7, 8, 6, 1, 2, 4, 5, 9] {
            self.step(op, 0, 0)?;
        }
        prop_assert_eq!(self.offers, 1);
        prop_assert!(self.accepted && self.cancelled && self.ended && self.receipts == 1);
        prop_assert_eq!(self.cancel_answers, 1, "Cancel caller received no decision");
        prop_assert!(self.requests.is_empty() && self.answers.is_empty());
        prop_assert_eq!(self.a.task_timeout(), None);
        prop_assert_eq!(self.o.task_timeout(), None);
        Ok(())
    }
}
#[test]
fn an_owner_holds_a_task_that_ended_while_its_create_can_still_arrive() -> Check {
    let mut m = Model::new()?;
    for (op, a, b) in [
        (0, 18_515, 0),
        (3, 0, 0),
        (6, 0, 0),
        (1, 0, 1),
        (2, 0, 0),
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

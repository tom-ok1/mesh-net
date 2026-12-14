//! Replay example against the current Engine. Task Lifecycle requirements remain open.
use std::time::Duration;

use coordination_proto::wire::{Cancel, Create, Message};
use coordination_proto::{
    Engine, EntityId, EntityKind, Event, NewEntity, Outcome, Output, Purpose, TaskId, TaskKind,
    TaskState, Time,
};
use model::{Event as Input, NodeId, RequestId};
use quint_connect::{Driver, Result, State, Step, quint_run, quint_test, switch};
use serde::Deserialize;

const TASK: TaskId = TaskId::from_bytes([1; 16]);
const OWNER: NodeId = NodeId::from_raw(2);
const AUTHOR: NodeId = NodeId::from_raw(1);
const KIND: TaskKind = TaskKind::from_raw(7);
const DONE: RequestId = RequestId::from_raw(1);

#[derive(Debug, PartialEq, Deserialize)]
struct Observation {
    phase: String,
    reply: String,
    offered: usize,
    done: usize,
    closed: usize,
    now: u64,
}

fn phase(state: TaskState) -> &'static str {
    match state {
        TaskState::Done(Outcome::Cancelled) => "cancelled",
        TaskState::Pending => "pending",
        other => panic!("unexpected task state {other:?}"),
    }
}

struct Owner {
    engine: Engine,
    now: u64,
    assignee: EntityId,
    reply: Option<TaskState>,
    outputs: Vec<Output>,
}

impl Owner {
    fn new() -> Self {
        let mut engine = Engine::new(OWNER, 1_000, [2; 32]);
        let assignee = EntityId::new("e").unwrap();
        engine
            .publish_entity(
                Time::from_millis(0),
                NewEntity {
                    id: assignee.clone(),
                    kind: EntityKind::from_raw(1),
                    lifetime: Duration::from_secs(600),
                    accepts: vec![KIND],
                    live: true,
                    body: vec![],
                },
            )
            .unwrap();
        Self {
            engine,
            now: 0,
            assignee,
            reply: None,
            outputs: vec![],
        }
    }

    fn deliver(&mut self, message: Message) -> Result {
        let reply = self.engine.handle_request(
            Time::from_millis(self.now),
            AUTHOR,
            Some(TASK.channel()),
            Duration::from_millis(1_000),
            &message.encode()?,
        );
        let Message::Status(status) = Message::decode(&reply)? else {
            anyhow::bail!("expected Status response");
        };
        assert_eq!(status.task, TASK);
        self.reply = Some(status.state);
        Ok(())
    }
    fn apply(&mut self, step: &Step) -> Result {
        switch!(step {
            Init => *self = Self::new(),
            Cancel(remaining: u64) => self.deliver(Message::Cancel(Cancel {
                task: TASK,
                author: AUTHOR,
                owner: OWNER,
                assignee: self.assignee.clone(),
                kind: KIND,
                remaining_ms: remaining,
                before_status: true,
            }))?,
            Create => self.deliver(Message::Create(Create {
                task: TASK,
                author: AUTHOR,
                owner: OWNER,
                assignee: self.assignee.clone(),
                kind: KIND,
                spec: vec![1],
            }))?,
            Receipt => {
                let answer = Input::Answered {
                    request: DONE,
                    payload: Some(Message::Receipt(TASK).encode()?),
                };
                assert!(self.engine.handle_event(Time::from_millis(self.now), answer).is_none());
            },
            Tick(at: u64) => {
                self.now = at;
                self.engine.handle_timeout(Time::from_millis(self.now));
            }
        })
    }
}

impl Driver for Owner {
    type State = Observation;

    fn config() -> quint_connect::Config {
        quint_connect::Config {
            nondet: &["input"],
            ..Default::default()
        }
    }

    fn step(&mut self, step: &Step) -> Result {
        self.reply = None;
        self.outputs.clear();
        self.apply(step)?;
        while let Some(output) = self.engine.poll_output() {
            if let Output::Request { tag, .. } = &output {
                assert_eq!(tag.purpose, Purpose::Done);
                assert_eq!(tag.task, TASK);
                self.engine.request_sent(*tag, DONE);
            }
            self.outputs.push(output);
        }
        Ok(())
    }
}

impl State<Owner> for Observation {
    fn from_driver(owner: &Owner) -> Result<Self> {
        let out = &owner.outputs;
        Ok(Self {
            phase: owner
                .engine
                .task(&TASK)
                .map_or("absent", |t| phase(t.state))
                .into(),
            reply: owner.reply.map_or("none", phase).into(),
            offered: out
                .iter()
                .filter(|o| matches!(o, Output::Event(Event::TaskOffered(_))))
                .count(),
            done: out
                .iter()
                .filter(|o| matches!(o, Output::Request { .. }))
                .count(),
            closed: out
                .iter()
                .filter(|o| matches!(o, Output::CloseChannel { .. }))
                .count(),
            now: owner.now,
        })
    }
}

#[quint_test(spec = "examples/task.qnt", test = "shortTest", max_samples = 1)]
fn retention_dominates() -> impl Driver {
    Owner::new()
}

#[quint_test(spec = "examples/task.qnt", test = "longTest", max_samples = 1)]
fn deadline_dominates() -> impl Driver {
    Owner::new()
}

#[quint_test(spec = "examples/task.qnt", test = "lateReceiptTest", max_samples = 1)]
fn unresolved_done_delays_forgetting() -> impl Driver {
    Owner::new()
}

#[quint_run(spec = "examples/task.qnt", max_samples = 100, max_steps = 16, seed = "42")]
fn generated_traces() -> impl Driver {
    Owner::new()
}

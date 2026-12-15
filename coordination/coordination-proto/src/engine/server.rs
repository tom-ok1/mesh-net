use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::time::Duration;

use super::{Engine, EntityRecord, Event, NewEntity, Output, PublishError, TaskView, UpdateError};
use crate::types::{Cause, EntityId, Outcome, TaskId, TaskKind, TaskState, Time};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ServerId {
    entity: EntityId,
    generation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ServerEvent {
    Offered(TaskView),
    Recover(TaskView),
    CancelRequested(TaskId),
}

#[derive(Debug, Clone)]
struct Registration {
    id: ServerId,
    kinds: Vec<TaskKind>,
    handed: BTreeSet<TaskId>,
}

#[derive(Debug, Clone)]
pub(super) struct Servers {
    active: BTreeMap<EntityId, Registration>,
    generation: u64,
}

impl Servers {
    pub(super) fn new(seed: [u8; 32]) -> Self {
        let mut generation = DefaultHasher::new();
        seed.hash(&mut generation);
        Self {
            active: BTreeMap::new(),
            generation: generation.finish(),
        }
    }

    pub(super) fn contains(&self, entity: &EntityId) -> bool {
        self.active.contains_key(entity)
    }

    fn current(&self, server: &ServerId) -> bool {
        self.active
            .get(&server.entity)
            .is_some_and(|r| r.id == *server)
    }
}

impl Engine {
    #[must_use]
    pub fn task_server(&self, entity: &EntityId, kind: TaskKind) -> Option<&ServerId> {
        self.servers
            .active
            .get(entity)
            .filter(|s| s.kinds.contains(&kind))
            .map(|s| &s.id)
    }
    pub fn server_opened(
        &mut self,
        now: Time,
        entity: EntityId,
        kinds: Vec<TaskKind>,
    ) -> Option<ServerId> {
        if self.servers.contains(&entity) {
            return None;
        }
        self.servers.generation = self.servers.generation.wrapping_add(1);
        let id = ServerId {
            entity: entity.clone(),
            generation: self.servers.generation,
        };
        let mut handed = BTreeSet::new();
        for task in self
            .pending(now)
            .into_iter()
            .filter(|t| t.assignee == entity)
        {
            handed.insert(task.id);
            self.outputs.push_back(Output::Server {
                server: id.clone(),
                event: ServerEvent::Offered(task),
            });
        }
        self.servers.active.insert(
            entity,
            Registration {
                id: id.clone(),
                kinds,
                handed,
            },
        );
        Some(id)
    }

    pub fn publish_served(
        &mut self,
        now: Time,
        mut entity: NewEntity,
    ) -> Result<EntityRecord, PublishError> {
        entity.accepts = self
            .servers
            .active
            .get(&entity.id)
            .map(|r| r.kinds.clone())
            .unwrap_or_default();
        self.publish_entity(now, entity)
    }

    pub fn server_update(
        &mut self,
        now: Time,
        server: &ServerId,
        id: TaskId,
        state: TaskState,
        detail: Vec<u8>,
    ) -> Result<TaskView, UpdateError> {
        if !self.servers.current(server)
            || self
                .owned
                .get(&id)
                .is_none_or(|o| o.create.assignee != server.entity)
        {
            return Err(UpdateError::UnknownTask);
        }
        self.update_task(now, id, state, detail)
    }

    pub fn server_closed(&mut self, now: Time, server: &ServerId) {
        if !self.servers.current(server) {
            return;
        }
        let Some(registration) = self.servers.active.remove(&server.entity) else {
            return;
        };
        for task in registration.handed {
            match self.task(&task) {
                Some(view) if view.state == TaskState::Running => {
                    let failed = TaskState::Done(Outcome::Failed(Cause::Agent));
                    drop(self.update_task(now, task, failed, Vec::new()));
                }
                Some(view) if view.state == TaskState::Pending => {
                    self.event(Event::TaskOffered(view));
                }
                _ => {}
            }
        }
        if let Some(r) = self.entity(now, &server.entity)
            && r.owner == self.me
            && !r.entity.accepts.is_empty()
        {
            let entity = NewEntity {
                id: r.id.clone(),
                kind: r.entity.kind,
                lifetime: Duration::from_millis(r.entity.lifetime_ms),
                accepts: Vec::new(),
                live: r.entity.live,
                body: r.entity.body.clone(),
            };
            drop(self.publish_entity(now, entity));
        }
    }

    pub(super) fn event(&mut self, event: Event) {
        match &event {
            Event::TaskOffered(view) => {
                if let Some(r) = self.servers.active.get_mut(&view.assignee) {
                    r.handed.insert(view.id);
                    self.outputs.push_back(Output::Server {
                        server: r.id.clone(),
                        event: ServerEvent::Offered(view.clone()),
                    });
                    return;
                }
            }
            Event::TaskCancelRequested(view) => {
                if let Some(r) = self.servers.active.get(&view.assignee) {
                    self.outputs.push_back(Output::Server {
                        server: r.id.clone(),
                        event: ServerEvent::CancelRequested(view.id),
                    });
                }
            }
            Event::TaskChanged(view) if view.state.is_done() => {
                if let Some(r) = self.servers.active.get_mut(&view.assignee) {
                    r.handed.remove(&view.id);
                }
            }
            _ => {}
        }
        self.outputs.push_back(Output::Event(event));
    }
}

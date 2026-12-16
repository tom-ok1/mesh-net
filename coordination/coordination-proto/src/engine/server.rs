use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::time::Duration;

use super::{Engine, EntityRecord, NewEntity, PublishError, TaskView};
use crate::types::{EntityId, TaskId, TaskKind, Time};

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

impl Servers {
    #[must_use]
    pub(super) fn task_server(&self, entity: &EntityId, kind: TaskKind) -> Option<&ServerId> {
        self.active
            .get(entity)
            .filter(|s| s.kinds.contains(&kind))
            .map(|s| &s.id)
    }
    fn open(&mut self, entity: EntityId, kinds: Vec<TaskKind>) -> Option<ServerId> {
        if self.contains(&entity) {
            return None;
        }
        self.generation = self.generation.wrapping_add(1);
        let id = ServerId {
            entity: entity.clone(),
            generation: self.generation,
        };
        self.active.insert(
            entity,
            Registration {
                id: id.clone(),
                kinds,
            },
        );

        Some(id)
    }

    fn close(&mut self, server: &ServerId) -> bool {
        self.current(server) && self.active.remove(&server.entity).is_some()
    }
    fn capabilities(
        &self,
        server: &ServerId,
        entity: &EntityId,
    ) -> Result<Vec<TaskKind>, PublishError> {
        self.active
            .get(entity)
            .filter(|r| r.id == *server)
            .map(|r| r.kinds.clone())
            .ok_or(PublishError::InvalidSession)
    }
}
impl Engine {
    #[must_use]
    pub fn task_server(&self, entity: &EntityId, kind: TaskKind) -> Option<&ServerId> {
        self.servers.task_server(entity, kind)
    }
    pub fn server_opened(
        &mut self,
        now: Time,
        entity: EntityId,
        kinds: Vec<TaskKind>,
    ) -> Option<ServerId> {
        let id = self.servers.open(entity, kinds)?;
        self.owner
            .handoff(now, &self.servers, &mut self.effects, &id);
        Some(id)
    }
    pub fn publish_served(
        &mut self,
        now: Time,
        server: &ServerId,
        mut entity: NewEntity,
    ) -> Result<EntityRecord, PublishError> {
        entity.accepts = self.servers.capabilities(server, &entity.id)?;
        self.publish_entity(now, entity)
    }

    pub fn server_closed(&mut self, now: Time, server: &ServerId) {
        if !self.servers.close(server) {
            return;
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
}

use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::time::Duration;

use super::{Engine, EntityRecord, NewEntity, PublishError, TaskView};
use crate::types::{EntityId, TaskId, TaskKind, Time};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct AgentSessionId {
    entity: EntityId,
    generation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AgentEvent {
    Offered(TaskView),
    Recover(TaskView),
    CancelRequested(TaskId),
}

#[derive(Debug, Clone)]
struct Registration {
    id: AgentSessionId,
    kinds: Vec<TaskKind>,
}

#[derive(Debug, Clone)]
pub(super) struct Agents {
    active: BTreeMap<EntityId, Registration>,
    generation: u64,
}

impl Agents {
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

    fn current(&self, session: &AgentSessionId) -> bool {
        self.active
            .get(&session.entity)
            .is_some_and(|r| r.id == *session)
    }
}

impl Agents {
    #[must_use]
    pub(super) fn agent_for(&self, entity: &EntityId, kind: TaskKind) -> Option<&AgentSessionId> {
        self.active
            .get(entity)
            .filter(|s| s.kinds.contains(&kind))
            .map(|s| &s.id)
    }
    fn open(&mut self, entity: EntityId, kinds: Vec<TaskKind>) -> Option<AgentSessionId> {
        if self.contains(&entity) {
            return None;
        }
        self.generation = self.generation.wrapping_add(1);
        let id = AgentSessionId {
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

    fn close(&mut self, session: &AgentSessionId) -> bool {
        self.current(session) && self.active.remove(&session.entity).is_some()
    }
    fn capabilities(
        &self,
        session: &AgentSessionId,
        entity: &EntityId,
    ) -> Result<Vec<TaskKind>, PublishError> {
        self.active
            .get(entity)
            .filter(|r| r.id == *session)
            .map(|r| r.kinds.clone())
            .ok_or(PublishError::InvalidSession)
    }
}
impl Engine {
    #[must_use]
    pub fn agent_for(&self, entity: &EntityId, kind: TaskKind) -> Option<&AgentSessionId> {
        self.agents.agent_for(entity, kind)
    }
    pub fn agent_connected(
        &mut self,
        now: Time,
        entity: EntityId,
        kinds: Vec<TaskKind>,
    ) -> Option<AgentSessionId> {
        let id = self.agents.open(entity, kinds)?;
        self.owner
            .handoff(now, &self.agents, &mut self.effects, &id);
        Some(id)
    }
    pub fn publish_served(
        &mut self,
        now: Time,
        session: &AgentSessionId,
        mut entity: NewEntity,
    ) -> Result<EntityRecord, PublishError> {
        entity.accepts = self.agents.capabilities(session, &entity.id)?;
        self.publish_entity(now, entity)
    }

    pub fn agent_disconnected(&mut self, now: Time, session: &AgentSessionId) {
        if !self.agents.close(session) {
            return;
        }

        if let Some(r) = self.entity(now, &session.entity)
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

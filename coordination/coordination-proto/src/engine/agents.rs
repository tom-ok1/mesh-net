use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};

use super::{PublishError, TaskView, Time};
use crate::types::{EntityId, TaskId, TaskKind};
use model::ReplyHandle;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct AgentSessionId {
    pub(super) entity: EntityId,
    pub(super) generation: u64,
}

#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum AgentEvent {
    Start {
        task: TaskView,
        request: AgentRequest,
    },
    Cancel {
        author: model::NodeId,
        id: TaskId,
        request: AgentRequest,
    },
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
#[derive(Debug, PartialEq, Eq)]
pub struct AgentRequest {
    pub(super) session: AgentSessionId,
    pub(super) token: Option<ReplyHandle>,
    pub(super) deadline: Time,
}
impl AgentRequest {
    #[must_use]
    pub fn deadline(&self) -> Time {
        self.deadline
    }
    pub fn attach(&mut self, scope: &model::ResponseScope) -> Result<(), model::ReplyError> {
        self.token
            .as_mut()
            .ok_or(model::ReplyError::Unavailable)?
            .attach(scope)
    }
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

    pub(super) fn current(&self, session: &AgentSessionId) -> bool {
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
    pub(super) fn open(
        &mut self,
        entity: EntityId,
        kinds: Vec<TaskKind>,
    ) -> Option<AgentSessionId> {
        if self.contains(&entity) {
            return None;
        }
        self.generation = self.generation.wrapping_add(1).max(1);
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

    pub(super) fn close(&mut self, session: &AgentSessionId) -> Option<EntityId> {
        self.current(session)
            .then(|| self.active.remove_entry(&session.entity))
            .flatten()
            .map(|(id, _)| id)
    }
    pub(super) fn capabilities(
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

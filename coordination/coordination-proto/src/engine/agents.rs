use std::collections::BTreeMap;

use super::{PublishError, TaskView};
use crate::types::{EntityId, TaskId, TaskKind};
use model::ResponseScope;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct AgentSessionId {
    pub(super) entity: EntityId,
    generation: u64,
}

impl AgentSessionId {
    #[must_use]
    pub fn scope(&self) -> ResponseScope {
        ResponseScope::from_raw(self.generation)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum AgentEvent {
    Start(TaskView),
    Cancel { author: model::NodeId, id: TaskId },
}

#[derive(Debug, Clone)]
struct Registration {
    id: AgentSessionId,
    kinds: Vec<TaskKind>,
}

#[derive(Debug, Default)]
pub(super) struct Agents {
    active: BTreeMap<EntityId, Registration>,
    generation: u64,
}
impl Agents {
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
        self.generation = self.generation.saturating_add(1);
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

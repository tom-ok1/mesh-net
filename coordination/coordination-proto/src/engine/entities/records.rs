use super::super::{EntityId, EntityRecord, TaskKind, Time};
use crate::wire::Entity;
use model::NodeId;
use std::collections::{BTreeMap, BTreeSet};

const MAX_BYTES: usize = 16 * 1024 * 1024;
const MIN_ENTITY_BYTES: usize = 1024;

fn bytes(entity: &Entity) -> usize {
    (entity.accepts.len() * size_of::<TaskKind>() + entity.body.len()).max(MIN_ENTITY_BYTES)
}

#[derive(Debug)]
pub(super) struct Records {
    me: NodeId,
    held: BTreeMap<EntityId, EntityRecord>,
    expiry: BTreeSet<(Time, EntityId)>,
    bytes_by_owner: BTreeMap<NodeId, usize>,
}

impl Records {
    pub(super) fn new(me: NodeId) -> Self {
        Self {
            me,
            held: BTreeMap::new(),
            expiry: BTreeSet::new(),
            bytes_by_owner: BTreeMap::new(),
        }
    }

    pub(super) fn get(&self, id: &EntityId) -> Option<&EntityRecord> {
        self.held.get(id)
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &EntityRecord> {
        self.held.values()
    }

    pub(super) fn admits(&self, origin: NodeId, id: &EntityId, entity: &Entity) -> bool {
        let (owner, freed) = self
            .get(id)
            .map_or((origin, 0), |record| (record.owner, bytes(&record.entity)));
        let more = bytes(entity);
        if owner == self.me || more <= freed {
            return true;
        }
        let mut held = self.bytes_by_owner.get(&origin).copied().unwrap_or(0);
        if owner == origin {
            held -= freed;
        }
        let others = self.bytes_by_owner.iter().filter(|(o, _)| **o != self.me);
        let total = others.map(|(_, bytes)| bytes).sum::<usize>() - freed;
        held + more <= MAX_BYTES.saturating_sub(total)
    }

    pub(super) fn insert(&mut self, record: EntityRecord) {
        self.remove(&record.id);
        *self.bytes_by_owner.entry(record.owner).or_default() += bytes(&record.entity);
        self.expiry.insert((record.expires_at, record.id.clone()));
        self.held.insert(record.id.clone(), record);
    }

    fn remove(&mut self, id: &EntityId) -> Option<EntityRecord> {
        let record = self.held.remove(id)?;
        self.expiry.remove(&(record.expires_at, record.id.clone()));
        if let Some(held) = self.bytes_by_owner.get_mut(&record.owner) {
            *held -= bytes(&record.entity);
            if *held == 0 {
                self.bytes_by_owner.remove(&record.owner);
            }
        }
        Some(record)
    }

    pub(super) fn retain(&mut self, keep: impl Fn(&EntityRecord) -> bool) {
        let dropped: Vec<EntityId> = self
            .iter()
            .filter(|record| !keep(record))
            .map(|record| record.id.clone())
            .collect();
        for id in dropped {
            self.remove(&id);
        }
    }

    pub(super) fn next_expiry(&self) -> Option<Time> {
        self.expiry.first().map(|(at, _)| *at)
    }

    pub(super) fn take_expired(&mut self, now: Time) -> Option<EntityRecord> {
        let (_, id) = self.expiry.first().filter(|(at, _)| *at <= now)?.clone();
        self.remove(&id)
    }
}

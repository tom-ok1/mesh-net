use super::super::{EntityId, EntityRecord, Time};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Default)]
pub(super) struct Records {
    held: BTreeMap<EntityId, EntityRecord>,
    expiry: BTreeSet<(Time, EntityId)>,
}

impl Records {
    pub(super) fn get(&self, id: &EntityId) -> Option<&EntityRecord> {
        self.held.get(id)
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &EntityRecord> {
        self.held.values()
    }

    pub(super) fn insert(&mut self, record: EntityRecord) {
        self.remove(&record.id);
        self.expiry.insert((record.expires_at, record.id.clone()));
        self.held.insert(record.id.clone(), record);
    }

    fn remove(&mut self, id: &EntityId) -> Option<EntityRecord> {
        let record = self.held.remove(id)?;
        self.expiry.remove(&(record.expires_at, record.id.clone()));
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

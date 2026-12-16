use super::{
    Create, CreateError, Effects, Engine, EntityId, EntityRecord, Event, Fault, NewEntity, Output,
    PublishError, SubscribeError, TaskKind, Time, millis,
};
use crate::diagnostic::{Delivery, Diagnostic, EntityDrop};
use crate::wire::{Entity, MAX_ACCEPTS, Message};
use model::{MAX_SUBSCRIPTIONS, NodeId, Pattern, Topic};
use std::collections::BTreeMap;

#[derive(Debug)]
pub struct Entities {
    pub(crate) me: NodeId,
    next_version: u64,
    records: BTreeMap<EntityId, EntityRecord>,
    subscriptions: BTreeMap<Pattern, usize>,
}
impl Entities {
    pub(super) fn new(me: NodeId, epoch: u64) -> Self {
        Self {
            next_version: epoch.saturating_mul(1000),
            me,
            records: BTreeMap::new(),
            subscriptions: BTreeMap::new(),
        }
    }
}

impl Entities {
    pub(super) fn resolve_task(
        &self,
        now: Time,
        id: &EntityId,
        kind: TaskKind,
    ) -> Result<NodeId, CreateError> {
        let entity = self.entity(now, id).ok_or(CreateError::UnknownAssignee)?;
        if !entity.entity.accepts.contains(&kind) {
            return Err(CreateError::KindNotAccepted);
        }
        Ok(entity.owner)
    }
    pub(crate) fn validate_create(&self, now: Time, create: &Create) -> Result<(), Fault> {
        let entity = self.entity(now, &create.assignee).ok_or(Fault::Missing)?;
        if create.owner != self.me
            || entity.owner != self.me
            || !entity.entity.accepts.contains(&create.kind)
        {
            return Err(Fault::Invalid);
        }
        Ok(())
    }

    pub(super) fn subscribe(
        &mut self,
        effects: &mut Effects,
        pattern: Pattern,
    ) -> Result<(), SubscribeError> {
        if let Some(count) = self.subscriptions.get_mut(&pattern) {
            *count = count.saturating_add(1);
            return Ok(());
        }
        if self.subscriptions.len() >= MAX_SUBSCRIPTIONS {
            return Err(SubscribeError::TooManyPatterns);
        }
        self.subscriptions.insert(pattern.clone(), 1);
        effects.outputs.push_back(Output::Subscribe(pattern));
        Ok(())
    }

    pub(super) fn unsubscribe(&mut self, effects: &mut Effects, pattern: &Pattern) {
        let Some(count) = self.subscriptions.get_mut(pattern) else {
            return;
        };
        *count = count.saturating_sub(1);
        if *count > 0 {
            return;
        }
        self.subscriptions.remove(pattern);
        effects
            .outputs
            .push_back(Output::Unsubscribe(pattern.clone()));
        let me = self.me;
        let subscriptions = &self.subscriptions;
        self.records.retain(|id, record| {
            record.owner == me || subscriptions.keys().any(|p| p.matches(id.topic()))
        });
    }

    pub(super) fn subscriptions(&self) -> impl Iterator<Item = (&Pattern, usize)> {
        self.subscriptions.iter().map(|(p, n)| (p, *n))
    }

    fn subscribed(&self, id: &EntityId) -> bool {
        self.subscriptions.keys().any(|p| p.matches(id.topic()))
    }

    #[must_use]
    pub(super) fn entity(&self, now: Time, id: &EntityId) -> Option<&EntityRecord> {
        self.records.get(id).filter(|r| r.expires_at > now)
    }

    pub(super) fn entities(&self, now: Time) -> impl Iterator<Item = &EntityRecord> {
        self.records.values().filter(move |r| r.expires_at > now)
    }

    pub(super) fn publish_entity(
        &mut self,
        effects: &mut Effects,
        now: Time,
        new: NewEntity,
    ) -> Result<EntityRecord, PublishError> {
        if let Some(held) = self.entity(now, &new.id)
            && held.owner < self.me
        {
            return Err(PublishError::OwnedElsewhere(held.owner));
        }
        if new.accepts.len() > MAX_ACCEPTS {
            return Err(PublishError::TooLarge);
        }
        let entity = Entity {
            kind: new.kind,
            version: self.next_version,
            live: new.live,
            lifetime_ms: millis(new.lifetime),
            accepts: new.accepts,
            body: new.body,
        };
        let payload = Message::Entity(entity.clone())
            .encode()
            .map_err(|_| PublishError::TooLarge)?;
        self.next_version = self.next_version.saturating_add(1);
        let record = EntityRecord {
            id: new.id,
            owner: self.me,
            expires_at: now.plus_millis(entity.lifetime_ms),
            entity,
        };
        self.records.insert(record.id.clone(), record.clone());
        effects.outputs.push_back(Output::Publish {
            topic: record.id.topic().clone(),
            payload,
        });
        effects.event(Event::EntityChanged(record.clone()));
        Ok(record)
    }

    pub(super) fn handle_published(
        &mut self,
        effects: &mut Effects,
        now: Time,
        origin: NodeId,
        topic: &Topic,
        payload: &[u8],
    ) {
        if origin == self.me {
            return;
        }
        let undecodable = Diagnostic::Undecodable {
            delivery: Delivery::Publish,
            src: origin,
        };
        let Some(id) = EntityId::from_topic(topic) else {
            effects.diagnose(undecodable);
            return;
        };
        if !self.subscribed(&id) {
            effects.diagnose(Diagnostic::Unsubscribed { entity: id, origin });
            return;
        }
        let Ok(Message::Entity(entity)) = Message::decode(payload) else {
            effects.diagnose(undecodable);
            return;
        };
        let lost = self.entity(now, &id).and_then(|held| {
            let newer = held.owner == origin && entity.version > held.entity.version;
            let reason = if held.owner == origin {
                EntityDrop::NotNewer
            } else {
                EntityDrop::OwnedElsewhere
            };
            (!newer && origin >= held.owner).then_some((held.entity.version, reason))
        });
        if let Some((held, reason)) = lost {
            effects.diagnose(Diagnostic::EntityDropped {
                entity: id,
                origin,
                version: entity.version,
                held,
                reason,
            });
            return;
        }
        let record = EntityRecord {
            id,
            owner: origin,
            expires_at: now.plus_millis(entity.lifetime_ms),
            entity,
        };
        self.records.insert(record.id.clone(), record.clone());
        effects.event(Event::EntityChanged(record));
    }

    #[must_use]
    pub(super) fn entity_timeout(&self) -> Option<Time> {
        self.records.values().map(|r| r.expires_at).min()
    }

    pub(super) fn expire_entities(&mut self, effects: &mut Effects, now: Time) {
        let expired: Vec<EntityId> = self
            .records
            .iter()
            .filter(|(_, r)| r.expires_at <= now)
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired {
            if let Some(record) = self.records.remove(&id) {
                effects.event(Event::EntityExpired {
                    id,
                    owner: record.owner,
                });
            }
        }
    }
}

impl Engine {
    pub fn subscribe(&mut self, p: Pattern) -> Result<(), SubscribeError> {
        self.entities.subscribe(&mut self.effects, p)
    }
    pub fn unsubscribe(&mut self, p: &Pattern) {
        self.entities.unsubscribe(&mut self.effects, p);
    }
    pub fn subscriptions(&self) -> impl Iterator<Item = (&Pattern, usize)> {
        self.entities.subscriptions()
    }
    #[must_use]
    pub fn entity(&self, now: Time, id: &EntityId) -> Option<&EntityRecord> {
        self.entities.entity(now, id)
    }
    pub fn entities(&self, now: Time) -> impl Iterator<Item = &EntityRecord> {
        self.entities.entities(now)
    }
    pub fn publish_entity(
        &mut self,
        now: Time,
        new: NewEntity,
    ) -> Result<EntityRecord, PublishError> {
        self.entities.publish_entity(&mut self.effects, now, new)
    }
    pub fn handle_published(&mut self, now: Time, origin: NodeId, topic: &Topic, payload: &[u8]) {
        self.entities
            .handle_published(&mut self.effects, now, origin, topic, payload);
    }
    #[must_use]
    pub fn entity_timeout(&self) -> Option<Time> {
        self.entities.entity_timeout()
    }
}

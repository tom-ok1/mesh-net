use super::{
    Engine, EntityId, EntityRecord, Event, NewEntity, Output, PublishError, SubscribeError, Time,
    millis,
};
use crate::diagnostic::{Delivery, Diagnostic, EntityDrop};
use crate::wire::{Entity, MAX_ACCEPTS, Message};
use model::{MAX_SUBSCRIPTIONS, NodeId, Pattern, Topic};
use std::collections::BTreeMap;

#[derive(Debug, Default)]
pub(super) struct Entities {
    next_version: u64,
    records: BTreeMap<EntityId, EntityRecord>,
    subscriptions: BTreeMap<Pattern, usize>,
}
impl Entities {
    pub(super) fn new(epoch: u64) -> Self {
        Self {
            next_version: epoch.saturating_mul(1000),
            ..Self::default()
        }
    }
}

impl Engine {
    pub fn subscribe(&mut self, pattern: Pattern) -> Result<(), SubscribeError> {
        if let Some(count) = self.entities.subscriptions.get_mut(&pattern) {
            *count = count.saturating_add(1);
            return Ok(());
        }
        if self.entities.subscriptions.len() >= MAX_SUBSCRIPTIONS {
            return Err(SubscribeError::TooManyPatterns);
        }
        self.entities.subscriptions.insert(pattern.clone(), 1);
        self.outputs.push_back(Output::Subscribe(pattern));
        Ok(())
    }

    pub fn unsubscribe(&mut self, pattern: &Pattern) {
        let Some(count) = self.entities.subscriptions.get_mut(pattern) else {
            return;
        };
        *count = count.saturating_sub(1);
        if *count > 0 {
            return;
        }
        self.entities.subscriptions.remove(pattern);
        self.outputs.push_back(Output::Unsubscribe(pattern.clone()));
        let me = self.me;
        let subscriptions = &self.entities.subscriptions;
        self.entities.records.retain(|id, record| {
            record.owner == me || subscriptions.keys().any(|p| p.matches(id.topic()))
        });
    }

    pub fn subscriptions(&self) -> impl Iterator<Item = (&Pattern, usize)> {
        self.entities.subscriptions.iter().map(|(p, n)| (p, *n))
    }

    fn subscribed(&self, id: &EntityId) -> bool {
        self.entities
            .subscriptions
            .keys()
            .any(|p| p.matches(id.topic()))
    }

    #[must_use]
    pub fn entity(&self, now: Time, id: &EntityId) -> Option<&EntityRecord> {
        self.entities.records.get(id).filter(|r| r.expires_at > now)
    }

    pub fn entities(&self, now: Time) -> impl Iterator<Item = &EntityRecord> {
        self.entities
            .records
            .values()
            .filter(move |r| r.expires_at > now)
    }

    pub fn publish_entity(
        &mut self,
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
            version: self.entities.next_version,
            live: new.live,
            lifetime_ms: millis(new.lifetime),
            accepts: new.accepts,
            body: new.body,
        };
        let payload = Message::Entity(entity.clone())
            .encode()
            .map_err(|_| PublishError::TooLarge)?;
        self.entities.next_version = self.entities.next_version.saturating_add(1);
        let record = EntityRecord {
            id: new.id,
            owner: self.me,
            expires_at: now.plus_millis(entity.lifetime_ms),
            entity,
        };
        self.entities
            .records
            .insert(record.id.clone(), record.clone());
        self.outputs.push_back(Output::Publish {
            topic: record.id.topic().clone(),
            payload,
        });
        self.event(Event::EntityChanged(record.clone()));
        Ok(record)
    }

    pub fn handle_published(&mut self, now: Time, origin: NodeId, topic: &Topic, payload: &[u8]) {
        if origin == self.me {
            return;
        }
        let undecodable = Diagnostic::Undecodable {
            delivery: Delivery::Publish,
            src: origin,
        };
        let Some(id) = EntityId::from_topic(topic) else {
            self.diagnose(undecodable);
            return;
        };
        if !self.subscribed(&id) {
            self.diagnose(Diagnostic::Unsubscribed { entity: id, origin });
            return;
        }
        let Ok(Message::Entity(entity)) = Message::decode(payload) else {
            self.diagnose(undecodable);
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
            self.diagnose(Diagnostic::EntityDropped {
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
        self.entities
            .records
            .insert(record.id.clone(), record.clone());
        self.event(Event::EntityChanged(record));
    }

    #[must_use]
    pub fn entity_timeout(&self) -> Option<Time> {
        self.entities.records.values().map(|r| r.expires_at).min()
    }

    pub(super) fn expire_entities(&mut self, now: Time) {
        let expired: Vec<EntityId> = self
            .entities
            .records
            .iter()
            .filter(|(_, r)| r.expires_at <= now)
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired {
            if let Some(record) = self.entities.records.remove(&id) {
                self.event(Event::EntityExpired {
                    id,
                    owner: record.owner,
                });
            }
        }
    }
}

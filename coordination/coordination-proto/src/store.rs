use crate::{EntityId, TaskId, lifecycle::Record};
use model::NodeId;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
pub type StoreError = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, StoreError>;
pub trait TaskStore: Send + Sync + 'static {
    fn get(&self, id: TaskId) -> impl Future<Output = Result<Option<Record>>> + Send;
    fn put(&mut self, record: &Record) -> impl Future<Output = Result<()>> + Send;
    fn list(
        &self,
        entity: &EntityId,
        after: Option<TaskId>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<Record>>> + Send;
    fn load_active(&self, owner: NodeId) -> impl Future<Output = Result<Vec<Record>>> + Send;
}

#[derive(Default, Clone, Debug)]
pub struct MemoryTaskStore(Arc<Mutex<BTreeMap<TaskId, Record>>>);

impl MemoryTaskStore {
    fn records(&self) -> Result<std::sync::MutexGuard<'_, BTreeMap<TaskId, Record>>> {
        self.0.lock().map_err(|_| "task store poisoned".into())
    }
}

impl TaskStore for MemoryTaskStore {
    async fn get(&self, id: TaskId) -> Result<Option<Record>> {
        Ok(self.records()?.get(&id).cloned())
    }
    async fn put(&mut self, record: &Record) -> Result<()> {
        self.records()?
            .insert(record.view().ok_or("invalid record")?.id, record.clone());
        Ok(())
    }
    async fn list(
        &self,
        entity: &EntityId,
        after: Option<TaskId>,
        limit: usize,
    ) -> Result<Vec<Record>> {
        Ok(self
            .records()?
            .iter()
            .filter(|(id, r)| {
                after.is_none_or(|a| **id > a) && r.view().is_some_and(|v| &v.assignee == entity)
            })
            .take(limit)
            .map(|(_, r)| r.clone())
            .collect())
    }
    async fn load_active(&self, owner: NodeId) -> Result<Vec<Record>> {
        let mut active = Vec::new();
        for r in self.records()?.values() {
            let view = r.view().ok_or("bad record")?;
            if view.owner != owner {
                return Err("task identity mismatch".into());
            }
            if !view.state.is_done() {
                active.push(r.clone());
            }
        }
        Ok(active)
    }
}

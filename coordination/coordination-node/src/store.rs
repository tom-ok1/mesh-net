use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use coordination_proto::lifecycle::Record;
use prost::Message;
use redb::{Database, Durability, ReadableDatabase, ReadableTable, TableDefinition};

use crate::{EntityId, NodeId, TaskId};

pub type StoreError = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, StoreError>;
pub trait TaskStore: Send + 'static {
    fn get(&self, id: TaskId) -> Result<Option<Record>>;
    fn put(&mut self, record: &Record) -> Result<()>;
    fn list(&self, entity: &EntityId, after: Option<TaskId>, limit: usize) -> Result<Vec<Record>>;
    fn load_active(&self, owner: NodeId) -> Result<Vec<Record>>;
}

#[derive(Default, Clone, Debug)]
pub struct MemoryTaskStore(Arc<Mutex<BTreeMap<TaskId, Record>>>);

impl MemoryTaskStore {
    fn records(&self) -> Result<std::sync::MutexGuard<'_, BTreeMap<TaskId, Record>>> {
        self.0.lock().map_err(|_| "task store poisoned".into())
    }
}

impl TaskStore for MemoryTaskStore {
    fn get(&self, id: TaskId) -> Result<Option<Record>> {
        Ok(self.records()?.get(&id).cloned())
    }
    fn put(&mut self, record: &Record) -> Result<()> {
        self.records()?
            .insert(record.view().ok_or("invalid record")?.id, record.clone());
        Ok(())
    }
    fn list(&self, entity: &EntityId, after: Option<TaskId>, limit: usize) -> Result<Vec<Record>> {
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
    fn load_active(&self, owner: NodeId) -> Result<Vec<Record>> {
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

const TASKS: TableDefinition<'static, &[u8], &[u8]> = TableDefinition::new("tasks");
const INDEX: TableDefinition<'static, (&str, &[u8]), ()> = TableDefinition::new("tasks_by_entity");

#[derive(Debug)]
pub struct RedbTaskStore {
    db: Arc<Database>,
}
fn decode(bytes: &[u8]) -> Result<Record> {
    let record = Record::decode(bytes)?;
    record.view().ok_or("bad task record")?;
    Ok(record)
}

impl RedbTaskStore {
    pub fn open(path: &Path) -> Result<Self> {
        let mut options = std::fs::OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.mode(0o600);
        }
        let file = options.open(path)?;
        let db = Database::builder()
            .set_cache_size(8 * 1024 * 1024)
            .create_with_backend(redb::backends::FileBackend::new(file))?;
        Self::initialize(db)
    }
    fn initialize(db: Database) -> Result<Self> {
        let write = db.begin_write()?;
        write.open_table(TASKS)?;
        write.open_table(INDEX)?;
        write.commit()?;
        Ok(Self { db: Arc::new(db) })
    }
}
impl TaskStore for RedbTaskStore {
    fn load_active(&self, owner: NodeId) -> Result<Vec<Record>> {
        let mut active = Vec::new();
        let read = self.db.begin_read()?;
        for row in read.open_table(TASKS)?.iter()? {
            let (key, value) = row?;
            let record = decode(value.value())?;
            let view = record.view().ok_or("invalid state")?;
            if view.owner != owner || key.value() != view.id.as_bytes() {
                return Err("task identity mismatch".into());
            }
            if !view.state.is_done() {
                active.push(record);
            }
        }
        Ok(active)
    }

    fn get(&self, id: TaskId) -> Result<Option<Record>> {
        let read = self.db.begin_read()?;
        let table = read.open_table(TASKS)?;
        table
            .get(id.as_bytes().as_slice())?
            .map(|v| decode(v.value()))
            .transpose()
    }

    fn list(&self, entity: &EntityId, after: Option<TaskId>, limit: usize) -> Result<Vec<Record>> {
        let read = self.db.begin_read()?;
        let index = read.open_table(INDEX)?;
        let mut records = Vec::new();
        if limit == 0 {
            return Ok(records);
        }
        let start = after.unwrap_or(TaskId::from_bytes([0; 16]));
        for row in index.range((entity.as_str(), start.as_bytes().as_slice())..)? {
            let (key, _) = row?;
            let (name, id) = key.value();
            if name != entity.as_str() {
                break;
            }
            let id = TaskId::from_bytes(id.try_into()?);
            if Some(id) == after {
                continue;
            }
            let record = self.get(id)?.ok_or("missing task")?;
            records.push(record);
            if records.len() == limit {
                break;
            }
        }
        Ok(records)
    }

    fn put(&mut self, record: &Record) -> Result<()> {
        let view = record.view().ok_or("invalid record")?;
        let id = view.id.as_bytes().as_slice();
        let bytes = record.encode_to_vec();
        let mut write = self.db.begin_write()?;
        write.set_durability(Durability::Immediate)?;
        write.open_table(TASKS)?.insert(id, bytes.as_slice())?;
        write
            .open_table(INDEX)?
            .insert((view.assignee.as_str(), id), ())?;
        write.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tasks::commit;
    use coordination_proto::{
        Engine, TaskKind, TaskState, Time,
        lifecycle::{CANCEL, Request},
        wire::Create,
    };
    use std::time::Duration;
    fn cancel(engine: &mut Engine, backend: &mut dyn TaskStore, r: Record) -> Result<()> {
        let q = Request {
            op: CANCEL,
            id: r.view().ok_or("bad record")?.id.as_bytes().to_vec(),
            ..Request::default()
        };
        let plan = engine.plan_task(Time::ZERO, engine.node_id(), &q, Duration::ZERO, Some(r))?;
        commit(backend, engine, plan)?;
        Ok(())
    }
    use redb::backends::InMemoryBackend;

    #[test]
    fn stores_agree_on_recovery_feedback_and_cursor_boundaries() -> Result<()> {
        let db = Database::builder().create_with_backend(InMemoryBackend::new())?;
        let backends: [Box<dyn TaskStore>; 2] = [
            Box::<MemoryTaskStore>::default(),
            Box::new(RedbTaskStore::initialize(db)?),
        ];
        let owner = NodeId::from_raw(1);
        let entity = EntityId::new("a")?;
        for mut backend in backends {
            let mut engine = Engine::new(owner, 0, [0; 32]);
            for n in [2, 0, 1] {
                let create = Create {
                    author: owner,
                    owner,
                    task: TaskId::from_bytes([n; 16]),
                    kind: TaskKind::named("work"),
                    assignee: if n == 2 {
                        EntityId::new("b")?
                    } else {
                        entity.clone()
                    },
                    spec: vec![n],
                };
                let r = Record::pending(create, 100 + u64::from(n), 100)?;
                backend.put(&r)?;
                engine.restore_task(r.clone())?;
                if n == 0 {
                    cancel(&mut engine, &mut *backend, r)?;
                } else if n == 1 {
                    let plan =
                        engine.plan_update(Time::ZERO, None, r, TaskState::Running, vec![42])?;
                    let running = commit(&mut *backend, &mut engine, plan)?;
                    cancel(&mut engine, &mut *backend, running)?;
                    assert_eq!(
                        engine
                            .active_task(TaskId::from_bytes([1; 16]))
                            .ok_or("missing running")?
                            .detail,
                        vec![42]
                    );
                }
            }
            let zero = TaskId::from_bytes([0; 16]);
            let one = TaskId::from_bytes([1; 16]);
            assert_eq!(
                backend.list(&entity, None, 1)?,
                vec![backend.get(zero)?.ok_or("missing result")?]
            );
            assert_eq!(
                backend.list(&entity, Some(zero), 2)?,
                vec![backend.get(one)?.ok_or("missing running")?]
            );
            assert!(backend.list(&entity, Some(one), 2)?.is_empty());
            assert!(backend.load_active(NodeId::from_raw(2)).is_err());
            let mut reopened = Engine::new(owner, 0, [0; 32]);
            for record in backend.load_active(owner)? {
                reopened.restore_task(record)?;
            }
            assert_eq!(reopened.tasks().len(), 2);
            assert_eq!(reopened.poll_timeout(), Some(Time::from_millis(102)));
            assert_eq!(
                reopened.pending().iter().map(|v| v.id).collect::<Vec<_>>(),
                vec![TaskId::from_bytes([2; 16])]
            );
            assert!(reopened.active_task(zero).is_none());
            let running = reopened.active_task(one).ok_or("missing running")?;
            assert!(running.detail.is_empty());
            assert!(running.cancelled);
            assert_eq!(running.view().ok_or("bad")?.state, TaskState::Running);
        }
        Ok(())
    }

    #[test]
    fn index_failure_cannot_publish_or_commit_a_partial_start() -> Result<()> {
        let db = Database::builder().create_with_backend(InMemoryBackend::new())?;
        let mut backend = RedbTaskStore::initialize(db)?;
        let db = backend.db.clone();
        let owner = NodeId::from_raw(1);
        let mut engine = Engine::new(owner, 0, [0; 32]);
        let task = TaskId::from_bytes([1; 16]);
        let create = Create {
            author: owner,
            owner,
            task,
            kind: TaskKind::named("test"),
            assignee: EntityId::new("entity")?,
            spec: vec![],
        };
        let pending = Record::pending(create, 1000, 1000)?;
        backend.put(&pending)?;
        engine.restore_task(pending.clone())?;
        let write = db.begin_write()?;
        write.delete_table(INDEX)?;
        let wrong: TableDefinition<'_, u64, u64> = TableDefinition::new("tasks_by_entity");
        write.open_table(wrong)?;
        write.commit()?;
        let plan = engine.plan_update(
            Time::ZERO,
            None,
            pending.clone(),
            TaskState::Running,
            vec![],
        )?;
        assert!(commit(&mut backend, &mut engine, plan).is_err());
        assert_eq!(engine.active_task(task), Some(&pending));
        assert!(engine.poll_output().is_none());
        assert_eq!(backend.get(task)?, Some(pending));
        Ok(())
    }
}

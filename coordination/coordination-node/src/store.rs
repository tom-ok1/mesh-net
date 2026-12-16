use crate::{EntityId, NodeId, TaskId};
use crate::{Record, StoreError, TaskStore};
use prost::Message;
use redb::{Database, Durability, ReadableDatabase, ReadableTable, TableDefinition};
use std::path::Path;
use std::sync::Arc;
type Result<T> = std::result::Result<T, StoreError>;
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
impl RedbTaskStore {
    fn restore(&self, owner: NodeId) -> Result<Vec<Record>> {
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

    fn read_record(&self, id: TaskId) -> Result<Option<Record>> {
        let read = self.db.begin_read()?;
        let table = read.open_table(TASKS)?;
        table
            .get(id.as_bytes().as_slice())?
            .map(|v| decode(v.value()))
            .transpose()
    }

    fn read_page(
        &self,
        entity: &EntityId,
        after: Option<TaskId>,
        limit: usize,
    ) -> Result<Vec<Record>> {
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
            let record = self.read_record(id)?.ok_or("missing task")?;
            records.push(record);
            if records.len() == limit {
                break;
            }
        }
        Ok(records)
    }

    fn write_record(&self, record: &Record) -> Result<()> {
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

impl RedbTaskStore {
    async fn io<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Self) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let db = self.db.clone();
        messaging_node::run_blocking(move || work(&Self { db })).await?
    }
}
impl TaskStore for RedbTaskStore {
    async fn get(&self, id: TaskId) -> Result<Option<Record>> {
        self.io(move |db| db.read_record(id)).await
    }
    async fn put(&mut self, r: &Record) -> Result<()> {
        let record = r.clone();
        self.io(move |db| db.write_record(&record)).await
    }
    async fn list(
        &self,
        entity: &EntityId,
        after: Option<TaskId>,
        limit: usize,
    ) -> Result<Vec<Record>> {
        let entity = entity.clone();
        self.io(move |db| db.read_page(&entity, after, limit)).await
    }
    async fn load_active(&self, owner: NodeId) -> Result<Vec<Record>> {
        self.io(move |db| db.restore(owner)).await
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemoryTaskStore;
    use coordination_proto::{CallId, Output};
    use coordination_proto::{
        Engine, TaskKind, TaskState, Time,
        lifecycle::{CANCEL, Request},
        wire::Create,
    };
    async fn restore(store: &mut impl TaskStore, owner: NodeId) -> Result<Engine> {
        let mut engine = Engine::new(owner, 0, [0; 32]);
        crate::tasks::restore(&mut engine, store).await?;
        Ok(engine)
    }
    async fn persist(engine: &mut Engine, store: &mut impl TaskStore) -> Result<()> {
        let Some(Output::Store(op)) = engine.poll_output() else {
            return Err("expected storage operation".into());
        };
        assert!(engine.poll_output().is_none());
        let result = crate::tasks::execute(store, op).await;
        engine.store_completed(Time::ZERO, result)?;
        Ok(())
    }
    async fn cancel(engine: &mut Engine, store: &mut impl TaskStore, id: TaskId) -> Result<()> {
        let q = Request {
            op: CANCEL,
            id: id.as_bytes().to_vec(),
            ..Request::default()
        };
        engine.exchange(Time::ZERO, CallId(1), engine.node_id(), q);
        persist(engine, store).await?;
        let out = std::iter::from_fn(|| engine.poll_output()).last();
        assert!(matches!(out, Some(Output::Answer { result: Ok(_), .. })));
        Ok(())
    }
    use redb::backends::InMemoryBackend;

    #[tokio::test]
    async fn stores_agree_on_recovery_feedback_and_cursor_boundaries() -> Result<()> {
        let db = Database::builder().create_with_backend(InMemoryBackend::new())?;
        let memory = MemoryTaskStore::default();
        check_store(memory.clone(), memory).await?;
        let disk = RedbTaskStore::initialize(db)?;
        check_store(
            RedbTaskStore {
                db: disk.db.clone(),
            },
            disk,
        )
        .await
    }
    async fn check_store(mut backend: impl TaskStore, reader: impl TaskStore) -> Result<()> {
        let owner = NodeId::from_raw(1);
        let entity = EntityId::new("a")?;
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
            backend.put(&r).await?;
        }
        let mut engine = restore(&mut backend, owner).await?;
        cancel(&mut engine, &mut backend, TaskId::from_bytes([0; 16])).await?;
        let id = TaskId::from_bytes([1; 16]);
        let server = engine
            .agent_connected(Time::ZERO, entity.clone(), vec![TaskKind::named("work")])
            .ok_or("no server")?;
        assert!(matches!(engine.poll_output(), Some(Output::Agent { .. })));
        engine.agent_update(
            Time::ZERO,
            CallId(2),
            server,
            id,
            TaskState::Running,
            vec![42],
        );
        persist(&mut engine, &mut backend).await?;
        assert!(matches!(
            std::iter::from_fn(|| engine.poll_output()).last(),
            Some(Output::Updated { result: Ok(_), .. })
        ));
        cancel(&mut engine, &mut backend, id).await?;
        assert_eq!(
            engine.active_task(id).ok_or("missing running")?.detail,
            vec![42]
        );
        drop(engine);
        let mut backend = reader;
        let zero = TaskId::from_bytes([0; 16]);
        let one = TaskId::from_bytes([1; 16]);
        assert_eq!(
            backend.list(&entity, None, 1).await?,
            vec![backend.get(zero).await?.ok_or("missing result")?]
        );
        assert_eq!(
            backend.list(&entity, Some(zero), 2).await?,
            vec![backend.get(one).await?.ok_or("missing running")?]
        );
        assert!(backend.list(&entity, Some(one), 2).await?.is_empty());
        assert!(backend.load_active(NodeId::from_raw(2)).await.is_err());
        let reopened = restore(&mut backend, owner).await?;
        let again = restore(&mut backend, owner).await?;
        let first = reopened.active_task(one).ok_or("missing first recovery")?;
        let second = again.active_task(one).ok_or("missing second recovery")?;
        assert_eq!(first.revision, second.revision);
        assert!(first.precedes(second));
        assert_eq!(backend.get(one).await?.as_ref(), Some(second));
        assert_eq!(reopened.tasks().len(), 2);
        assert_eq!(reopened.poll_timeout(), Some(Time::from_millis(102)));
        assert_eq!(
            reopened
                .tasks()
                .iter()
                .filter(|v| v.state == TaskState::Pending)
                .map(|v| v.id)
                .collect::<Vec<_>>(),
            vec![TaskId::from_bytes([2; 16])]
        );
        assert!(reopened.active_task(zero).is_none());
        let running = reopened.active_task(one).ok_or("missing running")?;
        assert!(running.detail.is_empty());
        assert!(running.cancelled);
        assert_eq!(running.view().ok_or("bad")?.state, TaskState::Running);
        Ok(())
    }

    #[tokio::test]
    async fn index_failure_cannot_publish_or_commit_a_partial_start() -> Result<()> {
        let db = Database::builder().create_with_backend(InMemoryBackend::new())?;
        let mut backend = RedbTaskStore::initialize(db)?;
        let db = backend.db.clone();
        let owner = NodeId::from_raw(1);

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
        backend.put(&pending).await?;
        let mut engine = restore(&mut backend, owner).await?;
        let server = engine
            .agent_connected(
                Time::ZERO,
                EntityId::new("entity")?,
                vec![TaskKind::named("test")],
            )
            .ok_or("no server")?;
        assert!(engine.poll_output().is_some());
        let write = db.begin_write()?;
        write.delete_table(INDEX)?;
        let wrong: TableDefinition<'_, u64, u64> = TableDefinition::new("tasks_by_entity");
        write.open_table(wrong)?;
        write.commit()?;
        engine.agent_update(
            Time::ZERO,
            CallId(1),
            server,
            task,
            TaskState::Running,
            vec![],
        );
        persist(&mut engine, &mut backend).await?;
        assert_eq!(
            engine.poll_output(),
            Some(Output::Updated {
                call: CallId(1),
                result: Err(crate::UpdateError::Storage)
            })
        );
        assert_eq!(engine.active_task(task), Some(&pending));
        assert!(engine.poll_output().is_none());
        assert_eq!(RedbTaskStore { db }.get(task).await?, Some(pending));
        Ok(())
    }
}

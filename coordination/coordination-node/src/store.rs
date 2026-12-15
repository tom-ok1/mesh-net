use std::collections::BTreeMap;
use std::path::Path;

use coordination_proto::lifecycle::Record;
use prost::Message;
use redb::{Database, Durability, ReadableDatabase, ReadableTable, TableDefinition};

use crate::{EntityId, NodeId, TaskId, TaskState};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const TASKS: TableDefinition<'static, &[u8], &[u8]> = TableDefinition::new("tasks");
const INDEX: TableDefinition<'static, (&str, &[u8]), ()> = TableDefinition::new("tasks_by_entity");

pub(super) struct Store {
    db: Database,
    pub active: BTreeMap<TaskId, Record>,
}

fn decode(bytes: &[u8]) -> Result<Record> {
    let record = Record::decode(bytes)?;
    record.view().ok_or("bad task record")?;
    Ok(record)
}

impl Store {
    pub(super) fn open(path: &Path, owner: NodeId) -> Result<Self> {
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
        let write = db.begin_write()?;
        write.open_table(TASKS)?;
        write.open_table(INDEX)?;
        write.commit()?;
        let mut active = BTreeMap::new();
        let read = db.begin_read()?;
        for row in read.open_table(TASKS)?.iter()? {
            let (key, value) = row?;
            let record = decode(value.value())?;
            let view = record.view().ok_or("invalid state")?;
            if view.owner != owner || key.value() != view.id.as_bytes() {
                return Err("task identity mismatch".into());
            }
            if !view.state.is_done() {
                active.insert(view.id, record);
            }
        }
        Ok(Self { db, active })
    }

    pub(super) fn get(&self, id: TaskId) -> Result<Option<Record>> {
        if let Some(record) = self.active.get(&id) {
            return Ok(Some(record.clone()));
        }
        let read = self.db.begin_read()?;
        let table = read.open_table(TASKS)?;
        table
            .get(id.as_bytes().as_slice())?
            .map(|v| decode(v.value()))
            .transpose()
    }

    pub(super) fn list(
        &self,
        entity: &EntityId,
        after: Option<TaskId>,
        author: NodeId,
        owner: NodeId,
        limit: usize,
    ) -> Result<Vec<Record>> {
        let read = self.db.begin_read()?;
        let index = read.open_table(INDEX)?;
        let mut records = Vec::new();
        let mut size = 64;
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
            let view = record.view().ok_or("invalid task")?;
            if author != owner && author != view.author {
                continue;
            }
            size += record.encoded_len() + 8;
            if size > model::MAX_PAYLOAD_LEN {
                break;
            }
            records.push(record);
            if records.len() == limit {
                break;
            }
        }
        Ok(records)
    }

    pub(super) fn save(&mut self, record: &Record) -> Result<()> {
        let view = record.view().ok_or("invalid record")?;
        let id = view.id.as_bytes().as_slice();
        let mut stored = record.clone();
        if view.state == TaskState::Running {
            stored.detail.clear();
            stored.feedback_seq = 0;
        }
        let bytes = stored.encode_to_vec();
        let mut write = self.db.begin_write()?;
        write.set_durability(Durability::Immediate)?;
        write.open_table(TASKS)?.insert(id, bytes.as_slice())?;
        write
            .open_table(INDEX)?
            .insert((view.assignee.as_str(), id), ())?;
        write.commit()?;
        if view.state.is_done() {
            self.active.remove(&view.id);
        } else {
            self.active.insert(view.id, record.clone());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordination_proto::{TaskKind, wire::Create};
    use redb::backends::InMemoryBackend;

    #[test]
    fn index_failure_cannot_publish_or_commit_a_partial_start() -> Result<()> {
        let db = Database::builder().create_with_backend(InMemoryBackend::new())?;
        let mut store = Store {
            db,
            active: BTreeMap::new(),
        };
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
        store.save(&pending)?;
        let write = store.db.begin_write()?;
        write.delete_table(INDEX)?;
        let wrong: TableDefinition<'_, u64, u64> = TableDefinition::new("tasks_by_entity");
        write.open_table(wrong)?;
        write.commit()?;
        let mut running = pending.clone();
        running.update(TaskState::Running, vec![])?;
        assert!(store.save(&running).is_err());
        assert_eq!(store.get(task)?.as_ref(), Some(&pending));
        store.active.clear();
        assert_eq!(store.get(task)?, Some(pending));
        Ok(())
    }
}

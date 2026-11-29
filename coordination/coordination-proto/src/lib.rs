//! The coordination layer's protocol (docs/adr/0011): entities, shared state written
//! only by the node that publishes them, and tasks, commands that only the owner's
//! node moves forward.
//!
//! Sans-IO like messaging-proto: the [`Engine`] takes deliveries, the results of its
//! requests, notices about other nodes, local requests, the local monotonic time
//! and a seed as inputs, and returns publishes, requests, notifications, channels,
//! subscriptions and events as [`Output`]s. What it drops leaves as an
//! [`Output::Diagnostic`] that names the message and why, and grows one of its
//! [`Counters`] (docs/adr/0024). A task is a channel between its author
//! and its owner: the author requests its Create and its Cancel once, the owner
//! notifies each change while RUNNING and requests that the author take its DONE,
//! and the messaging layer does the retrying (docs/adr/0019, docs/adr/0021). An
//! entity is published on the topic
//! that is its id, and a node reads the entities its subscriptions cover
//! (docs/adr/0013). Bodies, specs and details are the application's bytes;
//! coordination reads the envelope and never decodes them. Applications that embed
//! coordination in Rust derive `prost::Message` for their own types and implement
//! [`EntityType`] and [`TaskType`] by naming them; the typed entry encodes each as
//! one protobuf message with [`encode_body`] (docs/adr/0014, docs/adr/0027).
//!
//! ```
//! use std::time::Duration;
//!
//! use model::NodeId;
//! use coordination_proto::{
//!     Engine, EntityId, EntityKind, NewEntity, NewTask, Output, TaskKind, TaskState, Time,
//! };
//!
//! let mut engine = Engine::new(NodeId::from_bytes([1; 32]), 1, [9; 32]);
//! engine.publish_entity(Time::ZERO, NewEntity {
//!     id: EntityId::new("pump")?,
//!     kind: EntityKind::from_raw(4),
//!     lifetime: Duration::from_millis(5_000),
//!     accepts: vec![TaskKind::from_raw(2)],
//!     live: true,
//!     body: Vec::new(),
//! })?;
//! let task = engine.create_task(Time::ZERO, NewTask {
//!     assignee: EntityId::new("pump")?,
//!     kind: TaskKind::from_raw(2),
//!     lifetime: Duration::from_millis(1_000),
//!     spec: b"start".to_vec(),
//! })?;
//! let task = engine.update_task(Time::ZERO, task.id, TaskState::Running, Vec::new())?;
//! assert_eq!(task.state, TaskState::Running);
//! let sent = std::iter::from_fn(|| engine.poll_output())
//!     .any(|o| matches!(o, Output::Request { .. } | Output::Notify { .. }));
//! assert!(!sent, "a task this node owns itself sends nothing");
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

mod diagnostic;
mod engine;
mod rng;
mod typed;
mod types;
pub mod wire;

pub use diagnostic::{
    AnswerDrop, CancelDrop, CreateDrop, Delivery, Diagnostic, EntityDrop, StatusDrop,
};
pub use engine::{
    CancelError, Counters, CreateError, Engine, EntityRecord, Event, NewEntity, NewTask, Output,
    PublishError, Purpose, RequestTag, SubscribeError, TASK_CANCEL_DEADLINE_MS,
    TASK_DONE_DEADLINE_MS, TASK_LOST_GRACE_MS, TASK_RETENTION_MS, TaskView, UpdateError,
};
pub use model::{MAX_SUBSCRIPTIONS, Pattern, Topic};
pub use typed::{Accepts, BodyError, EntityType, TaskType, decode_body, encode_body};
pub use types::{
    Cause, EntityId, EntityKind, InvalidEntityId, Outcome, TaskId, TaskKind, TaskState, Time,
};

//! The coordination layer's protocol (docs/adr/0011): entities, shared state written
//! only by the node that publishes them, and tasks, commands that only the owner's
//! node moves forward.
//!
//! Sans-IO like messaging-proto: the [`Engine`] takes deliveries, local requests, the
//! local monotonic time and a seed as inputs, and returns publishes, sends,
//! subscriptions and events as [`Output`]s. An entity is published on the topic
//! that is its id, and a node reads the entities its subscriptions cover
//! (docs/adr/0013). Bodies, specs and details are the application's bytes;
//! coordination reads the envelope and never decodes them. Applications that embed
//! coordination in Rust derive serde for their own types and implement
//! [`EntityType`] and [`TaskType`] by naming them; the typed entry encodes each as
//! one CBOR item with [`encode_body`] (docs/adr/0014).
//!
//! ```
//! use std::time::Duration;
//!
//! use messaging_types::NodeId;
//! use coordination_proto::{
//!     Creation, Engine, EntityId, EntityKind, NewEntity, NewTask, TaskKind, TaskState, Time,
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
//! let Creation::Local(task) = engine.create_task(Time::ZERO, NewTask {
//!     assignee: EntityId::new("pump")?,
//!     kind: TaskKind::from_raw(2),
//!     lifetime: Duration::from_millis(1_000),
//!     spec: b"start".to_vec(),
//! })? else { unreachable!() };
//! let task = engine.update_task(Time::ZERO, task.id, TaskState::Running, Vec::new())?;
//! assert_eq!(task.state, TaskState::Running);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

mod engine;
mod rng;
mod typed;
mod types;
pub mod wire;

pub use engine::{
    CancelError, Counters, CreateError, Creation, Engine, EntityRecord, Event, NewEntity, NewTask,
    Output, PendingCreate, PublishError, SubscribeError, TASK_RESEND_INTERVAL_MS,
    TASK_RETENTION_MS, TaskView, UpdateError,
};
pub use messaging_types::{MAX_SUBSCRIPTIONS, Pattern, Topic};
pub use typed::{Accepts, BodyError, EntityType, TaskType, decode_body, encode_body};
pub use types::{
    Cause, EntityId, EntityKind, InvalidEntityId, Outcome, TaskId, TaskKind, TaskState, Time,
};

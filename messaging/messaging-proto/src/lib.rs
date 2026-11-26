//! The messaging layer's protocol (docs/adr/0011): entities, shared state written
//! only by the node that publishes them, and tasks, commands that only the owner's
//! node moves forward.
//!
//! Sans-IO like mesh-proto: the [`Engine`] takes deliveries, local requests, the
//! local monotonic time and a seed as inputs, and returns publishes, sends,
//! subscriptions and events as [`Output`]s. An entity is published on the topic that
//! is its id, and a node reads the entities its subscriptions cover (docs/adr/0012). Bodies, specs and details are the application's bytes;
//! messaging reads the envelope and never decodes them. Applications that embed
//! messaging in Rust implement [`EntityType`] and [`TaskType`] for their own types.
//!
//! ```
//! use mesh_wire::NodeId;
//! use messaging_proto::{
//!     Creation, Engine, EntityId, EntityKind, NewEntity, NewTask, TaskKind, TaskState, Time,
//! };
//!
//! let mut engine = Engine::new(NodeId::from_bytes([1; 32]), 1, [9; 32]);
//! engine.publish(Time::ZERO, NewEntity {
//!     id: EntityId::new("pump")?,
//!     kind: EntityKind::from_raw(4),
//!     lifetime_ms: 5_000,
//!     accepts: vec![TaskKind::from_raw(2)],
//!     live: true,
//!     body: Vec::new(),
//! })?;
//! let Creation::Local(task) = engine.create_task(Time::ZERO, NewTask {
//!     assignee: EntityId::new("pump")?,
//!     kind: TaskKind::from_raw(2),
//!     lifetime_ms: 1_000,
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
    Counters, CreateError, Creation, Engine, Event, NewEntity, NewTask, Output, PendingCreate,
    PublishError, Record, SubscribeError, TASK_RESEND_INTERVAL_MS, TASK_RETENTION_MS, TaskView,
    UpdateError,
};
pub use mesh_wire::{MAX_SUBSCRIPTIONS, Pattern, Topic};
pub use typed::{AcceptList, Accepts, BodyError, EntityType, TaskType};
pub use types::{
    Cause, EntityId, EntityKind, InvalidEntityId, Outcome, TaskId, TaskKind, TaskState, Time,
};

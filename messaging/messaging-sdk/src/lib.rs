//! The SDK: the one crate an application depends on to join a mesh (docs/adr/0012).
//! It pairs messaging-node with the standard model of messaging-model, so an
//! application publishes and reads [`Entity`] values, asks for tasks by type and
//! follows them to their end without handling a kind number, a codec or an event
//! stream itself.
//!
//! An owner publishes an entity and runs the tasks sent to it:
//!
//! ```no_run
//! use std::time::Duration;
//!
//! use messaging_sdk::{Entity, Location, NodeConfig, Task, TaskKind, Template, node_id};
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Serialize, Deserialize)]
//! struct GoTo { lat: f64, lon: f64 }
//! impl Task for GoTo {
//!     const KIND: TaskKind = TaskKind::from_raw(7);
//! }
//!
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! let config = NodeConfig::new([7; 32], "[::]:7300".parse()?, vec![node_id([8; 32])]);
//! messaging_sdk::run(config, async |node| {
//!     let drone = node.own("drone-1", Duration::from_secs(5))?.accepting::<GoTo>();
//!     drone
//!         .publish(&Entity::new(Template::Asset, "Quadcopter").at(Location::new(35.68, 139.76)))
//!         .await?;
//!     let mut tasks = drone.tasks().await?;
//!     while let Some(offer) = tasks.next().await {
//!         let Some(Ok(goto)) = offer.spec::<GoTo>() else {
//!             offer.refuse("not a task this drone knows").await?;
//!             continue;
//!         };
//!         let running = offer.start("flying").await?;
//!         running.succeed(format!("at {}, {}", goto.lat, goto.lon)).await?;
//!     }
//!     Ok::<(), Box<dyn std::error::Error>>(())
//! })
//! .await??;
//! # Ok(())
//! # }
//! ```
//!
//! Any other node sees the entity and asks it for a task:
//!
//! ```no_run
//! # use std::time::Duration;
//! # use messaging_sdk::{Finished, Node, Task, TaskKind};
//! # #[derive(serde::Serialize, serde::Deserialize)]
//! # struct GoTo { lat: f64, lon: f64 }
//! # impl Task for GoTo { const KIND: TaskKind = TaskKind::from_raw(7); }
//! # async fn demo(node: Node) -> Result<(), Box<dyn std::error::Error>> {
//! for drone in node.entities().await?.into_iter().flatten() {
//!     let task = node
//!         .request(&drone.id, Duration::from_secs(30), &GoTo { lat: 35.0, lon: 139.0 })
//!         .await?;
//!     if let Finished::Ok { detail } = task.finished().await? {
//!         assert!(detail.starts_with(b"at"));
//!     }
//! }
//! # Ok(())
//! # }
//! ```

use std::fmt;
use std::net::SocketAddr;
use std::time::Duration;

pub use messaging_model::{
    Component, ENTITY_KIND, Entity, Health, HealthStatus, Location, Ontology, Task, Template,
};
use messaging_node::{Agent, Event, NewEntity, NewTask, Watch};
pub use messaging_node::{
    BodyError, Cause, CreateError, Discovery, EntityId, Error as NodeError, InvalidEntityId,
    Messaging, NodeConfig, NodeId, Outcome, PublishError, Runner, RuntimeError, Seen, StartError,
    Status, TaskId, TaskKind, TaskState, TaskView, Undecodable, UpdateError, node_id,
};

/// Why a request to a [`Node`] failed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// The node refused it, or has stopped.
    Node(messaging_node::Error),
    /// A task or an entity did not encode or decode.
    Body(BodyError),
    /// The node no longer holds the task: it ended or was lost longer ago than the
    /// retention period (docs/adr/0011, Retention).
    Forgotten,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Node(e) => e.fmt(f),
            Error::Body(e) => e.fmt(f),
            Error::Forgotten => f.write_str("the node no longer holds the task"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Node(e) => Some(e),
            Error::Body(e) => Some(e),
            Error::Forgotten => None,
        }
    }
}

impl From<messaging_node::Error> for Error {
    fn from(error: messaging_node::Error) -> Self {
        Error::Node(error)
    }
}

impl From<BodyError> for Error {
    fn from(error: BodyError) -> Self {
        Error::Body(error)
    }
}

/// Why [`run`] ended without the application's result.
#[derive(Debug)]
#[non_exhaustive]
pub enum RunError {
    /// The node could not start.
    Start(StartError),
    /// The mesh failed, which is a bug.
    Runtime(RuntimeError),
    /// The node stopped before the application finished.
    Stopped,
}

impl fmt::Display for RunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RunError::Start(e) => e.fmt(f),
            RunError::Runtime(e) => e.fmt(f),
            RunError::Stopped => f.write_str("the node stopped before the application finished"),
        }
    }
}

impl std::error::Error for RunError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            RunError::Start(e) => Some(e),
            RunError::Runtime(e) => Some(e),
            RunError::Stopped => None,
        }
    }
}

/// A started node: talk to it through `node` and keep `runner.run()` polled.
#[derive(Debug)]
#[non_exhaustive]
pub struct Started {
    /// The interface applications program against. Cheap to clone.
    pub node: Node,
    /// The QUIC listener's address.
    pub local_addr: Option<SocketAddr>,
    /// Drives the node; it spawns nothing, so poll this for as long as the node
    /// should run.
    pub runner: Runner,
}

/// Starts a node over QUIC. Must be called inside a tokio runtime. For the
/// embedder's own links start messaging-node with `start_with` and wrap its handle
/// in [`Node::new`].
///
/// # Errors
///
/// [`StartError`] if the node cannot start.
pub fn start(config: NodeConfig) -> Result<Started, StartError> {
    let started = messaging_node::start(config)?;
    Ok(Started {
        node: Node::new(started.messaging),
        local_addr: started.local_addr,
        runner: started.runner,
    })
}

/// Starts a node over QUIC and runs `app` on it, driving the node for as long as
/// `app` runs. Returns what `app` returns.
///
/// # Errors
///
/// [`RunError`] if the node cannot start or stops before `app` finishes.
pub async fn run<T>(config: NodeConfig, app: impl AsyncFnOnce(Node) -> T) -> Result<T, RunError> {
    let started = start(config).map_err(RunError::Start)?;
    tokio::select! {
        stopped = started.runner.run() => Err(stopped.err().map_or(RunError::Stopped, RunError::Runtime)),
        output = app(started.node) => Ok(output),
    }
}

/// A node of the mesh, as an application sees it. Cheap to clone; the node stops
/// once every clone, and everything made from one, is dropped.
#[derive(Debug, Clone)]
pub struct Node {
    messaging: Messaging,
}

impl Node {
    /// Wraps a messaging-node handle, however the node was started.
    #[must_use]
    pub fn new(messaging: Messaging) -> Self {
        Self { messaging }
    }

    /// This node.
    #[must_use]
    pub fn id(&self) -> NodeId {
        self.messaging.node_id()
    }

    /// The handle underneath, for kinds and bytes the standard model does not cover.
    #[must_use]
    pub fn messaging(&self) -> &Messaging {
        &self.messaging
    }

    /// An entity this node publishes under `id`. Receivers keep each publish for
    /// `lifetime`, so publish again more often than that.
    ///
    /// # Errors
    ///
    /// [`InvalidEntityId`] if `id` is empty or too long.
    pub fn own(&self, id: impl Into<String>, lifetime: Duration) -> Result<Owned, InvalidEntityId> {
        Ok(Owned {
            messaging: self.messaging.clone(),
            id: EntityId::new(id)?,
            lifetime_ms: millis(lifetime),
            accepts: Vec::new(),
        })
    }

    /// The standard entities this node holds. A body that does not decode is
    /// returned as [`Undecodable`] and counted.
    ///
    /// # Errors
    ///
    /// [`Error::Node`] if the node has stopped.
    pub async fn entities(&self) -> Result<Vec<Result<Seen<Entity>, Undecodable>>, Error> {
        Ok(self.messaging.entities::<Entity>().await?)
    }

    /// The standard entity `id`, if this node holds it.
    ///
    /// # Errors
    ///
    /// [`Error::Body`] if its body does not decode, [`Error::Node`] if the node has
    /// stopped.
    pub async fn entity(&self, id: &EntityId) -> Result<Option<Seen<Entity>>, Error> {
        let found = self.entities().await?.into_iter().find(|seen| match seen {
            Ok(seen) => &seen.id == id,
            Err(undecodable) => &undecodable.id == id,
        });
        match found {
            Some(Ok(seen)) => Ok(Some(seen)),
            Some(Err(undecodable)) => Err(Error::Body(undecodable.error)),
            None => Ok(None),
        }
    }

    /// The standard entities this node holds, then each change to them.
    ///
    /// # Errors
    ///
    /// [`Error::Node`] if the node has stopped.
    pub async fn watch(
        &self,
    ) -> Result<(Vec<Result<Seen<Entity>, Undecodable>>, EntityWatch), Error> {
        let (records, watch) = self.messaging.watch_entities().await?;
        let held = records
            .into_iter()
            .filter(|record| record.entity.kind == ENTITY_KIND)
            .map(Seen::from_record)
            .collect();
        Ok((held, EntityWatch { watch }))
    }

    /// Asks the owner of `assignee` to run `task`, which waits at most `lifetime`
    /// for the owner's agent to take it.
    ///
    /// # Errors
    ///
    /// [`Error::Node`] with `UnknownAssignee`, `KindNotAccepted`, `NoRoute` or
    /// `TooLarge`, and nothing is stored; [`Error::Body`] if `task` does not encode.
    pub async fn request<T: Task>(
        &self,
        assignee: &EntityId,
        lifetime: Duration,
        task: &T,
    ) -> Result<Requested, Error> {
        let spec = task.to_spec()?;
        let (_, watch) = self.messaging.watch_tasks().await?;
        let view = self
            .messaging
            .create_task_raw(NewTask {
                assignee: assignee.clone(),
                kind: T::KIND,
                lifetime_ms: millis(lifetime),
                spec,
            })
            .await?;
        Ok(Requested {
            messaging: self.messaging.clone(),
            view,
            watch,
        })
    }

    /// The mesh's status: the nodes this one reaches.
    ///
    /// # Errors
    ///
    /// [`Error::Node`] if the node has stopped.
    pub async fn status(&self) -> Result<Status, Error> {
        Ok(self.messaging.mesh_status().await?)
    }
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// A change to a standard entity, as a watcher sees it.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Change {
    /// It was published, here or by another node.
    Updated(Seen<Entity>),
    /// Its owner deleted it. The record stays until it expires.
    Deleted(Seen<Entity>),
    /// Its record expired and was forgotten: the owner stopped publishing, or is
    /// out of reach. Reported for entities of every kind.
    Expired {
        /// The entity.
        id: EntityId,
        /// Its last owner.
        owner: NodeId,
    },
    /// It was published with a body that does not decode.
    Undecodable(Undecodable),
}

/// Changes to standard entities after a snapshot; see [`Node::watch`].
#[derive(Debug)]
pub struct EntityWatch {
    watch: Watch,
}

impl EntityWatch {
    /// The next change; `None` once the node has stopped.
    pub async fn next(&mut self) -> Option<Change> {
        loop {
            match self.watch.next().await? {
                Event::EntityChanged(record) if record.entity.kind == ENTITY_KIND => {
                    return Some(match Seen::from_record(record) {
                        Ok(seen) if seen.live => Change::Updated(seen),
                        Ok(seen) => Change::Deleted(seen),
                        Err(undecodable) => Change::Undecodable(undecodable),
                    });
                }
                Event::EntityExpired { id, owner } => return Some(Change::Expired { id, owner }),
                _ => {}
            }
        }
    }

    /// How many changes were skipped because this reader fell behind. Read
    /// [`Node::entities`] again to catch up.
    #[must_use]
    pub fn skipped(&self) -> u64 {
        self.watch.skipped()
    }
}

/// An entity this node publishes; see [`Node::own`].
#[derive(Debug, Clone)]
pub struct Owned {
    messaging: Messaging,
    id: EntityId,
    lifetime_ms: u64,
    accepts: Vec<TaskKind>,
}

impl Owned {
    /// The entity's id.
    #[must_use]
    pub fn id(&self) -> &EntityId {
        &self.id
    }

    /// Also takes tasks of type `T` for this entity. Other nodes read the list from
    /// each publish; a task of a type not listed never reaches [`Owned::tasks`].
    #[must_use]
    pub fn accepting<T: Task>(mut self) -> Self {
        if !self.accepts.contains(&T::KIND) {
            self.accepts.push(T::KIND);
        }
        self
    }

    /// Publishes `entity` to every node, replacing the last publish.
    ///
    /// # Errors
    ///
    /// [`Error::Node`] with `OwnedElsewhere` if another node holds the id, or
    /// `TooLarge`; [`Error::Body`] if `entity` holds a number that is not finite.
    pub async fn publish(&self, entity: &Entity) -> Result<Seen<Entity>, Error> {
        self.put(entity, true).await
    }

    /// Deletes the entity: every node keeps it, marked not live, until it expires.
    ///
    /// # Errors
    ///
    /// As [`Owned::publish`].
    pub async fn delete(&self) -> Result<(), Error> {
        self.put(&Entity::default(), false).await.map(drop)
    }

    async fn put(&self, entity: &Entity, live: bool) -> Result<Seen<Entity>, Error> {
        let body = entity.to_body()?;
        let record = self
            .messaging
            .publish_raw(NewEntity {
                id: self.id.clone(),
                kind: ENTITY_KIND,
                lifetime_ms: self.lifetime_ms,
                accepts: self.accepts.clone(),
                live,
                body,
            })
            .await?;
        Ok(Seen {
            id: record.entity.id,
            owner: record.owner,
            version: record.entity.version,
            live,
            accepts: record.entity.accepts,
            value: entity.clone(),
        })
    }

    /// Attaches as the agent of this entity: the tasks waiting for it now, then
    /// each one that arrives.
    ///
    /// # Errors
    ///
    /// [`Error::Node`] if the node has stopped.
    pub async fn tasks(&self) -> Result<Inbox, Error> {
        Ok(Inbox {
            agent: self.messaging.agent().await?,
            messaging: self.messaging.clone(),
            id: self.id.clone(),
        })
    }
}

/// The tasks waiting for one entity; see [`Owned::tasks`].
#[derive(Debug)]
pub struct Inbox {
    agent: Agent,
    messaging: Messaging,
    id: EntityId,
}

impl Inbox {
    /// The next task to run; `None` once the node has stopped.
    pub async fn next(&mut self) -> Option<Offer> {
        loop {
            let view = self.agent.next().await?;
            if view.assignee == self.id {
                return Some(Offer {
                    messaging: self.messaging.clone(),
                    view,
                });
            }
        }
    }
}

/// A task waiting for this node's agent. Start it or refuse it; one left alone
/// fails as expired when its lifetime ends.
#[derive(Debug)]
#[must_use = "start or refuse the task, or it waits until it expires"]
pub struct Offer {
    messaging: Messaging,
    view: TaskView,
}

impl Offer {
    /// The task's id.
    #[must_use]
    pub fn id(&self) -> TaskId {
        self.view.id
    }

    /// The task as the node holds it: author, kind and the raw spec.
    #[must_use]
    pub fn view(&self) -> &TaskView {
        &self.view
    }

    /// The spec as a `T`, or `None` if the task is of another type.
    #[must_use]
    pub fn spec<T: Task>(&self) -> Option<Result<T, BodyError>> {
        (self.view.kind == T::KIND).then(|| T::from_spec(&self.view.spec))
    }

    /// Takes the task: it is RUNNING, and its author sees `detail`.
    ///
    /// # Errors
    ///
    /// [`Error::Node`] with `InvalidTransition` if the task already ended, as it
    /// does when its lifetime runs out first.
    pub async fn start(self, detail: impl Into<Vec<u8>>) -> Result<Running, Error> {
        self.messaging
            .update_task(self.view.id, TaskState::Running, detail.into())
            .await?;
        Ok(Running {
            messaging: self.messaging,
            id: self.view.id,
        })
    }

    /// Ends the task as failed without running it.
    ///
    /// # Errors
    ///
    /// As [`Offer::start`].
    pub async fn refuse(self, detail: impl Into<Vec<u8>>) -> Result<TaskView, Error> {
        let failed = TaskState::Done(Outcome::Failed(Cause::Agent));
        Ok(self
            .messaging
            .update_task(self.view.id, failed, detail.into())
            .await?)
    }
}

/// A task this node's agent is running.
#[derive(Debug)]
#[must_use = "end the task with succeed or fail, or its author follows it forever"]
pub struct Running {
    messaging: Messaging,
    id: TaskId,
}

impl Running {
    /// The task's id.
    #[must_use]
    pub fn id(&self) -> TaskId {
        self.id
    }

    /// Tells the author how far the task is.
    ///
    /// # Errors
    ///
    /// [`Error::Node`] with `TooLarge`, or if the node has stopped.
    pub async fn progress(&self, detail: impl Into<Vec<u8>>) -> Result<TaskView, Error> {
        self.update(TaskState::Running, detail.into()).await
    }

    /// Ends the task as done.
    ///
    /// # Errors
    ///
    /// As [`Running::progress`].
    pub async fn succeed(self, detail: impl Into<Vec<u8>>) -> Result<TaskView, Error> {
        self.update(TaskState::Done(Outcome::Ok), detail.into())
            .await
    }

    /// Ends the task as failed.
    ///
    /// # Errors
    ///
    /// As [`Running::progress`].
    pub async fn fail(self, detail: impl Into<Vec<u8>>) -> Result<TaskView, Error> {
        let failed = TaskState::Done(Outcome::Failed(Cause::Agent));
        self.update(failed, detail.into()).await
    }

    async fn update(&self, state: TaskState, detail: Vec<u8>) -> Result<TaskView, Error> {
        Ok(self.messaging.update_task(self.id, state, detail).await?)
    }
}

/// How a requested task ended, as far as its author can know.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Finished {
    /// The agent finished it.
    Ok {
        /// The agent's last detail.
        detail: Vec<u8>,
    },
    /// It failed: the agent said so, it expired before an agent took it, or the
    /// entity does not accept its kind.
    Failed {
        /// Why.
        cause: Cause,
        /// The agent's last detail.
        detail: Vec<u8>,
    },
    /// The owner restarted or stayed out of reach, and this node stopped asking.
    /// The task may still have run (docs/adr/0011, Lost).
    Lost,
}

/// A task this node asked for; see [`Node::request`].
#[derive(Debug)]
pub struct Requested {
    messaging: Messaging,
    view: TaskView,
    watch: Watch,
}

impl Requested {
    /// The task's id.
    #[must_use]
    pub fn id(&self) -> TaskId {
        self.view.id
    }

    /// The task as this node last saw it.
    #[must_use]
    pub fn view(&self) -> &TaskView {
        &self.view
    }

    /// How it ended, if it has.
    #[must_use]
    pub fn ending(&self) -> Option<Finished> {
        let detail = || self.view.detail.clone();
        match self.view.state {
            TaskState::Done(Outcome::Ok) => Some(Finished::Ok { detail: detail() }),
            TaskState::Done(Outcome::Failed(cause)) => Some(Finished::Failed {
                cause,
                detail: detail(),
            }),
            _ if self.view.lost => Some(Finished::Lost),
            _ => None,
        }
    }

    /// Waits for the next change of the task and returns it: a new state, a new
    /// detail, or that it is lost. Changes come in the order the node saw them. A
    /// caller that fell behind the node is given the task as it is now instead of
    /// the changes it missed.
    ///
    /// # Errors
    ///
    /// [`Error::Forgotten`] if the node no longer holds the task, [`Error::Node`] if
    /// the node has stopped.
    pub async fn changed(&mut self) -> Result<&TaskView, Error> {
        loop {
            let heard = self.watch.next_or_behind().await;
            let now = match heard.ok_or(Error::Node(NodeError::Stopped))? {
                Ok(Event::TaskChanged(view) | Event::TaskLost(view)) => view,
                Ok(_) => continue,
                Err(_) => {
                    let (held, watch) = self.messaging.watch_tasks().await?;
                    self.watch = watch;
                    held.into_iter()
                        .find(|task| task.id == self.view.id)
                        .ok_or(Error::Forgotten)?
                }
            };
            if now.id == self.view.id && now != self.view {
                self.view = now;
                return Ok(&self.view);
            }
        }
    }

    /// Waits until the task ends or is lost.
    ///
    /// # Errors
    ///
    /// As [`Requested::changed`].
    pub async fn finished(mut self) -> Result<Finished, Error> {
        loop {
            if let Some(ending) = self.ending() {
                return Ok(ending);
            }
            self.changed().await?;
        }
    }
}

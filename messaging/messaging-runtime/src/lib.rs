//! Drives the protocol state machines over any messaging-link implementation.
//!
//! [`LinkRuntime`] implements model's `Messaging`, one messaging node as its owner
//! sees it, over any set of `messaging_link::Bearer`s, each a [`BearerId`]
//! (docs/adr/0048): the owner calls `request`, `notify`, `respond`,
//! `publish` and the other requests directly, each of which returns at once, and
//! awaits `next` for the next `Event`, how its own requests ended included
//! (docs/adr/0017-owned-messaging-node.md, docs/adr/0021, docs/adr/0022). It owns one
//! `messaging_proto::Node`, link I/O happens in per-link tasks started only by its
//! supervisor, and time comes only from its clock (docs/adr/0002-swappable-links.md).
//! With [`LinkRuntime::with_discovery`] it finds predefined nodes on every interface
//! of every bearer through the bearer's beacon, up to a neighbour limit, and reports refused
//! links as [`Notices`] (docs/adr/0004, docs/adr/0007).
//!
//! A [`LinkRuntime`] traces itself through `tracing`: a `node` span around all it
//! does, `dial`, `link` and `request` spans, and events for what it does and drops,
//! with the field names of docs/adr/0024. It installs no subscriber; without one,
//! nothing is recorded.

mod runtime;
mod sys;

pub use sys::{random_run, wall_clock_ms};

pub use runtime::{BearerId, LinkRuntime, Notice, Notices, RuntimeConfig};

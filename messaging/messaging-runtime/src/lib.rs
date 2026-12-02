//! Drives the protocol state machines over any messaging-link implementation.
//!
//! [`LinkRuntime`] implements model's `Messaging`, one messaging node as its owner
//! sees it, over any messaging-link: the owner calls `request`, `notify`, `respond`,
//! `publish` and the other requests directly, each of which returns at once, and
//! awaits `next` for the next `Event`, how its own requests ended included. It owns one
//! `messaging_proto::Node`, link I/O happens in per-link tasks started only by its
//! supervisor, and time comes only from its clock.
//! With [`LinkRuntime::with_discovery`] it finds predefined nodes on every interface
//! through a `messaging_link::Beacon`, up to a neighbour limit, and reports refused
//! links as [`Notices`].
//!
//! A [`LinkRuntime`] traces itself through `tracing`: a `node` span around all it
//! does, `dial`, `link` and `request` spans, and events for what it does and drops,
//! with the field names. It installs no subscriber; without one,
//! nothing is recorded.

mod runtime;
mod sys;

pub use sys::{random_run, wall_clock_ms};

pub use runtime::{LinkRuntime, Notice, Notices, RuntimeConfig};

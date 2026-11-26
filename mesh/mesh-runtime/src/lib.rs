//! Drives the protocol state machines over any mesh-link implementation.
//!
//! [`Runtime`] owns one `mesh_proto::Node` in a single task. Link I/O happens in
//! per-link tasks started only by its supervisor, and time comes only from its clock
//! (docs/adr/0002-swappable-links.md). The application talks to it through a
//! [`MeshHandle`] and reads [`Deliveries`]. With [`Runtime::with_discovery`] it finds
//! predefined nodes on every interface through a `mesh_link::Beacon`, up to a neighbour
//! limit, and reports refused links as [`Notices`] (docs/adr/0004, docs/adr/0007).

mod runtime;
mod sys;

pub use sys::wall_clock_ms;

pub use mesh_proto::Addressed;
pub use mesh_wire::{Pattern, Topic};
pub use runtime::{
    Deliveries, Delivery, HandleError, MeshHandle, Notice, Notices, Runtime, RuntimeConfig,
    RuntimeError, Status,
};

//! Drives the protocol state machines over any mesh-link implementation.
//!
//! [`Runtime`] owns one `mesh_proto::Node` in a single task. Link I/O happens in
//! per-link tasks started only by its supervisor, and time comes only from its clock
//! (docs/adr/0002-swappable-links.md). The application talks to it through a
//! [`MeshHandle`] and reads [`Deliveries`]. With [`Runtime::with_discovery`] it finds
//! predefined nodes on the segment through a `mesh_link::Beacon` (docs/adr/0004).

mod runtime;
mod sys;

pub use sys::wall_clock_ms;

pub use mesh_proto::Addressed;
pub use mesh_wire::Topic;
pub use runtime::{
    Deliveries, Delivery, HandleError, MeshHandle, Runtime, RuntimeConfig, RuntimeError, Status,
};

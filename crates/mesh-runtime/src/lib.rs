//! Drives the protocol state machines over any mesh-link implementation.
//!
//! [`Runtime`] owns one `mesh_proto::Node` in a single task. Link I/O happens in
//! per-link tasks started only by its supervisor, and time comes only from its clock
//! (docs/adr/0002-swappable-links.md). The application talks to it through a
//! [`MeshHandle`] and reads [`Deliveries`].

mod runtime;
mod sys;

pub use runtime::{
    Deliveries, Delivery, HandleError, MeshHandle, Runtime, RuntimeConfig, RuntimeError, Status,
};

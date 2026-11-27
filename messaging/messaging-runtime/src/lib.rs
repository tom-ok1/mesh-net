//! Drives the protocol state machines over any messaging-link implementation.
//!
//! [`Runtime`] owns one `messaging_proto::Node` in a single task. Link I/O happens in
//! per-link tasks started only by its supervisor, and time comes only from its clock
//! (docs/adr/0002-swappable-links.md). The application talks to it through a
//! [`MessagingHandle`] and reads [`Deliveries`]. With [`Runtime::with_discovery`] it finds
//! predefined nodes on every interface through a `messaging_link::Beacon`, up to a neighbour
//! limit, and reports refused links as [`Notices`] (docs/adr/0004, docs/adr/0007).

mod runtime;
mod sys;

pub use sys::wall_clock_ms;

pub use messaging_proto::Source;
pub use messaging_wire::{Pattern, Topic};
pub use runtime::{
    Deliveries, Delivery, HandleError, MessagingHandle, Notice, Notices, Runtime, RuntimeConfig,
    RuntimeError, Status,
};

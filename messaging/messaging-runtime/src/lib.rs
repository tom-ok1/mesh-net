//! Drives the protocol state machines over any messaging-link implementation.
//!
//! [`Runtime`] is one messaging node as its owner sees it: the owner calls
//! [`Runtime::request`], [`Runtime::notify`], [`Runtime::respond`],
//! [`Runtime::publish`] and the other requests directly, each of which returns at
//! once, and awaits [`Runtime::next`] for the next [`Event`], how its own requests
//! ended included (docs/adr/0017-owned-messaging-node.md, docs/adr/0021). [`LinkRuntime`]
//! implements it over any messaging-link: it owns one `messaging_proto::Node`, link I/O
//! happens in per-link tasks started only by its supervisor, and time comes only from
//! its clock (docs/adr/0002-swappable-links.md). With [`LinkRuntime::with_discovery`] it finds
//! predefined nodes on every interface through a `messaging_link::Beacon`, up to a neighbour
//! limit, and reports refused links as [`Notices`] (docs/adr/0004, docs/adr/0007).

mod runtime;
mod sys;

pub use sys::{random_run, wall_clock_ms};

pub use messaging_proto::{
    Counters, MAX_OPEN_CHANNELS, MAX_PENDING_BYTES, MAX_PENDING_REQUESTS, Source,
};
pub use messaging_wire::{ChannelId, Event, Pattern, RequestId, ResponseToken, Topic};
pub use runtime::{
    LinkRuntime, NextEvent, Notice, Notices, RequestError, Runtime, RuntimeConfig, RuntimeError,
    Status,
};

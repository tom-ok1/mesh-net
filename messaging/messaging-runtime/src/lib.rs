mod responder;
pub use responder::{ReplyLease, ReplyScope, Request, Responder, Response, Responses};
mod runtime;
mod sys;

pub use sys::{random_run, wall_clock_ms};

pub use runtime::{LinkRuntime, Notice, Notices, RuntimeConfig};

const TARGET: &str = "messaging_runtime";

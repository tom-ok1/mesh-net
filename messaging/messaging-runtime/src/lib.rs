mod runtime;
mod sys;

pub use sys::{random_run, run_blocking, wall_clock_ms};

pub use runtime::{LinkRuntime, Notice, Notices, RuntimeConfig};

const TARGET: &str = "messaging_runtime";

//! Deliberate violations. `cargo xtask lint-selftest` proves every rule in
//! `expected.toml` fires here. This crate is excluded from the normal gate.

pub mod no_allow_attribute;
pub mod no_expect_without_reason;
pub mod no_hash_collections;
pub mod no_os_rng;
pub mod no_panicking_unwrap;
pub mod no_raw_spawn;
pub mod no_sleep;
pub mod no_wall_clock;

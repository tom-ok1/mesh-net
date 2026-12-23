mod admin;
pub mod cli;
pub mod config;
mod convert;
mod failure;
#[cfg(test)]
mod fixture;
pub mod inspect;
pub mod keys;
pub mod logs;
pub mod members;
pub mod metrics;
mod peers;
mod service;
pub mod settings;
mod socket;
pub mod status;
pub mod tap;
mod text;

const TARGET: &str = "meshd";

pub use crate::admin::AdminService;
pub use crate::failure::Failure;
pub use crate::service::MeshService;
pub use crate::socket::{Access, Group, Refused, Socket, Sockets, serve};

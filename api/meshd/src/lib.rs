//! meshd, the mesh daemon (docs/adr/0027): one node of a mesh, served over gRPC on
//! a Unix domain socket so an application in any language publishes, subscribes,
//! runs and serves tasks without Rust, a runner or a key.
//!
//! The library is the service: [`MeshService`] implements `mesh.v1.Mesh` of
//! api-grpc over a [`coordination_node::CoordinationHandle`], and [`serve`] serves
//! it on a [`Socket`]. It holds no type and decodes no body: a request names a
//! type, meshd hashes the name into its kind, and the bytes pass through. The
//! binary `meshd` starts a node from its command line ([`cli`]) and its
//! configuration file ([`config`]), which become one [`settings::Run`] that says
//! no more which of the two a value came from, and serves it; it also makes a node's seed file
//! ([`keys`]) and prints the status of a running meshd ([`status`], docs/adr/0045).
//!
//! ```no_run
//! use coordination_node::{Config, Issuer, MeshId, NodeId, public_key};
//!
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! let issuer = Issuer::from_seed([9; 32]);
//! let mesh = MeshId::from_bytes([1; 16]);
//! let me = issuer.issue(mesh, NodeId::from_raw(1), public_key([7; 32]), 1)?;
//! let config = Config::new([7; 32], "[::]:7300".parse()?, mesh, issuer.public_key(), vec![me]);
//! let node = coordination_node::start(config)?;
//! let socket = meshd::Socket::bind("/run/meshd.sock")?;
//! tokio::select! {
//!     ran = node.runner.run() => ran?,
//!     served = meshd::serve(node.handle, socket, std::future::pending()) => served?,
//! }
//! # Ok(())
//! # }
//! ```

pub mod cli;
pub mod config;
mod convert;
mod failure;
pub mod keys;
pub mod members;
mod service;
pub mod settings;
mod socket;
pub mod status;
mod text;

pub use crate::failure::Failure;
pub use crate::service::MeshService;
pub use crate::socket::{Socket, serve};

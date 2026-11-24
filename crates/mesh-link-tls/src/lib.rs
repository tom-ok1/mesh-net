//! TLS 1.3 for mesh links: the configuration every link uses to authenticate both ends
//! with their node keys against the trust list, and [`Secured`], which runs that TLS
//! over a raw channel so any [`mesh_link::RawTransport`] becomes an authenticated,
//! encrypted [`mesh_link::Transport`] (docs/adr/0002, docs/adr/0009).
//!
//! QUIC (mesh-link-quinn) uses [`tls_configs`] inside its own handshake; every other
//! link gets the same authentication through [`Secured`], so no link implementation
//! handles keys itself.

mod config;
mod secured;

pub use config::{TlsConfigs, peer_key, tls_configs};
pub use secured::{Secured, SecuredReceiver, SecuredSender, SetupError};

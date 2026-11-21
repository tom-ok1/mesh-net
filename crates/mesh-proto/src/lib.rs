//! Sans-IO protocol state machines. Time, randomness and I/O arrive as inputs and leave as outputs.
//!
//! [`Discovery`] finds predefined nodes on the segment and decides whom to dial
//! (docs/adr/0004-predefined-node-autoconnect.md).
//!
//! [`Node`] implements the link-state protocol of docs/adr/0003-mvp-link-state.md:
//! Hello adjacencies, signed LSA flooding with ageing, whole-LSDB sync when an adjacency
//! comes up, hop-count shortest paths and hop-by-hop relaying of Data frames.
//!
//! The caller feeds inputs (`link_up` with the link's authenticated peer, `link_down`,
//! `receive`, `send`, `handle_timeout`),
//! then drains [`Node::poll_output`] and arms a timer for [`Node::poll_timeout`].
//!
//! ```
//! use mesh_identity::{NodeKey, TrustedKeys};
//! use mesh_proto::{Config, LinkId, Node, Output, Time};
//!
//! let key = NodeKey::from_seed([1; 32]);
//! let peer = NodeKey::from_seed([2; 32]).node_id();
//! let trusted = TrustedKeys::new([key.node_id(), peer])?;
//! let mut node = Node::new(key, trusted, Config::default(), Time::ZERO)?;
//!
//! node.link_up(Time::ZERO, LinkId::from_raw(7), peer);
//! let first = node.poll_output();
//! assert!(matches!(first, Some(Output::Transmit { link, .. }) if link == LinkId::from_raw(7)));
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

mod config;
mod discovery;
mod node;
mod spf;
mod time;

pub use config::{Config, ConfigError};
pub use discovery::{
    Discovery, DiscoveryConfig, DiscoveryConfigError, DiscoveryOutput, link_targets,
};
pub use node::{LinkId, MAX_SEQ, Node, Output, SendError};
pub use time::Time;

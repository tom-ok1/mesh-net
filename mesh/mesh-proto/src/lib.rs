//! Sans-IO protocol state machines. Time, randomness and I/O arrive as inputs and leave as outputs.
//!
//! [`Discovery`] finds trusted nodes on this node's segments and decides whom to dial,
//! up to a neighbour limit (docs/adr/0004-predefined-node-autoconnect.md,
//! docs/adr/0007-neighbour-mesh-on-every-interface.md).
//!
//! [`Node`] implements the link-state protocol of docs/adr/0003-mvp-link-state.md:
//! Hello adjacencies, signed LSA flooding with ageing, whole-LSDB sync when an adjacency
//! comes up, hop-count shortest paths and hop-by-hop relaying of Data frames. It also
//! floods signed payloads to every node (docs/adr/0005-flooding-and-application-contract.md).
//!
//! The caller feeds inputs (`link_up` with the link's authenticated peer, `link_down`,
//! `receive`, `send`, `publish`, `handle_timeout`),
//! then drains [`Node::poll_output`] and arms a timer for [`Node::poll_timeout`].
//!
//! ```
//! use mesh_identity::{NodeKey, TrustedKeys};
//! use mesh_proto::{Config, LinkId, Node, Output, Time};
//!
//! let key = NodeKey::from_seed([1; 32]);
//! let peer = NodeKey::from_seed([2; 32]).node_id();
//! let trusted = TrustedKeys::new([key.node_id(), peer])?;
//! let started_ms = 1_795_000_000_000;
//! let mut node = Node::new(key, trusted, Config::default(), started_ms, Time::ZERO)?;
//!
//! node.link_up(Time::ZERO, LinkId::from_raw(7), peer);
//! let first = node.poll_output();
//! assert!(matches!(first, Some(Output::Transmit { link, .. }) if link == LinkId::from_raw(7)));
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

mod config;
mod discovery;
mod flood;
mod node;
mod seq;
mod spf;
mod time;

pub use config::{Config, ConfigError};
pub use discovery::{
    Discovery, DiscoveryConfig, DiscoveryConfigError, DiscoveryOutput, LinkKind, SegmentId,
};
pub use flood::{FLOOD_ORIGIN_EXPIRY_MS, FLOOD_WINDOW};
pub use mesh_wire::Source;
pub use node::{LinkId, Node, Output, SendError};
pub use seq::MAX_SEQ;
pub use time::Time;

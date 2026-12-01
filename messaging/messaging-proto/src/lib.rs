//! Sans-IO protocol state machines. Time, randomness and I/O arrive as inputs and leave as outputs.
//!
//! [`Discovery`] finds members of its mesh on this node's segments and decides whom to dial
//! on which segment, up to a neighbour limit and a number of links per peer
//! (docs/adr/0004-predefined-node-autoconnect.md,
//! docs/adr/0007-neighbour-mesh-on-every-interface.md, docs/adr/0048).
//!
//! [`Node`] implements the link-state protocol of docs/adr/0003-mvp-link-state.md:
//! Hello adjacencies, signed LSA flooding with ageing, whole-LSDB sync when an adjacency
//! comes up, least-cost paths over the costs each LSA gives its adjacencies
//! (docs/adr/0048) and hop-by-hop relaying of Data frames. Each
//! start of a node is a [`Run`], signed into its LSA (docs/adr/0021); what arrives for
//! the node leaves as [`Output::Event`]. Over Data frames it sends requests, which it
//! retries until they are answered or reach their deadline, notifications and
//! responses, orders what arrives on the channels it opened, and reports which
//! members are reachable and which restarted (docs/adr/0021). It also
//! sends signed publishes to the nodes that subscribe to their topic, along a
//! [`DeliveryTree`] every node computes from its LSDB
//! (docs/adr/0013-publish-to-subscribers.md); subscriptions travel in the LSA.
//! Each message it drops, each request that ends unanswered, each copy it sends
//! again, each Data frame it relays and each frame the schedule of a peer replaces,
//! drops or leaves unsent leaves as an [`Output::Diagnostic`] that names the message
//! and why; each but the relay grows one of its [`Counters`] (docs/adr/0024,
//! docs/adr/0026). A node that receives a message stamped with a run of its sender
//! other than the one it keeps asks the link it arrived on for the sender's LSA
//! (docs/adr/0030).
//!
//! The caller feeds inputs (`link_up` with the link's authenticated peer, `link_down`,
//! `receive`, `request`, `notify`, `respond`, `open_channel`, `close_channel`,
//! `publish`, `subscribe`, `unsubscribe`, `handle_timeout`),
//! then drains [`Node::poll_output`], takes from [`Node::poll_transmit`] the next
//! frame of each link that can send one, drains [`Node::poll_output`] again, since
//! taking a frame can drop what has expired, and arms a timer for
//! [`Node::poll_timeout`].
//! A node keeps, for each peer, what it means to send by identity and makes the
//! frame when a link takes it (docs/adr/0026). The links to one peer are one
//! adjacency: the two-way link of least (cost, [`LinkId`]) carries its traffic, each
//! link keeps the Hello and dead intervals of its own [`LinkProfile`], and what the
//! node sends a peer is read there in the order sent when that link changes
//! (docs/adr/0048).
//!
//! ```
//! use messaging_identity::{Issuer, Membership, NodeKey, public_key};
//! use messaging_proto::{Config, LinkId, Node, Run, Time};
//! use messaging_wire::{Cost, MeshId, NodeId};
//!
//! let issuer = Issuer::from_seed([9; 32]);
//! let mesh = MeshId::from_bytes([1; 16]);
//! let records = [1u8, 2].map(|s| issuer.issue(mesh, NodeId::from_raw(s.into()), public_key([s; 32]), 1));
//! let trusted = Membership::new(issuer.public_key(), mesh, records.into_iter().collect::<Result<Vec<_>, _>>()?)?;
//! let key = NodeKey::new([1; 32], &trusted)?;
//! let peer = NodeId::from_raw(2);
//! let started_ms = 1_795_000_000_000;
//! let run = Run::from_raw(0x5eed);
//! let mut node = Node::new(key, trusted, Config::default(), started_ms, run, Time::ZERO)?;
//!
//! let link = LinkId::from_raw(7);
//! node.link_up(Time::ZERO, link, peer, Config::default().link_profile(Cost::MIN)?);
//! assert!(node.poll_transmit(Time::ZERO, link).is_some());
//! assert!(node.poll_transmit(Time::ZERO, LinkId::from_raw(8)).is_none());
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

mod config;
mod diagnostic;
mod discovery;
mod message;
mod node;
mod seq;
mod spf;
mod time;
mod tree;
mod window;

pub use config::{Config, ConfigError, LINK_MESSAGE_BYTES, LINK_PUBLISH_BYTES, LinkProfile};
pub use diagnostic::{Diagnostic, LsaRequestDrop, MessageClass, PublishDrop, Timeout, Unroutable};
pub use discovery::{
    Discovery, DiscoveryConfig, DiscoveryConfigError, DiscoveryOutput, LinkKind, SegmentId,
    SegmentKind,
};
pub use message::{
    MAX_OPEN_CHANNELS, MAX_PENDING_BYTES, MAX_PENDING_REQUESTS, MessageError, RETRY_BURST,
    RETRY_FIRST_MS, RETRY_MAX_MS, RETRY_PACE_MS,
};
pub use messaging_wire::{ChannelId, Event, RequestId, ResponseToken};
pub use model::Counters;
pub use node::{LinkId, Node, Output, Run, TooManySubscriptions};
pub use seq::MAX_SEQ;
pub use time::Time;
pub use tree::DeliveryTree;
pub use window::{PUBLISH_ORIGIN_EXPIRY_MS, PUBLISH_WINDOW};

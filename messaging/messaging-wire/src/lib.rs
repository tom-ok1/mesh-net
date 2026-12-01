//! Frame encoding and decoding. Pure: no I/O, no time, no randomness.
//!
//! The format is specified in docs/adr/0003-mvp-link-state.md (link frames),
//! docs/adr/0004-predefined-node-autoconnect.md (announcements) and
//! docs/adr/0013-publish-to-subscribers.md (Publish, topics and subscriptions), with
//! the Data header and the run of an LSA of docs/adr/0021 (frame version 3), the
//! request for an LSA of docs/adr/0030 (frame version 4), and a node written as its
//! assigned number, signatures that cover the mesh, and the member record of
//! docs/adr/0044 (frame version 6), and the number of a link in a Hello, the Handoff and
//! the Takeover of docs/adr/0048 (frame version 7), and the cost of each neighbour of an LSA
//! of docs/adr/0048 (frame version 8). The
//! plain values a layer above the messaging layer names (`NodeId`, `Topic`, `Pattern`,
//! `Event` and its parts)
//! live in model and are re-exported here (docs/adr/0012, docs/adr/0022). Every value that can
//! be encoded is valid: bounds and canonical forms are checked when values are built,
//! so [`Frame::encode`] cannot fail and its output always decodes back to the same
//! frame.
//!
//! ```
//! use messaging_wire::{Class, Data, Frame, NodeId, Payload};
//!
//! let frame = Frame::Data(Data {
//!     src: NodeId::from_raw(1),
//!     dst: NodeId::from_raw(2),
//!     ttl: 16,
//!     class: Class::Notification,
//!     channel: None,
//!     payload: Payload::new(b"hello".to_vec())?,
//! });
//! let bytes = frame.encode();
//! assert_eq!(Frame::decode(&bytes)?, frame);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

mod announce;
mod error;
mod frame;
mod member;
mod reader;
mod types;

pub use announce::{
    AddrList, Announce, AnnounceBody, MAX_ADDR_LEN, MAX_ANNOUNCE_ADDRS, MAX_ANNOUNCE_LEN,
};
pub use error::{CapacityError, DecodeError, DecodeErrorKind};
pub use frame::{
    ChannelStamp, Class, Data, Frame, Hello, Lsa, LsaBody, LsaRequest, MAX_FRAME_LEN, Publish,
    PublishBody, Takeover, VERSION,
};
pub use member::{HexError, MemberRecord, MeshId, RecordTextError};
pub use types::{
    COSTS_PER_NEIGHBOR, ChannelId, Cost, Event, MAX_NEIGHBORS, MAX_PAYLOAD_LEN, MAX_SUBSCRIPTIONS,
    MAX_TOPIC_LEN, Neighbor, NeighborList, NodeId, PathCost, Pattern, PatternKind, Payload,
    RequestId, ResponseToken, Signature, Subscriptions, Topic,
};

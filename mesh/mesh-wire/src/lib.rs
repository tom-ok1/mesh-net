//! Frame encoding and decoding. Pure: no I/O, no time, no randomness.
//!
//! The format is specified in docs/adr/0003-mvp-link-state.md (link frames),
//! docs/adr/0004-predefined-node-autoconnect.md (announcements) and
//! docs/adr/0005-flooding-and-application-contract.md (Flood). Every value that can be
//! encoded is valid: bounds and canonical forms are checked when values are built, so
//! [`Frame::encode`] cannot fail and its output always decodes back to the same frame.
//!
//! ```
//! use mesh_wire::{Data, Frame, NodeId, Payload};
//!
//! let frame = Frame::Data(Data {
//!     src: NodeId::from_bytes([1; 32]),
//!     dst: NodeId::from_bytes([2; 32]),
//!     ttl: 16,
//!     payload: Payload::new(b"hello".to_vec())?,
//! });
//! let bytes = frame.encode();
//! assert_eq!(Frame::decode(&bytes)?, frame);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

mod announce;
mod error;
mod frame;
mod reader;
mod types;

pub use announce::{
    AddrList, Announce, AnnounceBody, MAX_ADDR_LEN, MAX_ANNOUNCE_ADDRS, MAX_ANNOUNCE_LEN,
};
pub use error::{CapacityError, DecodeError, DecodeErrorKind};
pub use frame::{Data, Flood, FloodBody, Frame, Hello, Lsa, LsaBody, MAX_FRAME_LEN, VERSION};
pub use types::{
    MAX_NEIGHBORS, MAX_PAYLOAD_LEN, NeighborList, NodeId, Payload, Signature, Source, Topic,
};
